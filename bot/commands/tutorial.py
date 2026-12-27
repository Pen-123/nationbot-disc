"""Tutorial + daily-streak cogs: .tutorial / .daily (hybrid).

Core logic/persistence lives in bot/tutorial.py and bot/daily.py;
this file is only Discord presentation + the tutorial's
command-completion listener (records step action tags, so no other
cog needs a hook). Coordinator: register TutorialCog and DailyCog
in main.py (or use setup() below via load_extension).
"""
import asyncio
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import daily as daily_core
from bot import tutorial as tutorial_core
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

NO_CIV = "❌ You need a civilization first! Use `.start <name>`"


def _today():
    return datetime.now(timezone.utc).date()


@asynccontextmanager
async def _user_lock(bot, user_id):
    locks = getattr(bot, "user_locks", None)
    if locks is None:
        yield
    else:
        async with locks.lock(str(user_id)):
            yield


# ------------------------------------------------------------- embeds
def tutorial_embed(rows, progress, focus=0):
    progress = progress or {}
    claimed = sum(1 for r in rows if r["claimed"])
    veteran = bool(progress.get("veteran"))
    if progress.get("skipped"):
        description = ("Tutorial skipped — unclaimed rewards were "
                       "forfeited. `.warhelp` has every command.")
    elif claimed >= len(rows):
        description = "🎓 Tutorial complete — your nation is on its way!"
    else:
        step = rows[focus]["step"]
        description = (f"**Step {focus + 1}/{len(rows)}: "
                       f"{step['title']}**\n{step['instruction']}\n"
                       f"Steps complete automatically as you play — "
                       f"claim their rewards here.")
        if veteran:
            description += ("\n_Established civilization: step rewards "
                            "are capped at "
                            f"{tutorial_core.VETERAN_STEP_CAP} gold each._")
    embed = discord.Embed(title="🎓 NationBot Tutorial",
                          description=description,
                          color=discord.Color.blurple())
    lines = []
    for i, row in enumerate(rows):
        if row["claimed"]:
            icon = "✅"
        elif row["claimable"]:
            icon = "🎁"
        elif row["satisfied"]:
            icon = "✅"
        else:
            icon = "⏳"
        marker = " ←" if i == focus and not progress.get("skipped") else ""
        lines.append(f"{icon} {i + 1}. {row['step']['title']} — "
                     f"🪙 {row['payout']:,}{marker}")
    embed.add_field(name=f"Progress ({claimed}/{len(rows)} claimed)",
                    value="\n".join(lines), inline=False)
    total = tutorial_core.VETERAN_TOTAL_CAP if veteran \
        else tutorial_core.TOTAL_REWARD
    embed.set_footer(text=f"Total tutorial rewards: {total:,} gold · "
                          "skip any time with the button or "
                          "`.tutorial skip`")
    return embed


def daily_embed(profile, today=None, result_text=None):
    info = daily_core.preview(profile, today)
    rows = daily_core.calendar_rows(profile, today)
    if result_text:
        description = result_text
    elif info["claimed_today"]:
        description = ("✅ Already claimed today — come back after "
                       "00:00 UTC to extend your streak.")
    elif info["broken"]:
        description = ("💔 Your streak broke (a day was missed) — "
                       "claim today to start again at day 1.")
    elif info["streak"]:
        description = (f"Claim today to reach a "
                       f"**{info['next_streak']}-day** streak!")
    else:
        description = "Claim every UTC day to grow your streak — " \
                      "missing a day resets it."
    embed = discord.Embed(title="📅 Daily Login Streak",
                          description=description,
                          color=discord.Color.orange())
    icons = {"claimed": "✅", "today_claimed": "✅",
             "today": "🎁", "upcoming": "🔒"}
    labels = {"claimed": "claimed", "today_claimed": "claimed today",
              "today": "today — claimable!", "upcoming": "upcoming"}
    embed.add_field(
        name="7-day calendar",
        value="\n".join(
            f"{icons[r['state']]} Day {r['day']}: "
            f"🪙 {r['reward']:,} gold — {labels[r['state']]}"
            for r in rows),
        inline=False)
    embed.add_field(name="🔥 Current streak",
                    value=f"{info['streak']} day(s)", inline=True)
    embed.add_field(name="🏆 Best streak",
                    value=f"{info['best_streak']} day(s)", inline=True)
    embed.set_footer(text="Resets at 00:00 UTC · day 8 wraps back to "
                          "day 1 · quests (.quests) pay much more")
    return embed


# --------------------------------------------------------------- views
class TutorialView(AuthorOnlyView):
    def __init__(self, cog, author_id, focus=0):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.focus = focus
        self._skip_armed = False

    async def _refresh(self, interaction, note=None, auto_focus=False):
        embed, focus, done = await self.cog.tutorial_payload(
            str(interaction.user.id),
            focus=None if auto_focus else self.focus)
        self.focus = focus
        self.claim_button.disabled = done
        self.skip_button.disabled = done
        await interaction.edit_original_response(
            content=note, embed=embed, view=self)

    @discord.ui.button(label="Claim rewards", style=discord.ButtonStyle.success,
                       emoji="🎁")
    async def claim_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        await interaction.response.defer()
        result = await self.cog.claim(str(interaction.user.id))
        await self._refresh(interaction, note=result, auto_focus=True)

    @discord.ui.button(label="Next step", style=discord.ButtonStyle.primary,
                       emoji="➡️")
    async def next_button(self, interaction: discord.Interaction,
                          button: discord.ui.Button):
        await interaction.response.defer()
        self.focus += 1
        await self._refresh(interaction)

    @discord.ui.button(label="Skip tutorial",
                       style=discord.ButtonStyle.secondary, emoji="⏭️")
    async def skip_button(self, interaction: discord.Interaction,
                          button: discord.ui.Button):
        # Skipping forfeits unclaimed rewards permanently: arm first.
        if not self._skip_armed:
            self._skip_armed = True
            button.label = "Really skip? Rewards forfeited"
            button.style = discord.ButtonStyle.danger
            await interaction.response.edit_message(view=self)
            await interaction.followup.send(
                "⚠️ Skipping forfeits all unclaimed tutorial rewards "
                "for good. Press **Really skip?** to confirm, or "
                "claim first with **Claim rewards**.",
                ephemeral=True)
            return
        await interaction.response.defer()
        result = await self.cog.skip(str(interaction.user.id))
        await self._refresh(interaction, note=result)


class DailyClaimView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.decided = False

    @discord.ui.button(label="Claim daily reward",
                       style=discord.ButtonStyle.success, emoji="🎁")
    async def claim_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        if self.decided:
            await interaction.response.send_message(
                "Already claimed today — come back after 00:00 UTC.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        text, profile = await self.cog.claim(str(interaction.user.id))
        self.disable_all()
        await interaction.edit_original_response(
            content=None, embed=daily_embed(profile, _today(), text),
            view=self)
        self.stop()


# ---------------------------------------------------------------- cogs
class TutorialCog(commands.Cog):
    # How long a recorded tag is remembered in-process before the
    # listener re-checks Firestore. Bounds staleness if the progress
    # doc is wiped outside the bot (fullreset clears it explicitly).
    RECORDED_TTL = 6 * 3600

    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._recorded = {}  # user_id -> (monotonic_ts, {tags})

    def clear_recorded_cache(self):
        self._recorded.clear()

    # ---------- progress hook (own listener; no other cog edits) ----
    @commands.Cog.listener()
    async def on_command_completion(self, ctx):
        if ctx.author.bot or ctx.command is None:
            return
        tags = tutorial_core.actions_for_command(ctx.command.name)
        if not tags:
            return
        # record_action is a Firestore transaction (read, maybe
        # write) and mapped commands include .gather/.tax/.map —
        # i.e. most gameplay, forever, even after the tutorial is
        # long done. Once a tag is recorded for a user it never
        # needs recording again (actions only accumulate), so
        # remember it in-process and skip the transaction.
        user_id = str(ctx.author.id)
        now = time.monotonic()
        ts, seen = self._recorded.get(user_id, (0.0, set()))
        if now - ts >= self.RECORDED_TTL:
            seen = set()
        if tags <= seen:
            return
        try:
            await asyncio.to_thread(tutorial_core.record_action,
                                    self.db, user_id,
                                    ctx.command.name)
            self._recorded[user_id] = (now, seen | tags)
        except Exception:
            logger.exception("tutorial record_action failed")

    # ---------- helpers ----------
    async def tutorial_payload(self, user_id, focus=None):
        """(embed, focus_index, done) for the current tutorial state."""
        civ = await self.bot.aciv.get_civilization(user_id)
        progress, extras = await asyncio.to_thread(
            tutorial_core.ensure_progress, self.db, user_id, civ or {})
        rows = tutorial_core.evaluate_steps(
            civ or {}, progress, extras, bool(progress.get("veteran")))
        if focus is None or not (0 <= focus < len(rows)):
            focus = next((i for i, r in enumerate(rows)
                          if not r["claimed"]), len(rows) - 1)
        done = bool(progress.get("skipped")) or \
            all(r["claimed"] for r in rows)
        return tutorial_embed(rows, progress, focus), focus, done

    async def claim(self, user_id):
        async with _user_lock(self.bot, user_id):
            result = await asyncio.to_thread(
                tutorial_core.claim_tutorial, self.db, user_id)
        if result["status"] == "claimed":
            manager = getattr(self.bot, "civ_manager", None)
            if manager is not None:
                manager._invalidate_civ(user_id)
            self.db.invalidate_bulk_cache("civilizations")
        if result["status"] == "no_civ":
            return NO_CIV
        if result["status"] == "skipped":
            return "⏭️ Tutorial was skipped — no rewards to claim."
        if result["status"] == "nothing":
            return ("🎓 No completed steps to claim yet — finish the "
                    "current step, then claim here.")
        titles = ", ".join(tutorial_core.BY_ID[s]["title"]
                           for s in result["claimed_steps"])
        return (f"🎁 **Tutorial reward claimed:** {titles}\n"
                f"+🪙 {result['gold']:,} gold")

    async def skip(self, user_id):
        # Guard: skipping before .start would write a skipped
        # progress doc and forfeit rewards for a civ that doesn't
        # exist yet.
        if not await self.bot.aciv.get_civilization(user_id):
            return ("🎓 No civilization yet — `.start <name>` first, "
                    "then `.tutorial` (nothing was skipped).")
        async with _user_lock(self.bot, user_id):
            result = await asyncio.to_thread(
                tutorial_core.skip_tutorial, self.db, user_id)
        if result["status"] == "already_complete":
            return "🎓 Tutorial already complete — nothing to skip."
        if result["status"] == "already_skipped":
            return "⏭️ Tutorial already skipped."
        return ("⏭️ Tutorial skipped. Unclaimed step rewards were "
                "forfeited — `.warhelp` lists every command.")

    # ---------- command ----------
    @commands.hybrid_command(
        name="tutorial",
        description="Guided new-player tutorial with step rewards")
    @app_commands.describe(
        action="Optional: 'claim' step rewards or 'skip' the tutorial")
    @app_commands.choices(action=[
        app_commands.Choice(name="claim", value="claim"),
        app_commands.Choice(name="skip", value="skip"),
    ])
    async def tutorial(self, ctx, action: Optional[str] = None):
        user_id = str(ctx.author.id)
        action = (action or "").strip().lower()
        if action not in ("", "claim", "skip"):
            await ctx.send(
                "❌ Usage: `.tutorial`, `.tutorial claim` or "
                "`.tutorial skip` (skip forfeits unclaimed rewards).")
            return
        if action == "skip":
            await ctx.send(await self.skip(user_id))
            return
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send(
                "🎓 **Welcome to NationBot!** Step 1: create your "
                "civilization with `.start <name>`, then run "
                "`.tutorial` again to claim your first reward.")
            return
        if action == "claim":
            await ctx.send(await self.claim(user_id))
            return
        embed, focus, done = await self.tutorial_payload(user_id)
        view = None if done else TutorialView(self, ctx.author.id, focus)
        msg = await ctx.send(embed=embed, view=view)
        if view is not None:
            view.message = msg


class DailyCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def claim(self, user_id):
        """(result_text, profile) — profile for re-rendering calendar."""
        async with _user_lock(self.bot, user_id):
            result = await asyncio.to_thread(
                daily_core.claim_daily, self.db, user_id, _today())
        if result["status"] == "no_civ":
            return NO_CIV, {}
        if result["status"] == "already_claimed":
            profile = await asyncio.to_thread(
                daily_core.get_profile, self.db, user_id)
            return ("✅ Already claimed today — your "
                    f"{result['streak']}-day streak is safe until "
                    "00:00 UTC tomorrow."), profile
        manager = getattr(self.bot, "civ_manager", None)
        if manager is not None:
            manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        return (f"🎁 **Daily reward claimed:** +🪙 {result['gold']:,} gold\n"
                f"🔥 {result['streak']}-day streak "
                f"(cycle day {result['cycle_day']}/7, "
                f"best {result['best_streak']})"), result["profile"]

    @commands.hybrid_command(
        name="daily",
        description="Daily login streak calendar and reward")
    @app_commands.describe(action="Optional: 'claim' today's reward")
    @app_commands.choices(action=[
        app_commands.Choice(name="claim", value="claim"),
    ])
    async def daily(self, ctx, action: Optional[str] = None):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send(NO_CIV + " Your streak won't be consumed.")
            return
        action = (action or "").strip().lower()
        if action not in ("", "claim"):
            await ctx.send(
                "❌ Usage: `.daily` to view the calendar, or "
                "`.daily claim` to claim today's reward.")
            return
        if action == "claim":
            text, profile = await self.claim(user_id)
            await ctx.send(embed=daily_embed(profile, _today(), text))
            return
        profile = await asyncio.to_thread(
            daily_core.get_profile, self.db, user_id)
        info = daily_core.preview(profile, _today())
        view = None if info["claimed_today"] else \
            DailyClaimView(self, ctx.author.id)
        msg = await ctx.send(embed=daily_embed(profile, _today()),
                             view=view)
        if view is not None:
            view.message = msg


async def setup(bot):
    await bot.add_cog(TutorialCog(bot))
    await bot.add_cog(DailyCog(bot))
