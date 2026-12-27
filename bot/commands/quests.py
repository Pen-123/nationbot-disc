"""Daily quests cog: .quests / .questclaim + progress hook.

Progress is counted from completed commands (on_command_completion), so
every existing command contributes without touching each cog. Counters
land in Firestore via an atomic Increment, off the event loop.
"""
import asyncio
import logging
from datetime import timezone, datetime, timedelta

import discord
from discord.ext import commands

from bot.quests import (
    counters_for_command,
    daily_quests,
    evaluate_claims,
    quest_progress,
)
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

REWARD_ICONS = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}


def _today():
    return datetime.now(timezone.utc).date()


def _reward_text(reward):
    return ", ".join(
        f"{REWARD_ICONS.get(r, '📦')} {amount:,} {r}"
        for r, amount in sorted(reward.items())
    ) or "nothing"


def _progress_bar(progress, target, width=10):
    filled = int(width * progress / target) if target else width
    return "█" * filled + "░" * (width - filled)


class QuestClaimView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.decided = False

    @discord.ui.button(label="Claim rewards", style=discord.ButtonStyle.success,
                       emoji="🎁")
    async def claim_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        if self.decided:
            await interaction.response.send_message(
                "Already claimed — check `.quests` for what's left.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        text = await self.cog.claim_text(str(interaction.user.id))
        self.disable_all()
        await interaction.edit_original_response(content=text, embed=None, view=self)
        self.stop()


class QuestsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # ---------- progress hook ----------
    @commands.Cog.listener()
    async def on_command_completion(self, ctx):
        if ctx.author.bot or ctx.command is None:
            return
        counters = counters_for_command(ctx.command.name)
        if not counters:
            return
        # Fire-and-forget off the event loop; a failed counter bump must
        # never break the command the player just ran.
        asyncio.create_task(asyncio.to_thread(
            self.db.increment_daily_quest_counters,
            str(ctx.author.id), _today().isoformat(), counters,
        ))

    # ---------- helpers ----------
    async def _state_and_quests(self, user_id):
        day = _today()
        quests = daily_quests(user_id, day)
        state, profile = await asyncio.gather(
            self.bot.adb.get_daily_quest_state(user_id, day.isoformat()),
            self.bot.adb.get_daily_quest_profile(user_id),
        )
        return day, quests, state, profile

    def _quests_embed(self, day, quests, state, profile):
        claimed = set(state.get("claimed") or [])
        counters = state.get("counters") or {}
        embed = discord.Embed(
            title=f"📜 Daily Quests — {day.isoformat()}",
            description="Complete quests by playing, then claim with the "
                        "button below or `.questclaim`. New quests at "
                        "00:00 UTC.",
            color=discord.Color.gold(),
        )
        for quest in quests:
            progress = quest_progress(quest, counters)
            if quest["id"] in claimed:
                status = "✅ Claimed"
            elif progress >= quest["target"]:
                status = "🎁 Ready to claim!"
            else:
                status = f"{progress}/{quest['target']}"
            embed.add_field(
                name=f"{quest['title']} — {status}",
                value=(f"{quest['description']}\n"
                       f"`{_progress_bar(progress, quest['target'])}` "
                       f"Reward: {_reward_text(quest['reward'])}"),
                inline=False,
            )
        streak = int((profile or {}).get("streak", 0))
        reset = datetime(day.year, day.month, day.day,
                         tzinfo=timezone.utc) + timedelta(days=1)
        footer = f"Resets <t:{int(reset.timestamp())}:R> (00:00 UTC)"
        if streak:
            footer += (f" · 🔥 Claim streak: {streak} day(s) — first "
                       f"claim each day pays a streak bonus "
                       f"(up to 350 gold)")
        embed.set_footer(text=footer)
        return embed

    async def claim_text(self, user_id):
        day = _today()
        quests = daily_quests(user_id, day)
        result = await self.bot.adb.claim_daily_quests(
            user_id, day.isoformat(), quests)
        if result is None:
            return "❌ You need a civilization first! Use `.start <name>`"
        if not result["claimed"]:
            # Distinguish "already claimed" from "not done yet" so a
            # double claim reads as confirmation, not failure.
            _day, _quests, state, _profile = \
                await self._state_and_quests(user_id)
            claimed = set(state.get("claimed") or [])
            counters = state.get("counters") or {}
            done = [q for q in quests
                    if quest_progress(q, counters) >= q["target"]]
            if done and all(q["id"] in claimed for q in done):
                left = len(quests) - len(claimed)
                return ("✅ Already claimed today's completed quest(s) "
                        "— No completed quests left to claim, and no "
                        "double reward. "
                        + (f"{left} quest(s) still in progress; "
                           "see `.quests`." if left else
                           "All of today's quests are done — new "
                           "ones at 00:00 UTC."))
            progress = ", ".join(
                f"{q['title']} {quest_progress(q, counters)}/"
                f"{q['target']}" for q in quests
                if q["id"] not in claimed)
            return ("📜 No completed quests to claim yet — "
                    f"progress: {progress}. Quests complete as you "
                    "play; see `.quests`.")
        # Rewards landed in the civ doc: drop cached copies.
        manager = getattr(self.bot, "civ_manager", None)
        if manager is not None:
            manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        titles = {q["id"]: q["title"] for q in quests}
        lines = [f"🎁 **Claimed {len(result['claimed'])} quest(s):** "
                 + ", ".join(titles.get(q, q) for q in result["claimed"]),
                 f"Rewards: {_reward_text(result['reward'])}"]
        if result.get("wonder_quest_pct"):
            lines.append(f"📚 Great Library wonder bonus: "
                         f"+{result['wonder_quest_pct']}% quest rewards "
                         f"(included above)")
        if result.get("streak_bonus"):
            lines.append(f"🔥 {result['streak']}-day streak bonus: "
                         f"+{result['streak_bonus']:,} gold (included above)")
        return "\n".join(lines)

    # ---------- commands ----------
    @commands.hybrid_command(name="quests")
    async def quests(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start <name>`")
            return
        day, quests, state, profile = await self._state_and_quests(user_id)
        embed = self._quests_embed(day, quests, state, profile)
        claimable, _ = evaluate_claims(state, quests)
        view = QuestClaimView(self, ctx.author.id) if claimable else None
        msg = await ctx.send(embed=embed, view=view)
        if view is not None:
            view.message = msg

    @commands.hybrid_command(name="questclaim")
    async def questclaim(self, ctx):
        await ctx.send(await self.claim_text(str(ctx.author.id)))


async def setup(bot):
    await bot.add_cog(QuestsCog(bot))
