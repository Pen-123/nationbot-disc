"""Seasons cog: weekly race (.season standings/.seasonclaim) +
the big seasonal reset (.season info/start/end/archive, loop
round 3; core bot/season_reset.py).

Core logic lives in bot/seasons.py (snapshot delta, frozen results,
hall_of_fame() for the dashboard). Coordinator: register SeasonsCog
in main.py; optionally call bot.seasons.finalize_week() for the
previous week from a Monday-00:00-UTC job for exact-boundary freezes
(claims auto-finalize otherwise).
"""
import asyncio
import logging
from datetime import datetime, timezone

import discord
from discord.ext import commands

from bot.seasons import (
    SEASON_REWARDS,
    claim_season_reward,
    hall_of_fame,
    season_standings,
)
from bot import i18n, season_reset
from bot.commands.admin import is_bot_admin
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

MEDALS = {1: "🥇", 2: "🥈", 3: "🥉"}


def _reward_text(reward):
    icons = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}
    return ", ".join(f"{icons.get(r, '📦')} {amount:,} {r}"
                     for r, amount in sorted((reward or {}).items()))


def _week_end_ts(data):
    try:
        end = datetime.fromisoformat(str(data["week_end"]))
        return int(end.replace(tzinfo=timezone.utc).timestamp())
    except (KeyError, ValueError):
        return 0


def standings_embed(data, viewer_id=None):
    embed = discord.Embed(
        title=f"🏁 Season {data['week_id']} — Power Gained",
        description=(f"{data['week_start']} → {data['week_end']} (UTC), "
                     f"ends <t:{_week_end_ts(data)}:R>. "
                     "Score is power **gained this week**, so new "
                     "civilizations compete on growth, not age. "
                     "Top 10 + participation rewards — claim "
                     "with `.seasonclaim` after "
                     "the week ends."),
        color=discord.Color.gold(),
    )
    lines = []
    for row in data["standings"][:10]:
        marker = " ← you" if str(row["user_id"]) == str(viewer_id) else ""
        sign = "+" if row["delta"] >= 0 else ""
        rank_label = MEDALS.get(row["rank"], f"#{row['rank']}")
        lines.append(
            f"{rank_label} "
            f"**{row['name']}** — {sign}{row['delta']:,} power "
            f"({row['snapshot_power']:,} → {row['current_power']:,}){marker}")
    embed.add_field(
        name="Standings" + (" (final)" if data["final"] else ""),
        value="\n".join(lines) or "No civilizations yet this week.",
        inline=False)
    # Viewer's own row if outside the top 10.
    mine = next((r for r in data["standings"]
                 if str(r["user_id"]) == str(viewer_id)), None)
    if mine and mine["rank"] > 10:
        sign = "+" if mine["delta"] >= 0 else ""
        embed.add_field(
            name="Your rank",
            value=f"#{mine['rank']} — {sign}{mine['delta']:,} power gained",
            inline=False)
    embed.set_footer(text="Podium (scales with field size): " + " · ".join(
        f"{MEDALS[r]} {_reward_text(SEASON_REWARDS[r])}"
        for r in sorted(SEASON_REWARDS)))
    return embed


def claim_result_text(result):
    status, week = result["status"], result["week_id"]
    if status == "claimed":
        return (f"{MEDALS.get(result['rank'], '🏆')} **Season {week} "
                f"#{result['rank']}!** You gained "
                f"+{result['delta']:,} power and claim "
                f"{_reward_text(result['reward'])}.")
    if status == "already_claimed":
        return (f"✅ You already claimed your Season {week} reward "
                f"(#{result['rank']}: {_reward_text(result['reward'])}).")
    if status == "no_positive_gain":
        return (f"🏁 Season {week}: you placed #{result['rank']} but "
                "didn't gain power, so there's no reward. "
                "Grow this week and take the podium!")
    if status == "week_not_ended":
        return (f"⏳ Season {week} is still running — rewards unlock "
                "when the week ends (Monday 00:00 UTC). Check "
                "`.season` for the standings.")
    if status == "no_civilization":
        return ("❌ You need a civilization first! Use "
                "`.start <name>`, then grow it during a season week "
                "to compete for season rewards.")
    rank = result.get("rank")
    placed = f" You placed #{rank}." if rank else ""
    return (f"🏁 Season {week} rewards went to the top 50 by power "
            f"gained.{placed} No reward to claim — check `.season` "
            "for this week's race!")


class SeasonClaimView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.decided = False

    @discord.ui.button(label="Claim last season's reward",
                       style=discord.ButtonStyle.success, emoji="🏆")
    async def claim_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        if self.decided:
            await interaction.response.send_message(
                "Already checked — `.seasonclaim` won't pay twice.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        text = await self.cog.claim_text(str(interaction.user.id))
        self.disable_all()
        await interaction.edit_original_response(content=text, embed=None,
                                                 view=self)
        self.stop()


def _ends_ts(info):
    try:
        end = datetime.fromisoformat(str(info["ends_at"]))
        return int(end.replace(tzinfo=timezone.utc).timestamp())
    except (KeyError, TypeError, ValueError):
        return 0


def season_info_embed(info, rows, lang="en", viewer_id=None):
    """`.season info`: number/length/end, live top-10, rewards."""
    title = (f"🏁 {i18n.t(lang, 'season')} "
             f"{info['season_number']} — "
             f"{i18n.t(lang, 'season_info')}")
    if info["status"] == "not_started":
        desc = (f"{i18n.t(lang, 'not_started')}. Admin: "
                f"`.season start [days]` "
                f"({season_reset.MIN_LENGTH_DAYS}-"
                f"{season_reset.MAX_LENGTH_DAYS}, default "
                f"{season_reset.DEFAULT_LENGTH_DAYS}).")
    elif info["status"] == "ended":
        desc = ("This season has ended and been archived "
                "(`.season archive`). Admin: `.season start "
                "[days]` begins the next one.")
    else:
        desc = (f"{i18n.t(lang, 'season_length')}: "
                f"**{info['length_days']} {i18n.t(lang, 'days')}**"
                f" · {i18n.t(lang, 'season_ends')} "
                f"<t:{_ends_ts(info)}:R> "
                f"(<t:{_ends_ts(info)}:F>)"
                + (" ⚠️ **past end — admin `.season end` or "
                   "`.season start` to roll over**"
                   if info.get("expired") else ""))
    embed = discord.Embed(title=title, description=desc,
                          color=discord.Color.gold())
    lines = []
    for row in [r for r in rows if r["rank"]][:10]:
        marker = " ← you" if str(row["user_id"]) == str(viewer_id) \
            else ""
        lines.append(
            f"{MEDALS.get(row['rank'], '#' + str(row['rank']))} "
            f"**{row['name']}** — {row['power']:,} power{marker}")
    embed.add_field(
        name=i18n.t(lang, "season_standings"),
        value="\n".join(lines) or "No civilizations yet.",
        inline=False)
    embed.add_field(
        name="🎁 End-of-season rewards",
        value="\n".join(
            f"{MEDALS.get(r, '#' + str(r))} "
            f"{season_reset.title_for(r) or ''} "
            f"{_reward_text(season_reset.reward_for(r))}"
            for r in (1, 2, 3, 10))
        + f"\nEveryone else: "
          f"{_reward_text(season_reset.PARTICIPATION_REWARD)}",
        inline=False)
    embed.set_footer(text=i18n.t(lang, "soft_reset_note"))
    return embed


def archive_embed(archive):
    if not archive:
        return discord.Embed(
            title="🗄️ Season archive",
            description="No archived seasons yet — the first "
                        "`.season end` creates one.",
            color=discord.Color.greyple())
    lines = []
    for row in (archive.get("standings") or [])[:10]:
        if not row.get("rank"):
            continue
        lines.append(
            f"{MEDALS.get(row['rank'], '#' + str(row['rank']))} "
            f"**{row['name']}** — {row['power']:,} power"
            + (f" · {row['title']}" if row.get("title") else ""))
    return discord.Embed(
        title=f"🗄️ Season {archive['season_number']} — final "
              "standings",
        description=(f"Ended {str(archive.get('ended_at'))[:10]} · "
                     f"{archive.get('participants', 0)} players. "
                     "Soft reset applied; bank/cards/credit kept."),
        color=discord.Color.greyple()).add_field(
        name="Final top 10",
        value="\n".join(lines) or "No ranked players.",
        inline=False)


class SeasonInfoView(AuthorOnlyView):
    """Buttons under `.season info`: weekly race / archive."""

    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog

    @discord.ui.button(label="Weekly standings",
                       style=discord.ButtonStyle.primary, emoji="🏁")
    async def weekly(self, interaction, button):
        await interaction.response.defer()
        embed, view = await self.cog.weekly_embed_view(
            interaction.user.id)
        await interaction.edit_original_response(
            embed=embed, view=view)

    @discord.ui.button(label="Archive",
                       style=discord.ButtonStyle.secondary, emoji="🗄️")
    async def archive(self, interaction, button):
        await interaction.response.defer()
        archive = await asyncio.to_thread(
            season_reset.get_archive, self.cog.db)
        await interaction.edit_original_response(
            embed=archive_embed(archive), view=None)


class SeasonEndConfirmView(AuthorOnlyView):
    """Admin two-step: ending a season soft-resets everyone."""

    def __init__(self, cog, author_id, start_days=None):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.start_days = start_days  # None = end only
        self.done = False

    async def _run(self, interaction):
        if self.done:
            await interaction.response.send_message(
                "Already done.", ephemeral=True)
            return
        self.done = True
        self.disable_all()
        await interaction.response.defer()
        if self.start_days is not None:
            result = await asyncio.to_thread(
                season_reset.start_season, self.cog.db,
                self.start_days, None, str(interaction.user.id))
            text = self.cog.start_result_text(result)
        else:
            result = await asyncio.to_thread(
                season_reset.end_season, self.cog.db, None,
                str(interaction.user.id))
            text = self.cog.end_result_text(result)
        await interaction.edit_original_response(
            content=text, embed=None, view=None)
        self.stop()

    @discord.ui.button(label="Yes — end season + soft reset",
                       style=discord.ButtonStyle.danger, emoji="⚠️")
    async def confirm(self, interaction, button):
        await self._run(interaction)

    @discord.ui.button(label="Cancel",
                       style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction, button):
        self.done = True
        await interaction.response.edit_message(
            content="Cancelled — season untouched.", embed=None,
            view=None)
        self.stop()


class SeasonsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def claim_text(self, user_id):
        result = await asyncio.to_thread(
            claim_season_reward, self.db, user_id)
        if result["status"] == "claimed":
            civ_manager = getattr(self.bot, "civ_manager", None)
            if civ_manager is not None:
                civ_manager._invalidate_civ(user_id)
            self.db.invalidate_bulk_cache("civilizations")
        return claim_result_text(result)

    async def weekly_embed_view(self, viewer_id):
        data, history = await asyncio.gather(
            asyncio.to_thread(season_standings, self.db),
            asyncio.to_thread(hall_of_fame, self.db, 1),
        )
        embed = standings_embed(data, viewer_id=viewer_id)
        if history and history[0]["champions"]:
            last = history[0]
            embed.add_field(
                name=f"👑 Last season ({last['week_id']})",
                value="\n".join(
                    f"{MEDALS.get(c['rank'], '#')} **{c['name']}** "
                    f"(+{c['delta']:,} power)"
                    for c in last["champions"]),
                inline=False)
        return embed, SeasonClaimView(self, viewer_id)

    def end_result_text(self, result):
        if result["status"] == "already_ended":
            return (f"ℹ️ Season {result['season_number']} was "
                    "already ended/archived — nothing re-applied.")
        if result["status"] != "ended":
            return "❌ No season is running to end."
        champ = result.get("champion") or {}
        return (f"🏁 **Season {result['season_number']} ended!** "
                f"Champion: **{champ.get('name', '—')}** 👑 · "
                f"{result['participants']} players archived "
                "(`.season archive`), rewards + titles paid, "
                f"{result['reset_count']} civs soft-reset, "
                f"{result['territories_released']} territories "
                "released. Bank accounts, cards and credit "
                "scores kept. Admin: `.season start [days]`.")

    def start_result_text(self, result):
        if result["status"] != "started":
            return "❌ Could not start the season."
        text = (f"🏁 **Season {result['season_number']} started!** "
                f"{result['length_days']} days, ends "
                f"{str(result['ends_at'])[:10]}. "
                "`.season info` for standings/rewards.")
        ended = result.get("ended_previous")
        if ended and ended.get("status") == "ended":
            text = self.end_result_text(ended) + "\n" + text
        return text

    async def _guard_admin(self, ctx, what):
        if await is_bot_admin(self.bot, ctx.author):
            return True
        await ctx.send(
            f"❌ `.season {what}` is bot-admin only (bot owner / "
            "ADMIN_ALLOWED_IDS). Nothing was changed.")
        return False

    @commands.hybrid_command(
        name="season",
        description="Season: info / standings / archive "
                    "(admin: start [days] / end)")
    async def season(self, ctx, action: str = None,
                     arg: str = None):
        action = (action or "standings").strip().lower()
        if action in ("standings", "weekly", "race"):
            civ = await self.bot.aciv.get_civilization(
                str(ctx.author.id))
            if not civ:
                await ctx.send("❌ You need a civilization first! "
                               "Use `.start <name>`")
                return
            embed, view = await self.weekly_embed_view(
                ctx.author.id)
            msg = await ctx.send(embed=embed, view=view)
            view.message = msg
            return
        if action == "info":
            civ = await asyncio.to_thread(
                self.db.get_civilization, str(ctx.author.id))
            lang = i18n.language_of(civ)
            info, rows = await asyncio.gather(
                asyncio.to_thread(season_reset.season_info,
                                  self.db),
                asyncio.to_thread(season_reset.standings,
                                  self.db))
            view = SeasonInfoView(self, ctx.author.id)
            msg = await ctx.send(
                embed=season_info_embed(info, rows, lang,
                                        ctx.author.id),
                view=view)
            view.message = msg
            return
        if action == "archive":
            number = None
            if arg:
                try:
                    number = int(arg)
                except ValueError:
                    await ctx.send("Usage: `.season archive [n]`")
                    return
            archive = await asyncio.to_thread(
                season_reset.get_archive, self.db, number)
            await ctx.send(embed=archive_embed(archive))
            return
        if action == "start":
            if not await self._guard_admin(ctx, "start"):
                return
            days = season_reset.clamp_length(arg) if arg else \
                season_reset.DEFAULT_LENGTH_DAYS
            info = await asyncio.to_thread(
                season_reset.season_info, self.db)
            if info["status"] == "active":
                view = SeasonEndConfirmView(self, ctx.author.id,
                                            start_days=days)
                msg = await ctx.send(
                    f"⚠️ Season {info['season_number']} is still "
                    "active. Starting now **ends it** (archive + "
                    "rewards/titles + soft reset for everyone; "
                    "bank/cards/credit kept) and begins season "
                    f"{info['season_number'] + 1} "
                    f"({days} days). Confirm?",
                    view=view)
                view.message = msg
                return
            result = await asyncio.to_thread(
                season_reset.start_season, self.db, days, None,
                str(ctx.author.id))
            await ctx.send(self.start_result_text(result))
            return
        if action == "end":
            if not await self._guard_admin(ctx, "end"):
                return
            info = await asyncio.to_thread(
                season_reset.season_info, self.db)
            if info["status"] != "active":
                await ctx.send("❌ No active season to end — "
                               "`.season info`")
                return
            view = SeasonEndConfirmView(self, ctx.author.id)
            msg = await ctx.send(
                f"⚠️ End **Season {info['season_number']}** now? "
                "Final standings are archived, top-10 rewards + "
                "titles paid, then **every civ soft-resets** "
                "(starter stats, territories released; bank "
                "account, cards and credit score kept).",
                view=view)
            view.message = msg
            return
        await ctx.send(
            "Usage: `.season` (weekly standings) · `.season info` "
            "· `.season archive [n]` · admin `.season start "
            "[days]` / `.season end`")

    @commands.hybrid_command(
        name="seasonclaim",
        description="Claim your top-3 reward from last week's season")
    async def seasonclaim(self, ctx):
        await ctx.send(await self.claim_text(str(ctx.author.id)))


async def setup(bot):
    await bot.add_cog(SeasonsCog(bot))
