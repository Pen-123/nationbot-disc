"""Weekly seasons cog: .season standings + .seasonclaim rewards.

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

    @commands.hybrid_command(
        name="season",
        description="This week's season standings (power gained)")
    async def season(self, ctx):
        civ = await self.bot.aciv.get_civilization(str(ctx.author.id))
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        data, history = await asyncio.gather(
            asyncio.to_thread(season_standings, self.db),
            asyncio.to_thread(hall_of_fame, self.db, 1),
        )
        embed = standings_embed(data, viewer_id=ctx.author.id)
        if history and history[0]["champions"]:
            last = history[0]
            embed.add_field(
                name=f"👑 Last season ({last['week_id']})",
                value="\n".join(
                    f"{MEDALS.get(c['rank'], '#')} **{c['name']}** "
                    f"(+{c['delta']:,} power)"
                    for c in last["champions"]),
                inline=False)
        view = SeasonClaimView(self, ctx.author.id)
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg

    @commands.hybrid_command(
        name="seasonclaim",
        description="Claim your top-3 reward from last week's season")
    async def seasonclaim(self, ctx):
        await ctx.send(await self.claim_text(str(ctx.author.id)))


async def setup(bot):
    await bot.add_cog(SeasonsCog(bot))
