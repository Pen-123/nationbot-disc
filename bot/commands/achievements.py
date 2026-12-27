"""Achievements cog: .achievements + throttled unlock hook.

Unlock checks run at most once per 60s per user after a completed
command, using the civ + quest profile (bulk-cached / single-doc
reads), and grant rewards through the transactional
Database.unlock_achievements — idempotent even if the hook and the
command race.
"""
import asyncio
import logging
import time

import discord
from discord.ext import commands

from bot.achievements import civ_stats, evaluate, title_for

logger = logging.getLogger(__name__)

CHECK_INTERVAL_SECONDS = 60


def achievements_embed(civ_name, rows, unlocked_count):
    title = title_for(unlocked_count)
    embed = discord.Embed(
        title=f"🏆 Achievements — {civ_name}",
        description=(f"**{unlocked_count}/{len(rows)} unlocked**"
                     + (f" · Title: **{title}**" if title else "")),
        color=discord.Color.gold(),
    )
    by_category = {}
    for row in rows:
        by_category.setdefault(row["achievement"]["category"], []).append(row)
    for category, cat_rows in by_category.items():
        lines = []
        for row in cat_rows:
            ach = row["achievement"]
            if row["unlocked"]:
                lines.append(f"✅ **{ach['title']}** — {ach['description']}")
            else:
                pct = (min(100, row['value'] * 100 // ach['target'])
                       if ach['target'] else 0)
                lines.append(
                    f"🔒 **{ach['title']}** — {ach['description']} "
                    f"({row['value']:,}/{ach['target']:,}, {pct}%) "
                    f"· +{ach['reward_gold']:,} gold on unlock")
        embed.add_field(name=category, value="\n".join(lines), inline=False)
    embed.set_footer(text="Unlocks are checked automatically · "
                          "title shows on .status")
    return embed


class AchievementsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._last_check = {}  # user_id -> monotonic ts

    async def check_unlocks(self, user_id):
        """Evaluate + grant; returns (newly_unlocked, rows, civ)."""
        civ, profile, unlocked = await asyncio.gather(
            self.bot.aciv.get_civilization(user_id),
            self.bot.adb.get_daily_quest_profile(user_id),
            self.bot.adb.get_achievements(user_id),
        )
        if not civ:
            return [], [], None
        stats = civ_stats(civ, profile)
        newly, rows = evaluate(stats, unlocked.keys())
        granted = []
        if newly:
            granted = await self.bot.adb.unlock_achievements(user_id, newly)
            if granted:
                self.bot.civ_manager._invalidate_civ(user_id)
                self.db.invalidate_bulk_cache("civilizations")
                # Rows already mark candidates unlocked; if the txn
                # granted fewer (race), display is still correct.
        return granted, rows, civ

    async def _announce(self, channel, user_id, granted):
        if not granted:
            return
        total = sum(a["reward_gold"] for a in granted)
        names = ", ".join(f"**{a['title']}**" for a in granted)
        try:
            await channel.send(
                f"🏆 <@{user_id}> unlocked {names}! "
                f"(+{total:,} gold) — see `.achievements`")
        except discord.HTTPException:
            pass

    @commands.Cog.listener()
    async def on_command_completion(self, ctx):
        if ctx.author.bot or ctx.command is None:
            return
        if ctx.command.name in ("achievements",):
            return  # the command itself checks + shows
        user_id = str(ctx.author.id)
        now = time.monotonic()
        if now - self._last_check.get(user_id, 0) < CHECK_INTERVAL_SECONDS:
            return
        self._last_check[user_id] = now

        async def _check():
            try:
                granted, _rows, _civ = await self.check_unlocks(user_id)
                await self._announce(ctx.channel, user_id, granted)
            except Exception:
                logger.exception("Achievement check failed")

        asyncio.create_task(_check())

    @commands.hybrid_command(name="achievements", aliases=["ach"])
    async def achievements(self, ctx):
        user_id = str(ctx.author.id)
        self._last_check[user_id] = time.monotonic()
        granted, rows, civ = await self.check_unlocks(user_id)
        if civ is None:
            await ctx.send(
                "❌ You need to start a civilization first! Use `.start <name>`")
            return
        unlocked_count = sum(1 for r in rows if r["unlocked"])
        await ctx.send(embed=achievements_embed(
            civ.get("name", "Unknown"), rows, unlocked_count))
        await self._announce(ctx.channel, user_id, granted)


async def setup(bot):
    await bot.add_cog(AchievementsCog(bot))
