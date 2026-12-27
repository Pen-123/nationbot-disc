"""Bot countries cog: .bots list/admin + seed/tick loop.

Tick every 10 min, one batched DB write (bot/bot_countries.py).
Events announce to the last channel a command ran in (best effort).
"""
import asyncio
import logging

import discord
from discord.ext import commands

from bot import bot_countries as bc
from bot.commands.admin import is_bot_admin
from bot.utils import format_number

logger = logging.getLogger(__name__)


class BotsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._task = None
        self._last_channel = None

    async def cog_load(self):
        self._task = asyncio.create_task(self._loop())

    async def cog_unload(self):
        if self._task:
            self._task.cancel()

    @commands.Cog.listener()
    async def on_command_completion(self, ctx):
        if getattr(ctx, "channel", None) is not None:
            self._last_channel = ctx.channel

    async def _loop(self):
        try:
            await self.bot.wait_until_ready()
        except Exception:
            pass
        # Seed once at startup (idempotent), then tick.
        try:
            seeded = await asyncio.to_thread(bc.seed_bots, self.db)
            if seeded:
                logger.info("Seeded bot countries: %s", seeded)
        except Exception:
            logger.exception("bot seeding failed")
        while not self.bot.is_closed():
            await asyncio.sleep(bc.TICK_SECONDS)
            try:
                result = await asyncio.to_thread(bc.tick, self.db)
                events = result.get("events") or []
                if events and self._last_channel is not None:
                    for event in events[:5]:
                        try:
                            await self._last_channel.send(event)
                        except Exception:
                            break
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("bot countries tick failed")

    @commands.hybrid_command(name="bots")
    async def bots(self, ctx, action: str = None, value: str = None):
        """Bot countries: tiers, provinces, army, your odds.
        Admin: .bots on|off|reseed|count <n>"""
        action = (action or "").lower().strip()
        if action in ("on", "off", "reseed", "count"):
            if not await is_bot_admin(self.bot, ctx.author):
                await ctx.send("❌ `.bots on/off/reseed/count` is "
                               "bot-admin only.")
                return
            if action == "count":
                try:
                    count = max(0, min(30, int(value)))
                except (TypeError, ValueError):
                    await ctx.send("Usage: `.bots count <0-30>`")
                    return
                cfg = await asyncio.to_thread(
                    bc.set_config, self.db, target_count=count)
                await ctx.send(f"🤖 Bot target count set to "
                               f"{cfg['target_count']}.")
                return
            if action in ("on", "off"):
                cfg = await asyncio.to_thread(
                    bc.set_config, self.db, enabled=(action == "on"))
                await ctx.send(f"🤖 Bot countries "
                               f"{'ON' if cfg['enabled'] else 'OFF'}.")
                return
            seeded = await asyncio.to_thread(bc.seed_bots, self.db)
            await ctx.send(
                f"🌱 Reseeded: {', '.join(seeded) if seeded else 'no new bots (roster full or no free land)'}")
            return

        bots = await asyncio.to_thread(bc.list_bots, self.db)
        if not bots:
            await ctx.send("🤖 No bot countries yet — they seed on "
                           "startup (admin: `.bots reseed`).")
            return
        civ = await self.bot.aciv.get_civilization(str(ctx.author.id))
        soldiers = ((civ or {}).get("military") or {}).get(
            "soldiers", 0) or 0
        tech = ((civ or {}).get("military") or {}).get(
            "tech_level", 1) or 1
        lines = []
        for bot in bots:
            tier = bc.TIERS[bc.tier_of(bot)]
            military = bot.get("military") or {}
            provinces = len(bot.get("owned_territories") or [])
            pct, dot, text = bc.conquer_odds(soldiers, tech, bot)
            lines.append(
                f"{tier['dot']} **{bot.get('name')}** ({tier['label']})"
                f" 🤖 · {provinces} provinces · "
                f"⚔️ {format_number(military.get('soldiers', 0))} "
                f"(tech {military.get('tech_level', 1)}) · "
                f"🪙 {format_number((bot.get('resources') or {}).get('gold', 0))}"
                + (f" · for you: {dot} ~{pct}% ({text})" if civ else ""))
        embed = discord.Embed(
            title="🤖 Bot Countries",
            description="\n".join(lines),
            color=discord.Color.blurple())
        embed.set_footer(
            text="🟢 EASY = easily conquerable · 🟡 MEDIUM · "
                 "🔴 HARD — declare by name: .declare Brickistan, "
                 "then .attack Brickistan 5")
        await ctx.send(embed=embed)

    @commands.hybrid_command(name="scout")
    async def scout(self, ctx, *, target: str = None):
        """Intel card: .scout <nation name or @user> — army, gold,
        land, and YOUR conquer odds before you declare."""
        if not target:
            await ctx.send("Usage: `.scout Brickistan` or "
                           "`.scout @user` (bot list: `.bots`)")
            return
        target_id, civ = await asyncio.to_thread(
            bc.resolve_target, self.db, target)
        if not civ:
            await ctx.send("❌ No civilization by that name — "
                           "check `.bots` / `.leaderboard`.")
            return
        me = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        military = civ.get("military") or {}
        resources = civ.get("resources") or {}
        provinces = civ.get("owned_territories") or []
        is_bot = bc.is_bot(civ)
        tier = bc.TIERS[bc.tier_of(civ)] if is_bot else None
        embed = discord.Embed(
            title=f"🔭 Scout: {bc.bot_label(civ) if is_bot else civ.get('name')}",
            color=(tier["color"] if tier else discord.Color.blurple()))
        embed.add_field(
            name="⚔️ Army",
            value=f"{format_number(military.get('soldiers', 0))} soldiers"
                  f" · tech {military.get('tech_level', 1)}",
            inline=True)
        embed.add_field(
            name="🗺️ Land",
            value=f"{len(provinces)} provinces"
                  + (f": {', '.join(provinces[:6])}"
                     + ("…" if len(provinces) > 6 else "")
                     if provinces else ""),
            inline=True)
        embed.add_field(
            name="🪙 Treasury",
            value=f"{format_number(resources.get('gold', 0))} gold",
            inline=True)
        if me:
            my_military = me.get("military") or {}
            pct, dot, text = bc.conquer_odds(
                my_military.get("soldiers", 0),
                my_military.get("tech_level", 1), civ)
            embed.add_field(
                name="🎯 Your odds",
                value=f"{dot} ~{pct}% — {text} "
                      f"(your {format_number(my_military.get('soldiers', 0))}"
                      " soldiers)",
                inline=False)
            if pct >= 65:
                advice = (f"Green light: `.declare {civ.get('name')}` "
                          f"then `.attack {civ.get('name')} 5`.")
            elif pct >= 40:
                advice = "Winnable with losses — train/buy more first."
            else:
                advice = "Do not poke. Grow, ally, or pick a 🟢 EASY bot."
            embed.add_field(name="🧭 Advice", value=advice, inline=False)
        if is_bot:
            embed.set_footer(
                text=f"🤖 Bot country · {tier['dot']} ({tier['label']})"
                     f" · loot x{tier['loot_mult']} · ally accept "
                     f"~{int(tier['ally_accept'] * 100)}%")
        await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(BotsCog(bot))
