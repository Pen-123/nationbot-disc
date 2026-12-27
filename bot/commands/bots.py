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
        # Region migration first (state -> region ownership,
        # idempotent), then seed once at startup, then tick.
        try:
            from bot.region_migration import migrate_regions
            migration = await asyncio.to_thread(
                migrate_regions, self.db)
            for event in migration.get("events") or []:
                logger.info("region migration: %s", event)
            seeded = await asyncio.to_thread(bc.seed_bots, self.db)
            if seeded:
                logger.info("Seeded bot countries: %s", seeded)
        except Exception:
            logger.exception("bot seeding failed")
        while not self.bot.is_closed():
            await asyncio.sleep(bc.LOOP_SECONDS)
            try:
                result = await asyncio.to_thread(bc.tick, self.db)
                events = result.get("events") or []
                if events and self._last_channel is not None:
                    # Staggered actions announce spread out; cap
                    # bursts at 3 per wake-up.
                    for event in events[:3]:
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
        my_land = (civ or {}).get("owned_territories") or []
        lines = bc.bots_display_lines(
            bots,
            player_soldiers=soldiers if civ else None,
            player_tech=tech, my_land=my_land,
            has_port=bool((civ or {}).get("has_port")))
        embed = discord.Embed(
            title="🤖 Bot Countries",
            description="\n".join(lines),
            color=discord.Color.blurple())
        embed.set_footer(
            text="Odds = win one level-5 battle; each win captures ""one province. "
                 "Fight one: .declare Kingdom of Prussia then "
                 ".attack Kingdom of Prussia 5")
        await ctx.send(embed=embed)

    @commands.hybrid_command(name="scout")
    async def scout(self, ctx, *, target: str = None):
        """Intel card: .scout <nation name or @user> — army, gold,
        land, and YOUR conquer odds before you declare."""
        if not target:
            await ctx.send("Usage: `.scout Kingdom of Prussia` or "
                           "`.scout @user` (bot list: `.bots`)")
            return
        target_id, civ = await asyncio.to_thread(
            bc.resolve_target, self.db, target)
        if civ is None and target_id:
            civ = await asyncio.to_thread(
                self.db.get_civilization, str(target_id))
        if not civ:
            _hint = await asyncio.to_thread(
                bc.did_you_mean, self.db, target)
            await ctx.send("❌ No civilization by that name — "
                           "check `.bots` / `.leaderboard`." + _hint)
            return
        me = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        military = civ.get("military") or {}
        resources = civ.get("resources") or {}
        provinces = civ.get("owned_territories") or []
        is_bot = bc.is_bot(civ)
        tier = bc.TIERS[bc.tier_of(civ)] if is_bot else None
        embed = discord.Embed(
            title=f"Scout: {bc.bot_label(civ) if is_bot else civ.get('name')}",
            color=(tier["color"] if tier else discord.Color.blurple()))
        embed.add_field(
            name="⚔️ Army",
            value=f"{format_number(military.get('soldiers', 0))} soldiers"
                  f" · tech {military.get('tech_level', 1)}",
            inline=True)
        embed.add_field(
            name="Land",
            value=f"{len(provinces)} provinces"
                  + (f": {', '.join(provinces[:6])}"
                     + ("…" if len(provinces) > 6 else "")
                     if provinces else ""),
            inline=True)
        embed.add_field(
            name="💰 Treasury",
            value=f"{format_number(resources.get('gold', 0))} gold",
            inline=True)
        if me:
            from bot import adjacency
            bordering = adjacency.land_borders(
                me.get("owned_territories") or [], provinces)
            sea_bordering = adjacency.sea_borders(
                me.get("owned_territories") or [], provinces)
            step, path = adjacency.nearest_approach(
                me.get("owned_territories") or [], provinces)
            _port = bool(me.get("has_port"))
            embed.add_field(
                name="Border",
                value=("Land-borders you ✓ — you can declare/attack."
                       if bordering else
                       "⚓ Your port reaches them — declare/attack "
                       "overseas, no border or navy needed."
                       if _port else
                       "Across the sea — capture needs a navy "
                       "(`.attack <nation> 5 naval`) or a ⚓ port "
                       "(`.buildport`, 5,000 gold one-time)."
                       if sea_bordering else
                       "No border — expand toward them"
                       + (f" via {' → '.join(path[1:4])}"
                          if path and len(path) > 1 else "")
                       + (f" (start: `.expand {step}`)" if step
                          else "")
                       + ", or build a ⚓ port (`.buildport`, "
                         "5,000 gold one-time) to attack anywhere."),
                inline=False)
            my_military = me.get("military") or {}
            pct, dot, text = bc.conquer_odds(
                my_military.get("soldiers", 0),
                my_military.get("tech_level", 1), civ)
            embed.add_field(
                name="Your odds (level-5 attack)",
                value=f"{dot} ~{pct}% — {text} "
                      f"(your {format_number(my_military.get('soldiers', 0))}"
                      " soldiers)",
                inline=False)
            if pct >= 70 and (bordering or _port):
                advice = (f"Green light: `.declare {civ.get('name')}` "
                          f"then `.attack {civ.get('name')} 5`"
                          + (" (⚓ port expedition)." if _port
                             and not bordering else "."))
            elif pct >= 70:
                advice = ("You'd win, but you don't border them — "
                          "expand toward them first, or build a "
                          "⚓ port (`.buildport`).")
            elif pct >= 30:
                need = bc.recruit_needed(
                    my_military.get("soldiers", 0),
                    my_military.get("tech_level", 1), civ)
                advice = (f"Winnable with losses — recruit ~{need} "
                          f"more soldiers (`.buysoldiers {need}`) to "
                          "flip this green.")
            else:
                need = bc.recruit_needed(
                    my_military.get("soldiers", 0),
                    my_military.get("tech_level", 1), civ)
                advice = (f"Do not poke yet — recruit ~{need} more "
                          "soldiers to flip this green, or pick a "
                          "🟢 EASY bot.")
            embed.add_field(name="Advice", value=advice, inline=False)
            from bot import battle_tactics as _bt
            _border_prov = next(
                (pr for pr in provinces
                 if adjacency.borders(
                     me.get("owned_territories") or [], [pr])), None)
            _stance_hint = (
                "frontal (EASY bots rarely adapt)"
                if is_bot and bc.tier_of(civ) == "easy" else
                "adapts to counter your last tactic"
                if is_bot and bc.tier_of(civ) == "hard" else
                "mixes stances" if is_bot else
                _bt.TACTICS[_bt.normalize_tactic(
                    civ.get("defense_stance")) or "frontal"]["label"])
            _rec = _bt.recommended_tactic(
                civ, province=_border_prov,
                strength_ratio=(my_military.get("soldiers", 0)
                                / max(1, military.get("soldiers", 0))))
            _trait = _bt.trait_for(civ)
            _est = max(1, round(len(provinces)
                                / max(0.05, pct / 100))) if provinces else 0
            embed.add_field(
                name="Battle plan",
                value=(f"Stance: {_stance_hint}"
                       + (f" · trait: {_trait[2]}" if _trait else "")
                       + (f" · border terrain: "
                          f"{_bt.terrain_of(_border_prov)} "
                          f"({_border_prov})" if _border_prov else "")
                       + f"\nRecommended tactic: "
                         f"**{_bt.TACTICS[_rec]['emoji']} "
                         f"{_bt.TACTICS[_rec]['label']}** "
                         f"(`.attack {civ.get('name')} 5 {_rec}`)"
                       + (f"\nEst. attacks to conquer: ~{_est} "
                          f"({len(provinces)} provinces, one per "
                          "won battle)" if provinces else "")),
                inline=False)
        if len(provinces) > 40:
            from bot import battle_tactics as _bt2
            _pen = _bt2.overextension_penalty(civ)
            embed.add_field(
                name="📦 Overextended empire",
                value=(f"{len(provinces)} provinces, but size stops "
                       f"scaling: income counts like "
                       f"~{bc.effective_provinces(len(provinces)):.0f} "
                       f"provinces, recruiting x"
                       f"{bc.recruit_factor(len(provinces)):.2f}, "
                       f"expansion x"
                       f"{bc.expand_factor(len(provinces)):.2f}, and "
                       f"defense -{int(round(_pen * 100))}%+ far "
                       f"from its capital "
                       f"({_bt2.capital_of(civ) or 'unknown'}) — "
                       f"hit the far edges first."),
                inline=False)
        if is_bot:
            embed.set_footer(
                text=f"🤖 Bot country · {tier['dot']} ({tier['label']})"
                     f" · loot x{tier['loot_mult']} · ally accept "
                     f"~{int(tier['ally_accept'] * 100)}%")
        # Flag thumbnail (generated fallback — never blank).
        from io import BytesIO
        from bot.customize import flag_bytes
        raw, _fmt = flag_bytes(civ, fallback=True)
        flag_file = discord.File(BytesIO(raw), filename="flag.png")
        embed.set_thumbnail(url="attachment://flag.png")
        await ctx.send(embed=embed, file=flag_file)


async def setup(bot):
    await bot.add_cog(BotsCog(bot))
