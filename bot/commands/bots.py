"""Bot countries cog: .bots list/admin + seed/tick loop.

Tick every 10 min, one batched DB write (bot/bot_countries.py).
Events announce to the last channel a command ran in (best effort).
"""
import asyncio
import logging

import discord
from discord import app_commands
from discord.ext import commands

from bot import bot_countries as bc
from bot import trade_routes as tr
from bot.commands.admin import is_bot_admin
from bot.utils import format_number
from bot.views import ProposalView

logger = logging.getLogger(__name__)

# Discord embed limits: description <=4096, title <=256,
# footer <=2048, total <=6000, <=10 embeds per message.
# 36 bots with ideologies overflowed one description
# (~4,500 chars) and Discord rejected .bots outright.
_EMBED_DESC_BUDGET = 3800


def chunked_embeds(title, lines, color, footer=None):
    """Split lines into embeds that respect Discord limits
    by construction, whatever the roster size/name length."""
    footer = (footer or "")[:2048]
    chunks, current, size = [], [], 0
    for raw in lines:
        line = str(raw)
        if len(line) > _EMBED_DESC_BUDGET:
            line = line[:_EMBED_DESC_BUDGET - 1] + "…"
        extra = len(line) + (1 if current else 0)
        if current and size + extra > _EMBED_DESC_BUDGET:
            # Never strand a tier header at a chunk's foot.
            carry = []
            if current[-1].endswith("**") and len(current) > 1:
                carry = [current.pop()]
            chunks.append(current)
            current, size = carry, sum(len(c) + 1 for c in carry)
            extra = len(line) + (1 if current else 0)
        current.append(line)
        size += extra
    if current or not chunks:
        chunks.append(current)
    embeds = []
    for i, chunk in enumerate(chunks[:10]):
        page = f" ({i + 1}/{len(chunks)})" if len(chunks) > 1 else ""
        embed = discord.Embed(
            title=(title + page)[:256],
            description="\n".join(chunk)[:4096],
            color=color)
        if footer and i == len(chunks[:10]) - 1:
            embed.set_footer(text=footer)
        embeds.append(embed)
    return embeds


def build_bots_embeds(lines):
    return chunked_embeds(
        "🤖 Bot Countries", lines, discord.Color.blurple(),
        footer="Odds = win one level-5 battle; each win captures "
               "one province. Fight one: .declare Kingdom of "
               "Prussia then .attack Kingdom of Prussia 5")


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
                    # bursts at 5 per wake-up, but war warnings
                    # and capital falls are NEVER dropped (a
                    # player losing half their land silently
                    # overnight is how we got Free Norge).
                    _urgent = [e for e in events if any(
                        k in e for k in ("🚨", "🏛️💥",
                                         "CAPITAL FALLEN"))]
                    _rest = [e for e in events if e not in _urgent]
                    _guild = getattr(self._last_channel,
                                     "guild", None)
                    for event in (_urgent + _rest)[:max(
                            5, len(_urgent))]:
                        # .notifications: server-muted categories
                        # don't post; muted users aren't pinged.
                        # Critical (capital fall) never filtered.
                        from bot import notifications as _notif
                        event = await asyncio.to_thread(
                            _notif.apply, self.db, event,
                            getattr(_guild, "id", None))
                        if not event:
                            continue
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
                    count = max(0, min(bc.MAX_BOT_COUNT, int(value)))
                except (TypeError, ValueError):
                    await ctx.send("Usage: `.bots count <0-48>`")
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
        await ctx.send(embeds=build_bots_embeds(lines))

    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction, current)

    @commands.hybrid_command(name="scout")
    @app_commands.autocomplete(target=_nation_autocomplete)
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
        _navy = bc.bot_navy(civ)
        _air = bc.bot_airforce(civ)
        _btech = bc.bot_military_tech(civ)
        embed.add_field(
            name="🚢✈️ Fleet & tech",
            value=(f"{sum(_navy.values())} ships · "
                   f"{sum(_air.values())} planes · "
                   f"ground {_btech['ground_tech']} / "
                   f"naval {_btech['naval_tech']} / "
                   f"air {_btech['air_tech']}"),
            inline=True)
        _adapt = civ.get("adaptation") or {}
        if _adapt.get("counters"):
            embed.add_field(
                name="🧠 Adapting",
                value=_adapt.get("text", "")[:1000],
                inline=False)
        embed.add_field(
            name="Land",
            value=f"{len(provinces)} provinces"
                  + (f": {', '.join(provinces[:6])}"
                     + ("…" if len(provinces) > 6 else "")
                     if provinces else ""),
            inline=True)
        embed.add_field(
            name="🏛️ Ideology",
            value=bc.ideology_label(civ) if is_bot else
            str(civ.get("ideology") or "None").capitalize(),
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


    # ------------------------------------------------ trade routes
    async def _resolve_nation(self, ctx, target):
        """(target_id, target_civ) or (None, None) after replying.
        Target may be a Member, <@id>, or a nation name."""
        if hasattr(target, "id"):
            target_id = str(target.id)
            civ = await asyncio.to_thread(
                self.db.get_civilization, target_id)
        else:
            target_id, civ = await asyncio.to_thread(
                bc.resolve_target, self.db, str(target))
            if civ is None and target_id:
                civ = await asyncio.to_thread(
                    self.db.get_civilization, str(target_id))
        if not civ:
            hint = ""
            if isinstance(target, str):
                hint = await asyncio.to_thread(
                    bc.did_you_mean, self.db, target)
            await ctx.send("❌ No civilization by that name — check "
                           "`.bots` / `.leaderboard`." + hint)
            return None, None
        return str(target_id), civ

    def _allied(self, a_id, b_id):
        try:
            for doc in self.db.client.collection("alliances").where(
                    "members", "array_contains", str(a_id)).stream():
                if str(b_id) in [str(m) for m in
                                  (doc.to_dict() or {}).get(
                                      "members") or []]:
                    return True
        except Exception:
            logger.exception("trade route ally check failed")
        return False

    @commands.hybrid_command(name="traderoute")
    @commands.cooldown(1, 5, commands.BucketType.user)
    @app_commands.describe(
        target="Nation to open a trade route with "
               "(or 'break <nation>' to break one)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def traderoute(self, ctx, *, target: str = None):
        """Trade route: .traderoute <nation> — both sides earn
        gold/day (paid hourly). Break: .traderoute break <nation>"""
        if not target:
            await ctx.send(
                "🐪 **Trade Routes** — standing caravans: both "
                "nations earn gold/day scaled by size + distance, "
                "paid hourly. War/embargo breaks a route.\n"
                "Usage: `.traderoute <nation>` (150 gold setup, "
                f"max {tr.MAX_ACTIVE_ROUTES} active) · "
                "`.traderoutes` lists yours · "
                "`.traderoute break <nation>` ends one · "
                "`.embargo <nation>` blocks trade with them.")
            return
        breaking = False
        if isinstance(target, str):
            words = target.strip().split(None, 1)
            if words and words[0].lower() in ("break", "cancel",
                                              "end") \
                    and len(words) > 1:
                breaking = True
                target = words[1]
        me = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        if not me:
            await ctx.send("❌ You need a civilization first "
                           "(`.start <name>`).")
            return
        target_id, target_civ = await self._resolve_nation(
            ctx, target)
        if target_id is None:
            return
        if breaking:
            _ok, message = await asyncio.to_thread(
                tr.break_route, self.db, str(ctx.author.id),
                target_id, reason="broken by you")
            await ctx.send(message)
            return
        from bot import adjacency
        neighbouring = adjacency.borders(
            me.get("owned_territories") or [],
            target_civ.get("owned_territories") or [])
        allied = await asyncio.to_thread(
            self._allied, str(ctx.author.id), target_id)
        status, message, route = await asyncio.to_thread(
            tr.propose, self.db, str(ctx.author.id), target_id,
            allied=allied, neighbouring=neighbouring)
        if status != "pending":
            await ctx.send(message)
            return
        # Player target: Accept/Decline buttons (target-only, like
        # .trade proposals) + the .acceptroute command fallback.
        embed = discord.Embed(
            title="🐪 Trade Route Proposal",
            description=message, color=discord.Color.gold())
        embed.add_field(
            name="Respond",
            value=(f"Buttons below, or `.acceptroute {route['id']}` "
                   f"/ `.rejectroute {route['id']}` "
                   f"(expires in {tr.PROPOSAL_TTL_HOURS}h)."),
            inline=False)

        async def _decide(accept):
            _ok, text = await asyncio.to_thread(
                tr.decide, self.db, target_id, route["id"],
                accept=accept)
            return text

        view = ProposalView(
            target_id,
            on_accept=lambda i: _decide(True),
            on_decline=lambda i: _decide(False),
            timeout=tr.PROPOSAL_TTL_HOURS * 3600,
            reopen_on_error=True)
        ping = (f"<@{target_id}> — trade route proposal for you!"
                if target_id.isdigit() else "Trade route proposal!")
        view.message = await ctx.send(ping, embed=embed, view=view)

    async def _route_decision(self, ctx, route_id, accept):
        _ok, message = await asyncio.to_thread(
            tr.decide, self.db, str(ctx.author.id), route_id,
            accept=accept)
        await ctx.send(message)

    @commands.hybrid_command(name="acceptroute")
    @app_commands.describe(
        route_id="Pending route ID or nation name (optional if "
                 "only one is waiting)")
    async def acceptroute(self, ctx, *, route_id: str = None):
        """Accept a pending trade-route proposal."""
        await self._route_decision(ctx, route_id, True)

    @commands.hybrid_command(name="rejectroute")
    @app_commands.describe(
        route_id="Pending route ID or nation name (optional if "
                 "only one is waiting)")
    async def rejectroute(self, ctx, *, route_id: str = None):
        """Reject a pending trade-route proposal."""
        await self._route_decision(ctx, route_id, False)

    @commands.hybrid_command(name="traderoutes")
    async def traderoutes(self, ctx):
        """Your trade routes + embargoes, and what they earn."""
        me = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        if not me:
            await ctx.send("❌ You need a civilization first "
                           "(`.start <name>`).")
            return
        me["user_id"] = str(ctx.author.id)
        civs = await asyncio.to_thread(
            self.db.get_all_civilizations) or []
        by_id = {str(c["user_id"]): c for c in civs
                 if c.get("user_id")}
        lines = tr.describe_routes(me, by_id)
        earned = int(me.get("trade_route_earned") or 0)
        embed = discord.Embed(
            title=f"🐪 Trade Routes — {me.get('name')}",
            description="\n".join(lines) if lines else
            "No routes yet. Open one: `.traderoute <nation>` — "
            "both sides earn gold/day, paid hourly.",
            color=discord.Color.gold())
        embed.set_footer(
            text=f"Max {tr.MAX_ACTIVE_ROUTES} active · extra routes "
                 f"pay less (x0.75/x0.55/x0.4/x0.3) · war or "
                 f"embargo breaks a route"
                 + (f" · lifetime route earnings: {earned:,} gold"
                    if earned else ""))
        await ctx.send(embed=embed)

    @commands.hybrid_command(name="embargo")
    @commands.cooldown(1, 5, commands.BucketType.user)
    @app_commands.describe(
        target="Nation to embargo (run again on them to lift it)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def embargo(self, ctx, *, target: str = None):
        """Embargo a nation: blocks routes + .trade both ways,
        breaks your route with them. Costs gold + daily upkeep.
        Run again on the same nation to lift."""
        if not target:
            await ctx.send(
                f"🚫 **Embargo** — usage: `.embargo <nation>` "
                f"({tr.EMBARGO_COST} gold + "
                f"{tr.EMBARGO_UPKEEP_PER_DAY}/day upkeep, max "
                f"{tr.MAX_EMBARGOES}). Blocks trade routes and "
                f"`.trade` deals with them both ways and breaks "
                f"your route. Run it again on them to lift. "
                f"Yours: `.traderoutes`.")
            return
        me = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        if not me:
            await ctx.send("❌ You need a civilization first "
                           "(`.start <name>`).")
            return
        target_id, _target_civ = await self._resolve_nation(
            ctx, target)
        if target_id is None:
            return
        _status, message = await asyncio.to_thread(
            tr.impose_embargo, self.db, str(ctx.author.id),
            target_id)
        await ctx.send(message)

    # ---------------------------------------------------------- era
    @commands.hybrid_command(name="era")
    @app_commands.describe(
        action="list (default), or an era name to switch "
               "(bot-admin only)")
    @app_commands.choices(action=[
        app_commands.Choice(name="list", value="list"),
        app_commands.Choice(name="modern", value="modern"),
        app_commands.Choice(name="ancient", value="ancient"),
        app_commands.Choice(name="medieval", value="medieval"),
        app_commands.Choice(name="colonial", value="colonial"),
    ])
    async def era(self, ctx, action: str = None):
        """Bot-country era: .era lists eras; .era
        modern|ancient|medieval|colonial (admin) switches which roster
        seeds/respawns."""
        action = (action or "list").lower().strip()
        cfg = await asyncio.to_thread(bc.get_config, self.db)
        if action in ("list", "show", ""):
            lines = []
            for key, era in bc.ERAS.items():
                roster = era["roster"]
                names = ", ".join(
                    f"{name} ({tier.upper()})"
                    for name, tier, _home, _color in roster)
                marker = " ← current" if key == cfg["era"] else ""
                lines.append(
                    f"**{key}**{marker} — {era['label']}\n{names}")
            await ctx.send(embeds=chunked_embeds(
                "🏛️ Bot Country Eras", lines,
                discord.Color.blurple(),
                footer="Admin: .era modern / ancient / medieval / "
                       "colonial. Switching doesn't replace live "
                       "bots — it changes fresh seeding (e.g. "
                       "after .fullreset), extra bots and "
                       "respawns of wiped bots."))
            return
        if action not in bc.ERAS:
            await ctx.send(
                "❌ Unknown era. Available: "
                + ", ".join(f"`{key}`" for key in bc.ERAS)
                + " (`.era` lists them).")
            return
        if not await is_bot_admin(self.bot, ctx.author):
            await ctx.send("❌ `.era <name>` is bot-admin only "
                           "(`.era` lists the eras).")
            return
        if action == cfg["era"]:
            await ctx.send(f"🏛️ Era is already **{action}**.")
            return
        cfg = await asyncio.to_thread(
            bc.set_config, self.db, era=action)
        await ctx.send(
            f"🏛️ Era set to **{cfg['era']}** — "
            f"{bc.ERAS[cfg['era']]['label']}. Live bots stay as "
            f"they are; fresh seeding (after `.fullreset`), extra "
            f"bots and respawns now use this roster.")


async def setup(bot):
    await bot.add_cog(BotsCog(bot))
