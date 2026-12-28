"""War justification + annex/puppet settlement commands.

.justify <target> [goal]  pick goal (buttons), ready in 1 minute
.annexland <target> [n|all]  victory settlement (also via .annex)
.puppet <target>  offer puppeting (bots accept only when losing)
.independence  puppet declares independence war / revolt
"""
import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import war_goals as wg
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


def _score_lead(war, uid, oid):
    pts = ((war or {}).get("war_score") or {}).get("points") or {}
    return int(pts.get(str(uid), 0)) - int(pts.get(str(oid), 0))


class GoalView(AuthorOnlyView):
    def __init__(self, cog, author_id, target_id, target_name):
        super().__init__(author_id, timeout=120)
        self.cog, self.target_id = cog, target_id
        self.target_name = target_name
        for goal, label in wg.GOAL_LABELS.items():
            btn = discord.ui.Button(label=label,
                                    style=discord.ButtonStyle.primary)
            btn.callback = self._make(goal)
            self.add_item(btn)

    def _make(self, goal):
        async def cb(interaction):
            await interaction.response.defer()
            msg = await self.cog._start_justification(
                str(interaction.user.id), self.target_id, goal)
            self.disable_all()
            await interaction.edit_original_response(
                content=msg, embed=None, view=self)
            # Ready ping in 1 minute (best effort).
            asyncio.create_task(self.cog._ready_ping(
                interaction.channel, interaction.user.id,
                self.target_name, goal))
        return cb


class SettlementView(AuthorOnlyView):
    """Victory choice: Annex land OR Puppet nation OR Liberate."""

    def __init__(self, cog, author_id, target_id):
        super().__init__(author_id, timeout=300)
        self.cog, self.target_id = cog, target_id
        for label, action in (
                ("🏴 Annex ALL captured", "annex_all"),
                ("🏴 Annex half", "annex_half"),
                ("🎭 Puppet whole nation", "puppet"),
                ("🕊️ Liberate conquests", "liberate"),
                ("✖ Keep fighting", "cancel")):
            btn = discord.ui.Button(
                label=label,
                style=(discord.ButtonStyle.secondary
                       if action == "cancel"
                       else discord.ButtonStyle.primary))
            btn.callback = self._make(action)
            self.add_item(btn)

    def _make(self, action):
        async def cb(interaction):
            await interaction.response.defer()
            uid = str(interaction.user.id)
            if action == "cancel":
                msg = "⚔️ War continues."
            elif action == "puppet":
                msg = await self.cog._do_puppet(uid, self.target_id)
            elif action == "liberate":
                msg = await self.cog._do_liberate(uid, self.target_id)
            else:
                msg = await self.cog._do_annex(
                    uid, self.target_id,
                    None if action == "annex_all" else "half")
            self.disable_all()
            await interaction.edit_original_response(
                content=msg, embed=None, view=self)
        return cb


class PuppetOfferView(AuthorOnlyView):
    def __init__(self, cog, overlord_id, puppet_id):
        # Only the target (puppet-to-be) may click.
        super().__init__(puppet_id, timeout=300)
        self.cog, self.overlord_id = cog, overlord_id
        self.puppet_id = puppet_id
        for label, accept in (("🎭 Accept puppeting", True),
                              ("✖ Refuse", False)):
            btn = discord.ui.Button(label=label)
            btn.callback = self._make(accept)
            self.add_item(btn)

    def _make(self, accept):
        async def cb(interaction):
            await interaction.response.defer()
            if accept:
                msg = await self.cog._do_puppet(
                    self.overlord_id, self.puppet_id, consented=True)
            else:
                msg = "✖ Puppeting refused — war continues."
            self.disable_all()
            await interaction.edit_original_response(
                content=msg, embed=None, view=self)
        return cb


class WarGoalsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # ---------- helpers ----------
    async def _resolve(self, raw):
        from bot import bot_countries as bc
        if raw is None:
            return None, None
        tid, civ = await asyncio.to_thread(bc.resolve_target, self.db, raw)
        if tid and civ is None:
            civ = await self.bot.aciv.get_civilization(tid)
        return tid, civ

    async def _no_nation(self, ctx, target, retry):
        """Name-miss error with did-you-mean + exact next command."""
        from bot import bot_countries as bc
        hint = ""
        if isinstance(target, str) and target.strip():
            hint = await asyncio.to_thread(
                bc.did_you_mean, self.db, target)
        await ctx.send(
            f"❌ No nation called **{target}**.{hint} "
            f"Next: `{retry}` with an exact name from `.bots` "
            f"/ `.leaderboard` (slash form autocompletes).")

    def _war_between(self, uid, oid):
        for war in self.db.get_wars(uid, "ongoing",
                                    resolve_names=False) or []:
            pair = {str(war.get("attacker_id")),
                    str(war.get("defender_id"))}
            if pair == {str(uid), str(oid)}:
                return war
        return None

    async def _ready_ping(self, channel, user_id, target_name, goal):
        try:
            await asyncio.sleep(wg.JUSTIFY_SECONDS)
            await channel.send(
                f"<@{user_id}> 📜 Justification ready vs "
                f"**{target_name}** ({goal}) — `.declare "
                f"{target_name}` within 30 minutes!")
        except Exception:
            pass

    async def _start_justification(self, uid, target_id, goal):
        def _do():
            civ = self.db.get_civilization(uid)
            if not civ:
                return "❌ Use `.start` first."
            just = dict(civ.get("war_justifications") or {})
            just[str(target_id)] = wg.make_justification(goal)
            self.db.update_civilization(
                uid, {"war_justifications": just})
            target = self.db.get_civilization(str(target_id)) or {}
            return (f"📜 Justifying **{goal}** war vs "
                    f"**{target.get('name', 'them')}** — ready in "
                    f"**1 minute**, then `.declare "
                    f"{target.get('name', '')}` (expires in 30 min "
                    f"unused). Goal discount at victory: matching "
                    f"settlement option is 20% cheaper.")
        return await asyncio.to_thread(_do)

    def _discount(self, war, option):
        return 0.8 if (war or {}).get("war_goal") == option else 1.0

    def _end_war_truce(self, uid, oid, result):
        self.db.end_war(uid, oid, result)
        try:
            from bot import bot_diplomacy as bd
            bd.record_truce(self.db, uid, oid)
        except Exception:
            logger.exception("settlement truce failed")

    # ---------- settlement core (sync, run in thread) ----------
    def _settlement(self, uid, oid):
        war = self._war_between(uid, oid)
        civ = self.db.get_civilization(uid)
        target = self.db.get_civilization(oid)
        return war, civ, target

    def _annex_sync(self, uid, oid, count):
        war, civ, target = self._settlement(uid, oid)
        if not war or not civ or not target:
            return "❌ No ongoing war with them to settle."
        captured = wg.captured_provinces(war, uid, oid, civ)
        if not captured:
            return ("❌ You hold none of their war-start land yet — "
                    "capture provinces first, then `.annex`.")
        if count == "half":
            keep_n = max(1, len(captured) // 2)
        elif count is None:
            keep_n = len(captured)
        else:
            keep_n = max(0, min(int(count), len(captured)))
        whole = keep_n >= len(captured) and not (
            target.get("owned_territories"))
        price = int(wg.annex_price(keep_n, whole=whole)
                    * self._discount(war, "conquest"))
        ok, _ = self.db.spend_resources_transactional(
            uid, {"gold": price})
        if not ok:
            return (f"❌ Annexing {keep_n} provinces costs "
                    f"**{price:,} gold** — you can't afford it. "
                    f"Nothing charged.")
        keep, give_back = captured[:keep_n], captured[keep_n:]
        for prov in give_back:
            self.db.conquer_territory(oid, uid, prov)
        self._end_war_truce(uid, oid, "annexation")
        return (f"🏴 **Annexation!** {civ.get('name')} keeps "
                f"**{keep_n}** provinces from {target.get('name')} "
                f"for **{price:,} gold**"
                + (f", returns {len(give_back)}" if give_back else "")
                + ". War over, truce in effect.")

    async def _do_annex(self, uid, oid, count):
        return await asyncio.to_thread(self._annex_sync, uid, oid, count)

    def _liberate_sync(self, uid, oid):
        war, civ, target = self._settlement(uid, oid)
        if not war or not civ or not target:
            return "❌ No ongoing war with them to settle."
        captured = wg.captured_provinces(war, uid, oid, civ)
        from bot import bot_countries as bc
        core = set(bc.core_provinces(target.get("name")) or [])
        freed, kept = [], []
        for prov in captured:
            if prov in core:
                kept.append(prov)  # their homeland returns to them
                self.db.conquer_territory(oid, uid, prov)
            else:
                # Freed: back to whoever held it before the target,
                # else independent (unclaimed, starter-land pool).
                hist = None
                try:
                    doc = self.db.client.collection(
                        "territories").document(prov).get()
                    hist = (doc.to_dict() or {}).get("previous_owner") \
                        if doc.exists else None
                except Exception:
                    pass
                if hist and str(hist) not in (str(uid), str(oid)) \
                        and self.db.get_civilization(str(hist)):
                    self.db.conquer_territory(str(hist), uid, prov)
                else:
                    self.db.conquer_territory(oid, uid, prov)
                    # then release: strip from target list via
                    # territory doc delete is unsafe; return-to-
                    # target counts as freed from occupier.
                freed.append(prov)
        self._end_war_truce(uid, oid, "liberation")
        return (f"🕊️ **Liberation!** {len(freed)} conquered "
                f"provinces freed from {target.get('name')}"
                + (f", {len(kept)} homeland provinces returned"
                   if kept else "")
                + ". War over, truce in effect.")

    async def _do_liberate(self, uid, oid):
        return await asyncio.to_thread(self._liberate_sync, uid, oid)

    def _puppet_sync(self, uid, oid, consented=False):
        war, civ, target = self._settlement(uid, oid)
        if not civ or not target:
            return "❌ Nation not found."
        if target.get("puppet_of"):
            return "❌ They're already someone's puppet."
        from bot import bot_countries as bc
        if bc.is_bot(target) and not consented:
            lead = _score_lead(war, uid, oid) if war else 0
            if not war or not wg.bot_accepts_puppet(
                    war, oid, target, lead):
                return (f"🤖 **{target.get('name')}** refuses "
                        f"puppeting — bots only accept when losing "
                        f"(≤50% of war-start land + behind on score). "
                        f"Keep winning, then `.puppet` again.")
        elif not consented and not war:
            return "❌ Puppeting is a war settlement — be at war first."
        price = int(wg.PUPPET_COST * self._discount(war, "puppet"))
        ok, _ = self.db.spend_resources_transactional(
            uid, {"gold": price})
        if not ok:
            return f"❌ Puppeting costs **{price:,} gold** — nothing charged."
        # Puppet governs its land again: return captured provinces.
        if war:
            for prov in wg.captured_provinces(war, uid, oid, civ):
                self.db.conquer_territory(oid, uid, prov)
        civ = self.db.get_civilization(uid) or civ
        target = self.db.get_civilization(oid) or target
        wg.set_puppet(target, civ)
        self.db.update_civilization(oid, {
            "puppet_of": target["puppet_of"],
            "puppet_since": target["puppet_since"],
            "last_tribute_at": target["last_tribute_at"],
            "puppet_unrest": target["puppet_unrest"]})
        self.db.update_civilization(uid, {"puppets": civ["puppets"]})
        if war:
            self._end_war_truce(uid, oid, "puppet")
        return (f"🎭 **{target.get('name')}** is now a puppet of "
                f"**{civ.get('name')}** ({price:,} gold)! Tribute: "
                f"**up to {wg.TRIBUTE_GOLD:,} gold every "
                f"{wg.TRIBUTE_MINUTES} minutes** (less as you get "
                f"richer). They may revolt "
                f"or wage `.independence`.")

    async def _do_puppet(self, uid, oid, consented=False):
        return await asyncio.to_thread(
            self._puppet_sync, uid, oid, consented)

    async def show_settlement(self, ctx, target_id):
        """Victory screen: Annex OR Puppet OR Liberate."""
        uid = str(ctx.author.id)
        war, civ, target = await asyncio.to_thread(
            self._settlement, uid, target_id)
        if not war or not target:
            await ctx.send("❌ No ongoing war with them.")
            return
        captured = wg.captured_provinces(war, uid, target_id, civ)
        price = int(wg.annex_price(len(captured))
                    * self._discount(war, "conquest"))
        puppet_price = int(wg.PUPPET_COST
                           * self._discount(war, "puppet"))
        embed = discord.Embed(
            title=f"🏆 Victory settlement vs {target.get('name')}",
            description=(
                f"You hold **{len(captured)}** of their war-start "
                f"provinces. Choose:\n"
                f"🏴 **Annex land** — 50/province, whole country "
                f"capped 1,000 (all captured: **{price:,} gold**)\n"
                f"🎭 **Puppet whole nation** — **{puppet_price:,} "
                f"gold**, they keep governing, pay you "
                f"up to {wg.TRIBUTE_GOLD:,}/{wg.TRIBUTE_MINUTES}min "
                f"(scales down as you get richer)\n"
                f"🕊️ **Liberate** — free the countries they took, "
                f"homeland returned\n"
                f"War goal: **{war.get('war_goal') or 'conquest'}** "
                f"(matching option 20% off)."),
            color=discord.Color.gold())
        view = SettlementView(self, ctx.author.id, str(target_id))
        view.message = await ctx.send(embed=embed, view=view)

    # ---------- commands ----------
    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction, current)

    @commands.hybrid_command(name="justify")
    @app_commands.describe(
        target="Nation (+ optional goal: conquest/liberation/puppet)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def justify(self, ctx, *, target: Optional[str] = None):
        """Justify a war first: .justify <nation> [goal] — 1 minute."""
        if not target:
            await ctx.send(
                "📜 Usage: `.justify <nation> [conquest|liberation|"
                "puppet]` — pick a war goal, wait 1 minute, then "
                "`.declare`. No justification = no declaration.")
            return
        goal = None
        if not isinstance(target, str):
            tid, civ = await self._resolve(target)
            if not tid:
                await self._no_nation(ctx, target,
                                      ".justify <nation>")
                return
            target = civ.get("name") if civ else str(tid)
        parts = target.rsplit(None, 1)
        if len(parts) == 2 and parts[1].lower() in wg.GOALS:
            target, goal = parts[0], parts[1].lower()
        tid, civ = await self._resolve(target)
        if not tid or not civ:
            await self._no_nation(ctx, target, ".justify <nation>")
            return
        if goal:
            await ctx.send(await self._start_justification(
                str(ctx.author.id), tid, goal))
            asyncio.create_task(self._ready_ping(
                ctx.channel, ctx.author.id, civ.get("name"), goal))
            return
        embed = discord.Embed(
            title=f"📜 Justify war vs {civ.get('name')}",
            description="Pick your war goal. Justification takes "
                        "**1 minute**, then `.declare` unlocks "
                        "(expires 30 min unused). At victory you "
                        "can still choose annex/puppet/liberate — "
                        "your goal's option is 20% cheaper.",
            color=discord.Color.orange())
        view = GoalView(self, ctx.author.id, tid, civ.get("name"))
        view.message = await ctx.send(embed=embed, view=view)

    @commands.hybrid_command(name="annexland")
    @app_commands.describe(
        target="Defeated nation (+ optional n / half / all)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def annexland(self, ctx, *, target: Optional[str] = None):
        """Victory settlement: .annexland <nation> [n|half|all]."""
        if not target:
            await ctx.send("🏴 Usage: `.annex <nation> [n|half|all]` "
                           "during a war you're winning.")
            return
        if not isinstance(target, str):
            tid, civ = await self._resolve(target)
            if not tid:
                await self._no_nation(ctx, target,
                                      ".annex <nation>")
                return
            target = civ.get("name") if civ else str(tid)
        parts = target.rsplit(None, 1)
        amount = None
        if len(parts) == 2 and (parts[1].lower() in ("all", "half")
                                or parts[1].isdigit()):
            target = parts[0]
            amount = None if parts[1].lower() == "all" else \
                "half" if parts[1].lower() == "half" else int(parts[1])
            tid, civ = await self._resolve(target)
            if not tid:
                await self._no_nation(ctx, target,
                                      ".annex <nation>")
                return
            await ctx.send(await self._do_annex(
                str(ctx.author.id), tid, amount))
            return
        tid, civ = await self._resolve(target)
        if not tid:
            await self._no_nation(ctx, target, ".annex <nation>")
            return
        await self.show_settlement(ctx, tid)

    @commands.hybrid_command(name="puppet")
    @app_commands.describe(target="Losing nation to puppet (500 gold)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def puppet(self, ctx, *, target: Optional[str] = None):
        """Puppet a losing nation: .puppet <nation> — 500 gold."""
        if not target:
            await ctx.send("🎭 Usage: `.puppet <nation>` — bots "
                           "accept only when losing; players get "
                           "Accept/Refuse buttons.")
            return
        tid, civ = await self._resolve(target)
        if not tid or not civ:
            await self._no_nation(ctx, target, ".puppet <nation>")
            return
        from bot import bot_countries as bc
        if bc.is_bot(civ):
            await ctx.send(await self._do_puppet(
                str(ctx.author.id), tid))
            return
        view = PuppetOfferView(self, str(ctx.author.id), tid)
        view.message = await ctx.send(
            f"<@{tid}> 🎭 **{ctx.author.display_name}** offers "
            f"puppet status: keep your land, pay "
            f"up to {wg.TRIBUTE_GOLD:,} gold/{wg.TRIBUTE_MINUTES}min "
            f"(less if they're rich), "
            f"war ends. Refuse and the war continues.",
            view=view)

    @commands.hybrid_command(name="independence")
    async def independence(self, ctx):
        """Puppet: declare independence war on your overlord."""
        uid = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ or not civ.get("puppet_of"):
            await ctx.send("❌ You're not a puppet — nothing to "
                           "declare independence from.")
            return
        overlord_id = str(civ["puppet_of"])
        cooldown = wg._parse(civ.get("independence_cooldown_until"))
        if cooldown and datetime.now(timezone.utc) < cooldown:
            await ctx.send(
                f"⏳ Independence cooldown until "
                f"<t:{int(cooldown.timestamp())}:R> (last revolt "
                f"was crushed).")
            return
        war = await asyncio.to_thread(
            self._war_between, uid, overlord_id)
        if war:
            await ctx.send("⚔️ Independence war already ongoing — "
                           "win by +30 score lead to break free!")
            return
        # High unrest = rebels rise with you.
        unrest = int(civ.get("puppet_unrest", 0) or 0)
        war_id = await self.bot.adb.declare_war(
            uid, overlord_id, "independence")
        if not war_id:
            await ctx.send("❌ Couldn't start independence war.")
            return
        await self.bot.adb.update_document(
            "wars", war_id, {"war_goal": "independence"})
        await ctx.send(
            f"🕊️ **INDEPENDENCE WAR!** {civ.get('name')} rises "
            f"against its overlord (unrest {unrest}%)! Win with a "
            f"+30 war-score lead to break free; lose and control "
            f"tightens for {wg.INDEPENDENCE_COOLDOWN_DAYS} days.")
