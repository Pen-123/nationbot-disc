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
            msg, seconds = await self.cog._start_justification(
                str(interaction.user.id), self.target_id, goal)
            self.disable_all()
            await interaction.edit_original_response(
                content=msg, embed=None, view=self)
            # Ready ping in 1 minute (best effort).
            asyncio.create_task(self.cog._ready_ping(
                interaction.channel, interaction.user.id,
                self.target_name, goal, seconds))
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
    async def _resolve(self, raw, for_user_id=None):
        from bot import bot_countries as bc
        if raw is None:
            return None, None
        tid, civ = await asyncio.to_thread(bc.resolve_target, self.db, raw,
            for_user_id=for_user_id)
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
        # Pact war: member-vs-member counts (every enemy pact
        # member is already at war with you — no justify needed).
        try:
            from bot import coalition as _coal
            found = _coal.war_between(self.db, uid, oid)
            if found:
                return found[0]
        except Exception:
            pass
        return None

    async def _ready_ping(self, channel, user_id, target_name, goal,
                          seconds=None):
        try:
            await asyncio.sleep(
                wg.JUSTIFY_SECONDS if seconds is None else seconds)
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
                return "❌ Use `.start` first.", wg.JUSTIFY_SECONDS
            # Rivalries: lost your last war vs them = revenge
            # justification brews in half the time.
            from bot import rivalries as _riv
            seconds, revenge = _riv.justify_seconds(
                self.db, uid, target_id)
            from bot import loans as _loans
            if _loans.has_loan_grievance(civ, target_id):
                seconds = min(seconds, 30)  # debt grievance discount
                revenge = True
            just = dict(civ.get("war_justifications") or {})
            just[str(target_id)] = _riv.make_justification(
                goal, seconds)
            self.db.update_civilization(
                uid, {"war_justifications": just})
            target = self.db.get_civilization(str(target_id)) or {}
            ready = (f"**{seconds} seconds** 🔥 revenge grudge — "
                     "half time!" if revenge
                     else "**1 minute**")
            return (f"📜 Justifying **{goal}** war vs "
                    f"**{target.get('name', 'them')}** — ready in "
                    f"{ready}, then `.declare "
                    f"{target.get('name', '')}` (expires in 30 min "
                    f"unused). Goal discount at victory: matching "
                    f"settlement option is 20% cheaper."), seconds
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
            tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
            if not tid:
                await self._no_nation(ctx, target,
                                      ".justify <nation>")
                return
            target = civ.get("name") if civ else str(tid)
        parts = target.rsplit(None, 1)
        if len(parts) == 2 and parts[1].lower() in wg.GOALS:
            target, goal = parts[0], parts[1].lower()
        tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
        if not tid or not civ:
            await self._no_nation(ctx, target, ".justify <nation>")
            return
        if await asyncio.to_thread(
                self._war_between, str(ctx.author.id), tid):
            await ctx.send(
                f"⚔️ You're already at war with "
                f"**{civ.get('name')}** (pact wars cover every "
                f"enemy pact member) — no justification needed. "
                f"Next: `.attack {civ.get('name')} 5 flank`.")
            return
        if goal:
            msg, seconds = await self._start_justification(
                str(ctx.author.id), tid, goal)
            await ctx.send(msg)
            asyncio.create_task(self._ready_ping(
                ctx.channel, ctx.author.id, civ.get("name"), goal,
                seconds))
            return
        from bot import cities as _cities
        _vp = _cities.vp_total(civ.get("owned_territories"))
        _top = ", ".join(
            f"{name} ({vp} VP)" for name, _p, vp
            in _cities.top_cities(civ.get("owned_territories"), 3))
        embed = discord.Embed(
            title=f"🎯 War Goal — {civ.get('name')}",
            description=(f"🏙️ Victory points: **{_vp}**"
                         + (f" — top cities: {_top}" if _top else "")
                         + "\nPick your war goal. Justification takes "
                        "**1 minute**, then `.declare` unlocks "
                        "(expires 30 min unused). At victory you "
                        "can still choose annex/puppet/liberate — "
                        "your goal's option is 20% cheaper."),
            color=discord.Color.orange())
        view = GoalView(self, ctx.author.id, tid, civ.get("name"))
        view.message = await ctx.send(embed=embed, view=view)

    @commands.hybrid_command(name="rivalry")
    @app_commands.describe(
        target="Nation for head-to-head record (blank = your "
               "top rivals)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def rivalry(self, ctx, *, target: Optional[str] = None):
        """Rivalries: .rivalry [nation] — head-to-head record."""
        from bot import rivalries as _riv
        uid = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send("❌ Use `.start <name>` first, then "
                           "`.rivalry` tracks your grudges.")
            return
        if not target:
            rows = await asyncio.to_thread(
                _riv.top_rivals, self.db, uid)
            if not rows:
                await ctx.send(
                    "🔥 No rivals yet — fight a war (`.justify "
                    "<nation> conquest`) and your head-to-head "
                    "record starts here.")
                return
            lines = ["🔥 **Your rivals** (wars · W-L-D · "
                     "provinces taken-lost):"]
            for other_id, rec in rows:
                other = await self.bot.aciv.get_civilization(
                    other_id)
                name = (other or {}).get("name") or other_id
                tag = (" ⚔️ at war now" if rec["ongoing"] else
                       " 🔥 revenge armed — `.rematch " + name + "`"
                       if rec["revenge"] else "")
                lines.append(
                    f"• **{name}** — {rec['wars']} war(s) · "
                    f"{rec['wins']}-{rec['losses']}-{rec['draws']} "
                    f"· {rec['provinces_taken']}-"
                    f"{rec['provinces_lost']} provinces{tag}")
            lines.append("Detail: `.rivalry <nation>`.")
            await ctx.send("\n".join(lines))
            return
        tid, other = await self._resolve(target, for_user_id=str(ctx.author.id))
        if not tid or not other:
            await self._no_nation(ctx, target, ".rivalry <nation>")
            return
        if str(tid) == uid:
            await ctx.send("❌ Your only rival is yourself. Next: "
                           "`.rivalry` lists the real ones.")
            return
        rec = await asyncio.to_thread(
            _riv.head_to_head, self.db, uid, tid)
        name = other.get("name") or str(tid)
        if not rec["wars"]:
            await ctx.send(
                f"🔥 No wars vs **{name}** yet — no grudge on "
                f"record. Start one: `.justify {name} conquest`, "
                f"wait 1 minute, `.declare {name}`.")
            return
        last = rec["last_war"] or {}
        last_name = last.get("war_name") or "last war"
        if rec["ongoing"]:
            status = (f"⚔️ **At war now** ({last_name}) — "
                      f"`.attack {name} 5 flank` or `.wars` for "
                      "the score.")
        elif rec["revenge"]:
            status = (f"🔥 You lost {last_name}. **Revenge "
                      f"armed:** `.rematch {name}` justifies in "
                      "half the time (30s).")
        elif rec["last_result"] == "win":
            status = (f"🏆 You won {last_name}. They may come "
                      f"for revenge — `.rivalry {name}` after "
                      "the next war.")
        else:
            status = f"🤝 {last_name} ended level."
        await ctx.send(
            f"🔥 **{civ.get('name')} vs {name}** — "
            f"{rec['wars']} war(s): **{rec['wins']}W-"
            f"{rec['losses']}L-{rec['draws']}D** · provinces "
            f"taken-lost **{rec['provinces_taken']}-"
            f"{rec['provinces_lost']}** · war-score points "
            f"**{rec['points_for']}-{rec['points_against']}**\n"
            f"{status}")

    @commands.hybrid_command(name="rematch")
    @app_commands.describe(
        target="Nation you lost to — revenge justification, "
               "half time")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def rematch(self, ctx, *, target: Optional[str] = None):
        """Rematch: .rematch <nation> — revenge justify (30s)."""
        from bot import rivalries as _riv
        uid = str(ctx.author.id)
        if not target:
            await ctx.send(
                "🔥 Usage: `.rematch <nation>` — if they beat "
                "you last war, justification brews in **30s** "
                "instead of 1 minute. `.rivalry` lists who "
                "owes you one.")
            return
        tid, other = await self._resolve(target, for_user_id=str(ctx.author.id))
        if not tid or not other:
            await self._no_nation(ctx, target, ".rematch <nation>")
            return
        if str(tid) == uid:
            await ctx.send("❌ Can't rematch yourself. Next: "
                           "`.rivalry` lists your grudges.")
            return
        name = other.get("name") or str(tid)
        rec = await asyncio.to_thread(
            _riv.head_to_head, self.db, uid, tid)
        if rec["ongoing"]:
            await ctx.send(
                f"⚔️ You're already at war with **{name}** — "
                f"next: `.attack {name} 5 flank` (`.wars` for "
                "the score).")
            return
        civ = await self.bot.aciv.get_civilization(uid)
        state, _entry, left = wg.justification_status(civ, tid)
        if state == "ready":
            await ctx.send(
                f"📜 Justification vs **{name}** is ready — "
                f"next: `.declare {name}`.")
            return
        if state == "pending":
            await ctx.send(
                f"📜 Justification vs **{name}** brewing — "
                f"ready in **{left}s**, then `.declare {name}`.")
            return
        msg, seconds = await self._start_justification(
            uid, tid, "conquest")
        prefix = ("🔥 **REMATCH!** " if rec["revenge"] else
                  "🔥 No grudge on record, but war is war. ")
        await ctx.send(prefix + msg)
        asyncio.create_task(self._ready_ping(
            ctx.channel, ctx.author.id, name, "conquest", seconds))

    @commands.hybrid_command(name="cities")
    @app_commands.describe(
        target="Province, city or nation (blank = your cities)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def cities_cmd(self, ctx, *, target: Optional[str] = None):
        """Cities: .cities [province|city|nation] — victory points."""
        from bot import cities as _cities
        uid = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(uid)
        if not target:
            if not civ:
                await ctx.send("❌ Use `.start <name>` first, then "
                               "`.cities` lists your victory points.")
                return
            provs = civ.get("owned_territories") or []
            rows = _cities.top_cities(provs, 10)
            if not rows:
                await ctx.send(
                    "🏙️ No cities yet — `.expand <province>` to "
                    "take land with cities (`.map europe` shows "
                    "them).")
                return
            lines = [f"🏙️ **{civ.get('name')}** — "
                     f"**{_cities.vp_total(provs)} victory points** "
                     f"· tax bonus "
                     f"+{_cities.city_tax_bonus(provs):,} gold"
                     f"/`.tax` · manpower value "
                     f"{_cities.manpower_value(provs):,}"]
            lines += [f"• **{name}** ({province}) — {vp} VP"
                      for name, province, vp in rows]
            lines.append("Detail: `.cities <province|city|nation>` "
                         "· dots/labels on `.map <region>`.")
            await ctx.send("\n".join(lines))
            return
        # City?
        province, city = await asyncio.to_thread(
            _cities.find_city, target)
        if city:
            name, _lon, _lat, vp = city
            await ctx.send(
                f"🏙️ **{name}** — in **{province}**, **{vp} "
                f"victory point(s)**. Holding it: "
                f"+{vp * _cities.TAX_GOLD_PER_VP} gold/`.tax`, "
                f"manpower value "
                f"{vp * _cities.MANPOWER_PER_VP:,}. "
                f"Province: `.cities {province}`.")
            return
        # Province?
        from bot.regions import resolve_province
        prov = resolve_province(target)
        if prov:
            rows = _cities.cities_in(prov)
            lines = [f"🏙️ **{prov}** — "
                     f"**{_cities.vp_of_province(prov)} VP** total"]
            lines += [f"• **{name}** — {vp} VP" for name, _a, _b, vp
                      in rows]
            await ctx.send("\n".join(lines))
            return
        # Nation?
        tid, other = await self._resolve(target, for_user_id=str(ctx.author.id))
        if tid and other:
            provs = other.get("owned_territories") or []
            rows = _cities.top_cities(provs, 8)
            lines = [f"🏙️ **{other.get('name')}** — "
                     f"**{_cities.vp_total(provs)} victory points** "
                     f"across {len(provs)} province(s)"]
            lines += [f"• **{name}** ({province}) — {vp} VP"
                      for name, province, vp in rows]
            if rows:
                lines.append("Capitulation = % of these VP taken "
                             "(`.wars` shows it live).")
            await ctx.send("\n".join(lines))
            return
        hint = ""
        if city is None and province:
            pass
        _p, candidates = _cities.find_city(target)
        if candidates:
            hint = " Did you mean: " + ", ".join(
                f"`.cities {c}`" for c in candidates[:5]) + "?"
        await ctx.send(
            f"❌ No city, province or nation matching "
            f"**{target}**.{hint} Next: `.cities` (yours) or "
            "`.map europe` to browse.")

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
            tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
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
            tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
            if not tid:
                await self._no_nation(ctx, target,
                                      ".annex <nation>")
                return
            await ctx.send(await self._do_annex(
                str(ctx.author.id), tid, amount))
            return
        tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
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
        tid, civ = await self._resolve(target, for_user_id=str(ctx.author.id))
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
        unrest = max(0, min(100, int(civ.get("puppet_unrest", 0) or 0)))
        war_id = await self.bot.adb.declare_war(
            uid, overlord_id, "independence")
        if not war_id:
            await ctx.send("❌ Couldn't start independence war.")
            return
        await self.bot.adb.update_document(
            "wars", war_id, {"war_goal": "independence",
                             "civil_war": True})
        _vol = wg.rebel_volunteers(civ)
        if _vol:
            await self.bot.aciv.update_military(
                uid, {"soldiers": _vol})
        await ctx.send(
            f"🔥 **CIVIL WAR!** {civ.get('name')} rises "
            f"against its puppeteer (unrest {unrest}%, +{_vol:,} rebel volunteers)! Win with a "
            f"+30 war-score lead to break free; lose and control "
            f"tightens for {wg.INDEPENDENCE_COOLDOWN_DAYS} days.")
