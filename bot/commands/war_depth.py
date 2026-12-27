"""War depth cog: .wars (score + peace buttons) and .lastbattle.

  .wars [amount]   Your active wars with war score, plus buttons:
                   Offer Peace (you pay goodwill), Demand Tribute
                   (they pay you), White Peace (no payment). The
                   optional amount overrides the suggested tribute /
                   goodwill for the selected war.
  .lastbattle      Battle report image of your most recent recorded
                   battle (recorded via bot.war_score.record_battle).

The recipient gets Accept/Decline buttons (recipient-only via
bot.views.ProposalView, disabled after a decision, 30-minute timeout).
Pending incoming offers also surface in .wars with Accept/Decline
buttons, so an offer survives a bot restart or a missed ping.

Logic/transactions live in bot/war_score.py; the image renderer is
bot/battle_report.py. Coordinator: register WarDepthCog in main.py
(or load this module's setup). Existing .peace/.accept_peace/
.simplepeace/.peacedraft commands are untouched.
"""
import asyncio
import logging
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import war_score
from bot.battle_report import battle_report_file
from bot.views import AuthorOnlyView, ProposalView

logger = logging.getLogger(__name__)

MAX_WARS_SHOWN = 5

ERROR_TEXT = {
    "self": "❌ You can't make peace with yourself.",
    "no_war": "❌ You're no longer at war with them.",
    "coalition_member": "⚔️ You're a coalition co-belligerent — only "
                        "the war's principals can end the whole war. "
                        "Your separate peace is `.coalition leave`.",
    "duplicate": "❌ You already have a pending peace offer to them.",
    "amount_out_of_bounds": "❌ Amount out of bounds.",
    "amount_too_large": "❌ That's more than they can be asked to pay.",
    "not_found": "❌ That offer no longer exists.",
    "not_recipient": "❌ That offer isn't addressed to you.",
    "already_decided": "❌ That offer was already decided.",
    "no_civilization": "❌ One of the civilizations no longer exists.",
    "insufficient_gold": "❌ The payer can't afford that right now — "
                         "the offer stays open.",
    "failed": "❌ Something went wrong. Try again.",
}


def _opponent(war, user_id):
    if str(war.get("attacker_id")) == str(user_id):
        return str(war.get("defender_id"))
    return str(war.get("attacker_id"))


def offer_terms_text(kind, amount, offerer_name, receiver_name):
    if kind == "tribute":
        return (f"**{receiver_name}** pays **{amount:,} gold** tribute "
                f"to **{offerer_name}**, then the war ends.")
    if kind == "offer":
        return (f"**{offerer_name}** pays **{amount:,} gold** goodwill "
                f"to **{receiver_name}**, then the war ends.")
    return "White peace — no payment, the war simply ends."


class WarsView(AuthorOnlyView):
    """War picker (when >1 war) + Offer/Demand/White Peace buttons,
    plus Accept/Decline for the newest incoming offer, if any."""

    def __init__(self, cog, author_id, wars, amount_override=None,
                 incoming_offer=None):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.wars = wars
        self.amount_override = amount_override
        self.selected = 0
        self.incoming_offer = incoming_offer
        self.offer_sent = False
        if len(wars) > 1:
            select = discord.ui.Select(
                placeholder="Choose a war…",
                options=[
                    discord.SelectOption(
                        label=(w.get("opponent_name") or "Unknown")[:100],
                        value=str(i),
                        description=f"Score {w.get('score_text', '')}"[:100])
                    for i, w in enumerate(wars)
                ])
            select.callback = self._on_select
            self.add_item(select)
        if not wars:
            self.remove_item(self.offer_button)
            self.remove_item(self.tribute_button)
            self.remove_item(self.white_button)
        if incoming_offer is None:
            # No incoming offer: drop the accept/decline row entirely.
            self.remove_item(self.accept_incoming_button)
            self.remove_item(self.decline_incoming_button)

    async def _on_select(self, interaction):
        self.selected = int(interaction.data["values"][0])
        await interaction.response.defer()

    async def _send_offer(self, interaction, kind):
        if self.offer_sent:
            await interaction.response.send_message(
                "🕊️ You already sent an offer from this menu — run "
                "`.wars` again for a fresh one.", ephemeral=True)
            return
        self.offer_sent = True
        war = self.wars[self.selected]
        await self.cog.send_peace_offer(
            interaction, war, kind, self.amount_override)

    @discord.ui.button(label="Offer Peace", style=discord.ButtonStyle.success,
                       emoji="🕊️", row=1)
    async def offer_button(self, interaction, button):
        await self._send_offer(interaction, "offer")

    @discord.ui.button(label="Demand Tribute",
                       style=discord.ButtonStyle.danger, emoji="💰", row=1)
    async def tribute_button(self, interaction, button):
        await self._send_offer(interaction, "tribute")

    @discord.ui.button(label="White Peace",
                       style=discord.ButtonStyle.secondary, emoji="🏳️", row=1)
    async def white_button(self, interaction, button):
        await self._send_offer(interaction, "white")

    @discord.ui.button(label="Accept Incoming Offer",
                       style=discord.ButtonStyle.success, emoji="✅", row=2)
    async def accept_incoming_button(self, interaction, button):
        await self.cog.decide_from_view(
            interaction, self, self.incoming_offer["id"], accept=True)

    @discord.ui.button(label="Decline Incoming Offer",
                       style=discord.ButtonStyle.danger, emoji="❌", row=2)
    async def decline_incoming_button(self, interaction, button):
        await self.cog.decide_from_view(
            interaction, self, self.incoming_offer["id"], accept=False)


class WarDepthCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._warpreview_cache = {}
        self._warpreview_cooldowns = {}

    # ------------------------------------------------------------- utils
    async def _respond(self, ctx, content=None, embed=None, view=None,
                       file=None):
        kwargs = {}
        if content is not None:
            kwargs["content"] = content
        if embed is not None:
            kwargs["embed"] = embed
        if view is not None:
            kwargs["view"] = view
        if file is not None:
            kwargs["file"] = file
        interaction = getattr(ctx, "interaction", None)
        if interaction is not None:
            if not interaction.response.is_done():
                return await interaction.response.send_message(**kwargs)
            return await interaction.followup.send(**kwargs)
        return await ctx.send(**kwargs)

    def _war_rows(self, user_id):
        """Sync: active wars + names + score + suggested amounts.
        Includes wars the user joined as a coalition co-belligerent;
        score is summed per side."""
        from bot import coalition as coal
        user_id = str(user_id)
        coalitions = coal.active_coalitions(self.db)
        my_wars = []
        for war in coal._ongoing_wars(self.db):
            if coal.side_principal(war, coalitions, user_id):
                my_wars.append(war)
        from bot import war_names
        war_names.ensure_war_names(self.db, my_wars)
        rows = []
        for war in my_wars[:MAX_WARS_SHOWN]:
            my_principal = coal.side_principal(war, coalitions, user_id)
            opponent_id = (str(war.get("defender_id"))
                           if my_principal == str(war.get("attacker_id"))
                           else str(war.get("attacker_id")))
            sides = coal.war_sides(war, coalitions)
            opponent_civ = self.db.get_civilization(opponent_id) or {}
            my_civ = self.db.get_civilization(user_id) or {}
            score = war_score.war_score_for(self.db, war)
            points = (score or {}).get("points") or {}
            my_points = sum(points.get(uid, 0)
                            for uid in sides.get(my_principal, []))
            opp_points = sum(points.get(uid, 0)
                             for uid in sides.get(opponent_id, []))
            lead = my_points - opp_points
            opp_gold = (opponent_civ.get("resources") or {}).get("gold", 0)
            my_gold = (my_civ.get("resources") or {}).get("gold", 0)
            tribute = war_score.suggested_tribute(lead, opp_gold)
            goodwill = min(war_score.GOODWILL_MAX,
                           war_score.suggested_tribute(-lead, my_gold))
            rows.append({
                "war": war,
                "opponent_id": opponent_id,
                "opponent_name": opponent_civ.get("name") or "Unknown",
                "opponent_username": opponent_civ.get("discord_username"),
                "my_name": my_civ.get("name") or "Unknown",
                "score": score,
                "score_text": f"{my_points}–{opp_points}",
                "lead": lead,
                "suggested_tribute": tribute,
                "suggested_goodwill": goodwill,
                "is_principal": user_id in (
                    str(war.get("attacker_id")),
                    str(war.get("defender_id"))),
                "my_side_size": len(sides.get(my_principal, [])),
                "opp_side_size": len(sides.get(opponent_id, [])),
                "coalition_members": [
                    uid for uid in sides.get(my_principal, [])
                    if uid != my_principal],
            })
        return rows

    # ---------------------------------------------------------- commands
    @commands.hybrid_command(name="wars")
    @app_commands.describe(
        amount="Optional gold amount for Offer Peace / Demand Tribute "
               "(defaults to the suggested amount)")
    async def wars(self, ctx, amount: Optional[int] = None):
        """Your active wars, war score, and peace-offer buttons."""
        user_id = str(ctx.author.id)
        if amount is not None and not (
                war_score.TRIBUTE_MIN <= amount
                <= max(war_score.TRIBUTE_MAX, war_score.GOODWILL_MAX)):
            await self._respond(
                ctx, content=f"❌ Amount must be "
                f"{war_score.TRIBUTE_MIN:,}–"
                f"{max(war_score.TRIBUTE_MAX, war_score.GOODWILL_MAX):,} "
                f"gold. Usage: `.wars [amount]` — e.g. `.wars 500`, or "
                f"`.wars` alone for the suggested amount.")
            return
        my_civ = await asyncio.to_thread(self.db.get_civilization, user_id)
        if not my_civ:
            await self._respond(
                ctx, content="❌ You need a civilization first! Use `.start`")
            return
        rows, incoming = await asyncio.to_thread(
            lambda: (self._war_rows(user_id),
                     [o for o in war_score.pending_offers_for(self.db, user_id)
                      if str(o.get("receiver_id")) == user_id]))
        if not rows and not incoming:
            await self._respond(
                ctx, content=f"🕊️ **{my_civ.get('name')}** is not at war "
                             f"with anyone. Declare one with "
                             f"`.declare @user`, or offer peace in a war "
                             f"with `.peace @user`.")
            return

        embed = discord.Embed(title="⚔️ Your Wars",
                              color=discord.Color.red())
        for row in rows:
            score = row["score"]
            if score is None:
                score_line = "War score: no battles recorded yet"
            elif score.get("estimated"):
                score_line = (f"War score (estimated from territory "
                              f"history): **{row['score_text']}**")
            else:
                score_line = (f"War score: **{row['score_text']}** "
                              f"({score['battles']} battle(s) recorded)")
            if row["lead"] > 0:
                verdict = f"You're winning by {row['lead']}."
            elif row["lead"] < 0:
                verdict = f"You're losing by {-row['lead']}."
            else:
                verdict = "Dead even."
            vs_name = row["opponent_name"] + (
                f" (@{row['opponent_username']})"
                if row.get("opponent_username") else "")
            coalition_line = ""
            if row.get("my_side_size", 1) > 1 or \
                    row.get("opp_side_size", 1) > 1:
                coalition_line = (
                    f"\n⚔️ Coalition war: {row['my_side_size']} vs "
                    f"{row['opp_side_size']} nations"
                    + ("" if row.get("is_principal") else
                       " — you joined as co-belligerent; separate "
                       "peace is `.coalition leave`"))
            embed.add_field(
                name=(f"⚔️ {row['war'].get('war_name') or 'The War'}"
                      f" — vs {vs_name}"),
                value=(f"{score_line} — {verdict}{coalition_line}\n"
                       f"Suggested tribute: "
                       f"**{row['suggested_tribute']:,} gold** · "
                       f"goodwill offer: "
                       f"**{row['suggested_goodwill']:,} gold** · "
                       f"watch: `.warpreview {row['war'].get('id')}`"),
                inline=False)
        if incoming:
            offer = incoming[-1]
            depth = offer.get("war_depth") or {}
            offerer_civ = await asyncio.to_thread(
                self.db.get_civilization, str(offer.get("offerer_id")))
            embed.add_field(
                name="📥 Incoming peace offer",
                value=offer_terms_text(
                    depth.get("kind", "white"), depth.get("amount", 0),
                    (offerer_civ or {}).get("name") or "Unknown",
                    "You"),
                inline=False)
        embed.set_footer(
            text="Offer Peace = you pay goodwill · Demand Tribute = they "
                 "pay you · White Peace = no payment. "
                 "Use `.wars <amount>` to set your own amount.")
        view = WarsView(self, ctx.author.id, rows,
                        amount_override=amount,
                        incoming_offer=incoming[-1] if incoming else None)
        message = await self._respond(ctx, embed=embed, view=view)
        view.message = message

    @commands.hybrid_command(name="lastbattle")
    async def lastbattle(self, ctx):
        """Battle report image of your most recent recorded battle."""
        if not await asyncio.to_thread(
                self.db.get_civilization, str(ctx.author.id)):
            await self._respond(
                ctx, content="❌ You need a civilization first! Use `.start`")
            return
        battle = await asyncio.to_thread(
            war_score.latest_battle, self.db, str(ctx.author.id))
        if not battle:
            await self._respond(
                ctx, content="📭 No recorded battles yet — fight one with "
                             "`.attack @user` and the report will land here.")
            return
        file = await asyncio.to_thread(
            battle_report_file,
            attacker_name=battle.get("attacker_name"),
            defender_name=battle.get("defender_name"),
            attacker_forces=battle.get("attacker_forces"),
            defender_forces=battle.get("defender_forces"),
            attacker_losses=battle.get("attacker_losses"),
            defender_losses=battle.get("defender_losses"),
            outcome=battle.get("outcome"),
            territory=battle.get("territory"),
            war_score_delta=battle.get("war_score_delta"),
            spoils=battle.get("spoils"),
            battle_kind=battle.get("battle_kind"),
            level=battle.get("level"))
        await self._respond(ctx, content="⚔️ Your last recorded battle:",
                            file=file)

    # ----------------------------------------------------- offer flow
    async def send_peace_offer(self, interaction, row, kind,
                               amount_override=None):
        user_id = str(interaction.user.id)
        if kind == "tribute":
            amount = amount_override or row["suggested_tribute"]
        elif kind == "offer":
            amount = amount_override or row["suggested_goodwill"]
        else:
            amount = 0
        result = await asyncio.to_thread(
            war_score.create_peace_offer, self.db, user_id,
            row["opponent_id"], kind, amount)
        if result.get("status") != "ok":
            text = ERROR_TEXT.get(result.get("reason"), ERROR_TEXT["failed"])
            if result.get("max") is not None:
                text += (f" (allowed: {war_score.TRIBUTE_MIN:,}–"
                         f"{result['max']:,} gold)")
            await interaction.response.send_message(text, ephemeral=True)
            return

        offer_id = result["offer_id"]
        terms = offer_terms_text(kind, amount, row["my_name"],
                                 row["opponent_name"])
        embed = discord.Embed(
            title="🕊️ Peace Offer",
            description=(f"**{row['my_name']}** proposes peace to "
                         f"**{row['opponent_name']}**.\n{terms}\n"
                         f"Both nations gain +{war_score.PEACE_HAPPINESS} "
                         f"happiness if accepted."),
            color=discord.Color.green())
        embed.set_footer(text=f"Offer ID: {offer_id} · "
                              f"buttons expire in 30 minutes; "
                              f"`.wars` re-surfaces pending offers.")

        async def on_accept(_interaction):
            return await self._decide_text(offer_id, row["opponent_id"],
                                           accept=True)

        async def on_decline(_interaction):
            return await self._decide_text(offer_id, row["opponent_id"],
                                           accept=False)

        view = ProposalView(int(row["opponent_id"]), on_accept, on_decline,
                            timeout=1800)
        await interaction.response.send_message(
            "🕊️ Peace offer sent — waiting for their decision.",
            ephemeral=True)
        channel = interaction.channel
        message = await channel.send(
            content=f"<@{row['opponent_id']}> 🕊️ Peace offer received!",
            embed=embed, view=view)
        view.message = message
        try:
            user = None
            if hasattr(self.bot, "get_user"):
                user = self.bot.get_user(int(row["opponent_id"]))
            if user is None and hasattr(self.bot, "fetch_user"):
                user = await self.bot.fetch_user(int(row["opponent_id"]))
            if user is not None:
                await user.send(
                    f"🕊️ **{row['my_name']}** sent **{row['opponent_name']}** "
                    f"a peace offer: {terms} Decide with the buttons in "
                    f"the server or `.wars` (30-minute buttons; the offer "
                    f"itself stays pending in `.wars`).")
        except Exception:
            pass  # DMs closed: channel ping above still lands.

    async def _decide_text(self, offer_id, receiver_id, accept):
        fn = (war_score.accept_peace_offer if accept
              else war_score.decline_peace_offer)
        result = await asyncio.to_thread(fn, self.db, offer_id, receiver_id)
        if result.get("status") == "accepted":
            if result.get("amount"):
                return (f"🕊️ **Peace accepted!** "
                        f"{result['amount']:,} gold tribute paid, "
                        f"the war is over, both nations gain "
                        f"+{war_score.PEACE_HAPPINESS} happiness.")
            return (f"🕊️ **Peace accepted!** The war is over, both "
                    f"nations gain +{war_score.PEACE_HAPPINESS} happiness.")
        if result.get("status") == "declined":
            return "❌ **Peace offer declined.** The war continues."
        return ERROR_TEXT.get(result.get("reason"), ERROR_TEXT["failed"])

    async def decide_from_view(self, interaction, view, offer_id, accept):
        text = await self._decide_text(offer_id, str(interaction.user.id),
                                       accept)
        view.disable_all()
        await interaction.response.edit_message(content=text, view=view)
        view.stop()

    # ----------------------------------------------------- .warpreview
    WARPREVIEW_COOLDOWN_SECONDS = 30

    def _side_names(self, war):
        """[[principal, *coalition member names], [same]] for a war."""
        from bot import coalition as coal
        coalitions = coal._all_coalitions(self.db)
        sides = coal.war_sides(war, coalitions)
        out = []
        for principal in (str(war.get("attacker_id")),
                          str(war.get("defender_id"))):
            names = []
            for uid in sides.get(principal, [principal]):
                civ = self.db.get_civilization(uid) or {}
                names.append(civ.get("name") or "Unknown")
            out.append(names)
        return out

    def _war_label(self, war):
        from bot import war_names
        status = "🔥" if war.get("result") == "ongoing" else "🏁"
        sides = self._side_names(war)
        return (f"{status} {war_names.war_display_name(self.db, war)}"
                f" — {' + '.join(sides[0])} vs "
                f"{' + '.join(sides[1])}")

    def _resolve_war(self, query):
        """Sync: war doc by id, nation name, or participant mention/id.
        Returns (war, error_text)."""
        import re as _re
        from bot import war_preview
        wars = war_preview.list_wars(self.db, limit=100)
        if not wars:
            return None, None
        query = (query or "").strip()
        for war in wars:
            if str(war.get("id")) == query:
                return war, None
        mention = _re.search(r"<@!?(\d+)>", query)
        uid = mention.group(1) if mention else (
            query if query.isdigit() else None)
        if uid:
            from bot import coalition as coal
            coalitions = coal.active_coalitions(self.db)
            for war in wars:
                if coal.side_principal(war, coalitions, uid):
                    return war, None
            return None, (f"❌ <@{uid}> isn't in any war I can find. "
                          f"`.warpreview` lists all wars.")
        # War name (exact/partial, "The" optional).
        def _norm(text):
            text = str(text or "").strip().lower()
            return text[4:] if text.startswith("the ") else text
        q = _norm(query)
        named = [w for w in wars
                 if _norm(w.get("war_name")) == q]
        if not named:
            named = [w for w in wars
                     if q and q in _norm(w.get("war_name"))]
        if len(named) == 1:
            return named[0], None
        if len(named) > 1:
            names = ", ".join(f"**{w.get('war_name')}**"
                              for w in named[:5])
            return None, (f"❌ Several wars match **{query}**: "
                          f"{names}. Use the exact war name, a war "
                          f"ID from `.warpreview`, or `@player`.")
        # Nation name (exact, then unique partial).
        civs = self.db.get_all_civilizations() or []
        exact = [c for c in civs
                 if str(c.get("name", "")).lower() == query.lower()]
        partial = [c for c in civs
                   if query.lower() in str(c.get("name", "")).lower()]
        found = exact or (partial if len(partial) == 1 else [])
        if len(found) == 1:
            return self._resolve_war(str(found[0].get("user_id")))
        if len(partial) > 1:
            names = ", ".join(f"**{c.get('name')}**"
                              for c in partial[:5])
            return None, (f"❌ Several nations match **{query}**: "
                          f"{names}. Use the exact name, a war ID "
                          f"from `.warpreview`, or `@player`.")
        return None, (f"❌ No war found for **{query}**. "
                      f"`.warpreview` lists every war to pick from.")

    async def _send_warpreview(self, ctx, war):
        """Render (cached, in thread) + send the animated GIF."""
        import hashlib
        import io as _io
        import json as _json
        import time as _time
        from bot import war_preview
        user_id = str(ctx.author.id)
        now = _time.monotonic()
        last = self._warpreview_cooldowns.get(user_id, 0)
        remaining = int(self.WARPREVIEW_COOLDOWN_SECONDS
                        - (now - last))
        if remaining > 0:
            await self._respond(
                ctx, content=f"⌛ War previews take a moment to "
                             f"render — try again in {remaining}s.")
            return
        self._warpreview_cooldowns[user_id] = now
        data = await asyncio.to_thread(
            war_preview.assemble_preview_data, self.db, war)
        cache_key = hashlib.md5(_json.dumps(
            data, sort_keys=True, default=str).encode()).hexdigest()
        gif = self._warpreview_cache.get(cache_key)
        if gif is None:
            gif = await asyncio.to_thread(
                war_preview.render_war_preview_gif, data)
            if len(self._warpreview_cache) >= 8:
                self._warpreview_cache.pop(
                    next(iter(self._warpreview_cache)), None)
            self._warpreview_cache[cache_key] = gif
        sides = data.get("sides") or []
        names = [str((s.get("principal") or {}).get("name")
                     or "Unknown") for s in sides]
        points = [int(s.get("points") or 0) for s in sides]
        side_labels = []
        for side in sides:
            participants = [side.get("principal") or {}] + \
                list(side.get("members") or [])
            side_labels.append(" + ".join(
                str(p.get("name") or "Unknown")
                for p in participants))
        coalition_bits = []
        if data.get("battles_log"):
            kind = (f"🎬 Battle replay — "
                    f"{len(data['battles_log'])} recorded battle(s)")
        else:
            kind = "🎬 Live preview — current state, no recorded " \
                   "battles yet"
        caption = (
            f"⚔️ **{data.get('war_name') or 'The War'}** — "
            f"{side_labels[0]} vs {side_labels[1]} · score "
            f"**{points[0]}-{points[1]}**"
            + f"\n{kind} · war `{data.get('war_id')}` · "
              f"`.coalition` to join an ally's war")
        file = discord.File(_io.BytesIO(gif),
                            filename="warpreview.gif")
        await self._respond(ctx, content=caption, file=file)

    @commands.hybrid_command(name="warpreview")
    @app_commands.describe(
        query="War ID, nation name, or @player (empty = pick from "
              "all wars)")
    async def warpreview(self, ctx, *, query: Optional[str] = None):
        """Animated GIF preview of any war: flags, map, score."""
        from bot import war_preview
        from bot.views import AuthorOnlyView
        if query and query.strip():
            war, error = await asyncio.to_thread(
                self._resolve_war, query)
            if error:
                await self._respond(ctx, content=error)
                return
            if war is None:
                await self._respond(
                    ctx, content="🕊️ No wars in the database yet — "
                                 "declare one with `.declare @user`, "
                                 "then `.warpreview` will animate it.")
                return
            await self._send_warpreview(ctx, war)
            return
        wars = await asyncio.to_thread(
            war_preview.list_wars, self.db, 25)
        if not wars:
            await self._respond(
                ctx, content="🕊️ No wars in the database yet — "
                             "declare one with `.declare @user`, "
                             "then `.warpreview` will animate it. "
                             "Allies can pile in with `.coalition`.")
            return
        labels = await asyncio.to_thread(
            lambda: [self._war_label(w) for w in wars])
        embed = discord.Embed(
            title="🎬 War Preview",
            description="Pick a war to watch it animated — flags, "
                        "territory, battle flashes and score.",
            color=discord.Color.red())
        for war, label in list(zip(wars, labels))[:10]:
            embed.add_field(
                name=label,
                value=f"`.warpreview {war.get('id')}`",
                inline=False)
        cog = self

        class WarPickView(AuthorOnlyView):
            def __init__(self):
                super().__init__(ctx.author.id, timeout=180)
                select = discord.ui.Select(
                    placeholder="Choose a war…",
                    options=[
                        discord.SelectOption(
                            label=label[:100], value=str(i),
                            description=(
                                "Ongoing" if w.get("result")
                                == "ongoing"
                                else f"Ended ({w.get('result')})"
                            )[:100])
                        for i, (w, label) in enumerate(
                            zip(wars, labels))])
                select.callback = self._on_pick
                self.add_item(select)

            async def _on_pick(self, interaction):
                war = wars[int(interaction.data["values"][0])]
                await interaction.response.defer()
                await cog._send_warpreview(ctx, war)

        view = WarPickView()
        view.message = await self._respond(ctx, embed=embed, view=view)

    @commands.hybrid_command(name="warname")
    @app_commands.describe(
        name="New name for your active war (principals/admins only)")
    async def warname(self, ctx, *, name: Optional[str] = None):
        """Rename your active war (war principals or bot admins)."""
        from bot import war_names
        from bot.commands.admin import is_bot_admin
        user_id = str(ctx.author.id)
        wars = await asyncio.to_thread(
            war_names.ensure_war_names, self.db)
        mine = [w for w in wars if w.get("result") == "ongoing"
                and user_id in (str(w.get("attacker_id")),
                                str(w.get("defender_id")))]
        if not mine and await is_bot_admin(self.bot, ctx.author):
            mine = [w for w in wars if w.get("result") == "ongoing"]
        if not mine:
            await self._respond(
                ctx, content="❌ You're not a principal in any "
                             "active war, so there's no war to "
                             "rename. `.wars` lists your wars.")
            return
        war = mine[-1]
        if not name or not name.strip():
            await self._respond(
                ctx, content=f"⚔️ Your war is **{war.get('war_name')}**"
                             f". Rename it with `.warname <name>` "
                             f"(max 64 characters).")
            return
        name = name.strip()
        if len(name) > 64 or any(ord(ch) < 32 for ch in name):
            await self._respond(
                ctx, content="❌ War names must be 64 characters or "
                             "fewer, with no control characters.")
            return
        if not await asyncio.to_thread(
                self.db.rename_war, war.get("id"), name):
            await self._respond(
                ctx, content="❌ Renaming failed — try again.")
            return
        await self._respond(
            ctx, content=f"⚔️ **{war.get('war_name')}** is now "
                         f"**{name}**.")


async def setup(bot):
    await bot.add_cog(WarDepthCog(bot))
