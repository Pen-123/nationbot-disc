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
        """Sync: active wars + names + score + suggested amounts."""
        rows = []
        for war in war_score.ongoing_wars_for(self.db, user_id)[:MAX_WARS_SHOWN]:
            opponent_id = _opponent(war, user_id)
            opponent_civ = self.db.get_civilization(opponent_id) or {}
            my_civ = self.db.get_civilization(user_id) or {}
            score = war_score.war_score_for(self.db, war)
            points = (score or {}).get("points") or {}
            my_points = points.get(str(user_id), 0)
            opp_points = points.get(opponent_id, 0)
            lead = war_score.score_lead(score, user_id, opponent_id)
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
            embed.add_field(
                name=f"vs {vs_name}",
                value=(f"{score_line} — {verdict}\n"
                       f"Suggested tribute: "
                       f"**{row['suggested_tribute']:,} gold** · "
                       f"goodwill offer: "
                       f"**{row['suggested_goodwill']:,} gold**"),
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


async def setup(bot):
    await bot.add_cog(WarDepthCog(bot))
