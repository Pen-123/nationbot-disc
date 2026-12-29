"""Loan cog: .loan / .loans with buttons."""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import loans as _loans
from bot.commands.living_economy import _amount, _resolve_nation
from bot.utils import create_embed
from bot.views import AuthorOnlyView

HELP = ("`.loan offer <nation> <amount> [days] [interest%]` · "
        "`.loan un <amount> [days≤3]` (max 500k) · "
        "`.loan repay [amount]` · `.loans` ledger")


class OfferView(AuthorOnlyView):
    """Borrower accepts/rejects a player loan offer."""

    def __init__(self, cog, borrower_id, offer):
        super().__init__(borrower_id, timeout=86400)
        self.cog, self.offer = cog, offer

    async def _respond(self, interaction, accept):
        if not await self.begin(interaction):
            return
        try:
            result = await asyncio.to_thread(
                _loans.respond_offer, self.cog.db,
                str(interaction.user.id), self.offer["id"], accept)
            if result.get("status") == "ok":
                loan = result["loan"]
                text = (f"✅ Loan accepted! +{loan['amount']:,}g, "
                        f"owe **{loan['owed']:,}g** by "
                        f"{loan['due_at'][:10]}. `.loan repay`")
            elif result.get("status") == "rejected":
                text = "🚫 Loan offer rejected."
            else:
                text = f"❌ {result.get('reason', 'failed')} — nothing moved."
            await interaction.response.edit_message(
                content=text, embed=None, view=None)
        finally:
            self.end()

    @discord.ui.button(label="✅ Accept loan", style=discord.ButtonStyle.green)
    async def accept(self, interaction, button):
        await self._respond(interaction, True)

    @discord.ui.button(label="🚫 Reject", style=discord.ButtonStyle.red)
    async def reject(self, interaction, button):
        await self._respond(interaction, False)


class LoansView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog

    @discord.ui.button(label="💸 Repay all I can", style=discord.ButtonStyle.green)
    async def repay(self, interaction, button):
        if not await self.begin(interaction):
            return
        try:
            r = await asyncio.to_thread(
                _loans.repay, self.cog.db, str(interaction.user.id))
            text = (f"✅ Paid {r['paid']:,}g, still owe {r['owed']:,}g"
                    if r.get("status") == "ok"
                    else f"❌ {r.get('reason')}")
            await interaction.response.send_message(text, ephemeral=True)
        finally:
            self.end()

    @discord.ui.button(label="🔄 Refresh", style=discord.ButtonStyle.grey)
    async def refresh(self, interaction, button):
        embed = await self.cog._ledger_embed(str(interaction.user.id))
        await interaction.response.edit_message(embed=embed, view=self)


class LoansCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def _ledger_embed(self, uid):
        await asyncio.to_thread(_loans.settle_defaults, self.db, uid)
        civ = await asyncio.to_thread(self.db.get_civilization, uid) or {}
        embed = create_embed(
            "🏦 Loans",
            f"Credit score **{_loans.credit_score(civ)}** · "
            f"{_loans.loans_line(civ)}")
        for x in _loans.loans_of(civ)[:10]:
            flag = " 🚨DEFAULTED" if x.get("defaulted") else ""
            embed.add_field(
                name=f"Owe {x.get('lender_name') or x.get('lender')}{flag}",
                value=f"{int(x.get('owed',0)):,}g due {str(x.get('due_at'))[:10]}",
                inline=True)
        for x in _loans.loans_out_of(civ)[:10]:
            embed.add_field(
                name="💰 Lent out",
                value=f"{int(x.get('owed',0)):,}g due {str(x.get('due_at'))[:10]}",
                inline=True)
        for o in _loans.offers_of(civ)[:5]:
            embed.add_field(
                name=f"📩 Offer from {o.get('lender_name')}",
                value=f"{o['amount']:,}g, owe {o['owed']:,}g in {o['days']}d",
                inline=True)
        embed.set_footer(text=HELP)
        return embed

    @commands.hybrid_command(name="loans", description="Loan ledger + credit score")
    async def loans_cmd(self, ctx):
        view = LoansView(self, ctx.author.id)
        msg = await ctx.send(
            embed=await self._ledger_embed(str(ctx.author.id)), view=view)
        view.message = msg

    @commands.hybrid_command(
        name="loan",
        description="Loans: offer/un/repay (UN max 500k, 3 days)")
    @app_commands.describe(query="offer <nation> <amount> [days] [interest%] · un <amount> [days] · repay [amount]")
    async def loan(self, ctx, *, query: Optional[str] = None):
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()
        if action == "un":
            parts = rest.split()
            amount = _amount(parts[0]) if parts else None
            days = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 3
            if amount is None:
                await ctx.send(f"🏦 Usage: `.loan un <amount> [days]` — {HELP}")
                return
            r = await asyncio.to_thread(_loans.un_loan, self.db, uid, amount, days)
            if r.get("status") == "ok":
                loan = r["loan"]
                await ctx.send(
                    f"🏦 **United Nationbots** lent you {loan['amount']:,}g! "
                    f"Owe **{loan['owed']:,}g** ({loan['interest']}%) by "
                    f"{loan['due_at'][:10]}. Default = garnish + sanctions. "
                    f"`.loan repay`")
            else:
                why = {"un_active": "you already have an active UN "
                       "loan (one at a time, 500k total) — "
                       "`.loan repay` first",
                       "in_default": "you are in UN default — "
                       "repay before borrowing again"}.get(
                           r.get("reason"), r.get("reason"))
                await ctx.send(f"❌ UN loan refused: {why} "
                               f"(max 500,000, term ≤3 days)")
            return
        if action == "repay":
            amount = _amount(rest) if rest else None
            r = await asyncio.to_thread(_loans.repay, self.db, uid, amount)
            if r.get("status") == "ok":
                await ctx.send(f"✅ Paid {r['paid']:,}g "
                               f"({r['cleared']} loan(s) cleared), "
                               f"still owe {r['owed']:,}g.")
            else:
                await ctx.send(f"❌ Repay failed: {r.get('reason')} "
                               f"(gold {r.get('gold',0):,}, owed {r.get('owed',0):,})")
            return
        if action == "offer":
            # offer <nation...> <amount> [days] [interest]
            parts = rest.split()
            nums = []
            while parts and (_amount(parts[-1]) is not None):
                nums.insert(0, _amount(parts.pop()))
            if not parts or not nums:
                await ctx.send(f"🏦 Usage: {HELP}")
                return
            amount = nums[0]
            days = nums[1] if len(nums) > 1 else 7
            interest = nums[2] if len(nums) > 2 else _loans.DEFAULT_INTEREST
            target = await asyncio.to_thread(
                _resolve_nation, self.db, " ".join(parts), uid)
            if not target:
                await ctx.send("❌ No nation by that name — check `.bots`.")
                return
            borrower_id = str(target["user_id"])
            r = await asyncio.to_thread(
                _loans.offer_loan, self.db, uid, borrower_id,
                amount, days, interest)
            if r.get("status") != "ok":
                await ctx.send(f"❌ Offer failed: {r.get('reason')} "
                               f"(you have {r.get('gold',0):,}g)")
                return
            offer = r["offer"]
            embed = create_embed(
                "🏦 Loan offer",
                f"**{target.get('name')}**: borrow {amount:,}g, repay "
                f"**{offer['owed']:,}g** in {days} day(s) "
                f"({interest}% interest). Default = grievance + "
                f"credit hit. War on your lender = debt betrayal 💀")
            view = None
            if borrower_id.isdigit():
                view = OfferView(self, int(borrower_id), offer)
            msg = await ctx.send(
                content=(f"<@{borrower_id}>" if borrower_id.isdigit() else ""),
                embed=embed, view=view)
            if view:
                view.message = msg
            return
        view = LoansView(self, ctx.author.id)
        msg = await ctx.send(embed=await self._ledger_embed(uid), view=view)
        view.message = msg
