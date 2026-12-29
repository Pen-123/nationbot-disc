"""Nationsbank cog: .bank / .card with buttons + card visual."""
import asyncio
import io
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import bank as _bank
from bot.commands.living_economy import _amount
from bot.loans import credit_score
from bot.utils import create_embed
from bot.views import AuthorOnlyView

HELP = ("`.bank deposit/withdraw <amt|all>` · `.bank card` buy/upgrade · "
        "`.bank spend <amt>` supplies on credit · `.bank pay [amt]` · "
        "tiers by net wealth (minus debt)+credit: Normal/Gold/Premium/Max/Black")


class BankView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog

    async def _act(self, interaction, fn, *args):
        if not await self.begin(interaction):
            return
        try:
            r = await asyncio.to_thread(
                fn, self.cog.db, str(interaction.user.id), *args)
            await interaction.response.send_message(
                self.cog._result_text(r), ephemeral=True)
            embed, file = await self.cog._embed(str(interaction.user.id))
            await interaction.message.edit(
                embed=embed, view=self,
                attachments=[file] if file else [])
        finally:
            self.end()

    @discord.ui.select(placeholder="💳 Pick card tier (fee vs breakeven)",
                       options=[
                           discord.SelectOption(
                               label=t[1], value=t[0],
                               description=f"fee {t[5]:,} + {t[5]//10:,}/stmt · "
                               f"{t[4]}% back · breakeven "
                               f"{_bank.breakeven_spend(t):,} spend/stmt")
                           for t in _bank.TIERS])
    async def pick_tier(self, interaction, select):
        await self._act(interaction, _bank.apply_card, select.values[0])

    @discord.ui.button(label="🛒 Spend 1,000", style=discord.ButtonStyle.blurple)
    async def spend(self, interaction, button):
        await self._act(interaction, _bank.card_spend, 1000)

    @discord.ui.button(label="💸 Pay card", style=discord.ButtonStyle.green)
    async def pay(self, interaction, button):
        await self._act(interaction, _bank.pay_card)

    @discord.ui.button(label="🏦 Deposit all", style=discord.ButtonStyle.grey)
    async def dep(self, interaction, button):
        await self._act(interaction, _bank.deposit, None)

    @discord.ui.button(label="🔄 Refresh", style=discord.ButtonStyle.grey)
    async def refresh(self, interaction, button):
        embed, file = await self.cog._embed(str(interaction.user.id))
        await interaction.response.edit_message(
            embed=embed, view=self, attachments=[file] if file else [])


class BankCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    def _result_text(self, r):
        if r.get("status") != "ok":
            return (f"❌ {r.get('reason')} "
                    f"{ {k: v for k, v in r.items() if k not in ('status', 'reason')} }")
        bits = []
        if "tier" in r:
            bits.append(f"💳 **{r['tier']}** limit {r['limit']:,}g, "
                        f"{r['cashback_pct']}% gold-back, fee {r['fee']:,}g")
        if "spent" in r:
            bits.append(f"🛒 Charged {r['spent']:,}g → +{r['food']:,} food, "
                        f"gold-back **+{r['cashback']:,}g**, "
                        f"owe {r['owed']:,}/{r['limit']:,}g")
        if "paid" in r:
            bits.append(f"✅ Paid {r['paid']:,}g, owe {r['owed']:,}g")
        if "deposited" in r:
            bits.append(f"🏦 Deposited {r['deposited']:,}g, "
                        f"balance {r['balance']:,}g")
        if "withdrew" in r:
            bits.append(f"🏦 Withdrew {r['withdrew']:,}g, "
                        f"balance {r['balance']:,}g")
        if r.get("late"):
            bits.append("🚨 Late statement: 10% interest + credit hit, "
                        "card frozen until paid")
        return "\n".join(bits) or "✅ Done"

    async def _embed(self, uid):
        await asyncio.to_thread(_bank.settle, self.db, uid)
        civ = await asyncio.to_thread(self.db.get_civilization, uid) or {}
        b, card = _bank.bank_of(civ), _bank.card_of(civ)
        elig = _bank.eligible_tier(civ)
        embed = create_embed(
            "🏦 Nationsbank",
            f"Balance **{int(b['balance']):,}g** (0.2%/day interest) · "
            f"credit score **{credit_score(civ)}** · "
            f"net wealth {_bank.wealth(civ):,}g (after debt)\n"
            f"Eligible tier: **{elig[1]}** "
            f"(limit {elig[3]:,}g, {elig[4]}% gold-back, "
            f"fee {elig[5]:,}g + {elig[5]//10:,}/statement)")
        for t in _bank.TIERS:
            embed.add_field(
                name=t[1], inline=True,
                value=f"wealth {t[2]:,}+ · score {t[6]}+\n"
                      f"limit {t[3]:,}g · {t[4]}% back\n"
                      f"fee {t[5]:,}g + {t[5]//10:,}/stmt\n"
                      f"breakeven {_bank.breakeven_spend(t):,} spend/stmt")
        file = None
        if card:
            t = _bank.tier(card.get("tier"))
            embed.add_field(
                name=f"💳 Your {t[1]}",
                value=f"Owe **{int(card.get('balance',0)):,}g** / "
                      f"{t[3]:,}g · gold-back earned "
                      f"{int(card.get('cashback_total',0)):,}g "
                      f"(cap {_bank.cashback_cap(t):,}/statement)\n"
                      f"Statement due: "
                      f"{str(card.get('statement_due_at') or '—')[:10]}"
                      + (" · 🚨 FROZEN (late)" if card.get("frozen") else ""),
                inline=False)
            png = await asyncio.to_thread(_bank.render_card_png, civ)
            file = discord.File(io.BytesIO(png), "nationsbank-card.png")
            embed.set_image(url="attachment://nationsbank-card.png")
        embed.set_footer(text=HELP)
        return embed, file

    @commands.hybrid_command(
        name="bank",
        description="Nationsbank: account, credit card tiers, gold-back")
    @app_commands.describe(
        query="deposit/withdraw/spend/pay <amount> · card (buy/upgrade)")
    async def bank_cmd(self, ctx, *, query: Optional[str] = None):
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()
        amount = None if rest.lower() in ("", "all") else _amount(rest)
        if action in ("deposit", "dep"):
            r = await asyncio.to_thread(_bank.deposit, self.db, uid, amount)
            await ctx.send(self._result_text(r))
            return
        if action in ("withdraw", "with"):
            r = await asyncio.to_thread(_bank.withdraw, self.db, uid, amount)
            await ctx.send(self._result_text(r))
            return
        if action in ("card", "apply", "upgrade", "buy"):
            want = rest.lower().replace("nationsbank ", "") or None
            r = await asyncio.to_thread(
                _bank.apply_card, self.db, uid, want)
            await ctx.send(self._result_text(r))
            if r.get("status") != "ok":
                return
        elif action == "spend":
            if amount is None:
                await ctx.send(f"💳 Usage: `.bank spend <amount>` — {HELP}")
                return
            r = await asyncio.to_thread(_bank.card_spend, self.db, uid, amount)
            await ctx.send(self._result_text(r))
            return
        elif action == "pay":
            r = await asyncio.to_thread(_bank.pay_card, self.db, uid, amount)
            await ctx.send(self._result_text(r))
            return
        embed, file = await self._embed(uid)
        view = BankView(self, ctx.author.id)
        msg = await ctx.send(embed=embed, view=view, file=file)
        view.message = msg
