"""Embed buttons for the living-economy suite (.market etc).

Owner-only (AuthorOnlyView), 3-minute timeout, double-click guard
via begin()/end() so a mashed Buy button can't double-charge.
Views call back into LivingEconomyCog helpers for embed/text
building; all spends stay in bot/living_economy.py (atomic).
"""
import asyncio

import discord

from bot import living_economy as _le
from bot.utils import create_embed
from bot.views import AuthorOnlyView

AMOUNTS = (10, 50, 100, 500, 1000)


def _btn(label, style=discord.ButtonStyle.secondary, row=2,
         emoji=None, disabled=False):
    return discord.ui.Button(label=label, style=style, row=row,
                             emoji=emoji, disabled=disabled)


class _Guarded(AuthorOnlyView):
    async def _run(self, interaction, coro_fn):
        if not await self.begin(interaction):
            return
        try:
            await interaction.response.defer()
            await coro_fn(interaction)
        finally:
            self.end()


class MarketView(_Guarded):
    """Watchlist select + amount picker + Buy/Sell/range/refresh."""

    def __init__(self, cog, author_id, rows, selected=None,
                 amount=100, range_label="1D"):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.rows = rows or []
        self.selected = selected or (
            self.rows[0].get("ticker") if self.rows else None)
        self.amount = amount
        self.range_label = range_label
        self._build()

    def _build(self):
        self.clear_items()
        if self.rows:
            select = discord.ui.Select(
                placeholder="📈 Pick a commodity / company…",
                row=0, options=[
                    discord.SelectOption(
                        label=(f"{r.get('ticker')} {r.get('name')}"
                               )[:100],
                        value=str(r.get("ticker")),
                        description=(
                            f"{float(r.get('price') or 0):,.2f} gold"
                            f" ({float(r.get('change_pct') or 0):+.2f}%)"
                        )[:100],
                        default=str(r.get("ticker")) == self.selected)
                    for r in self.rows[:25]])
            select.callback = self._pick_asset
            self.add_item(select)
        amounts = discord.ui.Select(
            placeholder=f"Amount: {self.amount:,}", row=1,
            options=[discord.SelectOption(
                label=f"{a:,}", value=str(a),
                default=a == self.amount) for a in AMOUNTS])
        amounts.callback = self._pick_amount
        self.add_item(amounts)
        for label, style, cb in (
                ("Buy", discord.ButtonStyle.success, self._buy),
                ("Sell", discord.ButtonStyle.danger, self._sell),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh),
                ("💸 Dividends", discord.ButtonStyle.primary,
                 self._dividends)):
            b = _btn(label, style, row=2)
            b.callback = cb
            self.add_item(b)
        for label in ("1D", "1W", "1M"):
            b = _btn(label, discord.ButtonStyle.primary
                     if label == self.range_label
                     else discord.ButtonStyle.secondary, row=3)
            b.callback = self._range_cb(label)
            self.add_item(b)
        b = _btn("🧺 Portfolio", row=3)
        b.callback = self._portfolio
        self.add_item(b)

    async def _show(self, interaction, note=None):
        embed, file, rows, featured = await self.cog.market_payload(
            self.uid, selected=self.selected,
            range_label=self.range_label)
        self.rows = rows
        if featured:
            self.selected = str(featured.get("ticker"))
        self._build()
        await interaction.edit_original_response(
            embed=embed, view=self,
            attachments=[file] if file else [])
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _pick_asset(self, interaction):
        self.selected = interaction.data["values"][0]
        await self._run(interaction, lambda i: self._show(i))

    async def _pick_amount(self, interaction):
        self.amount = int(interaction.data["values"][0])
        self._build()
        await interaction.response.edit_message(view=self)

    def _range_cb(self, label):
        async def cb(interaction):
            self.range_label = label
            await self._run(interaction, lambda i: self._show(i))
        return cb

    async def _refresh(self, interaction):
        await self._run(interaction, lambda i: self._show(i))

    async def _trade(self, interaction, action):
        async def go(i):
            note = await self.cog.trade_text(
                self.uid, action, self.selected, self.amount)
            await self._show(i, note=note)
        await self._run(interaction, go)

    async def _buy(self, interaction):
        await self._trade(interaction, "buy")

    async def _sell(self, interaction):
        await self._trade(interaction, "sell")

    async def _dividends(self, interaction):
        async def go(i):
            note = await self.cog.dividends_text(self.uid)
            await self._show(i, note=note)
        await self._run(interaction, go)

    async def _portfolio(self, interaction):
        async def go(i):
            overview = await asyncio.to_thread(
                _le.market_overview, self.cog.db, self.uid)
            await i.edit_original_response(
                embed=self.cog._portfolio_embed(overview),
                view=self, attachments=[])
        await self._run(interaction, go)


class PrintGoldView(_Guarded):
    """Amount buttons -> confirm step -> print once."""

    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.pending = None
        self._build()

    def _build(self):
        self.clear_items()
        if self.pending is None:
            for amount in (100, 500, 1000, 2500, 5000):
                b = _btn(f"🖨️ {amount:,}",
                         discord.ButtonStyle.primary, row=0)
                b.callback = self._pick(amount)
                self.add_item(b)
            b = _btn("🔄 Refresh", row=1)
            b.callback = self._refresh
            self.add_item(b)
        else:
            b = _btn(f"✅ Confirm print {self.pending:,}",
                     discord.ButtonStyle.danger, row=0)
            b.callback = self._confirm
            self.add_item(b)
            b = _btn("Cancel", row=0)
            b.callback = self._cancel
            self.add_item(b)

    def _pick(self, amount):
        async def cb(interaction):
            self.pending = amount
            self._build()
            embed = create_embed(
                "🖨️ Print gold?",
                f"Print **{amount:,} gold** → inflation "
                f"**+{amount / 100:.0f}%** (buys cost more, "
                "sells pay less, decays ~1%/hour, 6h cooldown).",
                discord.Color.orange())
            await interaction.response.edit_message(
                embed=embed, view=self)
        return cb

    async def _cancel(self, interaction):
        self.pending = None
        self._build()
        await interaction.response.edit_message(
            embed=await self.cog.print_status_embed(self.uid),
            view=self)

    async def _refresh(self, interaction):
        await interaction.response.edit_message(
            embed=await self.cog.print_status_embed(self.uid),
            view=self)

    async def _confirm(self, interaction):
        async def go(i):
            amount, self.pending = self.pending, None
            note = await self.cog.print_text(self.uid, amount)
            self._build()
            await i.edit_original_response(
                embed=await self.cog.print_status_embed(self.uid),
                view=self)
            await i.followup.send(note, ephemeral=True)
        await self._run(interaction, go)


class ForgeView(_Guarded):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.resource = "stone"
        self.amount = 500
        self._build()

    def _build(self):
        self.clear_items()
        sel = discord.ui.Select(
            placeholder=f"Resource: {self.resource}", row=0,
            options=[discord.SelectOption(
                label=f"{_le.EMOJI[r]} {r}", value=r,
                default=r == self.resource)
                for r in _le.RESOURCES])
        sel.callback = self._pick_resource
        self.add_item(sel)
        sel = discord.ui.Select(
            placeholder=f"Amount: {self.amount:,}", row=1,
            options=[discord.SelectOption(
                label=f"{a:,}", value=str(a),
                default=a == self.amount)
                for a in (100, 500, 1000, 5000)])
        sel.callback = self._pick_amount
        self.add_item(sel)
        for label, style, cb in (
                ("🪙 Forge", discord.ButtonStyle.danger,
                 self._forge),
                ("😏 Sell to exchange",
                 discord.ButtonStyle.success, self._sell),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = _btn(label, style, row=2)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        self._build()
        await interaction.edit_original_response(
            embed=await self.cog.forge_embed(self.uid), view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _pick_resource(self, interaction):
        self.resource = interaction.data["values"][0]
        self._build()
        await interaction.response.edit_message(view=self)

    async def _pick_amount(self, interaction):
        self.amount = int(interaction.data["values"][0])
        self._build()
        await interaction.response.edit_message(view=self)

    async def _refresh(self, interaction):
        await self._run(interaction, lambda i: self._show(i))

    async def _forge(self, interaction):
        async def go(i):
            note = await self.cog.forge_text(
                self.uid, self.resource, self.amount)
            await self._show(i, note)
        await self._run(interaction, go)

    async def _sell(self, interaction):
        async def go(i):
            note = await self.cog.forge_sell_text(
                self.uid, self.resource, self.amount)
            await self._show(i, note)
        await self._run(interaction, go)


class AppraiserView(_Guarded):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        for label, style, cb in (
                (f"🔎 Hire ({_le.APPRAISER_COST}g)",
                 discord.ButtonStyle.success, self._hire),
                ("🔎 Appraise", discord.ButtonStyle.primary,
                 self._appraise),
                ("Auto on/off", discord.ButtonStyle.secondary,
                 self._auto),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = _btn(label, style, row=0)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        await interaction.edit_original_response(
            embed=await self.cog.appraiser_embed(self.uid),
            view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _refresh(self, interaction):
        await self._run(interaction, lambda i: self._show(i))

    async def _hire(self, interaction):
        async def go(i):
            await self._show(
                i, await self.cog.appraiser_action_text(
                    self.uid, "hire"))
        await self._run(interaction, go)

    async def _auto(self, interaction):
        async def go(i):
            await self._show(
                i, await self.cog.appraiser_action_text(
                    self.uid, "toggle"))
        await self._run(interaction, go)

    async def _appraise(self, interaction):
        async def go(i):
            await self._show(
                i, await self.cog.appraise_text(self.uid))
        await self._run(interaction, go)


class FrontCompanyView(_Guarded):
    def __init__(self, cog, author_id, fronts=None):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.fronts = fronts or []
        self.selected = (self.fronts[0].get("host_name")
                         if self.fronts else None)
        self._build()

    def _build(self):
        self.clear_items()
        if self.fronts:
            sel = discord.ui.Select(
                placeholder="🕵️ Pick a front…", row=0,
                options=[discord.SelectOption(
                    label=(f"{c.get('cover_name')} "
                           f"({c.get('host_name')})")[:100],
                    value=str(c.get("host_name")),
                    default=c.get("host_name") == self.selected)
                    for c in self.fronts[:25]])
            sel.callback = self._pick
            self.add_item(sel)
        for label, style, cb in (
                ("📋 Intel reports", discord.ButtonStyle.primary,
                 self._reports),
                ("📈 IPO selected", discord.ButtonStyle.success,
                 self._ipo),
                ("🚪 Close selected", discord.ButtonStyle.danger,
                 self._close),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = _btn(label, style, row=1,
                     disabled=cb in (self._ipo, self._close)
                     and not self.fronts)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        embed, fronts = await self.cog.front_embed(self.uid)
        self.fronts = fronts
        if fronts and self.selected not in [
                c.get("host_name") for c in fronts]:
            self.selected = fronts[0].get("host_name")
        self._build()
        await interaction.edit_original_response(
            embed=embed, view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _pick(self, interaction):
        self.selected = interaction.data["values"][0]
        self._build()
        await interaction.response.edit_message(view=self)

    async def _refresh(self, interaction):
        await self._run(interaction, lambda i: self._show(i))

    async def _reports(self, interaction):
        async def go(i):
            await self._show(
                i, await self.cog.front_reports_text(self.uid))
        await self._run(interaction, go)

    async def _ipo(self, interaction):
        async def go(i):
            await self._show(i, await self.cog.front_ipo_text(
                self.uid, self.selected))
        await self._run(interaction, go)

    async def _close(self, interaction):
        async def go(i):
            await self._show(i, await self.cog.front_close_text(
                self.uid, self.selected))
        await self._run(interaction, go)


class InflationView(_Guarded):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        for label, style, cb in (
                ("🔄 Refresh", discord.ButtonStyle.primary,
                 self._refresh),
                ("🖨️ Print 500", discord.ButtonStyle.danger,
                 self._print)):
            b = _btn(label, style, row=0)
            b.callback = cb
            self.add_item(b)

    async def _refresh(self, interaction):
        async def go(i):
            await i.edit_original_response(
                embed=await self.cog.inflation_embed(self.uid),
                view=self)
        await self._run(interaction, go)

    async def _print(self, interaction):
        async def go(i):
            note = await self.cog.print_text(self.uid, 500)
            await i.edit_original_response(
                embed=await self.cog.inflation_embed(self.uid),
                view=self)
            await i.followup.send(note, ephemeral=True)
        await self._run(interaction, go)
