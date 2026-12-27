"""Marketplace cog: .market browse/list/buy/cancel/mine.

Usage:
  .market                              -> browse (paginated, select + Buy)
  .market list <resource> <amount> <price>   price = TOTAL gold for lot
  .market buy <listing_id>
  .market cancel <listing_id>
  .market mine                         -> your listings + Cancel buttons
  /market ...                          -> same, as slash subcommands

Logic, balance and the atomic transactions live in bot/market.py.

COORDINATOR INTEGRATION (this file is new; nothing else was edited):
  1. main.py:  from bot.commands.market import MarketCog
               await self.add_cog(MarketCog(self))   # after StoreCommands
  2. NAME CLASH: bot/commands/store.py already registers a hybrid
     command named 'market' (Black Market info, market_info). Remove it
     or rename it (e.g. name='marketinfo') before registering this cog,
     or discord.py raises CommandRegistrationError. Its info text is
     largely duplicated by .blackmarket's own embed.
  3. bot/database.py full_reset(): add "market_listings" and
     "market_sellers" to the collections list.
  4. bot/commands/basic.py warhelp: in the "store" category change
     "market": "Display information about the Black Market" to
     "market": "Player marketplace: .market / list / buy / cancel / mine"
     and in the FULL COMMAND LIST Store line replace .market's meaning
     (same text, new system). Optionally add "market": 0 already exists
     in bot/config.py COOLDOWNS — no change needed.
"""
import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import market
from bot.market import (EXPIRY_DAYS, MAX_ACTIVE_LISTINGS, MAX_AMOUNT,
                        MAX_UNIT_PRICE, MIN_AMOUNT, SELLABLE, TAX_RATE)
from bot.utils import create_embed, format_number
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)
PAGE_SIZE = 5

ERROR_TEXT = {
    "bad_resource": "🛒 You can list **food**, **wood** or **stone** "
                    "(gold is the currency). Example: "
                    "`.market list wood 200 400`.",
    "bad_amount": f"🛒 Amount must be {MIN_AMOUNT}–"
                  f"{format_number(MAX_AMOUNT)} units.",
    "bad_price": f"🛒 Price is the **total** gold for the lot: at least "
                 f"{market.MIN_TOTAL_PRICE} gold, at most "
                 f"{format_number(market.MAX_TOTAL_PRICE)}, and "
                 f"{market.MIN_UNIT_PRICE}–{MAX_UNIT_PRICE:g} gold/unit.",
    "no_civ": "❌ You need a civilization first! Use `.start <name>`",
    "listing_cap": f"🛒 You already have {MAX_ACTIVE_LISTINGS} active "
                   f"listings (the cap). Cancel or sell one first — "
                   f"`.market mine`.",
    "not_found": "🛒 No listing with that ID — check for typos, or "
                 "browse and use the select + Buy button with "
                 "`.market` (no ID copying needed).",
    "already_closed": "🛒 That listing is already closed (sold, "
                      "cancelled or expired). You were **not** charged.",
    "expired": "🛒 That listing had expired — the goods went back to "
               "the seller. You were **not** charged.",
    "self_buy": "🛒 That's your own listing — cancel it with "
                "`.market cancel <id>` if you want the goods back.",
    "same_union": "🛒 That seller is in your union — you already share "
                  "one stockpile.",
    "not_owner": "🛒 Only the seller can cancel that listing.",
    "failed": "❌ Something went wrong. Nothing was charged or moved.",
}


def _unit_price(listing):
    return listing["price"] / max(1, listing["amount"])


def _listing_line(listing):
    emoji = SELLABLE.get(listing["resource"], "📦")
    expires = market._parse_iso(listing.get("expires_at"))
    when = f" · expires <t:{int(expires.timestamp())}:R>" if expires else ""
    return (f"{emoji} **{format_number(listing['amount'])} "
            f"{listing['resource']}** for **{format_number(listing['price'])}"
            f" gold** ({_unit_price(listing):.2f}/unit) — "
            f"{listing.get('seller_name', 'Unknown')} · "
            f"`{listing['id']}`{when}")


class BrowseView(discord.ui.View):
    """Paginated order book.

    Who can click what: Prev/Next only the player who ran .market
    (it's their page position); the select + Buy button are usable by
    ANY viewer — that is the point of a public market board. Self-buy
    and double-buy are rejected inside the buy transaction, so a
    second clicker gets a clean ephemeral rejection, never a charge.
    """

    def __init__(self, cog, author_id, listings):
        super().__init__(timeout=300)
        self.cog = cog
        self.author_id = int(author_id)
        self.listings = listings
        self.page = 0
        self.selected_id = listings[0]["id"] if listings else None
        # Selection is per viewer: one player's select must not change
        # what another player's Buy button purchases. Buy uses the
        # clicker's own selection, defaulting to the first listing.
        self.selections = {}
        self._buying = set()
        self.message = None
        self._rebuild()

    @property
    def pages(self):
        return max(1, -(-len(self.listings) // PAGE_SIZE))

    def page_listings(self):
        start = self.page * PAGE_SIZE
        return self.listings[start:start + PAGE_SIZE]

    def embed(self):
        embed = create_embed(
            "🛒 Player Marketplace",
            "Pick a listing, hit **Buy** — anyone can buy, "
            f"{int(TAX_RATE * 100)}% tax is burned on each sale. "
            "Your selection is private to you; Buy purchases what "
            "*you* selected (the ▶ listing if you haven't).\n"
            "Sell with `.market list <food|wood|stone> <amount> "
            "<total price>` · yours: `.market mine`",
            discord.Color.gold())
        if not self.listings:
            embed.add_field(
                name="Nothing for sale",
                value="Be the first: `.market list wood 200 400`",
                inline=False)
        for listing in self.page_listings():
            marker = "▶ " if listing["id"] == self.selected_id else ""
            embed.add_field(name=f"{marker}`{listing['id']}`",
                            value=_listing_line(listing), inline=False)
        embed.set_footer(text=f"Page {self.page + 1}/{self.pages} · "
                              f"{len(self.listings)} listing(s) · "
                              f"listings expire after {EXPIRY_DAYS} days")
        return embed

    def _rebuild(self):
        self.clear_items()
        page = self.page_listings()
        if page:
            select = discord.ui.Select(
                placeholder="Choose a listing to buy…",
                options=[discord.SelectOption(
                    label=(f"{l['amount']} {l['resource']} — "
                           f"{l['price']:,} gold")[:100],
                    description=(f"{l.get('seller_name', 'Unknown')} · "
                                 f"{_unit_price(l):.2f} gold/unit")[:100],
                    value=l["id"],
                    default=l["id"] == self.selected_id) for l in page])
            select.callback = self._on_select
            self.add_item(select)
            buy = discord.ui.Button(label="Buy selected",
                                    style=discord.ButtonStyle.success,
                                    emoji="🛒")
            buy.callback = self._on_buy
            self.add_item(buy)
        prev = discord.ui.Button(label="◀ Prev",
                                 style=discord.ButtonStyle.secondary,
                                 disabled=self.page <= 0)
        prev.callback = self._on_prev
        self.add_item(prev)
        nxt = discord.ui.Button(label="Next ▶",
                                style=discord.ButtonStyle.secondary,
                                disabled=self.page >= self.pages - 1)
        nxt.callback = self._on_next
        self.add_item(nxt)

    async def _author_only(self, interaction):
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                "Run `.market` yourself to page through listings — "
                "but you can buy from this board.", ephemeral=True)
            return False
        return True

    async def _on_select(self, interaction):
        listing_id = interaction.data["values"][0]
        self.selected_id = listing_id
        self.selections[interaction.user.id] = listing_id
        listing = next((l for l in self.listings
                        if l["id"] == listing_id), None)
        label = _listing_line(listing) if listing else f"`{listing_id}`"
        await interaction.response.send_message(
            f"Selected: {label}\nHit **Buy selected** to buy it — "
            f"only your selection counts for your Buy button.",
            ephemeral=True)

    async def _on_prev(self, interaction):
        if not await self._author_only(interaction):
            return
        self.page = max(0, self.page - 1)
        page = self.page_listings()
        self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_next(self, interaction):
        if not await self._author_only(interaction):
            return
        self.page = min(self.pages - 1, self.page + 1)
        page = self.page_listings()
        self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_buy(self, interaction):
        listing_id = self.selections.get(
            interaction.user.id,
            self.listings[0]["id"] if self.listings else None)
        if not listing_id:
            await interaction.response.send_message(
                "Nothing for sale right now.", ephemeral=True)
            return
        if interaction.user.id in self._buying:
            await interaction.response.send_message(
                "⏳ Your buy is already going through…",
                ephemeral=True)
            return
        self._buying.add(interaction.user.id)
        try:
            await interaction.response.defer(ephemeral=True)
            result = await self.cog.execute_buy(
                str(interaction.user.id), listing_id)
        finally:
            self._buying.discard(interaction.user.id)
        await interaction.followup.send(
            embed=self.cog.result_embed(result, "buy"), ephemeral=True)
        if result["status"] == "ok":
            await self.cog.announce_sale(result, interaction.channel)
            self.listings = await self.cog.fetch_listings()
            self.selections = {
                uid: lid for uid, lid in self.selections.items()
                if any(l["id"] == lid for l in self.listings)}
            self.page = min(self.page, self.pages - 1)
            page = self.page_listings()
            self.selected_id = page[0]["id"] if page else None
            self._rebuild()
            try:
                await interaction.message.edit(
                    embed=self.embed(), view=self)
            except (discord.HTTPException, AttributeError):
                pass

    async def on_timeout(self):
        for item in self.children:
            item.disabled = True
        if self.message is not None:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                pass


class MineView(AuthorOnlyView):
    """Own listings with select + Cancel (author-only via AuthorOnlyView)."""

    def __init__(self, cog, author_id, listings):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.listings = listings
        self.selected_id = listings[0]["id"] if listings else None
        self._cancelling = False
        self._rebuild()

    def embed(self):
        embed = create_embed(
            "🛒 Your Listings",
            f"{len(self.listings)}/{MAX_ACTIVE_LISTINGS} active. "
            "Cancelling refunds the escrowed goods in full.",
            discord.Color.gold())
        if not self.listings:
            embed.add_field(
                name="No active listings",
                value="Sell with `.market list <resource> <amount> "
                      "<total price>`", inline=False)
        for listing in self.listings:
            marker = "▶ " if listing["id"] == self.selected_id else ""
            embed.add_field(name=f"{marker}`{listing['id']}`",
                            value=_listing_line(listing), inline=False)
        return embed

    def _rebuild(self):
        self.clear_items()
        if self.listings:
            select = discord.ui.Select(
                placeholder="Choose a listing to cancel…",
                options=[discord.SelectOption(
                    label=(f"{l['amount']} {l['resource']} — "
                           f"{l['price']:,} gold")[:100],
                    value=l["id"],
                    default=l["id"] == self.selected_id)
                    for l in self.listings[:25]])
            select.callback = self._on_select
            self.add_item(select)
            cancel = discord.ui.Button(label="Cancel selected",
                                       style=discord.ButtonStyle.danger,
                                       emoji="↩️")
            cancel.callback = self._on_cancel
            self.add_item(cancel)

    async def _on_select(self, interaction):
        self.selected_id = interaction.data["values"][0]
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_cancel(self, interaction):
        if self._cancelling or not self.selected_id:
            await interaction.response.send_message(
                "⏳ Already cancelling…" if self._cancelling
                else "Nothing selected.", ephemeral=True)
            return
        self._cancelling = True
        try:
            await interaction.response.defer(ephemeral=True)
            result = await self.cog.execute_cancel(
                str(interaction.user.id), self.selected_id)
        finally:
            self._cancelling = False
        await interaction.followup.send(
            embed=self.cog.result_embed(result, "cancel"), ephemeral=True)
        if result["status"] == "ok":
            self.listings = await self.cog.fetch_mine(
                str(interaction.user.id))
            self.selected_id = (self.listings[0]["id"]
                                if self.listings else None)
            self._rebuild()
            try:
                await interaction.message.edit(
                    embed=self.embed(), view=self)
            except (discord.HTTPException, AttributeError):
                pass


class MarketCog(commands.Cog):
    def __init__(self, bot, now_fn=None):
        self.bot = bot
        self.db = bot.db
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))

    # ---------- core calls (thread + per-user lock + cache bust) ----
    async def _run(self, actor_id, fn, *args):
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(actor_id):
                result = await asyncio.to_thread(fn, *args)
        else:
            result = await asyncio.to_thread(fn, *args)
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        if callable(invalidate):
            for uid in result.get("touched_user_ids") or []:
                invalidate(uid)
        return result

    async def execute_create(self, seller_id, resource, amount, price):
        return await self._run(
            seller_id, market.create_listing, self.db, seller_id,
            resource, amount, price, self.now_fn())

    async def execute_buy(self, buyer_id, listing_id):
        return await self._run(
            buyer_id, market.buy_listing, self.db, buyer_id,
            listing_id, self.now_fn())

    async def execute_cancel(self, user_id, listing_id):
        return await self._run(
            user_id, market.cancel_listing, self.db, user_id,
            listing_id, self.now_fn())

    async def fetch_listings(self):
        return await asyncio.to_thread(
            market.list_active, self.db, self.now_fn(), True)

    async def fetch_mine(self, seller_id):
        return await asyncio.to_thread(
            market.list_mine, self.db, seller_id, self.now_fn(), True)

    async def announce_sale(self, result, channel):
        listing = result["listing"]
        if channel is None:
            return
        try:
            await channel.send(
                f"🛒 <@{listing['seller_id']}> your listing sold: "
                f"**{format_number(listing['amount'])} "
                f"{listing['resource']}** for "
                f"**{format_number(result['price'])} gold** "
                f"(you received {format_number(result['payout'])} after "
                f"{format_number(result['tax'])} tax) to "
                f"**{listing.get('buyer_name', 'Unknown')}**.")
        except Exception:
            logger.exception("Market sale announce failed")

    # ---------- rendering -------------------------------------------
    def result_embed(self, result, action):
        if result["status"] == "error":
            reason = result.get("reason")
            if reason == "insufficient_goods":
                text = (f"🛒 You only have "
                        f"**{format_number(result['have'])} "
                        f"{result['resource']}** — can't escrow "
                        f"{format_number(result['amount'])}.")
            elif reason == "insufficient_gold":
                text = (f"🛒 That lot costs "
                        f"**{format_number(result['price'])} gold** — "
                        f"you have {format_number(result['gold'])}. "
                        f"You were **not** charged.")
            else:
                text = ERROR_TEXT.get(reason, ERROR_TEXT["failed"])
            return create_embed("🛒 Marketplace", text,
                                discord.Color.orange())
        listing = result["listing"]
        emoji = SELLABLE.get(listing["resource"], "📦")
        if action == "list":
            expires = market._parse_iso(listing["expires_at"])
            when = (f" Expires <t:{int(expires.timestamp())}:R> "
                    f"(escrow refunded).") if expires else ""
            text = (f"Listed {emoji} **{format_number(listing['amount'])} "
                    f"{listing['resource']}** for "
                    f"**{format_number(listing['price'])} gold** — goods "
                    f"are in escrow. Listing `{listing['id']}`.{when}\n"
                    f"You'll receive "
                    f"{format_number(listing['price'] - market.tax_for(listing['price']))}"
                    f" gold after the {int(TAX_RATE * 100)}% tax. "
                    f"Manage it in `.market mine`.")
        elif action == "buy":
            text = (f"Bought {emoji} **{format_number(listing['amount'])} "
                    f"{listing['resource']}** from "
                    f"**{listing.get('seller_name', 'Unknown')}** for "
                    f"**{format_number(result['price'])} gold** "
                    f"({format_number(result['tax'])} tax burned, seller "
                    f"got {format_number(result['payout'])}).")
        else:  # cancel / expired refund
            verb = "expired" if result.get("action") == "expired" \
                else "cancelled"
            text = (f"Listing `{listing['id']}` {verb} — "
                    f"{emoji} **{format_number(listing['amount'])} "
                    f"{listing['resource']}** refunded from escrow.")
        return create_embed("🛒 Marketplace", text, discord.Color.green())

    def help_embed(self):
        embed = create_embed(
            "🛒 Player Marketplace",
            "Sell stockpile resources to other players for gold. Goods "
            "are escrowed at list time; buying is instant and atomic.",
            discord.Color.gold())
        embed.add_field(
            name="Commands",
            value=("`.market` — browse & buy (buttons)\n"
                   "`.market list <food|wood|stone> <amount> <price>` — "
                   "price is the **total** gold for the lot\n"
                   "`.market buy <listing_id>`\n"
                   "`.market cancel <listing_id>` — escrow refunded\n"
                   "`.market mine` — your listings"),
            inline=False)
        embed.add_field(
            name="Rules",
            value=(f"• Max {MAX_ACTIVE_LISTINGS} active listings, "
                   f"{MIN_AMOUNT}–{format_number(MAX_AMOUNT)} units each\n"
                   f"• {market.MIN_UNIT_PRICE}–{MAX_UNIT_PRICE:g} "
                   f"gold/unit, {market.MIN_TOTAL_PRICE}–"
                   f"{format_number(market.MAX_TOTAL_PRICE)} gold total\n"
                   f"• {int(TAX_RATE * 100)}% sale tax (burned)\n"
                   f"• Listings expire after {EXPIRY_DAYS} days, escrow "
                   f"refunded automatically"),
            inline=False)
        return embed

    # ---------- commands --------------------------------------------
    @commands.hybrid_group(name="market", invoke_without_command=True,
                           description="Player marketplace: browse, "
                                       "list, buy, cancel")
    async def market_group(self, ctx):
        listings = await self.fetch_listings()
        view = BrowseView(self, ctx.author.id, listings)
        msg = await ctx.send(embed=view.embed(), view=view)
        view.message = msg

    @market_group.command(name="list",
                          description="List resources for sale (escrowed)")
    @app_commands.describe(
        resource="food, wood or stone",
        amount="Units in the lot",
        price="TOTAL gold for the whole lot")
    @app_commands.choices(resource=[
        app_commands.Choice(name="food", value="food"),
        app_commands.Choice(name="wood", value="wood"),
        app_commands.Choice(name="stone", value="stone")])
    async def market_list(self, ctx, resource: str = None,
                          amount: int = None, price: int = None):
        if resource is None or amount is None or price is None:
            await ctx.send(
                "❌ Usage: `.market list <food|wood|stone> <amount> "
                "<total price>` — e.g. `.market list wood 200 400` "
                "lists 200 wood for 400 gold total. Goods are "
                "escrowed until sold, cancelled or expired.")
            return
        result = await self.execute_create(
            str(ctx.author.id), resource, amount, price)
        await ctx.send(embed=self.result_embed(result, "list"))

    @market_group.command(name="buy",
                          description="Buy a listing by ID")
    @app_commands.describe(listing_id="ID shown on the market board")
    async def market_buy(self, ctx, listing_id: str = None):
        if not listing_id:
            await ctx.send(
                "❌ Usage: `.market buy <listing_id>` — or just run "
                "`.market` and use the select + **Buy** button (no "
                "ID copying needed).")
            return
        result = await self.execute_buy(str(ctx.author.id), listing_id)
        await ctx.send(embed=self.result_embed(result, "buy"))
        if result["status"] == "ok":
            await self.announce_sale(result, ctx.channel)

    @market_group.command(name="cancel",
                          description="Cancel your listing (escrow refund)")
    @app_commands.describe(listing_id="Your listing's ID")
    async def market_cancel(self, ctx, listing_id: str = None):
        if not listing_id:
            await ctx.send(
                "❌ Usage: `.market cancel <listing_id>` — or run "
                "`.market mine` and use the Cancel button. Escrowed "
                "goods are refunded in full.")
            return
        result = await self.execute_cancel(str(ctx.author.id), listing_id)
        await ctx.send(embed=self.result_embed(result, "cancel"))

    @market_group.command(name="mine",
                          description="Your active listings")
    async def market_mine(self, ctx):
        listings = await self.fetch_mine(str(ctx.author.id))
        view = MineView(self, ctx.author.id, listings)
        msg = await ctx.send(embed=view.embed(), view=view)
        view.message = msg

    @market_group.command(name="help",
                          description="How the marketplace works")
    async def market_help(self, ctx):
        await ctx.send(embed=self.help_embed())


async def setup(bot):
    await bot.add_cog(MarketCog(bot))
