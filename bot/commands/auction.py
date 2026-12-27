"""Auction cog: .auction browse/create/bid/cancel/mine.

Usage:
  .auction                                   -> browse (soonest-ending
                                                first; select -> detail
                                                with Bid buttons)
  .auction create <resource> <amount> <starting_price> [hours] [buyout]
  .auction bid <auction_id> <amount>
  .auction cancel <auction_id>               -> seller only, no bids yet
  .auction mine                              -> selling + winning
  /auction ...                               -> same, as slash subcommands

Logic, balance and the atomic transactions live in bot/auction.py.
Anyone may bid from the browse board or the creation announcement —
self/same-union bids and double-settlement are rejected inside the
transactions. A 60s loop settles expired auctions and announces the
result in the origin channel (lazy settlement on browse/bid/mine is
the backstop, exactly-once either way).
"""
import asyncio
import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands, tasks

from bot import auction
from bot.auction import (DEFAULT_HOURS, MAX_ACTIVE_AUCTIONS, MAX_HOURS,
                         MIN_HOURS)
from bot.market import (MAX_AMOUNT, MIN_AMOUNT, SELLABLE, TAX_RATE,
                        _parse_iso)
from bot.utils import create_embed, format_number
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)
PAGE_SIZE = 5

ERROR_TEXT = {
    "bad_resource": "🔨 You can auction **food**, **wood** or **stone** "
                    "(gold is the currency).",
    "bad_amount": f"🔨 Amount must be {MIN_AMOUNT}–"
                  f"{format_number(MAX_AMOUNT)} units.",
    "bad_price": "🔨 Starting price is the **total** gold for the lot "
                 "and must follow the market unit-price bounds "
                 "(0.01–50 gold/unit).",
    "bad_hours": f"🔨 Duration must be {MIN_HOURS}–{MAX_HOURS} hours.",
    "bad_buyout": "🔨 Buyout must be **above** the starting price and "
                  "within the same price bounds.",
    "bad_bid": "🔨 Bid must be a positive whole number of gold.",
    "no_civ": "❌ You need a civilization first! Use `.start <name>`",
    "auction_cap": f"🔨 You already have {MAX_ACTIVE_AUCTIONS} active "
                   f"auctions (the cap). Wait for one to end or cancel "
                   f"a bid-less one — `.auction mine`.",
    "not_found": "🔨 No auction with that ID — check for typos, or "
                 "browse and bid with the buttons via `.auction` "
                 "(no ID copying needed).",
    "stale_price": "🔨 The price moved since that button was shown "
                   "— you were **not** charged. Check the current "
                   "bid and click again if you still want it.",
    "already_closed": "🔨 That auction is already closed. You were "
                      "**not** charged.",
    "ended": "🔨 That auction had ended — it has been settled. You "
             "were **not** charged for that bid.",
    "self_bid": "🔨 That's your own auction — you can't bid on it.",
    "same_union": "🔨 That seller is in your union — you already share "
                  "one stockpile.",
    "not_owner": "🔨 Only the seller can cancel that auction.",
    "has_bids": "🔨 That auction already has bids — it can't be "
                "cancelled.",
    "failed": "❌ Something went wrong. Nothing was charged or moved.",
}


def _ends_text(a):
    ends = _parse_iso(a.get("ends_at"))
    return f"<t:{int(ends.timestamp())}:R>" if ends else "soon"


def _bid_text(a):
    if a.get("high_bidder_id"):
        return (f"**{format_number(a['current_bid'])} gold** by "
                f"**{a.get('high_bidder_name', 'Unknown')}** "
                f"({a.get('bid_count', 0)} bid(s))")
    return f"no bids yet (starts at {format_number(a['starting_price'])})"


def _auction_line(a):
    emoji = SELLABLE.get(a["resource"], "📦")
    buyout = (f" · buyout {format_number(a['buyout_price'])}"
              if a.get("buyout_price") else "")
    return (f"{emoji} **{format_number(a['amount'])} {a['resource']}** — "
            f"{_bid_text(a)}{buyout} · seller "
            f"{a.get('seller_name', 'Unknown')} · ends {_ends_text(a)} "
            f"· `{a['id']}`")


def detail_embed(a):
    emoji = SELLABLE.get(a["resource"], "📦")
    embed = create_embed(
        f"🔨 Auction `{a['id']}`",
        f"{emoji} **{format_number(a['amount'])} {a['resource']}** "
        f"from **{a.get('seller_name', 'Unknown')}**",
        discord.Color.gold())
    embed.add_field(name="Current bid", value=_bid_text(a), inline=False)
    embed.add_field(
        name="Starting price",
        value=f"{format_number(a['starting_price'])} gold", inline=True)
    embed.add_field(
        name="Next minimum bid",
        value=f"{format_number(auction.next_min_bid(a))} gold",
        inline=True)
    if a.get("buyout_price"):
        embed.add_field(
            name="Buyout",
            value=f"{format_number(a['buyout_price'])} gold — settles "
                  f"immediately", inline=True)
    embed.add_field(name="Ends", value=_ends_text(a), inline=True)
    embed.set_footer(
        text="Bids escrow gold (outbid = instant refund) · bid in the "
             "final 2 minutes extends the end by 2 minutes · custom "
             f"bid: .auction bid {a['id']} <amount>")
    return embed


class BidButtons:
    """Shared bid-button wiring for browse-detail and announcement."""

    def _add_bid_buttons(self, a):
        minimum = auction.next_min_bid(a)
        current = a.get("current_bid") or a["starting_price"]
        plus10 = max(minimum, math.ceil(current * 1.10))
        min_btn = discord.ui.Button(
            label=f"Bid {format_number(minimum)}",
            style=discord.ButtonStyle.success, emoji="🔨")
        min_btn.callback = self._make_bid_callback(
            "min", a["id"], minimum)
        self.add_item(min_btn)
        if plus10 > minimum:
            plus_btn = discord.ui.Button(
                label=f"Bid {format_number(plus10)} (+10%)",
                style=discord.ButtonStyle.primary)
            plus_btn.callback = self._make_bid_callback(
                "plus10", a["id"], plus10)
            self.add_item(plus_btn)
        if a.get("buyout_price"):
            buy_btn = discord.ui.Button(
                label=f"Buyout {format_number(a['buyout_price'])}",
                style=discord.ButtonStyle.danger, emoji="⚡")
            buy_btn.callback = self._make_bid_callback(
                "buyout", a["id"], a["buyout_price"])
            self.add_item(buy_btn)

    def _make_bid_callback(self, mode, auction_id, labelled_amount):
        # Capture id + labelled amount: the shared board's detail can
        # be switched by another viewer, and a queued click must never
        # bid on a different auction or above the amount on the button.
        async def _callback(interaction):
            await self.cog.handle_bid_button(
                interaction, auction_id, mode, view=self,
                labelled_amount=labelled_amount)
        return _callback


class AnnouncementView(BidButtons, discord.ui.View):
    """Bid buttons under the creation announcement — anyone can bid."""

    def __init__(self, cog, a):
        timeout = None
        ends = _parse_iso(a.get("ends_at"))
        if ends is not None:
            timeout = max(60.0, (ends - cog.now_fn()).total_seconds()
                          + 1800)  # + max anti-snipe extension
        super().__init__(timeout=timeout)
        self.cog = cog
        self.auction_id = a["id"]
        self.message = None
        self._add_bid_buttons(a)

    async def on_timeout(self):
        for item in self.children:
            item.disabled = True
        if self.message is not None:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                pass


class BrowseView(BidButtons, discord.ui.View):
    """Ending-soonest board. Prev/Next/Back are the invoker's page
    position; select + bid buttons are usable by ANY viewer (public
    auction board, like the market)."""

    def __init__(self, cog, author_id, auctions):
        super().__init__(timeout=300)
        self.cog = cog
        self.author_id = int(author_id)
        self.auctions = auctions
        self.page = 0
        self.selected_id = auctions[0]["id"] if auctions else None
        self.auction_id = self.selected_id
        self.detail = None          # auction dict when in detail mode
        self.message = None
        self._rebuild()

    @property
    def pages(self):
        return max(1, -(-len(self.auctions) // PAGE_SIZE))

    def page_auctions(self):
        start = self.page * PAGE_SIZE
        return self.auctions[start:start + PAGE_SIZE]

    def embed(self):
        if self.detail is not None:
            return detail_embed(self.detail)
        embed = create_embed(
            "🔨 Resource Auctions",
            "Ending soonest first — select one to view & bid. Anyone "
            f"can bid; {int(TAX_RATE * 100)}% tax is burned on sale.\n"
            "Sell with `.auction create <food|wood|stone> <amount> "
            "<starting price> [hours] [buyout]` · yours: `.auction mine`",
            discord.Color.gold())
        if not self.auctions:
            embed.add_field(
                name="No active auctions",
                value="Start one: `.auction create wood 200 300`",
                inline=False)
        for a in self.page_auctions():
            marker = "▶ " if a["id"] == self.selected_id else ""
            embed.add_field(name=f"{marker}`{a['id']}`",
                            value=_auction_line(a), inline=False)
        embed.set_footer(text=f"Page {self.page + 1}/{self.pages} · "
                              f"{len(self.auctions)} auction(s)")
        return embed

    def _rebuild(self):
        self.clear_items()
        if self.detail is not None:
            self.auction_id = self.detail["id"]
            self._add_bid_buttons(self.detail)
            back = discord.ui.Button(label="◀ Back to board",
                                     style=discord.ButtonStyle.secondary)
            back.callback = self._on_back
            self.add_item(back)
            return
        page = self.page_auctions()
        if page:
            select = discord.ui.Select(
                placeholder="Choose an auction to view & bid…",
                options=[discord.SelectOption(
                    label=(f"{a['amount']} {a['resource']} — "
                           f"{a.get('current_bid') or a['starting_price']}"
                           f" gold")[:100],
                    description=(f"{a.get('seller_name', 'Unknown')} · "
                                 f"ends soonest-first")[:100],
                    value=a["id"],
                    default=a["id"] == self.selected_id) for a in page])
            select.callback = self._on_select
            self.add_item(select)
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
                "Run `.auction` yourself to page through auctions — "
                "but you can select & bid from this board.",
                ephemeral=True)
            return False
        return True

    async def _on_select(self, interaction):
        self.selected_id = interaction.data["values"][0]
        fresh = await self.cog.fetch_detail(self.selected_id)
        if fresh is None or fresh.get("status") != "active":
            await interaction.response.send_message(
                ERROR_TEXT["already_closed"], ephemeral=True)
            self.auctions = await self.cog.fetch_active()
            self.page = min(self.page, self.pages - 1)
            page = self.page_auctions()
            self.selected_id = page[0]["id"] if page else None
            self._rebuild()
            try:
                await interaction.message.edit(
                    embed=self.embed(), view=self)
            except (discord.HTTPException, AttributeError):
                pass
            return
        self.detail = fresh
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_back(self, interaction):
        self.detail = None
        self.auctions = await self.cog.fetch_active()
        self.page = min(self.page, self.pages - 1)
        page = self.page_auctions()
        if self.selected_id not in [a["id"] for a in page]:
            self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_prev(self, interaction):
        if not await self._author_only(interaction):
            return
        self.page = max(0, self.page - 1)
        page = self.page_auctions()
        self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def _on_next(self, interaction):
        if not await self._author_only(interaction):
            return
        self.page = min(self.pages - 1, self.page + 1)
        page = self.page_auctions()
        self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        await interaction.response.edit_message(
            embed=self.embed(), view=self)

    async def refresh_after_bid(self, interaction, result):
        """Re-render detail (or board if settled) after a bid click."""
        a = result.get("auction") or {}
        if a.get("status") == "active":
            self.detail = a
            self.selected_id = a["id"]
        else:
            self.detail = None
            self.auctions = await self.cog.fetch_active()
            self.page = min(self.page, self.pages - 1)
            page = self.page_auctions()
            self.selected_id = page[0]["id"] if page else None
        self._rebuild()
        try:
            await interaction.message.edit(embed=self.embed(), view=self)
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
    """Own selling auctions with select + Cancel (author only).
    Cancelling only works before any bid; the core rejects otherwise
    with a clean message and refunds escrow on success."""

    def __init__(self, cog, author_id, mine):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.mine = mine
        selling = mine.get("selling") or []
        self.selected_id = selling[0]["id"] if selling else None
        self._cancelling = False
        self._rebuild()

    def embed(self):
        mine = self.mine
        embed = create_embed(
            "🔨 Your Auctions",
            f"{len(mine['selling'])}/{MAX_ACTIVE_AUCTIONS} selling · "
            f"{len(mine['winning'])} currently winning.",
            discord.Color.gold())
        for a in mine["selling"]:
            embed.add_field(name=f"🏷️ Selling `{a['id']}`",
                            value=_auction_line(a), inline=False)
        for a in mine["winning"]:
            embed.add_field(name=f"👑 Winning `{a['id']}`",
                            value=_auction_line(a), inline=False)
        if not mine["selling"] and not mine["winning"]:
            embed.add_field(
                name="Nothing here",
                value="Start one: `.auction create wood 200 300` · "
                      "bid with `.auction`",
                inline=False)
        elif mine["selling"]:
            embed.set_footer(
                text="Select a selling auction below to cancel it "
                     "(only before any bid; escrow refunded).")
        return embed

    def _rebuild(self):
        self.clear_items()
        selling = self.mine.get("selling") or []
        if selling:
            select = discord.ui.Select(
                placeholder="Choose your auction to cancel…",
                options=[discord.SelectOption(
                    label=(f"{a['amount']} {a['resource']} — "
                           f"{a.get('current_bid') or a['starting_price']}"
                           f" gold")[:100],
                    value=a["id"],
                    default=a["id"] == self.selected_id)
                    for a in selling[:25]])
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
            embed=self.cog.result_embed(result, "cancel"),
            ephemeral=True)
        if result.get("settlement"):
            await self.cog.announce_settlement(result["settlement"])
        if result["status"] == "ok":
            self.mine = await self.cog.fetch_mine(
                str(interaction.user.id))
            selling = self.mine.get("selling") or []
            self.selected_id = selling[0]["id"] if selling else None
            self._rebuild()
            try:
                await interaction.message.edit(
                    embed=self.embed(), view=self)
            except (discord.HTTPException, AttributeError):
                pass


class AuctionCog(commands.Cog):
    # Idle recheck caps: no active auctions -> re-query at most every
    # 15 min (creation via this cog pulls the check earlier); active
    # auctions ending far away -> recheck at most hourly (catches
    # external creations / anti-snipe extensions). Settlement itself
    # still happens within 60s of an auction's end.
    IDLE_RECHECK = timedelta(minutes=15)
    MAX_RECHECK = timedelta(hours=1)

    def __init__(self, bot, now_fn=None):
        self.bot = bot
        self.db = bot.db
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._next_sweep_at = None  # datetime; None = sweep now

    def _note_auction_end(self, ends_at):
        """Creation/bid hint: ensure a sweep is scheduled by ends_at."""
        end = _parse_iso(ends_at) if ends_at else None
        if end is None:
            self._next_sweep_at = None
            return
        if self._next_sweep_at is None or end < self._next_sweep_at:
            self._next_sweep_at = end

    # ---------- settlement loop --------------------------------------
    async def cog_load(self):
        if not self.settle_loop.is_running():
            self.settle_loop.start()

    async def cog_unload(self):
        self.settle_loop.cancel()

    @tasks.loop(seconds=60)
    async def settle_loop(self):
        try:
            await self.settle_expired_once()
        except Exception:
            logger.exception("Auction settlement loop failed")

    @settle_loop.before_loop
    async def _before_settle_loop(self):
        wait = getattr(self.bot, "wait_until_ready", None)
        if callable(wait):
            try:
                await wait()
            except RuntimeError:
                # Cog loaded before login (offline assembly/tests):
                # settle sweep is DB-only and safe to run anyway.
                pass

    async def settle_expired_once(self, force=False):
        """One settlement sweep + announcements. Never raises on a
        missing DB / no auctions (loop-safe).

        Quota gating: if the cached next-end is in the future (or the
        quota breaker is open) this does ZERO Firestore queries.
        """
        if self.db is None or getattr(self.db, "client", None) is None:
            return []
        now = self.now_fn()
        if not force and self._next_sweep_at is not None \
                and now < self._next_sweep_at:
            return []
        breaker = getattr(self.db, "breaker", None)
        if breaker is not None and breaker.is_open():
            return []
        try:
            settled, next_end = await asyncio.to_thread(
                auction.settle_sweep, self.db, now, 50)
        except Exception as e:
            if breaker is not None and breaker.note_error(e, "auction sweep"):
                return []
            logger.exception("Auction settle sweep failed")
            # Back off a minute on unknown errors, don't spin queries.
            self._next_sweep_at = now + timedelta(minutes=1)
            return []
        end = _parse_iso(next_end) if next_end else None
        if end is None:
            self._next_sweep_at = now + self.IDLE_RECHECK
        else:
            self._next_sweep_at = min(end, now + self.MAX_RECHECK)
        for result in settled:
            self._invalidate(result)
            await self.announce_settlement(result)
        return settled

    # ---------- core calls (thread + per-user lock + cache bust) ----
    def _invalidate(self, result):
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        if callable(invalidate):
            for uid in result.get("touched_user_ids") or []:
                invalidate(uid)

    async def _run(self, actor_id, fn, *args):
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(actor_id):
                result = await asyncio.to_thread(fn, *args)
        else:
            result = await asyncio.to_thread(fn, *args)
        self._invalidate(result)
        return result

    async def execute_create(self, seller_id, resource, amount,
                             starting_price, hours, buyout,
                             channel_id=None, guild_id=None):
        result = await self._run(
            seller_id, auction.create_auction, self.db, seller_id,
            resource, amount, starting_price, hours, buyout,
            channel_id, guild_id, self.now_fn())
        auction_doc = (result or {}).get("auction") or {}
        self._note_auction_end(auction_doc.get("ends_at")
                               or (result or {}).get("ends_at"))
        return result

    async def execute_bid(self, bidder_id, auction_id, amount):
        return await self._run(
            bidder_id, auction.place_bid, self.db, bidder_id,
            auction_id, amount, self.now_fn())

    async def execute_cancel(self, user_id, auction_id):
        return await self._run(
            user_id, auction.cancel_auction, self.db, user_id,
            auction_id, self.now_fn())

    async def fetch_active(self):
        return await asyncio.to_thread(
            auction.list_active, self.db, self.now_fn(), True)

    async def fetch_mine(self, user_id):
        return await asyncio.to_thread(
            auction.list_mine, self.db, user_id, self.now_fn(), True)

    async def fetch_detail(self, auction_id):
        """Lazy-settle if ended, then return the fresh doc (or None)."""
        result = await asyncio.to_thread(
            auction.settle_auction, self.db, auction_id, self.now_fn())
        self._invalidate(result)
        if result.get("action") in ("sold", "unsold"):
            await self.announce_settlement(result)
        return await asyncio.to_thread(
            auction.get_auction, self.db, auction_id)

    # ---------- notifications (all best-effort) ----------------------
    async def _dm(self, user_id, text):
        try:
            user = None
            get_user = getattr(self.bot, "get_user", None)
            if callable(get_user):
                user = get_user(int(user_id))
            if user is None:
                fetch_user = getattr(self.bot, "fetch_user", None)
                if callable(fetch_user):
                    user = await fetch_user(int(user_id))
            if user is not None:
                await user.send(text)
        except Exception:
            logger.debug("Auction DM to %s failed", user_id,
                         exc_info=True)

    async def _origin_channel(self, a):
        channel_id = a.get("channel_id")
        if not channel_id:
            return None
        try:
            get_channel = getattr(self.bot, "get_channel", None)
            channel = get_channel(int(channel_id)) \
                if callable(get_channel) else None
            if channel is None:
                fetch_channel = getattr(self.bot, "fetch_channel", None)
                if callable(fetch_channel):
                    channel = await fetch_channel(int(channel_id))
            return channel
        except Exception:
            return None

    def settlement_text(self, result):
        a = result["auction"]
        emoji = SELLABLE.get(a["resource"], "📦")
        if result.get("action") == "sold":
            return (f"🔨 Auction `{a['id']}` sold! {emoji} "
                    f"**{format_number(a['amount'])} {a['resource']}** "
                    f"from **{a.get('seller_name', 'Unknown')}** went "
                    f"to **{a.get('winner_name', 'Unknown')}** for "
                    f"**{format_number(result['winning_bid'])} gold** "
                    f"(seller received {format_number(result['payout'])} "
                    f"after {format_number(result['tax'])} tax).")
        return (f"🔨 Auction `{a['id']}` ended with no bids — "
                f"{emoji} **{format_number(a['amount'])} "
                f"{a['resource']}** returned to "
                f"**{a.get('seller_name', 'Unknown')}**.")

    async def announce_settlement(self, result):
        a = result["auction"]
        text = self.settlement_text(result)
        channel = await self._origin_channel(a)
        if channel is not None:
            try:
                await channel.send(text)
            except Exception:
                logger.debug("Auction settlement announce failed",
                             exc_info=True)
        await self._dm(a["seller_id"], text)
        if a.get("winner_id"):
            await self._dm(a["winner_id"], text)

    async def notify_outbid(self, result):
        prev = result.get("previous_bidder_id")
        if not prev:
            return
        a = result["auction"]
        emoji = SELLABLE.get(a["resource"], "📦")
        await self._dm(
            prev,
            f"🔨 You've been outbid on auction `{a['id']}` "
            f"({emoji} {format_number(a['amount'])} {a['resource']}) — "
            f"new high bid **{format_number(a['current_bid'])} gold** "
            f"by **{a.get('high_bidder_name', 'Unknown')}**. Your "
            f"escrowed gold was refunded. Ends {_ends_text(a)}.")

    async def refresh_announcement(self, a):
        """Best-effort edit of the creation announcement to current
        bid/end (or final state with buttons disabled)."""
        if not a.get("channel_id") or not a.get("message_id"):
            return
        try:
            channel = await self._origin_channel(a)
            if channel is None:
                return
            message = await channel.fetch_message(int(a["message_id"]))
            if a.get("status") == "active":
                view = AnnouncementView(self, a)
                view.message = message
                await message.edit(embed=detail_embed(a), view=view)
            else:
                await message.edit(embed=detail_embed(a), view=None)
        except Exception:
            logger.debug("Auction announcement refresh failed",
                         exc_info=True)

    async def after_bid(self, result):
        """Outbid DM + announcement refresh + buyout settlement post."""
        if result.get("status") != "ok":
            return
        await self.notify_outbid(result)
        if result.get("action") == "buyout":
            await self.announce_settlement(result["settlement"])
        await self.refresh_announcement(result["auction"])

    async def handle_bid_button(self, interaction, auction_id, mode,
                                view=None, labelled_amount=None):
        await interaction.response.defer(ephemeral=True)
        fresh = await self.fetch_detail(auction_id)
        if fresh is None or fresh.get("status") != "active":
            await interaction.followup.send(
                ERROR_TEXT["already_closed"], ephemeral=True)
            return
        if mode == "buyout":
            amount = fresh.get("buyout_price") or auction.next_min_bid(fresh)
        elif mode == "plus10":
            current = fresh.get("current_bid") or fresh["starting_price"]
            amount = max(auction.next_min_bid(fresh),
                         math.ceil(current * 1.10))
        else:
            amount = auction.next_min_bid(fresh)
        if labelled_amount is not None and amount > labelled_amount:
            await interaction.followup.send(
                ERROR_TEXT["stale_price"] + f" Next minimum is now "
                f"**{format_number(auction.next_min_bid(fresh))} "
                f"gold**.", ephemeral=True)
            if view is not None and hasattr(view, "refresh_after_bid"):
                await view.refresh_after_bid(
                    interaction, {"auction": fresh})
            return
        result = await self.execute_bid(
            str(interaction.user.id), auction_id, amount)
        await interaction.followup.send(
            embed=self.result_embed(result, "bid"), ephemeral=True)
        await self.after_bid(result)
        if view is not None and hasattr(view, "refresh_after_bid"):
            await view.refresh_after_bid(interaction, result)

    # ---------- rendering -------------------------------------------
    def result_embed(self, result, action):
        if result["status"] == "error":
            reason = result.get("reason")
            if reason == "insufficient_goods":
                text = (f"🔨 You only have "
                        f"**{format_number(result['have'])} "
                        f"{result['resource']}** — can't escrow "
                        f"{format_number(result['amount'])}.")
            elif reason == "insufficient_gold":
                text = (f"🔨 That bid needs "
                        f"**{format_number(result['needed'])} gold** "
                        f"escrowed — you have "
                        f"{format_number(result['gold'])}. You were "
                        f"**not** charged.")
            elif reason == "below_minimum":
                text = (f"🔨 Bid too low — next minimum is "
                        f"**{format_number(result['minimum'])} gold** "
                        f"(current bid "
                        f"{format_number(result['current_bid'])}).")
            else:
                text = ERROR_TEXT.get(reason, ERROR_TEXT["failed"])
            return create_embed("🔨 Auctions", text,
                                discord.Color.orange())
        a = result["auction"]
        emoji = SELLABLE.get(a["resource"], "📦")
        if action == "create":
            buyout = (f" Buyout **{format_number(a['buyout_price'])}**."
                      if a.get("buyout_price") else "")
            text = (f"🔨 **New auction!** {emoji} "
                    f"**{format_number(a['amount'])} {a['resource']}** "
                    f"from **{a.get('seller_name', 'Unknown')}** — "
                    f"starting at "
                    f"**{format_number(a['starting_price'])} gold**."
                    f"{buyout} Ends {_ends_text(a)}. Goods are in "
                    f"escrow; bid below or `.auction bid {a['id']} "
                    f"<amount>`.")
            return create_embed("🔨 Resource Auction", text,
                                discord.Color.gold())
        if action == "bid":
            if result.get("action") == "buyout":
                s = result["settlement"]
                text = (f"⚡ Buyout! You won {emoji} "
                        f"**{format_number(a['amount'])} "
                        f"{a['resource']}** for "
                        f"**{format_number(result['bid'])} gold** "
                        f"(seller received "
                        f"{format_number(s['payout'])} after "
                        f"{format_number(s['tax'])} tax).")
            else:
                extended = (" ⏱️ Anti-snipe: end extended by "
                            "2 minutes." if result.get("extended")
                            else "")
                text = (f"🔨 You're the high bidder on {emoji} "
                        f"**{format_number(a['amount'])} "
                        f"{a['resource']}** at "
                        f"**{format_number(result['bid'])} gold** "
                        f"(escrowed; refunded instantly if outbid). "
                        f"Ends {_ends_text(a)}.{extended}")
            return create_embed("🔨 Auctions", text,
                                discord.Color.green())
        # cancel
        text = (f"Auction `{a['id']}` cancelled — {emoji} "
                f"**{format_number(a['amount'])} {a['resource']}** "
                f"refunded from escrow.")
        return create_embed("🔨 Auctions", text, discord.Color.green())

    def help_embed(self):
        embed = create_embed(
            "🔨 Resource Auctions",
            "Timed bidding on stockpile resources. Goods and bids are "
            "escrowed; outbid gold is refunded instantly.",
            discord.Color.gold())
        embed.add_field(
            name="Commands",
            value=("`.auction` — browse (ending soonest first) & bid\n"
                   "`.auction create <food|wood|stone> <amount> "
                   "<starting price> [hours] [buyout]`\n"
                   "`.auction bid <auction_id> <amount>`\n"
                   "`.auction cancel <auction_id>` — seller only, "
                   "before any bid\n"
                   "`.auction mine` — your auctions + ones you're "
                   "winning"),
            inline=False)
        embed.add_field(
            name="Rules",
            value=(f"• Max {MAX_ACTIVE_AUCTIONS} active auctions/player, "
                   f"{MIN_HOURS}–{MAX_HOURS}h duration "
                   f"(default {DEFAULT_HOURS}h)\n"
                   "• Min increment: max(10 gold, 5% of current bid)\n"
                   "• Bid in the final 2 minutes extends the end by "
                   "2 minutes (max +30 minutes)\n"
                   f"• {int(TAX_RATE * 100)}% sale tax (burned), same "
                   "as `.market`\n"
                   "• No bids = goods returned to seller automatically"),
            inline=False)
        return embed

    # ---------- commands --------------------------------------------
    @commands.hybrid_group(name="auction", invoke_without_command=True,
                           description="Resource auctions: browse, "
                                       "create, bid, cancel")
    async def auction_group(self, ctx):
        auctions = await self.fetch_active()
        view = BrowseView(self, ctx.author.id, auctions)
        msg = await ctx.send(embed=view.embed(), view=view)
        view.message = msg

    @auction_group.command(name="create",
                           description="Auction resources (escrowed)")
    @app_commands.describe(
        resource="food, wood or stone",
        amount="Units in the lot",
        starting_price="Starting bid, TOTAL gold for the lot",
        hours=f"Duration in hours ({MIN_HOURS}-{MAX_HOURS}, "
              f"default {DEFAULT_HOURS})",
        buyout="Optional buyout price (settles immediately)")
    @app_commands.choices(resource=[
        app_commands.Choice(name="food", value="food"),
        app_commands.Choice(name="wood", value="wood"),
        app_commands.Choice(name="stone", value="stone")])
    async def auction_create(self, ctx, resource: str = None,
                             amount: int = None,
                             starting_price: int = None,
                             hours: int = DEFAULT_HOURS,
                             buyout: Optional[int] = None):
        if resource is None or amount is None or starting_price is None:
            await ctx.send(
                "❌ Usage: `.auction create <food|wood|stone> <amount> "
                "<starting price> [hours] [buyout]` — e.g. "
                "`.auction create wood 200 300 24 800`. Goods are "
                "escrowed until sold or returned.")
            return
        channel_id = getattr(ctx.channel, "id", None)
        guild_id = getattr(getattr(ctx, "guild", None), "id", None)
        result = await self.execute_create(
            str(ctx.author.id), resource, amount, starting_price,
            hours, buyout, channel_id, guild_id)
        if result["status"] != "ok":
            await ctx.send(embed=self.result_embed(result, "create"))
            return
        a = result["auction"]
        view = AnnouncementView(self, a)
        msg = await ctx.send(embed=self.result_embed(result, "create"),
                             view=view)
        view.message = msg
        if msg is not None and getattr(msg, "id", None) is not None:
            await asyncio.to_thread(
                auction.attach_message, self.db, a["id"], channel_id,
                guild_id, msg.id)

    @auction_group.command(name="bid",
                           description="Bid on an auction by ID")
    @app_commands.describe(auction_id="ID shown on the auction board",
                           amount="Your bid in gold (escrowed)")
    async def auction_bid(self, ctx, auction_id: str = None,
                          amount: int = None):
        if not auction_id or amount is None:
            await ctx.send(
                "❌ Usage: `.auction bid <auction_id> <amount>` — or "
                "run `.auction`, select one, and use the Bid buttons "
                "(no ID copying needed). Bids escrow gold; outbid = "
                "instant refund.")
            return
        result = await self.execute_bid(
            str(ctx.author.id), auction_id, amount)
        await ctx.send(embed=self.result_embed(result, "bid"))
        await self.after_bid(result)

    @auction_group.command(name="cancel",
                           description="Cancel your bid-less auction")
    @app_commands.describe(auction_id="Your auction's ID")
    async def auction_cancel(self, ctx, auction_id: str = None):
        if not auction_id:
            await ctx.send(
                "❌ Usage: `.auction cancel <auction_id>` — or run "
                "`.auction mine` and use the Cancel button (seller "
                "only, before any bid; escrow refunded).")
            return
        result = await self.execute_cancel(str(ctx.author.id), auction_id)
        await ctx.send(embed=self.result_embed(result, "cancel"))
        if result.get("settlement"):
            await self.announce_settlement(result["settlement"])

    @auction_group.command(name="mine",
                           description="Your auctions and ones you're "
                                       "winning")
    async def auction_mine(self, ctx):
        mine = await self.fetch_mine(str(ctx.author.id))
        view = MineView(self, ctx.author.id, mine)
        msg = await ctx.send(embed=view.embed(), view=view)
        view.message = msg

    @auction_group.command(name="help",
                           description="How auctions work")
    async def auction_help(self, ctx):
        await ctx.send(embed=self.help_embed())


async def setup(bot):
    await bot.add_cog(AuctionCog(bot))
