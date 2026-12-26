"""Round 4 marketplace: escrow/tax/atomic-buy/expiry core against the
fake Firestore, plus simulated-Discord command/button flow reusing the
harness patterns from test_espionage.py / test_integration_local.py.

Fake-transaction note: conftest's FakeTransaction applies writes
immediately and run_transaction just calls fn — no contention/retry.
Sequential second-buy / double-expire tests therefore verify the
status-flip logic inside the transaction; real Firestore provides the
retry-on-contention that makes the same logic race-safe live.
"""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from bot import market
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager
from bot.commands.market import BrowseView, MarketCog, MineView
from bot.market import (MAX_ACTIVE_LISTINGS, buy_listing, cancel_listing,
                        create_listing, expire_listing, expire_stale,
                        list_active, tax_for, validate_listing)

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
LATER = NOW + timedelta(days=8)          # past the 7-day expiry


def make_civ(fake_client, uid, name, gold=5000, wood=1000, stone=1000,
             food=1000, **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": wood,
                      "stone": stone},
        "population": {"citizens": 1000, "employed": 500,
                       "happiness": 80, "hunger": 10},
        "military": {"soldiers": 100, "spies": 5, "tech_level": 2},
        "territory": {"land_size": 600_000},
        "owned_territories": [], "bonuses": {}, "hyper_items": [],
        "union": None, "victory_achieved": False,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


@pytest.fixture
def world(db, fake_client):
    make_civ(fake_client, 111, "Selleria")
    make_civ(fake_client, 222, "Buyeria")
    make_civ(fake_client, 333, "Thirdia")
    return db


def civ(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]


def res(fake_client, uid):
    return civ(fake_client, uid)["resources"]


def listing_doc(fake_client, listing_id):
    return fake_client.data["market_listings"][listing_id]


# ---------------- pure validation / tax ----------------

def test_tax_math():
    assert tax_for(1000) == 50
    assert tax_for(999) == 49
    assert tax_for(10) == 0


def test_price_and_amount_bounds():
    assert validate_listing("wood", 100, 250) == ("wood", 100, 250)
    assert validate_listing("gold", 100, 250) == "bad_resource"
    assert validate_listing("wood", 9, 250) == "bad_amount"        # < min
    assert validate_listing("wood", 100_001, 250) == "bad_amount"  # > max
    assert validate_listing("wood", 100, 9) == "bad_price"         # < min total
    assert validate_listing("wood", 100, 1_000_001) == "bad_price"
    assert validate_listing("wood", 10, 501) == "bad_price"   # >50/unit
    assert validate_listing("wood", 100_000, 500) == "bad_price"  # <0.01/unit
    assert validate_listing("lumber", 100, 250) == ("wood", 100, 250)
    assert validate_listing("wood", True, 250) == "bad_amount"


# ---------------- list / escrow ----------------

def test_list_escrows_goods(world, fake_client):
    result = create_listing(world, 111, "wood", 200, 400, now=NOW)
    assert result["status"] == "ok"
    assert res(fake_client, 111)["wood"] == 800        # escrow deducted
    assert res(fake_client, 111)["gold"] == 5000       # no fee to list
    doc = listing_doc(fake_client, result["listing"]["id"])
    assert doc["status"] == "active" and doc["amount"] == 200
    assert doc["price"] == 400 and doc["seller_id"] == "111"
    assert fake_client.data["market_sellers"]["111"]["active_count"] == 1


def test_list_insufficient_goods_no_state_change(world, fake_client):
    result = create_listing(world, 111, "wood", 5000, 400, now=NOW)
    assert result == {"status": "error", "reason": "insufficient_goods",
                      "resource": "wood", "have": 1000, "amount": 5000}
    assert res(fake_client, 111)["wood"] == 1000
    assert not fake_client.data.get("market_listings")


def test_listing_cap(world, fake_client):
    for _ in range(MAX_ACTIVE_LISTINGS):
        assert create_listing(world, 111, "wood", 10, 20,
                              now=NOW)["status"] == "ok"
    result = create_listing(world, 111, "wood", 10, 20, now=NOW)
    assert result["reason"] == "listing_cap"
    assert res(fake_client, 111)["wood"] == 1000 - 10 * MAX_ACTIVE_LISTINGS
    # Another seller is unaffected.
    assert create_listing(world, 222, "wood", 10, 20,
                          now=NOW)["status"] == "ok"


# ---------------- buy ----------------

def test_buy_atomic_transfer_and_tax(world, fake_client):
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    result = buy_listing(world, 222, lid, now=NOW)
    assert result["status"] == "ok"
    assert (result["price"], result["tax"], result["payout"]) == (400, 20, 380)
    assert res(fake_client, 222) == {"gold": 4600, "food": 1000,
                                     "wood": 1200, "stone": 1000}
    assert res(fake_client, 111)["gold"] == 5380       # 5000 + 380
    assert res(fake_client, 111)["wood"] == 800        # escrow stays gone
    doc = listing_doc(fake_client, lid)
    assert doc["status"] == "sold" and doc["buyer_id"] == "222"
    assert doc["tax"] == 20
    assert fake_client.data["market_sellers"]["111"]["active_count"] == 0


def test_double_buy_second_rejected_uncharged(world, fake_client):
    lid = create_listing(world, 111, "stone", 100, 300,
                         now=NOW)["listing"]["id"]
    assert buy_listing(world, 222, lid, now=NOW)["status"] == "ok"
    before = dict(res(fake_client, 333))
    result = buy_listing(world, 333, lid, now=NOW)
    assert result["reason"] == "already_closed"
    assert res(fake_client, 333) == before             # no charge
    assert res(fake_client, 111)["gold"] == 5000 + 285  # paid exactly once


def test_self_buy_blocked(world, fake_client):
    lid = create_listing(world, 111, "food", 100, 100,
                         now=NOW)["listing"]["id"]
    result = buy_listing(world, 111, lid, now=NOW)
    assert result["reason"] == "self_buy"
    assert res(fake_client, 111)["gold"] == 5000
    assert listing_doc(fake_client, lid)["status"] == "active"


def test_insufficient_gold_rejected_no_state_change(world, fake_client):
    make_civ(fake_client, 444, "Pooria", gold=50)
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    result = buy_listing(world, 444, lid, now=NOW)
    assert result["reason"] == "insufficient_gold"
    assert res(fake_client, 444)["gold"] == 50
    assert res(fake_client, 444)["wood"] == 1000
    assert listing_doc(fake_client, lid)["status"] == "active"


def test_buy_missing_listing(world, fake_client):
    assert buy_listing(world, 222, "nope", now=NOW)["reason"] == "not_found"


# ---------------- cancel / expiry ----------------

def test_cancel_refunds_escrow(world, fake_client):
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    result = cancel_listing(world, 111, lid, now=NOW)
    assert result["status"] == "ok" and result["action"] == "cancelled"
    assert res(fake_client, 111)["wood"] == 1000       # fully refunded
    assert listing_doc(fake_client, lid)["status"] == "cancelled"
    assert fake_client.data["market_sellers"]["111"]["active_count"] == 0
    # Second cancel: no double refund.
    assert cancel_listing(world, 111, lid,
                          now=NOW)["reason"] == "already_closed"
    assert res(fake_client, 111)["wood"] == 1000


def test_non_owner_cancel_blocked(world, fake_client):
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    result = cancel_listing(world, 222, lid, now=NOW)
    assert result["reason"] == "not_owner"
    assert res(fake_client, 111)["wood"] == 800        # still escrowed
    assert listing_doc(fake_client, lid)["status"] == "active"


def test_expiry_refund_once(world, fake_client):
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    assert expire_listing(world, lid, now=NOW)["action"] == "noop"
    assert res(fake_client, 111)["wood"] == 800
    assert expire_listing(world, lid, now=LATER)["action"] == "expired"
    assert res(fake_client, 111)["wood"] == 1000
    # Racing second expiry / sweep: refund stays exactly once.
    assert expire_listing(world, lid, now=LATER)["action"] == "noop"
    assert expire_stale(world, now=LATER) == 0
    assert res(fake_client, 111)["wood"] == 1000
    assert fake_client.data["market_sellers"]["111"]["active_count"] == 0


def test_buy_expired_listing_refunds_and_rejects(world, fake_client):
    lid = create_listing(world, 111, "wood", 200, 400,
                         now=NOW)["listing"]["id"]
    result = buy_listing(world, 222, lid, now=LATER)
    assert result["reason"] == "expired"
    assert res(fake_client, 222)["gold"] == 5000       # buyer uncharged
    assert res(fake_client, 111)["wood"] == 1000       # seller refunded
    assert listing_doc(fake_client, lid)["status"] == "expired"


def test_browse_lazy_expires(world, fake_client):
    create_listing(world, 111, "wood", 200, 400, now=NOW)
    fresh = create_listing(world, 222, "stone", 50, 100,
                           now=LATER)["listing"]
    active = list_active(world, now=LATER)             # browse sweep
    assert [l["id"] for l in active] == [fresh["id"]]
    assert res(fake_client, 111)["wood"] == 1000       # refunded by browse
    # Read-only mode (dashboard) hides stale without writing.
    create_listing(world, 111, "wood", 100, 200, now=NOW)
    assert all(l["seller_id"] != "111"
               for l in list_active(world, now=LATER, expire=False))
    assert res(fake_client, 111)["wood"] == 900        # not yet refunded


def test_browse_sorted_cheapest_unit_first(world, fake_client):
    create_listing(world, 111, "wood", 100, 400, now=NOW)   # 4.0/unit
    create_listing(world, 222, "wood", 100, 200, now=NOW)   # 2.0/unit
    create_listing(world, 333, "food", 100, 900, now=NOW)
    prices = [(l["resource"], l["price"])
              for l in list_active(world, now=NOW)]
    assert prices == [("food", 900), ("wood", 200), ("wood", 400)]


# ---------------- union interaction ----------------

def test_union_copies_stay_in_sync_and_same_union_blocked(db, fake_client):
    union = {"id": "u1", "name": "Unionia", "members": ["111", "222"]}
    shared = {"gold": 5000, "food": 1000, "wood": 1000, "stone": 1000}
    make_civ(fake_client, 111, "Unionia", union=union, resources=dict(shared))
    make_civ(fake_client, 222, "Unionia", union=union, resources=dict(shared))
    make_civ(fake_client, 333, "Outsider")

    lid = create_listing(db, 111, "wood", 200, 400, now=NOW)["listing"]["id"]
    # Escrow deducted from BOTH shared copies.
    assert res(fake_client, 111)["wood"] == 800
    assert res(fake_client, 222)["wood"] == 800
    # Union-mate can't buy the shared pool back.
    assert buy_listing(db, 222, lid, now=NOW)["reason"] == "same_union"
    # Outsider buys: payout lands in both seller copies.
    assert buy_listing(db, 333, lid, now=NOW)["status"] == "ok"
    assert res(fake_client, 111)["gold"] == 5380
    assert res(fake_client, 222)["gold"] == 5380
    assert res(fake_client, 333)["wood"] == 1200


# ---------------- simulated Discord ----------------

class FakeUser:
    def __init__(self, uid):
        self.id = int(uid)
        self.name = f"user{uid}"
        self.mention = f"<@{uid}>"
        self.bot = False


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeChannel:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append(content)
        return FakeMessage()


class FakeCtx:
    def __init__(self, author):
        self.author = author
        self.channel = FakeChannel()
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})
        return FakeMessage()


class FakeResponse:
    def __init__(self):
        self.messages = []
        self.edits = []
        self.deferred = False

    async def defer(self, **kwargs):
        self.deferred = True

    async def send_message(self, content=None, **kwargs):
        self.messages.append({"content": content, **kwargs})

    async def edit_message(self, **kwargs):
        self.edits.append(kwargs)


class FakeFollowup:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})
        return FakeMessage()


class FakeInteraction:
    def __init__(self, user, channel, data=None):
        self.user = user
        self.channel = channel
        self.data = data or {}
        self.response = FakeResponse()
        self.followup = FakeFollowup()
        self.message = FakeMessage()


class FakeBot:
    def __init__(self, db):
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()


def button(view, label_prefix):
    return next(c for c in view.children
                if (getattr(c, "label", None) or "").startswith(label_prefix))


def select(view):
    return next(c for c in view.children if hasattr(c, "options"))


def test_discord_list_browse_buy_by_other_viewer(world, fake_client):
    cog = MarketCog(FakeBot(world), now_fn=lambda: NOW)
    seller, buyer = FakeUser(111), FakeUser(222)

    async def scenario():
        ctx = FakeCtx(seller)
        await cog.market_list.callback(
            cog, ctx, resource="wood", amount=200, price=400)
        assert "Listed" in ctx.sent[0]["embed"].description
        # Seller opens the board; a DIFFERENT viewer clicks Buy.
        ctx2 = FakeCtx(seller)
        await cog.market_group.callback(cog, ctx2)
        view = ctx2.sent[0]["view"]
        assert isinstance(view, BrowseView)
        interaction = FakeInteraction(buyer, ctx2.channel)
        await button(view, "Buy").callback(interaction)
        return ctx2, view, interaction

    ctx2, view, interaction = asyncio.run(scenario())
    receipt = interaction.followup.sent[0]["embed"].description
    assert "Bought" in receipt and "20 tax burned" in receipt
    assert res(fake_client, 222)["wood"] == 1200
    assert res(fake_client, 111)["gold"] == 5380
    # Seller announced to in-channel; board refreshed to empty.
    assert any("<@111>" in (s or "") and "sold" in s
               for s in ctx2.channel.sent)
    assert view.listings == []


def test_discord_browse_pagination_author_only(world, fake_client):
    for uid in (111, 222, 333):
        for _ in range(2):
            create_listing(world, uid, "wood", 10, 20, now=NOW)
    cog = MarketCog(FakeBot(world), now_fn=lambda: NOW)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.market_group.callback(cog, ctx)
        view = ctx.sent[0]["view"]
        assert view.pages == 2 and len(view.page_listings()) == 5
        # Non-author can't page…
        stranger = FakeInteraction(FakeUser(999), ctx.channel)
        await button(view, "Next").callback(stranger)
        assert view.page == 0 and stranger.response.messages
        # …author can, and select changes the buy target.
        author = FakeInteraction(FakeUser(111), ctx.channel)
        await button(view, "Next").callback(author)
        assert view.page == 1 and len(view.page_listings()) == 1
        target = view.page_listings()[0]["id"]
        pick = FakeInteraction(FakeUser(222), ctx.channel,
                               data={"values": [target]})
        await select(view).callback(pick)
        assert view.selected_id == target

    asyncio.run(scenario())


def test_discord_mine_cancel_button(world, fake_client):
    lid = create_listing(world, 111, "stone", 100, 300,
                         now=NOW)["listing"]["id"]
    cog = MarketCog(FakeBot(world), now_fn=lambda: NOW)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.market_mine.callback(cog, ctx)
        view = ctx.sent[0]["view"]
        assert isinstance(view, MineView)
        # AuthorOnlyView blocks other clickers.
        stranger = FakeInteraction(FakeUser(222), ctx.channel)
        assert await view.interaction_check(stranger) is False
        interaction = FakeInteraction(FakeUser(111), ctx.channel)
        await button(view, "Cancel").callback(interaction)
        return view, interaction

    view, interaction = asyncio.run(scenario())
    assert "refunded from escrow" in \
        interaction.followup.sent[0]["embed"].description
    assert res(fake_client, 111)["stone"] == 1000
    assert listing_doc(fake_client, lid)["status"] == "cancelled"
    assert view.listings == []


def test_discord_buy_and_cancel_commands(world, fake_client):
    lid = create_listing(world, 111, "food", 100, 200,
                         now=NOW)["listing"]["id"]
    cog = MarketCog(FakeBot(world), now_fn=lambda: NOW)

    async def scenario():
        # Self-buy via command is rejected with a clean embed.
        ctx = FakeCtx(FakeUser(111))
        await cog.market_buy.callback(cog, ctx, listing_id=lid)
        assert "own listing" in ctx.sent[0]["embed"].description
        # Non-owner cancel via command is rejected.
        ctx2 = FakeCtx(FakeUser(222))
        await cog.market_cancel.callback(cog, ctx2, listing_id=lid)
        assert "Only the seller" in ctx2.sent[0]["embed"].description
        # Real buy via command.
        await cog.market_buy.callback(cog, ctx2, listing_id=lid)
        assert "Bought" in ctx2.sent[1]["embed"].description

    asyncio.run(scenario())
    assert res(fake_client, 222)["food"] == 1100
    assert res(fake_client, 111)["gold"] == 5000 + 190
