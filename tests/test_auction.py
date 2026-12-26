"""Resource auctions: escrow/bid/settle core against the fake
Firestore, plus simulated-Discord browse/select/bid-button/announcement
flows reusing the harness patterns from test_market.py.

Fake-transaction note (as test_market): writes apply immediately, so
sequential double-settle / second-bid tests verify the status-flip
logic inside the transaction; real Firestore retry-on-contention
makes the same logic race-safe live.
"""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from bot import auction
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.auction import (MAX_ACTIVE_AUCTIONS, cancel_auction,
                         create_auction, list_active, list_mine,
                         min_increment, next_min_bid, place_bid,
                         settle_auction, settle_expired, validate_auction)
from bot.civilization import CivilizationManager
from bot.commands.auction import AnnouncementView, AuctionCog, BrowseView

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
END = NOW + timedelta(hours=6)           # default duration
AFTER = END + timedelta(minutes=1)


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
    make_civ(fake_client, 222, "Bidderia")
    make_civ(fake_client, 333, "Thirdia")
    return db


def res(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]


def doc(fake_client, auction_id):
    return fake_client.data["auctions"][auction_id]


def make_auction(db, **kwargs):
    kwargs.setdefault("now", NOW)
    result = create_auction(db, 111, "wood", 200, 300, **kwargs)
    assert result["status"] == "ok", result
    return result["auction"]["id"]


# ---------------- pure validation / increments ----------------

def test_validation_bounds():
    assert validate_auction("wood", 200, 300) == ("wood", 200, 300, 6, None)
    assert validate_auction("gold", 200, 300) == "bad_resource"
    assert validate_auction("wood", 9, 300) == "bad_amount"
    assert validate_auction("wood", 100_001, 300) == "bad_amount"
    assert validate_auction("wood", 200, 9) == "bad_price"
    assert validate_auction("wood", 10, 501) == "bad_price"      # >50/unit
    assert validate_auction("wood", 200, 300, hours=0) == "bad_hours"
    assert validate_auction("wood", 200, 300, hours=49) == "bad_hours"
    assert validate_auction("wood", 200, 300, hours=48)[3] == 48
    assert validate_auction("wood", 200, 300, buyout=300) == "bad_buyout"
    assert validate_auction("wood", 200, 300, buyout=299) == "bad_buyout"
    assert validate_auction("wood", 10, 300, buyout=501) == "bad_buyout"
    assert validate_auction("lumber", 200, 300, buyout=1000)[4] == 1000


def test_min_increment_and_next_min():
    assert min_increment(100) == 10          # flat floor
    assert min_increment(200) == 10          # 5% == 10
    assert min_increment(201) == 11          # ceil(10.05)
    assert min_increment(1000) == 50
    assert next_min_bid({"starting_price": 300, "current_bid": 0,
                         "high_bidder_id": None}) == 300
    assert next_min_bid({"starting_price": 300, "current_bid": 400,
                         "high_bidder_id": "222"}) == 420


# ---------------- create / escrow / cap ----------------

def test_create_escrows_goods(world, fake_client):
    aid = make_auction(world, buyout=1000, channel_id=42, guild_id=7)
    assert res(fake_client, 111)["wood"] == 800
    assert res(fake_client, 111)["gold"] == 5000
    a = doc(fake_client, aid)
    assert a["status"] == "active" and a["starting_price"] == 300
    assert a["buyout_price"] == 1000 and a["current_bid"] == 0
    assert a["channel_id"] == "42" and a["guild_id"] == "7"
    assert fake_client.data["auction_sellers"]["111"]["active_count"] == 1


def test_create_insufficient_goods_and_cap(world, fake_client):
    result = create_auction(world, 111, "wood", 5000, 300, now=NOW)
    assert result["reason"] == "insufficient_goods"
    assert not fake_client.data.get("auctions")
    for _ in range(MAX_ACTIVE_AUCTIONS):
        make_auction(world)
    result = create_auction(world, 111, "wood", 10, 20, now=NOW)
    assert result["reason"] == "auction_cap"
    assert res(fake_client, 111)["wood"] == 1000 - 200 * MAX_ACTIVE_AUCTIONS
    # Another seller is unaffected.
    assert create_auction(world, 222, "wood", 10, 20,
                          now=NOW)["status"] == "ok"


# ---------------- bidding ----------------

def test_first_bid_escrows_and_below_starting_rejected(world, fake_client):
    aid = make_auction(world)
    result = place_bid(world, 222, aid, 299, now=NOW)
    assert result["reason"] == "below_minimum"
    assert result["minimum"] == 300
    assert res(fake_client, 222)["gold"] == 5000     # uncharged
    result = place_bid(world, 222, aid, 300, now=NOW)
    assert result["status"] == "ok" and result["bid"] == 300
    assert res(fake_client, 222)["gold"] == 4700     # escrowed
    a = doc(fake_client, aid)
    assert a["current_bid"] == 300 and a["high_bidder_id"] == "222"
    assert a["bid_count"] == 1


def test_outbid_refunds_previous_in_same_txn(world, fake_client):
    aid = make_auction(world)
    place_bid(world, 222, aid, 300, now=NOW)
    # 300 + max(10, 5%)=315 minimum; 314 rejected, 400 accepted.
    assert place_bid(world, 333, aid, 314,
                     now=NOW)["reason"] == "below_minimum"
    result = place_bid(world, 333, aid, 400, now=NOW)
    assert result["status"] == "ok"
    assert result["previous_bidder_id"] == "222"
    assert res(fake_client, 222)["gold"] == 5000     # fully refunded
    assert res(fake_client, 333)["gold"] == 4600     # escrowed
    assert doc(fake_client, aid)["high_bidder_id"] == "333"


def test_own_raise_escrows_difference_only(world, fake_client):
    aid = make_auction(world)
    place_bid(world, 222, aid, 300, now=NOW)
    result = place_bid(world, 222, aid, 500, now=NOW)
    assert result["status"] == "ok"
    assert result["previous_bidder_id"] is None      # no self-outbid DM
    assert res(fake_client, 222)["gold"] == 4500     # 500 total escrow
    assert doc(fake_client, aid)["current_bid"] == 500


def test_self_and_same_union_bid_blocked(db, fake_client):
    union = {"id": "u1", "name": "Unionia", "members": ["111", "222"]}
    shared = {"gold": 5000, "food": 1000, "wood": 1000, "stone": 1000}
    make_civ(fake_client, 111, "Unionia", union=union,
             resources=dict(shared))
    make_civ(fake_client, 222, "Unionia", union=union,
             resources=dict(shared))
    make_civ(fake_client, 333, "Outsider")
    aid = make_auction(db)
    assert res(fake_client, 222)["wood"] == 800      # both copies escrowed
    assert place_bid(db, 111, aid, 300, now=NOW)["reason"] == "self_bid"
    assert place_bid(db, 222, aid, 300, now=NOW)["reason"] == "same_union"
    assert place_bid(db, 333, aid, 300, now=NOW)["status"] == "ok"
    settled = settle_auction(db, aid, now=AFTER)
    assert settled["action"] == "sold"
    # Payout lands in both seller copies; goods to the outsider.
    assert res(fake_client, 111)["gold"] == 5000 + 285
    assert res(fake_client, 222)["gold"] == 5000 + 285
    assert res(fake_client, 333)["wood"] == 1200


def test_insufficient_gold_and_bad_bid(world, fake_client):
    make_civ(fake_client, 444, "Pooria", gold=100)
    aid = make_auction(world)
    result = place_bid(world, 444, aid, 300, now=NOW)
    assert result["reason"] == "insufficient_gold"
    assert result["needed"] == 300 and result["gold"] == 100
    assert res(fake_client, 444)["gold"] == 100
    assert place_bid(world, 222, aid, 0, now=NOW)["reason"] == "bad_bid"
    assert place_bid(world, 222, "nope", 300,
                     now=NOW)["reason"] == "not_found"
    assert doc(fake_client, aid)["bid_count"] == 0


def test_anti_snipe_extension_and_cap(world, fake_client):
    aid = make_auction(world, hours=1)
    ends = NOW + timedelta(hours=1)
    # Bid 60s before end -> +2min.
    result = place_bid(world, 222, aid, 300,
                       now=ends - timedelta(seconds=60))
    assert result["extended"] is True
    a = doc(fake_client, aid)
    assert a["extension_seconds"] == 120
    assert auction._parse_iso(a["ends_at"]) == ends + timedelta(minutes=2)
    # Keep sniping: extension caps at +30min total.
    now = ends + timedelta(minutes=1)
    for i in range(20):
        bid = next_min_bid(doc(fake_client, aid))
        result = place_bid(world, 333 if i % 2 == 0 else 222,
                           aid, bid, now=now)
        assert result["status"] == "ok", result
        a = doc(fake_client, aid)
        now = auction._parse_iso(a["ends_at"]) - timedelta(seconds=30)
    assert a["extension_seconds"] == 1800
    assert auction._parse_iso(a["ends_at"]) == ends + timedelta(minutes=30)


def test_buyout_settles_immediately_at_buyout(world, fake_client):
    aid = make_auction(world, buyout=1000)
    place_bid(world, 222, aid, 300, now=NOW)
    # Bid above buyout: charged exactly buyout, settles now.
    result = place_bid(world, 333, aid, 1500, now=NOW)
    assert result["status"] == "ok" and result["action"] == "buyout"
    assert result["bid"] == 1000
    assert res(fake_client, 333)["gold"] == 4000     # 1000 escrowed/paid
    assert res(fake_client, 333)["wood"] == 1200     # goods delivered
    assert res(fake_client, 222)["gold"] == 5000     # outbid refund
    assert res(fake_client, 111)["gold"] == 5000 + 950   # 5% tax burned
    a = doc(fake_client, aid)
    assert a["status"] == "sold" and a["winner_id"] == "333"
    assert a["tax"] == 50 and a["payout"] == 950
    assert fake_client.data["auction_sellers"]["111"]["active_count"] == 0
    # Further bids rejected, uncharged.
    assert place_bid(world, 222, aid, 2000,
                     now=NOW)["reason"] == "already_closed"
    assert res(fake_client, 222)["gold"] == 5000


# ---------------- cancel ----------------

def test_cancel_rules(world, fake_client):
    aid = make_auction(world)
    assert cancel_auction(world, 222, aid, now=NOW)["reason"] == "not_owner"
    result = cancel_auction(world, 111, aid, now=NOW)
    assert result["status"] == "ok" and result["action"] == "cancelled"
    assert res(fake_client, 111)["wood"] == 1000     # escrow refunded
    assert fake_client.data["auction_sellers"]["111"]["active_count"] == 0
    # No double refund.
    assert cancel_auction(world, 111, aid,
                          now=NOW)["reason"] == "already_closed"
    assert res(fake_client, 111)["wood"] == 1000

    aid2 = make_auction(world)
    place_bid(world, 222, aid2, 300, now=NOW)
    assert cancel_auction(world, 111, aid2, now=NOW)["reason"] == "has_bids"
    assert doc(fake_client, aid2)["status"] == "active"


# ---------------- settlement ----------------

def test_expiry_settle_winner_seller_tax(world, fake_client):
    aid = make_auction(world)
    place_bid(world, 222, aid, 400, now=NOW)
    assert settle_auction(world, aid, now=NOW)["action"] == "not_ended"
    result = settle_auction(world, aid, now=AFTER)
    assert result["action"] == "sold"
    assert (result["winning_bid"], result["tax"],
            result["payout"]) == (400, 20, 380)
    assert res(fake_client, 222)["wood"] == 1200     # goods to winner
    assert res(fake_client, 222)["gold"] == 4600     # escrow was the pay
    assert res(fake_client, 111)["gold"] == 5380
    assert fake_client.data["auction_sellers"]["111"]["active_count"] == 0


def test_no_bid_refund_and_double_settle_race(world, fake_client):
    aid = make_auction(world)
    result = settle_auction(world, aid, now=AFTER)
    assert result["action"] == "unsold"
    assert res(fake_client, 111)["wood"] == 1000     # escrow back
    # Loop + lazy race: second settle / sweep no-op, refund once.
    assert settle_auction(world, aid, now=AFTER)["action"] == "noop"
    assert settle_expired(world, now=AFTER) == []
    assert res(fake_client, 111)["wood"] == 1000
    assert fake_client.data["auction_sellers"]["111"]["active_count"] == 0


def test_bid_after_end_lazy_settles(world, fake_client):
    aid = make_auction(world)
    place_bid(world, 222, aid, 400, now=NOW)
    result = place_bid(world, 333, aid, 500, now=AFTER)
    assert result["reason"] == "ended"
    assert result["settlement"]["action"] == "sold"
    assert res(fake_client, 333)["gold"] == 5000     # late bidder uncharged
    assert res(fake_client, 222)["wood"] == 1200     # winner got goods
    assert res(fake_client, 111)["gold"] == 5380


def test_browse_order_mine_and_readonly(world, fake_client):
    late = create_auction(world, 111, "wood", 100, 200, hours=24,
                          now=NOW)["auction"]
    soon = create_auction(world, 222, "stone", 100, 200, hours=1,
                          now=NOW)["auction"]
    place_bid(world, 333, soon["id"], 200, now=NOW)
    active = list_active(world, now=NOW)
    assert [a["id"] for a in active] == [soon["id"], late["id"]]
    mine = list_mine(world, 333, now=NOW)
    assert [a["id"] for a in mine["winning"]] == [soon["id"]]
    assert mine["selling"] == []
    # Read-only (dashboard): ended hidden, not settled.
    assert list_active(world, now=AFTER, settle=False) == \
        [a for a in active if a["id"] == late["id"]]
    assert doc(fake_client, soon["id"])["status"] == "active"
    # Discord browse lazy-settles the ended one.
    remaining = list_active(world, now=AFTER, settle=True)
    assert [a["id"] for a in remaining] == [late["id"]]
    assert doc(fake_client, soon["id"])["status"] == "sold"
    assert res(fake_client, 333)["stone"] == 1100


# ---------------- simulated Discord ----------------

class FakeUser:
    def __init__(self, uid):
        self.id = int(uid)
        self.name = f"user{uid}"
        self.mention = f"<@{uid}>"
        self.bot = False
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


class FakeMessage:
    _next_id = 9000

    def __init__(self):
        FakeMessage._next_id += 1
        self.id = FakeMessage._next_id
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeChannel:
    def __init__(self, cid=42):
        self.id = cid
        self.sent = []
        self.messages = {}

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})
        msg = FakeMessage()
        self.messages[msg.id] = msg
        return msg

    async def fetch_message(self, message_id):
        return self.messages[int(message_id)]


class FakeCtx:
    def __init__(self, author, channel=None):
        self.author = author
        self.channel = channel or FakeChannel()
        self.guild = type("G", (), {"id": 7})()
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})
        msg = FakeMessage()
        self.channel.messages[msg.id] = msg
        return msg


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
        self.users = {}
        self.channels = {}

    def get_user(self, uid):
        return self.users.get(int(uid))

    def get_channel(self, cid):
        return self.channels.get(int(cid))


def button(view, label_prefix):
    return next(c for c in view.children
                if (getattr(c, "label", None) or "").startswith(label_prefix))


def select(view):
    return next(c for c in view.children if hasattr(c, "options"))


def make_cog(world, fake_client, now=NOW):
    bot = FakeBot(world)
    for uid in (111, 222, 333):
        bot.users[uid] = FakeUser(uid)
    bot.channels[42] = FakeChannel(42)
    return AuctionCog(bot, now_fn=lambda: now), bot


def test_discord_create_announce_and_bid_buttons(world, fake_client):
    cog, bot = make_cog(world, fake_client)

    async def scenario():
        ctx = FakeCtx(bot.users[111], bot.channels[42])
        await cog.auction_create.callback(
            cog, ctx, resource="wood", amount=200, starting_price=300,
            hours=6, buyout=1000)
        view = ctx.sent[0]["view"]
        assert isinstance(view, AnnouncementView)
        assert "New auction" in ctx.sent[0]["embed"].description
        aid = view.auction_id
        # Announcement message id stored for later edits.
        assert doc(fake_client, aid)["message_id"] is not None
        # Another player bids the minimum from the announcement.
        i1 = FakeInteraction(bot.users[222], ctx.channel)
        await button(view, "Bid 300").callback(i1)
        assert "high bidder" in i1.followup.sent[0]["embed"].description
        # Third player outbids with +10% (330) from a fresh view.
        fresh = auction.get_auction(world, aid)
        view2 = AnnouncementView(cog, fresh)
        i2 = FakeInteraction(bot.users[333], ctx.channel)
        await button(view2, "Bid 330").callback(i2)
        return aid, i2

    aid, _i2 = asyncio.run(scenario())
    assert res(fake_client, 222)["gold"] == 5000     # refunded
    assert res(fake_client, 333)["gold"] == 4670     # 330 escrowed
    assert doc(fake_client, aid)["current_bid"] == 330
    # Outbid DM delivered to the previous bidder.
    assert any("outbid" in (d or "") for d in bot.users[222].dms)
    # Announcement message was edited to the new state.
    msg_id = int(doc(fake_client, aid)["message_id"])
    assert bot.channels[42].messages[msg_id].edits


def test_discord_browse_select_detail_bid(world, fake_client):
    aid = make_auction(world)
    create_auction(world, 222, "stone", 100, 200, hours=24, now=NOW)
    cog, bot = make_cog(world, fake_client)

    async def scenario():
        ctx = FakeCtx(bot.users[333], bot.channels[42])
        await cog.auction_group.callback(cog, ctx)
        view = ctx.sent[0]["view"]
        assert isinstance(view, BrowseView)
        assert view.auctions[0]["id"] == aid         # ending soonest first
        # Select -> detail with bid buttons.
        pick = FakeInteraction(bot.users[333], ctx.channel,
                               data={"values": [aid]})
        await select(view).callback(pick)
        assert view.detail["id"] == aid
        detail = pick.response.edits[0]["embed"]
        assert "Current bid" in [f.name for f in detail.fields]
        # Bid from detail; view refreshes to new high bid.
        i = FakeInteraction(bot.users[333], ctx.channel)
        i.message = pick.message
        await button(view, "Bid 300").callback(i)
        assert "high bidder" in i.followup.sent[0]["embed"].description
        assert view.detail["current_bid"] == 300
        # Back to board.
        back = FakeInteraction(bot.users[333], ctx.channel)
        await button(view, "◀ Back").callback(back)
        assert view.detail is None

    asyncio.run(scenario())
    assert res(fake_client, 333)["gold"] == 4700


def test_discord_bid_cancel_mine_commands(world, fake_client):
    aid = make_auction(world)
    cog, bot = make_cog(world, fake_client)

    async def scenario():
        # Seller self-bid via command rejected cleanly.
        ctx = FakeCtx(bot.users[111], bot.channels[42])
        await cog.auction_bid.callback(cog, ctx, auction_id=aid,
                                       amount=300)
        assert "own auction" in ctx.sent[0]["embed"].description
        # Real bid, then cancel-with-bids rejected, mine shows winning.
        ctx2 = FakeCtx(bot.users[222], bot.channels[42])
        await cog.auction_bid.callback(cog, ctx2, auction_id=aid,
                                       amount=350)
        assert "high bidder" in ctx2.sent[0]["embed"].description
        await cog.auction_cancel.callback(cog, ctx, auction_id=aid)
        assert "already has bids" in ctx.sent[1]["embed"].description
        await cog.auction_mine.callback(cog, ctx2)
        fields = [f.name for f in ctx2.sent[1]["embed"].fields]
        assert any("Winning" in f for f in fields)
        await cog.auction_help.callback(cog, ctx2)
        assert "Rules" in [f.name for f in ctx2.sent[2]["embed"].fields]

    asyncio.run(scenario())
    assert res(fake_client, 222)["gold"] == 4650


def test_discord_settle_loop_announces_and_dms(world, fake_client):
    aid = make_auction(world, channel_id=42, guild_id=7)
    place_bid(world, 222, aid, 400, now=NOW)
    cog, bot = make_cog(world, fake_client, now=AFTER)

    settled = asyncio.run(cog.settle_expired_once())
    assert [s["action"] for s in settled] == ["sold"]
    assert any("sold" in (s["content"] or "")
               for s in bot.channels[42].sent)
    assert any("sold" in (d or "") for d in bot.users[111].dms)
    assert any("sold" in (d or "") for d in bot.users[222].dms)
    # Second sweep: exactly-once, nothing re-announced or re-paid.
    assert asyncio.run(cog.settle_expired_once()) == []
    assert res(fake_client, 111)["gold"] == 5380
    assert res(fake_client, 222)["wood"] == 1200


def test_dashboard_auctions_page(world, fake_client, monkeypatch):
    aid = make_auction(world)
    place_bid(world, 222, aid, 400, now=NOW)
    import web.dashboard as dashboard
    monkeypatch.setattr(dashboard, "db", world)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(world))
    client = dashboard.app.test_client()
    page = client.get("/auctions")
    assert page.status_code == 200
    body = page.get_data(as_text=True)
    assert aid in body and "Selleria" in body and "Bidderia" in body
    # GET is side-effect free: auction still active, nothing settled.
    assert doc(fake_client, aid)["status"] == "active"
