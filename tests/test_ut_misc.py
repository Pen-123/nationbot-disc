"""Union-treatment misc/progression: annex proposal flow, store /
black-market charge safety, market + auction escrow guards, claim
idempotency, prestige union guard, spy target guards."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot.commands.auction import AuctionCog
from bot.commands.espionage import EspionageCog
from bot.commands.market import MarketCog
from bot.commands.prestige import PrestigeCog
from bot.commands.quests import QuestsCog
from bot.commands.seasons import SeasonsCog
from bot.commands.store import StoreCommands
from bot.commands.tutorial import DailyCog, TutorialCog
from bot.commands.unions import AnnexProposalView, UnionCommands
from bot.database import Database
from bot.quests import daily_quests
from conftest import FakeFirestoreClient
from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                    FakeMessage, FakeUser, make_civ)


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=5000, wood=1000, stone=1000,
             territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", gold=3000, wood=1000,
             territories=("Spain",))
    make_civ(client, 333, "Poorland", gold=10, wood=0, stone=0,
             territories=("Italy",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222"), ("Italy", "333")]:
        client.seed("territories", province, {"owner_id": owner})
    bot = FakeBot(db)
    bot.get_user = lambda uid: Member(uid)
    return client, db, bot


def _ctx(uid, name="Tester"):
    ctx = FakeCtx(Member(uid, name))
    ctx.guild = type("G", (), {"name": "Test Guild"})()
    return ctx


def _res(client, uid):
    return client.data["civilizations"][str(uid)]["resources"]


# ---------------------------------------------------------------- annex
def test_annex_propose_button_accept_wrong_clicker_and_decline():
    client, db, bot = _world()
    cog = UnionCommands(bot)

    async def run():
        ctx_a, ctx_b = _ctx(111, "A"), _ctx(222, "B")
        await cog.annex.callback(cog, ctx_a, country="Spain")
        sent = ctx_a.sent[-1]
        assert "<@222>" in sent["content"]          # target pinged
        assert "only the province" in sent["embed"].description
        view = sent["view"]
        assert isinstance(view, AnnexProposalView)
        # Duplicate pending request blocked.
        await cog.annex.callback(cog, ctx_a, country="Spain")
        assert "already have a pending" in ctx_a.sent[-1]["content"]
        # Wrong clicker (the requester) cannot accept.
        wrong = FakeInteraction(Member(111, "A"))
        await view.accept_button.callback(wrong)
        assert "isn't for you" in wrong.response.messages[0]["content"]
        assert db.get_territory_owner("Madrid (Spain)") == "222"
        # Target accepts via button: province transfers, nothing else.
        gold_a, gold_b = _res(client, 111)["gold"], _res(client, 222)["gold"]
        ok_click = FakeInteraction(Member(222, "B"))
        await view.accept_button.callback(ok_click)
        assert "peacefully annexed" in \
            ok_click.followup.sent[0]["content"]
        assert db.get_territory_owner("Madrid (Spain)") == "111"
        assert "Madrid (Spain)" in db.get_civilization("111")["owned_territories"]
        assert "Madrid (Spain)" not in \
            db.get_civilization("222")["owned_territories"]
        assert _res(client, 111)["gold"] == gold_a
        assert _res(client, 222)["gold"] == gold_b
        # land_size display totals resynced for both sides.
        # 222 keeps the rest of Spain's states after annexing Madrid.
        assert db.get_civilization("222")["territory"]["land_size"] > 0
        assert db.get_civilization("111")["territory"]["land_size"] > 0
        # Second proposal declined with no-arg command (no ID copying).
        await cog.annex.callback(cog, ctx_b, country="France")
        assert isinstance(ctx_b.sent[-1]["view"], AnnexProposalView)
        await cog.decline_annex.callback(cog, ctx_a)
        assert "declined" in ctx_a.sent[-1]["content"]
        assert db.get_territory_owner("Île-de-France (France)") == "111"
        # Guards: own territory, unknown province, no civ.
        await cog.annex.callback(cog, ctx_a, country="France")
        assert "already yours" in ctx_a.sent[-1]["content"]
        await cog.annex.callback(cog, ctx_a, country="Atlantis")
        assert "No province" in ctx_a.sent[-1]["content"]
        ctx_ghost = _ctx(999)
        await cog.annex.callback(cog, ctx_ghost, country="Italy")
        assert ".start" in ctx_ghost.sent[-1]["content"]
        # Expired request cannot be accepted.
        old = (datetime.now(timezone.utc).replace(tzinfo=None)
               - timedelta(hours=25)).isoformat()
        client.seed("annex_requests", "old1", {
            "requester_id": "222", "target_id": "111",
            "territory": "Germany", "status": "pending",
            "created_at": old})
        await cog.accept_annex.callback(cog, ctx_a, "old1")
        assert "expired" in ctx_a.sent[-1]["content"]
        assert db.get_territory_owner("Germany") == "111"

    asyncio.run(run())


def test_annex_union_territory_guard():
    client, _db, bot = _world()
    union = {"id": "u1", "name": "Big Union", "members": ["222", "333"]}
    for uid in ("222", "333"):
        client.data["civilizations"][uid]["union"] = dict(union)
    cog = UnionCommands(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.annex.callback(cog, ctx, country="Spain")
        assert "union" in ctx.sent[-1]["content"]
        assert "annex_requests" not in client.data or \
            not client.data["annex_requests"]

    asyncio.run(run())


# ---------------------------------------------------------------- store
def test_store_insufficient_no_charge_and_double_click_one_charge():
    client, _db, bot = _world()
    cog = StoreCommands(bot)

    async def run():
        # Insufficient: no charge, missing amounts named.
        ok, text = await cog.purchase_upgrade("333", "farm_upgrade")
        assert not ok and "Nothing was charged" in text
        assert _res(client, 333)["gold"] == 10
        # Double-click Buy: one charge only.
        ctx = _ctx(111, "A")
        await cog.view_store.callback(cog, ctx)
        view = ctx.sent[-1]["view"]
        view.selected = "walls"          # 1500 gold, 500 stone
        first = FakeInteraction(Member(111, "A"))
        await view.buy_button.callback(first)
        assert _res(client, 111)["gold"] == 3500
        assert _res(client, 111)["stone"] == 500
        second = FakeInteraction(Member(111, "A"))
        await view.buy_button.callback(second)
        assert "Already bought" in \
            second.response.messages[0]["content"]
        assert _res(client, 111)["gold"] == 3500
        # Racing direct purchases of the same item also charge once.
        results = await asyncio.gather(
            cog.purchase_upgrade("111", "granary"),
            cog.purchase_upgrade("111", "granary"))
        assert sorted(ok for ok, _ in results) == [False, True]
        assert _res(client, 111)["gold"] == 3500 - 750

    asyncio.run(run())


def test_blackmarket_confirm_before_charge_and_cancel_free():
    client, _db, bot = _world()
    cog = StoreCommands(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.black_market.callback(cog, ctx)
        view = ctx.sent[-1]["view"]
        assert "Entry fee" in ctx.sent[-1]["embed"].description
        assert _res(client, 111)["gold"] == 5000   # preview: no charge
        cancel = FakeInteraction(Member(111, "A"))
        await view.cancel_button.callback(cancel)
        assert _res(client, 111)["gold"] == 5000
        # Confirm charges exactly the previewed fee, once.
        ctx2 = _ctx(111, "A")
        await cog.black_market.callback(cog, ctx2)
        view2 = ctx2.sent[-1]["view"]
        assert view2.fee == 1000
        click = FakeInteraction(Member(111, "A"))
        await view2.confirm_button.callback(click)
        assert _res(client, 111)["gold"] == 4000
        assert len(client.data["civilizations"]["111"]
                   ["hyper_items"]) == 1
        again = FakeInteraction(Member(111, "A"))
        await view2.confirm_button.callback(again)
        assert "Already decided" in again.response.messages[0]["content"]
        assert _res(client, 111)["gold"] == 4000

    asyncio.run(run())


# ------------------------------------------------------- market/auction
def test_market_list_buy_escrow_tax_and_own_listing_guard():
    client, _db, bot = _world()
    cog = MarketCog(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.market_list.callback(
            cog, ctx, resource="wood", amount=200, price=400)
        assert _res(client, 111)["wood"] == 800      # escrowed
        lid = next(iter(client.data["market_listings"]))
        # Own-listing buy rejected, nothing moves.
        await cog.market_buy.callback(cog, ctx, listing_id=lid)
        assert "own listing" in ctx.sent[-1]["embed"].description
        assert _res(client, 111)["gold"] == 5000
        # Real buy: buyer -400 gold +200 wood; seller +380 (20 tax).
        ctx_b = _ctx(222, "B")
        await cog.market_buy.callback(cog, ctx_b, listing_id=lid)
        assert "Bought" in ctx_b.sent[-1]["embed"].description
        assert _res(client, 222)["gold"] == 2600
        assert _res(client, 222)["wood"] == 1200
        assert _res(client, 111)["gold"] == 5380
        # Double buy of the closed listing: not charged again.
        await cog.market_buy.callback(cog, ctx_b, listing_id=lid)
        assert "not" in ctx_b.sent[-1]["embed"].description
        assert _res(client, 222)["gold"] == 2600
        # No-arg usage instead of a converter error.
        await cog.market_buy.callback(cog, ctx_b)
        assert "Usage" in ctx_b.sent[-1]["content"]

    asyncio.run(run())


def test_auction_own_bid_guard_and_escrow():
    client, _db, bot = _world()
    cog = AuctionCog(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.auction_create.callback(
            cog, ctx, resource="wood", amount=200, starting_price=300)
        assert _res(client, 111)["wood"] == 800      # escrowed
        aid = next(iter(client.data["auctions"]))
        await cog.auction_bid.callback(
            cog, ctx, auction_id=aid, amount=300)
        assert "own auction" in ctx.sent[-1]["embed"].description
        assert _res(client, 111)["gold"] == 5000     # not charged
        ctx_b = _ctx(222, "B")
        await cog.auction_bid.callback(
            cog, ctx_b, auction_id=aid, amount=300)
        assert "high bidder" in ctx_b.sent[-1]["embed"].description
        assert _res(client, 222)["gold"] == 2700     # bid escrowed
        await cog.auction_bid.callback(cog, ctx_b)
        assert "Usage" in ctx_b.sent[-1]["content"]

    asyncio.run(run())


# ------------------------------------------------------------ claims etc
def test_questclaim_double_claim_no_dupe():
    client, _db, bot = _world()
    cog = QuestsCog(bot)
    today = datetime.now(timezone.utc).date()
    quests = daily_quests("111", today)
    counters = {q["counter"]: q["target"] for q in quests}
    client.seed("daily_quests", f"111_{today.isoformat()}",
                {"counters": counters, "claimed": []})

    async def run():
        first = await cog.claim_text("111")
        assert "Claimed 3 quest(s)" in first
        gold = _res(client, 111)["gold"]
        assert gold > 5000
        second = await cog.claim_text("111")
        assert "Already claimed" in second
        assert _res(client, 111)["gold"] == gold

    asyncio.run(run())


def test_daily_double_claim_no_dupe():
    client, _db, bot = _world()
    cog = DailyCog(bot)

    async def run():
        text, _profile = await cog.claim("111")
        assert "Daily reward claimed" in text
        gold = _res(client, 111)["gold"]
        assert gold > 5000
        text2, _ = await cog.claim("111")
        assert "Already claimed today" in text2
        assert _res(client, 111)["gold"] == gold

    asyncio.run(run())


def test_prestige_union_guard_message():
    client, _db, bot = _world()
    union = {"id": "u1", "name": "Big Union", "members": ["111", "222"]}
    for uid in ("111", "222"):
        client.data["civilizations"][uid]["union"] = dict(union)
    cog = PrestigeCog(bot)

    async def run():
        preview = await cog._preview("111")
        embed = cog._embed(preview)
        assert any("Blocked: union" in f.name for f in embed.fields)
        ok, text = await cog.execute("111", preview["token"])
        assert not ok and ".leave" in text
        assert "111" in client.data["civilizations"]

    asyncio.run(run())


def test_spy_self_and_no_civ_guards_before_menu():
    _client, _db, bot = _world()
    cog = EspionageCog(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.spy.callback(cog, ctx, target=Member(111, "A"))
        assert "your own civilization" in ctx.sent[-1]["content"]
        assert ctx.sent[-1].get("view") is None
        # Attacker without a civ gets the .start hint, no menu.
        ctx2 = _ctx(999, "Ghost")
        await cog.spy.callback(cog, ctx2, target=Member(222, "B"))
        assert ".start" in ctx2.sent[-1]["content"]
        assert ctx2.sent[-1].get("view") is None

    asyncio.run(run())


def test_tutorial_skip_without_civ_does_not_forfeit():
    client, _db, bot = _world()
    cog = TutorialCog(bot)

    async def run():
        text = await cog.skip("999")
        assert ".start" in text
        progress = client.data.get("tutorial_progress", {})
        assert not (progress.get("999") or {}).get("skipped")
        ctx = _ctx(111, "A")
        await cog.tutorial.callback(cog, ctx, action="bogus")
        assert "Usage" in ctx.sent[-1]["content"]

    asyncio.run(run())


def test_seasonclaim_no_civ_message():
    _client, _db, bot = _world()
    cog = SeasonsCog(bot)
    text = asyncio.run(cog.claim_text("999"))
    assert ".start" in text or "top 3" in text
