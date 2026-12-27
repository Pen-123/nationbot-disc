"""Union treatment for diplomacy: proposal buttons, no-ID answers,
duplicate/self/same-union guards, stale-state rechecks, and
exactly-once resource movement."""
import asyncio

import discord

from bot.commands.diplomacy import DiplomacyCommands
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeInteraction, \
    FakeMessage, FakeUser, button, make_civ


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


def _world(war=False):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=5000, food=1000,
             territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", gold=3000, food=2000,
             territories=("Spain",))
    make_civ(client, 333, "Thirdland", gold=1000, territories=("Italy",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222"), ("Italy", "333")]:
        client.seed("territories", province, {"owner_id": owner})
    if war:
        client.seed("wars", "w1", {
            "attacker_id": "111", "defender_id": "222",
            "result": "ongoing", "war_type": "standard"})
    bot = FakeBot(db)
    bot.fetch_user = lambda uid: _fetch(uid)
    return client, db, bot


async def _fetch(uid):
    return Member(uid)


def _res(client, uid, resource="gold"):
    return client.data["civilizations"][str(uid)]["resources"][resource]


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def test_ally_button_accept_wrong_clicker_and_duplicate_guard():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a = FakeCtx(a)
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Iron Pact")
        msg = ctx_a.sent[-1]
        assert "Alliance Proposal" in msg["embed"].title
        assert "<@222>" in msg["content"]          # channel ping
        assert b.dms and "Iron Pact" in b.dms[0]   # DM attempt
        view = msg["view"]
        assert view.timeout == 24 * 3600
        # Duplicate pending, either direction.
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Second")
        assert "already a pending" in _last(ctx_a)
        ctx_b = FakeCtx(b)
        await cog.propose_alliance.callback(
            cog, ctx_b, a, alliance_name="Reverse")
        assert "already a pending" in _last(ctx_b)
        # Wrong clicker rejected, nothing formed.
        stranger = FakeInteraction(Member(999, "mallory"))
        # discord.py runs interaction_check before the button callback.
        assert await view.interaction_check(stranger) is False
        assert "isn't addressed to you" in \
            stranger.response.messages[0]["content"]
        assert db.find_alliance_for_user("111") is None
        # Proposer can't accept their own proposal (no-ID path).
        await cog.accept_alliance.callback(cog, ctx_a)
        assert "no pending proposal" in _last(ctx_a)
        # Target clicks Accept.
        target = FakeInteraction(b)
        await button(view, "Accept").callback(target)
        assert "Alliance Formed" in target.original_edits[0]["content"]
        alliance = db.find_alliance_for_user("111")
        assert alliance["name"] == "Iron Pact"
        assert sorted(alliance["members"]) == ["111", "222"]
        # Already-allied pair guard; but allying a THIRD nation is
        # fine now (multiple bilateral alliances, HOI4-style).
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Again")
        assert "already in an alliance together" in _last(ctx_a)
        await cog.propose_alliance.callback(
            cog, ctx_a, Member(333, "carol"), alliance_name="Third")
        assert "already in the" not in str(ctx_a.sent[-1])
        # Break dissolves a 2-member alliance and pings the other side.
        await cog.break_alliance.callback(cog, ctx_a)
        assert "dissolved" in ctx_a.sent[-2]["embed"].description
        assert "<@222>" in _last(ctx_a)
        assert db.find_alliance_for_user("111") is None

    asyncio.run(run())


def test_ally_decline_and_accept_without_id():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Nope Pact")
        await cog.reject_alliance.callback(cog, ctx_b)  # no ID
        assert "declined" in _last(ctx_b)
        assert db.find_alliance_for_user("111") is None
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Yep Pact")
        await cog.accept_alliance.callback(cog, ctx_b)  # no ID
        assert "Alliance Formed" in _last(ctx_b)
        assert db.find_alliance_for_user("222")["name"] == "Yep Pact"
        # Answering again: nothing pending, no double-form.
        await cog.accept_alliance.callback(cog, ctx_b)
        assert "no pending proposal" in _last(ctx_b)

    asyncio.run(run())


def test_trade_accept_moves_exactly_once():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        # Self / same-resource / negative guards (dupe vectors).
        await cog.propose_trade.callback(cog, ctx_a, a, "gold", 100,
                                         "food", 50)
        assert "yourself" in _last(ctx_a)
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 100,
                                         "gold", 50)
        assert "itself" in _last(ctx_a)
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", -100,
                                         "food", 50)
        assert "positive" in _last(ctx_a)
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 500,
                                         "food", 300)
        view = ctx_a.sent[-1]["view"]
        assert b.dms and "500" in b.dms[0]
        # Duplicate pending blocked.
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 1,
                                         "food", 1)
        assert "already a pending trade" in _last(ctx_a)
        # Button accept.
        target = FakeInteraction(b)
        await button(view, "Accept").callback(target)
        assert "Trade Accepted" in target.original_edits[0]["content"]
        assert (_res(client, 111), _res(client, 111, "food")) == (4500, 1300)
        assert (_res(client, 222), _res(client, 222, "food")) == (3500, 1700)
        # Double-accept via command: no second movement.
        await cog.accept_trade.callback(cog, ctx_b)
        assert "no pending proposal" in _last(ctx_b)
        assert (_res(client, 111), _res(client, 222)) == (4500, 3500)

    asyncio.run(run())


def test_trade_accept_when_payer_spent_funds_fails_cleanly():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 500,
                                         "food", 300)
        # Proposer spends the offered gold meanwhile.
        client.data["civilizations"]["111"]["resources"]["gold"] = 100
        bot.civ_manager._invalidate_civ("111")
        await cog.accept_trade.callback(cog, ctx_b)  # no ID
        assert "no longer have" in _last(ctx_b)
        assert "nothing moved" in _last(ctx_b)
        # Zero movement on either side.
        assert (_res(client, 111), _res(client, 111, "food")) == (100, 1000)
        assert (_res(client, 222), _res(client, 222, "food")) == (3000, 2000)
        # Target-broke variant.
        client.data["civilizations"]["111"]["resources"]["gold"] = 5000
        bot.civ_manager._invalidate_civ("111")
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 500,
                                         "food", 300)
        client.data["civilizations"]["222"]["resources"]["food"] = 10
        bot.civ_manager._invalidate_civ("222")
        await cog.accept_trade.callback(cog, ctx_b)
        assert "You no longer have" in _last(ctx_b)
        assert (_res(client, 111), _res(client, 222)) == (5000, 3000)

    asyncio.run(run())


def test_peace_flow_end_to_end_with_terms():
    client, db, bot = _world(war=True)
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        # Drafted-terms offer seeded the way .peacedraft creates it,
        # announced through the same proposal path.
        offer_id = db.create_peace_offer(
            "111", "222", offer_type="peace",
            terms={"gold": 400, "food": 0, "wood": 0, "stone": 0,
                   "annex_territories": [], "ceasefire_hours": 0})
        db.update_document("peace_offers", offer_id,
                           {"expires_at": "2999-01-01T00:00:00"})
        # Duplicate offer between the pair is blocked.
        await cog.simple_peace.callback(cog, ctx_a, target=b)
        assert "already a pending" in _last(ctx_a)
        # Accept without ID: pays exactly the terms, war ends.
        await cog.accept_peace.callback(cog, ctx_b)
        assert "Peace Accepted" in _last(ctx_b)
        assert (_res(client, 111), _res(client, 222)) == (5400, 2600)
        assert client.data["wars"]["w1"]["result"] == "peace"
        # Double-accept cannot pay twice.
        await cog.accept_peace.callback(cog, ctx_b, offer_id)
        assert "isn't waiting for you" in _last(ctx_b)
        assert (_res(client, 111), _res(client, 222)) == (5400, 2600)
        # Not at war anymore.
        await cog.simple_peace.callback(cog, ctx_a, target=b)
        assert "not at war" in _last(ctx_a)

    asyncio.run(run())


def test_simplepeace_button_and_unaffordable_terms_keep_offer():
    client, db, bot = _world(war=True)
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        await cog.simple_peace.callback(cog, ctx_a, target=b)
        view = ctx_a.sent[-1]["view"]
        assert view is not None and b.dms
        target = FakeInteraction(b)
        await button(view, "Decline").callback(target)
        assert "declined" in target.original_edits[0]["content"]
        assert client.data["wars"]["w1"]["result"] == "ongoing"
        # Unaffordable terms: clean failure, no movement, offer stays.
        offer_id = db.create_peace_offer(
            "111", "222", offer_type="peace",
            terms={"gold": 99999, "annex_territories": [],
                   "ceasefire_hours": 0})
        await cog.accept_peace.callback(cog, ctx_b)
        assert "can't cover" in _last(ctx_b)
        assert (_res(client, 111), _res(client, 222)) == (5000, 3000)
        assert db.get_peace_offer_by_id(offer_id) is not None
        await cog.reject_peace.callback(cog, ctx_b)
        assert "declined" in _last(ctx_b)

    asyncio.run(run())


def test_ceasefire_flow_and_break():
    client, db, bot = _world(war=True)
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        await cog.ceasefire.callback(cog, ctx_a, b, 24)
        view = ctx_a.sent[-1]["view"]
        assert view is not None and b.dms
        target = FakeInteraction(b)
        await button(view, "Accept").callback(target)
        assert "Ceasefire Accepted" in target.original_edits[0]["content"]
        assert client.data["wars"]["w1"]["result"] == "ongoing"
        assert db.get_active_ceasefire("111", "222") is not None
        # Second ceasefire while one is active.
        await cog.ceasefire.callback(cog, ctx_a, b, 12)
        assert "already an active ceasefire" in _last(ctx_a)
        # List + break (pings the other side, -15 happiness).
        await cog.list_ceasefires.callback(cog, ctx_b)
        assert "Active Ceasefires" in ctx_b.sent[-1]["embed"].title
        happiness_before = client.data["civilizations"]["111"][
            "population"]["happiness"]
        await cog.break_ceasefire.callback(cog, ctx_a, b)
        assert "<@222>" in ctx_a.sent[-1]["content"]
        assert db.get_active_ceasefire("111", "222") is None
        assert client.data["civilizations"]["111"]["population"][
            "happiness"] == happiness_before - 15
        await cog.break_ceasefire.callback(cog, ctx_a, b)
        assert "No active ceasefire" in _last(ctx_a)

    asyncio.run(run())


def test_send_guards_and_balances():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a = FakeCtx(a)
        await cog.send_resources.callback(cog, ctx_a, a, "gold", 100)
        assert "yourself" in _last(ctx_a)
        await cog.send_resources.callback(cog, ctx_a, b, "gold", 99999)
        assert "Nothing was sent" in _last(ctx_a)
        await cog.send_resources.callback(cog, ctx_a, b, "gold", 0)
        assert "positive" in _last(ctx_a)
        await cog.send_resources.callback(
            cog, ctx_a, Member(999, "ghost"), "gold", 100)
        assert "doesn't have a civilization" in _last(ctx_a)
        assert _res(client, 111) == 5000  # untouched by every failure
        await cog.send_resources.callback(cog, ctx_a, b, "gold", 1000)
        embed = ctx_a.sent[-2]["embed"]
        field = embed.fields[0].value
        assert "5,000 → 4,000" in field and "3,000 → 3,900" in field
        assert "@alice" in embed.description
        assert "@bob" in embed.description
        assert (_res(client, 111), _res(client, 222)) == (4000, 3900)
        assert b.dms and "900" in b.dms[0]

    asyncio.run(run())


def test_mail_inbox_myoffers_empty_states():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a, ctx_b = FakeCtx(a), FakeCtx(b)
        await cog.send_diplomatic_message.callback(
            cog, ctx_a, a, message="hi me")
        assert "yourself" in _last(ctx_a)
        await cog.send_diplomatic_message.callback(
            cog, ctx_a, b, message="About that border...")
        assert b.dms and "About that border" in b.dms[0]
        await cog.check_inbox.callback(cog, ctx_b)
        fields = {f.name: f.value
                  for f in ctx_b.sent[-1]["embed"].fields}
        assert "About that border" in fields["📜 Messages"]
        assert "Propose one" in fields["🤝 Alliance Proposals"]
        await cog.my_offers.callback(cog, ctx_b)
        assert "No pending" in _last(ctx_b)
        await cog.list_ceasefires.callback(cog, ctx_b)
        assert "No active ceasefires" in _last(ctx_b)
        await cog.peace_info.callback(cog, ctx_b)
        assert "No pending" in _last(ctx_b)
        # No-civ hints point at .start.
        ctx_ghost = FakeCtx(Member(999, "ghost"))
        await cog.check_inbox.callback(cog, ctx_ghost)
        assert ".start" in _last(ctx_ghost)

    asyncio.run(run())


def test_same_union_partners_cannot_trade_send_or_ally():
    client, db, bot = _world()
    union = {"id": "u1", "name": "Shared", "members": ["111", "222"]}
    for uid in ("111", "222"):
        client.data["civilizations"][uid]["union"] = dict(union)
    cog = DiplomacyCommands(bot)
    a, b = Member(111, "alice"), Member(222, "bob")

    async def run():
        ctx_a = FakeCtx(a)
        await cog.propose_trade.callback(cog, ctx_a, b, "gold", 100,
                                         "food", 50)
        assert "your union" in _last(ctx_a)
        await cog.send_resources.callback(cog, ctx_a, b, "gold", 100)
        assert "your union" in _last(ctx_a)
        await cog.propose_alliance.callback(
            cog, ctx_a, b, alliance_name="Redundant")
        assert "your union" in _last(ctx_a)
        # Mail stays allowed.
        await cog.send_diplomatic_message.callback(
            cog, ctx_a, b, message="union business")
        assert b.dms

    asyncio.run(run())


def test_multiple_pending_lists_instead_of_guessing():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    a, b, c = Member(111, "alice"), Member(222, "bob"), Member(333, "carol")

    async def run():
        await cog.propose_trade.callback(
            cog, FakeCtx(a), b, "gold", 100, "food", 50)
        await cog.propose_trade.callback(
            cog, FakeCtx(c), b, "gold", 10, "food", 5)
        ctx_b = FakeCtx(b)
        await cog.accept_trade.callback(cog, ctx_b)
        assert "2 pending" in _last(ctx_b)
        assert _res(client, 222) == 3000  # nothing guessed/moved

    asyncio.run(run())
