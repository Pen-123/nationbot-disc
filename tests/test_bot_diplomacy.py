"""Bot diplomacy depth: peace negotiation + tribute, truces,
bot trade offers, bot-vs-bot negotiated peace (bot/bot_diplomacy.py).
"""
import asyncio
import random
from datetime import timedelta

from bot import bot_countries as bc
from bot import bot_diplomacy as bd
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.military import MilitaryCommands
from bot.database import Database
from bot.utils import iso_utc, parse_iso_utc, utcnow
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

BOT_ID = "bot:kingdom-of-prussia"
BOT2_ID = "bot:austrian-empire"
PLAYER = "111"


class StubRng:
    """Deterministic rng: every roll returns ``value``."""

    def __init__(self, value=0.0):
        self.value = value

    def random(self):
        return self.value

    def shuffle(self, seq):
        pass

    def randint(self, lo, hi):
        return lo + 12345

    def uniform(self, lo, hi):
        return (lo + hi) / 2

    def choice(self, seq):
        return seq[0]

    def choices(self, seq, weights=None):
        return [seq[0]]


def _bot(client, uid=BOT_ID, name="Kingdom of Prussia", tier="medium",
         gold=10000, soldiers=350, territories=("Rhineland (Germany)",), **extra):
    return make_civ(
        client, uid, name, gold=gold, food=5000, wood=2500,
        stone=2500, soldiers=soldiers, territories=territories,
        is_bot=True, bot_tier=tier,
        identity_version=bc.IDENTITY_VERSION, balance_version=2,
        flag_version=bc.FLAG_VERSION, **extra)


def _player(client, uid=PLAYER, gold=5000, soldiers=5000,
            territories=("Eastern France (France)",)):
    civ = make_civ(client, uid, "Testland", gold=gold, food=3000,
                   wood=2000, stone=2000, soldiers=soldiers,
                   territories=territories)
    civ["last_active"] = iso_utc()
    client.data["civilizations"][str(uid)]["last_active"] = iso_utc()
    return civ


def _war(client, attacker, defender, points, battles=4, war_id="w1"):
    war = {
        "id": war_id, "attacker_id": str(attacker),
        "defender_id": str(defender), "result": "ongoing",
        "war_type": "standard", "war_name": "The Test War",
        "declared_at": iso_utc(utcnow() - timedelta(days=2)),
        "war_score": {"points": {str(k): v for k, v in points.items()},
                      "battles": battles},
    }
    client.seed("wars", war_id, {k: v for k, v in war.items()
                                 if k != "id"})
    return war


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    return client, db, FakeBot(db)


def _civs(client):
    """Live civ dicts (with user_id) like the tick's by_id."""
    out = {}
    for uid, data in client.data.get("civilizations", {}).items():
        civ = dict(data)
        civ["user_id"] = uid
        out[uid] = civ
    return out


def _pass(db, client, wars, rng=None, now=None):
    """Run one diplomacy_pass over the seeded world; persist sink."""
    by_id = _civs(client)
    bots = [c for c in by_id.values() if c.get("is_bot")]
    by_province = {}
    for civ in by_id.values():
        for province in civ.get("owned_territories") or []:
            by_province[province] = civ
    events, sink, dirty_wars = [], [], {}
    touched = {}
    actions = bd.diplomacy_pass(
        db, bots=bots, by_id=by_id, ongoing=wars,
        war_pairs={frozenset((str(w["attacker_id"]),
                              str(w["defender_id"])))
                   for w in wars if w.get("result") == "ongoing"},
        ally_map={}, due={str(b["user_id"]): 1.0 for b in bots},
        by_province=by_province, rng=rng or StubRng(0.0),
        now=now or utcnow(),
        touch=lambda civ: touched.__setitem__(str(civ["user_id"]), civ),
        dirty_wars=dirty_wars, events=events, sink=sink)
    for collection, doc_id, data in sink:
        client.seed(collection, doc_id, data)
    return actions, events, sink, by_id, dirty_wars


def _gold(client, uid):
    return client.data["civilizations"][str(uid)]["resources"]["gold"]


# ---- tribute scaling ----------------------------------------------------

def test_tribute_scales_with_lead_strength_tier_and_caps():
    payer = {"user_id": BOT_ID, "is_bot": True, "bot_tier": "medium",
             "resources": {"gold": 100000},
             "military": {"soldiers": 350, "tech_level": 2}}
    payee = {"user_id": PLAYER, "resources": {"gold": 5000},
             "military": {"soldiers": 350, "tech_level": 2}}
    small = bd.tribute_amount(20, payer, payee)
    big = bd.tribute_amount(80, payer, payee)
    assert 50 <= small < big <= bd.TRIBUTE_MAX
    # Weaker payer (outmatched payee strength) pays more.
    strong_payee = dict(payee, military={"soldiers": 2800,
                                         "tech_level": 2})
    assert bd.tribute_amount(20, payer, strong_payee) > small
    # Hard bots pay/demand more than easy bots at the same lead.
    hard = dict(payer, bot_tier="hard")
    easy = dict(payer, bot_tier="easy")
    assert bd.tribute_amount(20, hard, payee) \
        > bd.tribute_amount(20, easy, payee)
    # Capped at 25% of payer gold; broke payer -> white peace (0).
    poor = dict(payer, resources={"gold": 800})
    assert bd.tribute_amount(200, poor, payee) == 200
    broke = dict(payer, resources={"gold": 100})
    assert bd.tribute_amount(200, broke, payee) == 0


def test_peace_offer_plan_thresholds():
    bot = {"user_id": BOT_ID, "is_bot": True, "bot_tier": "medium",
           "resources": {"gold": 10000},
           "military": {"soldiers": 350, "tech_level": 2},
           "owned_territories": ["Germany", "Poland", "Austria"]}
    player = {"user_id": PLAYER, "resources": {"gold": 5000},
              "military": {"soldiers": 5000, "tech_level": 2},
              "owned_territories": ["France"]}
    losing = {"attacker_id": PLAYER, "defender_id": BOT_ID,
              "result": "ongoing",
              "war_score": {"points": {PLAYER: 60, BOT_ID: 10},
                            "battles": 4}}
    plan = bd.peace_offer_plan(bot, player, losing)
    assert plan["kind"] == "surrender" and plan["amount"] > 0
    winning = {"attacker_id": BOT_ID, "defender_id": PLAYER,
               "result": "ongoing",
               "war_score": {"points": {BOT_ID: 70, PLAYER: 10},
                             "battles": 4}}
    strong_bot = dict(bot, military={"soldiers": 9000, "tech_level": 4})
    plan = bd.peace_offer_plan(strong_bot, player, winning)
    assert plan["kind"] == "demand" and plan["amount"] > 0
    # Close score / unfought war: no negotiation.
    close = dict(losing, war_score={"points": {PLAYER: 20, BOT_ID: 15},
                                    "battles": 4})
    assert bd.peace_offer_plan(bot, player, close) is None
    unfought = dict(losing, war_score={"points": {PLAYER: 60, BOT_ID: 0},
                                       "battles": 1})
    assert bd.peace_offer_plan(bot, player, unfought) is None


# ---- bot -> player peace offers ------------------------------------------

def test_losing_bot_offers_peace_tribute_and_player_accepts():
    client, db, bot = _world()
    _player(client)
    _bot(client)
    war = _war(client, PLAYER, BOT_ID, {PLAYER: 60, BOT_ID: 10})

    actions, events, sink, _by_id, _dirty = _pass(db, client, [war])
    assert actions == 1
    offers = client.data["peace_offers"]
    assert len(offers) == 1
    offer_id, offer = next(iter(offers.items()))
    assert offer["offerer_id"] == BOT_ID
    assert offer["receiver_id"] == PLAYER
    assert offer["bot_diplomacy"]["kind"] == "surrender"
    amount = offer["war_depth"]["amount"]
    assert amount > 0
    assert offer["war_depth"]["payer_id"] == BOT_ID
    assert offer["terms"]["tribute_from_offerer"] == amount
    assert offer["terms"]["gold"] == 0  # never reversed by legacy path
    assert any(".acceptpeace" in e and "tribute" in e for e in events)

    # Cooldown + pending: a second pass creates no second offer.
    actions2, _e, sink2, _b, _d = _pass(db, client, [war])
    assert actions2 == 0 and not sink2
    assert len(client.data["peace_offers"]) == 1

    # Player accepts through the real .acceptpeace command.
    cog = DiplomacyCommands(bot)
    ctx = FakeCtx(FakeUser(111, "alice"))
    bot_gold, player_gold = _gold(client, BOT_ID), _gold(client, PLAYER)
    asyncio.run(cog.accept_peace.callback(cog, ctx, offer_id))
    text = ctx.sent[-1]["content"]
    assert "Peace Accepted" in text and "tribute" in text
    assert "48h" in text
    assert _gold(client, BOT_ID) == bot_gold - amount
    assert _gold(client, PLAYER) == player_gold + amount
    assert client.data["wars"]["w1"]["result"] == "peace"
    # Truce recorded on both civs + ceasefire doc for the guard.
    for uid, other in ((PLAYER, BOT_ID), (BOT_ID, PLAYER)):
        until = parse_iso_utc(
            client.data["civilizations"][uid]["truces"][other])
        assert until > utcnow() + timedelta(hours=47)
    assert db.get_active_ceasefire(PLAYER, BOT_ID) is not None


def test_winning_bot_demands_tribute_and_player_pays_on_accept():
    client, db, bot = _world()
    _player(client, soldiers=100)
    _bot(client, tier="hard", soldiers=9000, gold=40000)
    war = _war(client, BOT_ID, PLAYER, {BOT_ID: 80, PLAYER: 10})

    actions, events, _sink, _by_id, _dirty = _pass(db, client, [war])
    assert actions == 1
    offer_id, offer = next(iter(client.data["peace_offers"].items()))
    assert offer["bot_diplomacy"]["kind"] == "demand"
    amount = offer["war_depth"]["amount"]
    assert 0 < amount <= 1250  # <= 25% of the player's 5,000 gold
    assert offer["terms"]["gold"] == amount
    assert any("demands" in e for e in events)

    result = bd.accept_bot_peace_offer(db, offer_id, PLAYER)
    assert result["status"] == "accepted"
    assert result["truce_hours"] == 48
    assert _gold(client, PLAYER) == 5000 - amount
    assert _gold(client, BOT_ID) == 40000 + amount
    assert client.data["wars"]["w1"]["result"] == "peace"


def test_rejected_bot_peace_offer_keeps_war_and_cooldown():
    client, db, _bot_obj = _world()
    _player(client)
    _bot(client)
    war = _war(client, PLAYER, BOT_ID, {PLAYER: 60, BOT_ID: 10})
    _pass(db, client, [war])
    offer_id = next(iter(client.data["peace_offers"]))
    result = bd.decline_bot_peace_offer(db, offer_id, PLAYER)
    assert result["status"] == "declined"
    assert client.data["wars"]["w1"]["result"] == "ongoing"
    # Decline refreshed the bot's per-pair cooldown stamp.
    stamps = client.data["civilizations"][BOT_ID]["diplomacy"][
        "peace_offer_at"]
    assert PLAYER in stamps
    # No re-offer on the next pass.
    actions, _e, sink, _b, _d = _pass(db, client, [war])
    assert actions == 0 and not sink


# ---- truces ---------------------------------------------------------------

def test_truce_blocks_declare_and_expires():
    client, db, bot = _world()
    _player(client)
    _bot(client)
    until_iso, hours = bd.record_truce(db, PLAYER, BOT_ID)
    assert hours == 48  # bot involved
    assert parse_iso_utc(until_iso) > utcnow() + timedelta(hours=47)

    cog = MilitaryCommands(bot)
    civ = db.get_civilization(PLAYER)
    target_civ = db.get_civilization(BOT_ID)
    ctx = FakeCtx(FakeUser(111, "alice"))
    allowed = asyncio.run(cog._hostile_guard(
        ctx, civ, target_civ, PLAYER, BOT_ID, "declare war on",
        require_war=False, range_kind=None))
    assert allowed is False
    assert "truce" in ctx.sent[-1]["content"].lower()

    # Player-vs-player truce is 24h; an expired truce doesn't block.
    _player(client, uid="222", territories=("Spain",))
    _until, hours = bd.record_truce(db, PLAYER, "222")
    assert hours == 24
    past = {"user_id": PLAYER,
            "truces": {BOT_ID: iso_utc(utcnow() - timedelta(hours=1))}}
    other = {"user_id": BOT_ID, "truces": {}}
    assert bd.truce_active(past, other) is None


# ---- bot trade offers ------------------------------------------------------

def test_bot_trade_offer_cooldown_and_accept():
    client, db, bot = _world()
    _player(client)
    _bot(client)

    actions, events, _sink, by_id, _dirty = _pass(db, client, [])
    assert actions == 1
    trades = client.data["trade_proposals"]
    assert len(trades) == 1
    trade_id, trade = next(iter(trades.items()))
    assert trade["proposer_id"] == BOT_ID
    assert trade["target_id"] == PLAYER
    assert trade["offer_amount"] >= trade["request_amount"] * 0.8
    assert any(".accepttrade" in e for e in events)

    # Answered/expired doc gone, but the 72h pair cooldown stamp on
    # the bot civ (persisted here as the tick batch would) still
    # blocks a fresh offer; so does the player's 24h global stamp
    # for a different bot.
    client.data["trade_proposals"].clear()
    client.data["civilizations"][BOT_ID]["diplomacy"] = \
        by_id[BOT_ID]["diplomacy"]
    client.data["civilizations"][PLAYER]["diplomacy"] = \
        by_id[PLAYER]["diplomacy"]
    actions2, _e, sink2, _b, _d = _pass(db, client, [])
    assert actions2 == 0 and not sink2
    _bot(client, uid=BOT2_ID, name="Austrian Empire",
         territories=("Baden-Württemberg (Germany)",))
    actions3, _e, sink3, _b, _d = _pass(db, client, [])
    assert actions3 == 0 and not sink3

    # Accepting the original offer swaps resources exactly once.
    client.seed("trade_proposals", trade_id, trade)
    cog = DiplomacyCommands(bot)
    ctx = FakeCtx(FakeUser(111, "alice"))
    before = {uid: dict(client.data["civilizations"][uid]["resources"])
              for uid in (PLAYER, BOT_ID)}
    asyncio.run(cog.accept_trade.callback(cog, ctx, trade_id))
    assert "Trade Accepted" in ctx.sent[-1]["content"]
    after_p = client.data["civilizations"][PLAYER]["resources"]
    after_b = client.data["civilizations"][BOT_ID]["resources"]
    assert after_p[trade["offer_resource"]] == \
        before[PLAYER][trade["offer_resource"]] + trade["offer_amount"]
    assert after_p[trade["request_resource"]] == \
        before[PLAYER][trade["request_resource"]] \
        - trade["request_amount"]
    assert after_b[trade["request_resource"]] == \
        before[BOT_ID][trade["request_resource"]] \
        + trade["request_amount"]


# ---- bot-vs-bot negotiated peace -------------------------------------------

def test_bot_bot_war_ends_in_negotiated_peace_with_tribute():
    client, db, _bot_obj = _world()
    _bot(client, gold=10000, soldiers=350)
    _bot(client, uid=BOT2_ID, name="Austrian Empire", gold=20000,
         soldiers=5000, territories=("Vienna (Austria)",))
    war = _war(client, BOT2_ID, BOT_ID, {BOT2_ID: 90, BOT_ID: 20},
               battles=6)

    actions, events, sink, by_id, dirty = _pass(db, client, [war])
    assert actions == 1
    assert war["result"] == "peace"
    assert war["peace_kind"] == "negotiated_bot"
    amount = war["negotiated_peace"]["tribute"]
    assert amount > 0
    assert by_id[BOT_ID]["resources"]["gold"] == 10000 - amount
    assert by_id[BOT2_ID]["resources"]["gold"] == 20000 + amount
    # Truce stamps both ways + ceasefire doc in the sink.
    assert BOT2_ID in by_id[BOT_ID]["truces"]
    assert BOT_ID in by_id[BOT2_ID]["truces"]
    assert any(coll == "ceasefires" for coll, _id, _d in sink)
    assert any("sued for peace" in e for e in events)


def test_bot_bot_negotiation_cooldown_after_failed_roll():
    client, db, _bot_obj = _world()
    _bot(client)
    _bot(client, uid=BOT2_ID, name="Austrian Empire",
         territories=("Vienna (Austria)",))
    war = _war(client, BOT2_ID, BOT_ID, {BOT2_ID: 90, BOT_ID: 20},
               battles=6)
    # Roll fails: war continues, but the attempt is stamped...
    actions, _e, _s, _b, _d = _pass(db, client, [war],
                                    rng=StubRng(0.99))
    assert actions == 0 and war["result"] == "ongoing"
    assert war.get("diplomacy_last_negotiation_at")
    # ...so even a guaranteed roll can't re-negotiate for 12h.
    actions, _e, _s, _b, _d = _pass(db, client, [war],
                                    rng=StubRng(0.0))
    assert actions == 0 and war["result"] == "ongoing"
    # 13h later it can.
    actions, _e, _s, _b, _d = _pass(
        db, client, [war], rng=StubRng(0.0),
        now=utcnow() + timedelta(hours=13))
    assert actions == 1 and war["result"] == "peace"


# ---- tick integration ---------------------------------------------------------

def test_tick_creates_bot_peace_offer():
    client, db, _bot_obj = _world()
    _player(client)
    _bot(client)
    client.seed("territories", "Eastern France (France)",
                {"owner_id": PLAYER})
    client.seed("territories", "Rhineland (Germany)",
                {"owner_id": BOT_ID})
    _war(client, PLAYER, BOT_ID, {PLAYER: 80, BOT_ID: 10}, battles=6)

    offer = None
    for seed in range(20):
        result = bc.tick(db, rng=random.Random(seed), force=True)
        offers = client.data.get("peace_offers") or {}
        if offers:
            offer = next(iter(offers.values()))
            assert any("acceptpeace" in e for e in result["events"])
            break
    assert offer is not None, "losing bot never offered peace in tick"
    assert offer["offerer_id"] == BOT_ID
    assert offer["bot_diplomacy"]["kind"] == "surrender"
    assert offer["war_depth"]["amount"] > 0
