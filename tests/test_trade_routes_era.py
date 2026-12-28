"""Trade routes + embargoes + era rosters (2026-12-28).

Routes/embargoes live mirrored on civ docs (no new collection);
payout/breaks/bot behaviour ride bot_countries.tick.  Era rosters:
modern (default, unchanged) + ancient, selectable via .era for
fresh seeding / extras / respawns.
"""
import asyncio
import random
from datetime import timedelta

from bot import bot_countries as bc
from bot import trade_routes as tr
from bot.regions import ALL_PROVINCES
from bot.utils import iso_utc, utcnow
from tests.test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


def _civ(uid, name, territories, gold=5000, **extra):
    civ = {"user_id": str(uid), "name": name,
           "resources": {"gold": gold},
           "owned_territories": list(territories)}
    civ.update(extra)
    return civ


class _StubRng:
    """Deterministic rng: every roll succeeds, shuffle is a no-op."""

    def random(self):
        return 0.0

    def shuffle(self, seq):
        pass

    def choice(self, seq):
        return seq[0]

    def uniform(self, a, b):
        return a


# --------------------------------------------------------------- pricing
def test_gold_per_day_scales_with_size_and_distance():
    small_a = _civ(1, "A", ["Greece", "Albania", "Bulgaria"])
    small_b = _civ(2, "B", ["Romania", "Serbia", "Hungary"])
    big_b = _civ(3, "C", list(ALL_PROVINCES[:30]))
    far_b = _civ(4, "D", ["Quebec (Canada)", "Ontario (Canada)",
                           "Prairies (Canada)"])
    base = tr.gold_per_day(small_a, small_b)
    assert tr.GOLD_PER_DAY_MIN <= base <= tr.GOLD_PER_DAY_MAX
    assert tr.gold_per_day(small_a, big_b) > base
    assert tr.gold_per_day(small_a, far_b) > base  # exotic = pricier
    huge_a = _civ(5, "E", list(ALL_PROVINCES[:80]))
    huge_b = _civ(6, "F", list(ALL_PROVINCES[80:160]))
    assert 400 < tr.gold_per_day(huge_a, huge_b) \
        <= tr.GOLD_PER_DAY_MAX  # cap is a safety ceiling


def test_diminishing_returns_by_route_rank():
    civ = _civ(1, "A", ["Greece"])
    civ["trade_routes"] = [
        {"id": f"r{i}", "partner_id": str(10 + i),
         "status": "active",
         "accepted_at": iso_utc(utcnow() + timedelta(hours=i))}
        for i in range(5)]
    mults = [tr.route_multiplier(civ, r) for r in civ["trade_routes"]]
    assert mults == [1.0, 0.75, 0.55, 0.4, 0.3]


def test_proposal_guards(db, fake_client):
    make_civ(fake_client, 111, "Testland",
             territories=("Greece", "Albania", "Bulgaria"))
    make_civ(fake_client, 222, "Otherland",
             territories=("Romania", "Serbia", "Hungary"))
    a = db.get_civilization("111")
    a["user_id"] = "111"
    b = db.get_civilization("222")
    b["user_id"] = "222"
    assert tr.proposal_error(a, b) is None
    assert "yourself" in tr.proposal_error(a, a)
    assert "at war" in tr.proposal_error(a, b, war=True)
    a["embargoes"] = {"222": {}}
    assert "embargo" in tr.proposal_error(a, b).lower()
    del a["embargoes"]
    a["trade_routes"] = [
        {"id": f"r{i}", "partner_id": str(50 + i),
         "status": "active"} for i in range(tr.MAX_ACTIVE_ROUTES)]
    assert "max" in tr.proposal_error(a, b)
    a["trade_routes"] = []
    a["resources"]["gold"] = 10
    assert "caravans costs" in tr.proposal_error(a, b)


# ------------------------------------------------------------ lifecycle
def test_propose_accept_payout_and_break(db, fake_client):
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania", "Bulgaria"))
    make_civ(fake_client, 222, "Otherland", gold=5000,
             territories=("Romania", "Serbia", "Hungary"))
    status, _msg, route = tr.propose(db, "111", "222")
    assert status == "pending"
    # Setup cost paid, mirrors on both docs.
    assert db.get_civilization("111")["resources"]["gold"] == \
        5000 - tr.PROPOSE_COST
    assert tr.pending_outgoing(db.get_civilization("111")
                               | {"user_id": "111"})
    assert tr.pending_incoming(db.get_civilization("222")
                               | {"user_id": "222"})
    # Duplicate proposal refused while pending.
    status2, msg2, _ = tr.propose(db, "222", "111")
    assert status2 == "error" and "pending" in msg2

    ok, _msg = tr.decide(db, "222", route["id"], accept=True)
    assert ok
    a = db.get_civilization("111") | {"user_id": "111"}
    b = db.get_civilization("222") | {"user_id": "222"}
    assert len(tr.active_routes(a)) == 1
    per_day = tr.daily_income(a, b, tr.active_routes(a)[0])
    assert per_day > 0

    # Payout: pretend the route last settled 24h ago, run the
    # tick pass directly over the civ dicts.
    now = utcnow()
    for civ in (a, b):
        civ["trade_routes"][0]["last_paid_at"] = iso_utc(
            now - timedelta(hours=24))
    gold_a, gold_b = a["resources"]["gold"], b["resources"]["gold"]
    touched = []
    tr.tick_pass(db, civs=[a, b],
                 by_id={"111": a, "222": b}, bots=[], due=set(),
                 war_pairs=set(), ally_map={}, rng=_StubRng(),
                 now=now, touch=touched.append, events=[])
    assert a["resources"]["gold"] - gold_a == per_day
    assert b["resources"]["gold"] - gold_b == per_day
    assert a["trade_route_earned"] == per_day
    # No double-pay inside the settle interval.
    tr.tick_pass(db, civs=[a, b],
                 by_id={"111": a, "222": b}, bots=[], due=set(),
                 war_pairs=set(), ally_map={}, rng=_StubRng(),
                 now=now + timedelta(minutes=30),
                 touch=touched.append, events=[])
    assert a["resources"]["gold"] - gold_a == per_day

    # War breaks the route + stamps the pair cooldown.
    events = []
    tr.tick_pass(db, civs=[a, b],
                 by_id={"111": a, "222": b}, bots=[], due=set(),
                 war_pairs={frozenset(("111", "222"))}, ally_map={},
                 rng=_StubRng(), now=now, touch=touched.append,
                 events=events)
    assert tr.routes_of(a) == [] and tr.routes_of(b) == []
    assert any("broken (war)" in e for e in events)
    assert tr.cooldown_until(a, "222") > now


def test_reject_stamps_cooldown(db, fake_client):
    make_civ(fake_client, 111, "Testland",
             territories=("Greece", "Albania"))
    make_civ(fake_client, 222, "Otherland",
             territories=("Romania", "Serbia"))
    status, _msg, route = tr.propose(db, "111", "222")
    assert status == "pending"
    ok, _msg = tr.decide(db, "222", None, accept=False)
    assert ok
    assert tr.routes_of(db.get_civilization("111")) == []
    status, msg, _ = tr.propose(db, "111", "222")
    assert status == "error" and "cooling down" in msg


def test_embargo_breaks_route_blocks_trade_and_lifts(db, fake_client):
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania"))
    make_civ(fake_client, 222, "Otherland", gold=5000,
             territories=("Romania", "Serbia"))
    _s, _m, route = tr.propose(db, "111", "222")
    ok, _m = tr.decide(db, "222", route["id"], accept=True)
    assert ok
    status, msg = tr.impose_embargo(db, "111", "222")
    assert status == "imposed" and "broken" in msg
    a = db.get_civilization("111") | {"user_id": "111"}
    b = db.get_civilization("222") | {"user_id": "222"}
    assert tr.routes_of(a) == [] and tr.routes_of(b) == []
    assert tr.embargo_between(a, b)  # blocks .trade too (diplomacy)
    assert a["resources"]["gold"] == \
        5000 - tr.PROPOSE_COST - tr.EMBARGO_COST
    # New routes blocked while embargoed (cooldown also active,
    # but embargo is reported first).
    status, msg, _ = tr.propose(db, "222", "111")
    assert status == "error" and "embargo" in msg.lower()
    # Toggle lifts it.
    status, _msg = tr.impose_embargo(db, "111", "222")
    assert status == "lifted"
    assert not tr.embargo_between(
        db.get_civilization("111") | {"user_id": "111"}, b)


def test_embargo_upkeep_and_lapse(db):
    now = utcnow()
    rich = _civ(1, "Rich", ["Greece"], gold=1000)
    rich["embargoes"] = {"2": {
        "since": iso_utc(now - timedelta(days=2)),
        "last_upkeep_at": iso_utc(now - timedelta(days=2))}}
    poor = _civ(3, "Poor", ["Albania"], gold=5)
    poor["embargoes"] = {"2": {
        "since": iso_utc(now - timedelta(days=2)),
        "last_upkeep_at": iso_utc(now - timedelta(days=2))}}
    target = _civ(2, "Target", ["Romania"])
    events = []
    tr.tick_pass(db, civs=[rich, poor, target],
                 by_id={"1": rich, "2": target, "3": poor},
                 bots=[], due=set(), war_pairs=set(), ally_map={},
                 rng=_StubRng(), now=now, touch=lambda c: None,
                 events=events)
    assert rich["resources"]["gold"] == \
        1000 - 2 * tr.EMBARGO_UPKEEP_PER_DAY
    assert tr.embargoed(rich, "2")
    assert not tr.embargoed(poor, "2")  # couldn't pay: lapses
    assert any("lapses" in e for e in events)


# ------------------------------------------------------------------ bots
def test_bot_accept_chance():
    player = _civ(1, "Player", ["Greece", "Albania", "Bulgaria"])
    easy = _civ("bot:x", "EasyBot", ["Romania"], is_bot=True,
                bot_tier="easy")
    hard = _civ("bot:y", "HardBot", ["Serbia"], is_bot=True,
                bot_tier="hard")
    assert tr.bot_accept_chance(easy, player) > \
        tr.bot_accept_chance(hard, player)
    assert tr.bot_accept_chance(easy, player, allied=True) > \
        tr.bot_accept_chance(easy, player)
    grudging = dict(easy, grudge_target="1")
    assert tr.bot_accept_chance(grudging, player) == 0.0
    embargoing = dict(easy, embargoes={"1": {}})
    assert tr.bot_accept_chance(embargoing, player) == 0.0


def test_bot_instant_decision_on_propose(db, fake_client):
    bc.seed_bots(db, rng=random.Random(1))
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania", "Bulgaria"))
    bot = next(b for b in bc.list_bots(db)
               if bc.tier_of(b) == "easy")
    # rng roll 0.0 always accepts a fair route.
    status, _msg, _route = tr.propose(
        db, "111", bot["user_id"], rng=_StubRng(),
        neighbouring=True)
    assert status == "accepted"
    me = db.get_civilization("111") | {"user_id": "111"}
    assert len(tr.active_routes(me)) == 1


def test_bot_proposes_route_and_embargoes_enemy_in_tick(db,
                                                        fake_client):
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania", "Bulgaria"))
    player = db.get_civilization("111") | {"user_id": "111"}
    bot = _civ("bot:test", "TestBot", ["Romania", "Serbia"],
               gold=9000, is_bot=True, bot_tier="medium")
    enemy = _civ(222, "Enemyland", ["Hungary"], gold=5000)
    fake_client.seed("civilizations", "bot:test",
                     {k: v for k, v in bot.items()
                      if k != "user_id"})
    events = []
    tr.tick_pass(db, civs=[player, bot, enemy],
                 by_id={"111": player, "bot:test": bot,
                        "222": enemy},
                 bots=[bot], due={"bot:test"},
                 war_pairs={frozenset(("bot:test", "222"))},
                 ally_map={}, rng=_StubRng(), now=utcnow(),
                 touch=lambda c: None, events=events)
    # Embargoed its war enemy...
    assert tr.embargoed(bot, "222")
    # ...and proposed a route to the neighbouring player.
    assert len(tr.pending_incoming(player)) == 1
    assert any("proposes a trade route" in e for e in events)
    assert any("embargoes" in e for e in events)


def test_route_payout_rides_bot_tick(db, fake_client):
    bc.seed_bots(db, rng=random.Random(1))
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania", "Bulgaria"))
    bot = next(b for b in bc.list_bots(db)
               if bc.tier_of(b) == "easy")
    status, _msg, _route = tr.propose(
        db, "111", bot["user_id"], rng=_StubRng())
    assert status == "accepted"
    # Backdate settlement 24h on both mirrors.
    past = iso_utc(utcnow() - timedelta(hours=24))
    for uid in ("111", bot["user_id"]):
        civ = db.get_civilization(uid)
        civ["trade_routes"][0]["last_paid_at"] = past
        db.update_civilization(
            uid, {"trade_routes": civ["trade_routes"]})
    gold_before = db.get_civilization("111")["resources"]["gold"]
    bc.tick(db, rng=random.Random(3), force=True)
    gold_after = db.get_civilization("111")["resources"]["gold"]
    assert gold_after > gold_before  # route paid the player


# ------------------------------------------------------------------- era
def test_ancient_roster_data_valid():
    roster = bc.ANCIENT_ROSTER
    assert len(roster) == 20
    tiers = [tier for _n, tier, _h, _c in roster]
    assert tiers.count("easy") == 8
    assert tiers.count("medium") == 7
    assert tiers.count("hard") == 5
    names = [name for name, _t, _h, _c in roster]
    assert len(set(names)) == 20
    modern_names = {name for name, _t, _h, _c in bc.ROSTER}
    assert not (set(names) & modern_names)  # unique across eras
    colors = [color for _n, _t, _h, color in roster]
    assert len(set(colors)) == 20
    for name, _tier, home, _color in roster:
        assert home in ALL_PROVINCES, (name, home)
        core = bc.core_provinces(name)
        historic = bc.historic_provinces(name)
        assert core, name
        assert set(core) <= set(ALL_PROVINCES), name
        assert set(historic) <= set(ALL_PROVINCES), name
        assert set(core) <= set(historic), name
        assert name in bc.FLAG_DESIGNS, name
        assert bc.make_flag_b64("#123456", _tier, name)
        assert bc.capital_for(name, core) in core, name
    # Cores pairwise disjoint (core-first seeding relies on it).
    seen = {}
    for name in names:
        for province in bc.core_provinces(name):
            assert province not in seen, (province, name,
                                          seen.get(province))
            seen[province] = name
    assert set(bc.ANCIENT_RESPAWN_HOMES) == \
        set(bc.ANCIENT_RESPAWN_NAMES)
    for name, home in bc.ANCIENT_RESPAWN_HOMES.items():
        assert home in ALL_PROVINCES, (name, home)
        assert bc._home_province(name) == home


def test_era_config_persistence(db):
    assert bc.get_config(db)["era"] == "modern"  # default unchanged
    bc.set_config(db, era="ancient")
    assert bc.get_config(db)["era"] == "ancient"
    # Other config writes preserve the era.
    bc.set_config(db, target_count=25)
    cfg = bc.get_config(db)
    assert cfg["era"] == "ancient" and cfg["target_count"] == 25
    bc.set_config(db, era="bogus")
    assert bc.get_config(db)["era"] == "modern"


def test_fresh_seed_uses_era(db):
    bc.set_config(db, era="ancient")
    seeded = bc.seed_bots(db, rng=random.Random(1))
    assert len(seeded) == 20
    bots = bc.list_bots(db)
    assert {b["name"] for b in bots} == \
        {name for name, _t, _h, _c in bc.ANCIENT_ROSTER}
    assert all(b.get("bot_era") == "ancient" for b in bots)
    claimed = [p for b in bots for p in b["owned_territories"]]
    assert len(claimed) == len(set(claimed))  # no overlaps
    # Every ancient bot holds its whole core (map was empty).
    for bot in bots:
        assert set(bc.core_provinces(bot["name"])) <= \
            set(bot["owned_territories"]), bot["name"]
    assert bc.seed_bots(db, rng=random.Random(2)) == []
    # Extras above the roster also follow the era.
    seeded = bc.seed_bots(db, rng=random.Random(3), force_count=25)
    assert len(seeded) == 5
    assert set(seeded) <= set(bc.ANCIENT_RESPAWN_NAMES)


def test_default_seed_still_modern(db):
    seeded = bc.seed_bots(db, rng=random.Random(1))
    assert len(seeded) == 20
    assert {b["name"] for b in bc.list_bots(db)} == \
        {name for name, _t, _h, _c in bc.ROSTER}


def test_respawn_uses_era(db):
    bc.seed_bots(db, rng=random.Random(1))  # modern roster live
    bc.set_config(db, era="ancient")
    bot = bc.list_bots(db)[0]
    db.update_civilization(bot["user_id"], {
        "owned_territories": [],
        "bot_wiped_at": iso_utc(utcnow() - timedelta(hours=7))})
    for province in bot["owned_territories"]:
        db.client.collection("territories").document(
            province).delete()
    db.invalidate_bulk_cache()
    result = bc.tick(db, rng=random.Random(9), force=True)
    revived = db.get_civilization(bot["user_id"])
    assert revived["owned_territories"]
    assert revived["name"] in bc.ANCIENT_RESPAWN_NAMES
    assert revived.get("bot_era") == "ancient"
    assert any("new bot country" in e for e in result["events"])


# --------------------------------------------------------------- commands
def test_era_and_route_commands(db, fake_client):
    from bot.commands.admin import ADMIN_FALLBACK_IDS
    from bot.commands.bots import BotsCog
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("Greece", "Albania", "Bulgaria"))
    make_civ(fake_client, 222, "Otherland", gold=5000,
             territories=("Romania", "Serbia", "Hungary"))
    bot = FakeBot(db)
    cog = BotsCog(bot)

    async def scenario():
        # .era lists for anyone; switching is admin-only.
        ctx = FakeCtx(FakeUser(111))
        await cog.era.callback(cog, ctx)
        assert ctx.sent and ctx.sent[-1].get("embed") is not None
        ctx = FakeCtx(FakeUser(111))
        await cog.era.callback(cog, ctx, action="ancient")
        assert "admin only" in ctx.sent[-1]["content"]
        assert bc.get_config(db)["era"] == "modern"
        admin_id = int(next(iter(ADMIN_FALLBACK_IDS)))
        ctx = FakeCtx(FakeUser(admin_id))
        await cog.era.callback(cog, ctx, action="ancient")
        assert "ancient" in ctx.sent[-1]["content"]
        assert bc.get_config(db)["era"] == "ancient"

        # .traderoute to a player: proposal embed + buttons.
        ctx = FakeCtx(FakeUser(111))
        await cog.traderoute.callback(cog, ctx, target="Otherland")
        assert ctx.sent[-1].get("view") is not None
        assert ctx.sent[-1].get("embed") is not None
        # Target accepts with the command form.
        ctx = FakeCtx(FakeUser(222))
        await cog.acceptroute.callback(cog, ctx)
        assert "Trade route open" in ctx.sent[-1]["content"]
        # .traderoutes lists it; .embargo breaks + blocks.
        ctx = FakeCtx(FakeUser(111))
        await cog.traderoutes.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        assert "Otherland" in embed.description
        ctx = FakeCtx(FakeUser(111))
        await cog.embargo.callback(cog, ctx, target="Otherland")
        assert "Embargo imposed" in ctx.sent[-1]["content"]
        me = db.get_civilization("111") | {"user_id": "111"}
        assert tr.routes_of(me) == []

    asyncio.run(scenario())
