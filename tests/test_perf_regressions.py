"""Phase-2 perf regression guards: deterministic read-count
assertions (fake Firestore counters), not wall-clock. Each test
pins an optimization so a future change can't silently reintroduce
per-civ doc reads on a bulk path. Also cache-correctness tests for
the invalidation gaps found in the audit.
"""
import asyncio
import copy

from bot.civilization import CivilizationManager


def seed_civ(fake_client, uid, name="Nation", gold=1000, **extra):
    civ = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": 800, "stone": 200, "wood": 200},
        "population": {"citizens": 500, "happiness": 50, "hunger": 0,
                       "employed": 250},
        "military": {"soldiers": 50, "spies": 2, "tech_level": 2},
        "territory": {"land_size": 5000}, "hyper_items": [],
        "bonuses": {}, "selected_cards": [], "owned_territories": [],
        "purchased_cards": [], "victory_achieved": False,
        "last_active": "2026-12-26T00:00:00", "union": None,
        "wonders": [],
    }
    civ.update(extra)
    fake_client.seed("civilizations", str(uid), civ)
    return civ


def seed_world(fake_client, n=30):
    for i in range(n):
        seed_civ(fake_client, 1000 + i, name=f"Nation {i}",
                 gold=1000 + i * 37)
        if i % 3 == 0:
            fake_client.seed("prestige", str(1000 + i),
                             {"points": i % 20, "prestiges": 1})


def reset_counts(fake_client):
    fake_client.reads = 0
    fake_client.doc_reads = 0
    fake_client.stream_docs = 0
    fake_client.writes = 0


# ---------------------------------------------------------------- power
def test_bulk_powers_match_per_civ_power(db, fake_client):
    """get_powers_for_civs must return exactly what the old
    per-civ get_civilization_power + get_prestige returned."""
    from bot.prestige import get_prestige
    seed_world(fake_client, 30)
    mgr = CivilizationManager(db)
    civs = db.get_all_civilizations()
    bulk = mgr.get_powers_for_civs(civs)
    for civ in civs:
        uid = civ["user_id"]
        assert bulk[uid][0] == mgr.get_civilization_power(uid)
        assert bulk[uid][1] == get_prestige(db, uid)["points"]


def test_bulk_powers_read_counts(db, fake_client):
    """30 civs: one prestige stream, zero doc reads (was 3/civ)."""
    seed_world(fake_client, 30)
    mgr = CivilizationManager(db)
    civs = db.get_all_civilizations()
    reset_counts(fake_client)
    powers = mgr.get_powers_for_civs(civs)
    assert len(powers) == 30
    assert fake_client.doc_reads == 0
    assert fake_client.reads == 1  # the prestige collection stream


def test_leaderboard_rows_read_counts(db, fake_client):
    from bot.commands.basic import BasicCommands
    seed_world(fake_client, 30)
    mgr = CivilizationManager(db)

    class Bot:
        pass
    bot = Bot()
    bot.db = db
    bot.civ_manager = mgr
    basic = BasicCommands.__new__(BasicCommands)
    basic.bot, basic.db, basic.civ_manager = bot, db, mgr
    civs = db.get_all_civilizations()
    reset_counts(fake_client)
    rows = basic._leaderboard_rows_sync(civs)
    assert len(rows) == 30
    assert fake_client.doc_reads == 0
    assert fake_client.reads == 1
    assert rows == sorted(rows, reverse=True)


def test_bulk_powers_union_member_keeps_merged_power(db, fake_client):
    """Union members' power is the merged aggregate (legacy
    behavior via the union get_civilization hook) — the bulk path
    must not silently switch them to their individual doc."""
    union = {"id": "u1", "name": "Unionia", "members": ["1", "2"]}
    seed_civ(fake_client, 1, name="Unionia", gold=2000, union=copy.deepcopy(union))
    seed_civ(fake_client, 2, name="Unionia", gold=2000, union=copy.deepcopy(union))
    seed_civ(fake_client, 3, name="Solo", gold=1000)
    mgr = CivilizationManager(db)
    from bot.commands.unions import UnionCommands

    class Bot:
        pass
    bot = Bot()
    bot.db, bot.civ_manager = db, mgr
    uc = UnionCommands.__new__(UnionCommands)
    uc.bot, uc.db, uc.civ_manager = bot, db, mgr
    uc._install_shared_state_hooks()

    civs = db.get_all_civilizations()
    reset_counts(fake_client)
    bulk = mgr.get_powers_for_civs(civs)
    # Union members took the merged per-civ path (doc reads > 0);
    # the solo civ did not add any beyond the prestige stream.
    assert fake_client.doc_reads > 0
    assert bulk["1"][0] == mgr.get_civilization_power("1")
    assert bulk["1"][0] > bulk["3"][0]  # aggregate of two civs


# ---------------------------------------------------------------- union hook
def _union_setup(db, fake_client):
    union = {"id": "u1", "name": "Unionia", "members": ["1", "2"]}
    seed_civ(fake_client, 1, name="Unionia", gold=2000,
             union=copy.deepcopy(union), owned_territories=["France"])
    seed_civ(fake_client, 2, name="Unionia", gold=2000,
             union=copy.deepcopy(union), owned_territories=["Germany"])
    seed_civ(fake_client, 3, name="Solo")
    mgr = CivilizationManager(db)
    from bot.commands.unions import UnionCommands

    class Bot:
        pass
    bot = Bot()
    bot.db, bot.civ_manager = db, mgr
    uc = UnionCommands.__new__(UnionCommands)
    uc.bot, uc.db, uc.civ_manager = bot, db, mgr
    uc._install_shared_state_hooks()
    return mgr, uc


def test_non_union_get_civilization_no_extra_read(db, fake_client):
    mgr, _uc = _union_setup(db, fake_client)
    reset_counts(fake_client)
    assert mgr.get_civilization("3")["name"] == "Solo"
    assert fake_client.doc_reads == 1  # was 2 (union _members probe)
    reset_counts(fake_client)
    mgr.get_civilization("3")  # warm civ cache
    assert fake_client.doc_reads == 0  # was 1


def test_union_member_get_civilization_read_count(db, fake_client):
    mgr, _uc = _union_setup(db, fake_client)
    reset_counts(fake_client)
    civ = mgr.get_civilization("1")
    assert civ["name"] == "Unionia"
    assert civ["resources"]["gold"] == 2000  # merged aggregate
    # base + fresh members check + one fetch per member (was 8)
    assert fake_client.doc_reads == 4


def test_union_direct_write_invalidates_bulk_cache(db, fake_client):
    mgr, uc = _union_setup(db, fake_client)
    assert db.get_all_civilizations()  # prime bulk cache
    reset_counts(fake_client)
    assert uc._remove_gold("1", 100)
    civs = {c["user_id"]: c for c in db.get_all_civilizations()}
    assert civs["1"]["resources"]["gold"] == 1900  # not stale bulk copy
    assert fake_client.reads >= 1  # bulk cache was dropped


# ---------------------------------------------------------------- market/auction
def test_market_list_active_single_stream(db, fake_client):
    from bot import market
    seed_civ(fake_client, 1)
    for i in range(10):
        fake_client.seed("market_listings", f"m{i}", {
            "seller_id": "1", "resource": "wood", "amount": 100,
            "price": 500 + i, "status": "active",
            "created_at": "2026-12-26T00:00:00+00:00",
            "expires_at": "2027-01-01T00:00:00+00:00"})
    reset_counts(fake_client)
    listings = market.list_active(db)  # expire=True browse path
    assert len(listings) == 10
    assert fake_client.reads == 1  # was 2 (expire sweep + list)


def test_auction_list_active_single_stream(db, fake_client):
    from bot import auction
    seed_civ(fake_client, 1)
    for i in range(10):
        fake_client.seed("auctions", f"a{i}", {
            "seller_id": "1", "resource": "wood", "amount": 100,
            "starting_price": 100, "current_bid": 200,
            "high_bidder_id": None, "status": "active",
            "created_at": "2026-12-26T00:00:00+00:00",
            "ends_at": "2027-01-01T00:00:00+00:00"})
    reset_counts(fake_client)
    auctions = auction.list_active(db)  # settle=True browse path
    assert len(auctions) == 10
    assert fake_client.reads == 1  # was 2 (settle sweep + list)


# ---------------------------------------------------------------- name resolution
def test_get_wars_resolve_names_opt_out(db, fake_client):
    seed_civ(fake_client, 1, name="Alpha")
    seed_civ(fake_client, 2, name="Beta")
    for i in range(5):
        fake_client.seed("wars", f"w{i}", {
            "attacker_id": "1", "defender_id": "2", "result": "ongoing"})
    reset_counts(fake_client)
    wars = db.get_wars(status="ongoing", resolve_names=False)
    assert len(wars) == 5
    assert fake_client.doc_reads == 0  # was 2 per war
    reset_counts(fake_client)
    wars = db.get_wars(status="ongoing")
    assert wars[0]["attacker_name"] == "Alpha"
    assert wars[0]["defender_name"] == "Beta"
    assert fake_client.doc_reads == 2  # deduped by user id (was 10)


def test_get_recent_events_resolve_names_opt_out(db, fake_client):
    seed_civ(fake_client, 1, name="Alpha")
    for i in range(10):
        fake_client.seed("events", f"e{i}", {
            "user_id": "1", "event_type": "trade", "title": "t",
            "description": "d", "effects": {},
            "timestamp": "2026-12-26T10:00:00+00:00"})
    reset_counts(fake_client)
    events = db.get_recent_events(10, resolve_names=False)
    assert len(events) == 10
    assert fake_client.doc_reads == 0
    events = db.get_recent_events(10)
    assert events[0]["civ_name"] == "Alpha"


def test_victory_progress_single_alliance_query(db, fake_client):
    seed_civ(fake_client, 1, owned_territories=["France"])
    fake_client.seed("territories", "France", {"owner_id": "1"})
    fake_client.seed("alliances", "a1", {"name": "A", "members": ["1", "2"]})
    reset_counts(fake_client)
    progress = db.get_victory_progress("1")
    assert progress["diplomatic"]["alliances"] == 1
    assert progress["diplomatic"]["score"] == 2
    # civ doc + ONE alliances stream (territories stream removed:
    # world size is the static province list, not claimed provinces)
    assert fake_client.doc_reads == 1
    assert fake_client.reads == 1


# ---------------------------------------------------------------- cache correctness
def test_direct_db_write_invalidates_manager_civ_cache(db, fake_client):
    """Cogs writing via db.update_civilization directly used to
    leave the manager serving the stale civ for its 5s TTL."""
    seed_civ(fake_client, 1, gold=1000)
    mgr = CivilizationManager(db)
    assert mgr.get_civilization("1")["resources"]["gold"] == 1000
    db.update_civilization("1", {"resources": {"gold": 42, "food": 0,
                                               "stone": 0, "wood": 0}})
    assert mgr.get_civilization("1")["resources"]["gold"] == 42


def test_generic_update_document_invalidates_bulk_cache(db, fake_client):
    seed_civ(fake_client, 1, name="Old")
    assert db.get_all_civilizations()[0]["name"] == "Old"  # prime
    db.update_document("civilizations", "1", {"name": "New"})
    assert db.get_all_civilizations()[0]["name"] == "New"


def test_set_all_resources_invalidates_after_write(db, fake_client):
    seed_civ(fake_client, 1, gold=1000)
    assert db.get_all_civilizations()[0]["resources"]["gold"] == 1000
    assert db.set_all_resources({"1": {"gold": 7, "food": 0,
                                       "stone": 0, "wood": 0}})
    assert db.get_all_civilizations()[0]["resources"]["gold"] == 7


def test_civ_cache_deepcopy_isolation(db, fake_client):
    seed_civ(fake_client, 1, gold=1000)
    mgr = CivilizationManager(db)
    civ = mgr.get_civilization("1")
    civ["resources"]["gold"] = -999
    civ["owned_territories"].append("Hacked")
    again = mgr.get_civilization("1")
    assert again["resources"]["gold"] == 1000
    assert again["owned_territories"] == []


def test_bulk_cache_deepcopy_isolation(db, fake_client):
    seed_civ(fake_client, 1, gold=1000)
    civs = db.get_all_civilizations()
    civs[0]["resources"]["gold"] = -999
    assert db.get_all_civilizations()[0]["resources"]["gold"] == 1000


# ---------------------------------------------------------------- tutorial listener
def test_tutorial_listener_records_once(db, fake_client):
    from bot.commands.tutorial import TutorialCog
    seed_civ(fake_client, 1)

    class Bot:
        pass
    bot = Bot()
    bot.db = db
    cog = TutorialCog(bot)

    class Author:
        id = 1
        bot = False

    class Command:
        name = "gather"

    class Ctx:
        author = Author()
        command = Command()

    async def run():
        await cog.on_command_completion(Ctx())
        reset_counts(fake_client)
        await cog.on_command_completion(Ctx())
        await cog.on_command_completion(Ctx())
    asyncio.run(run())
    # Repeat mapped commands: no transaction at all.
    assert fake_client.doc_reads == 0
    assert fake_client.writes == 0
    progress = fake_client.data["tutorial_progress"]["1"]
    assert progress["actions"] == ["gather"]
    # Clearing (fullreset) makes it record again.
    cog.clear_recorded_cache()
    asyncio.run(cog.on_command_completion(Ctx()))
    assert fake_client.doc_reads >= 1


# ---------------------------------------------------------------- map / dashboard
def test_map_polygons_loaded_once():
    from bot import map_render
    first = map_render._load_projected()
    assert first
    assert map_render._load_projected() is first
    assert map_render._load_polygons() is map_render._load_polygons()


def test_dashboard_top_and_alliances_read_counts(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    seed_world(fake_client, 30)
    for a in range(3):
        fake_client.seed("alliances", f"a{a}", {
            "name": f"Alliance {a}", "leader_id": str(1000 + a * 5),
            "members": [str(1000 + a * 5 + k) for k in range(5)],
            "created_at": "2026-01-01"})
    for w in range(5):
        fake_client.seed("wars", f"w{w}", {
            "attacker_id": str(1000 + w), "defender_id": str(1000 + w + 10),
            "result": "ongoing"})
    mgr = CivilizationManager(db)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager", mgr)

    reset_counts(fake_client)
    top = dashboard.get_top_civilizations(10)
    assert len(top) == 10
    assert fake_client.doc_reads == 0  # was 2 per civ

    reset_counts(fake_client)
    alliances = dashboard.get_alliance_info()
    assert len(alliances) == 3
    assert alliances[0]["member_names"]
    # alliances stream + wars stream; no per-member/per-war doc reads
    # (was 1 + 3 wars streams and 450 doc reads at 100-civ scale)
    assert fake_client.doc_reads == 0
    assert fake_client.reads == 2


def test_get_recent_events_since_filter(db, fake_client):
    seed_civ(fake_client, 1, name="Alpha")
    for i in range(5):
        fake_client.seed("events", f"old{i}", {
            "user_id": "1", "event_type": "trade", "title": "t",
            "description": "d", "effects": {},
            "timestamp": "2026-12-20T10:00:00+00:00"})
    for i in range(3):
        fake_client.seed("events", f"new{i}", {
            "user_id": "1", "event_type": "trade", "title": "t",
            "description": "d", "effects": {},
            "timestamp": "2026-12-26T10:00:00+00:00"})
    reset_counts(fake_client)
    events = db.get_recent_events(limit=1000, resolve_names=False,
                                  since="2026-12-25T00:00:00+00:00")
    assert len(events) == 3
    assert fake_client.stream_docs == 3  # server-side filter, not 8
