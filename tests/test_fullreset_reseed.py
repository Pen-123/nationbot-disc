"""Clean slate: .fullreset wipes everything, bots reseed historic.

Aahil's plan after the historic-empires merge: reset everything to
a new slate.  This proves full_reset empties every game collection
(incl. coalitions/province_campaigns/wars/state territories), that
no cache/write-behind state resurrects wiped docs, and that bot
countries reseed into their historic territory afterwards.
"""
from bot import bot_countries as bc
from bot.database import Database
from bot.turso_shim import SqliteFirestoreClient

GAME_COLLECTIONS = [
    "civilizations", "territories", "wars", "coalitions",
    "province_campaigns", "alliances", "unions", "achievements",
    "daily_quests", "seasons", "market_listings", "auctions",
    "cooldowns", "espionage", "prestige", "ceasefires",
]


def _seeded_world():
    client = SqliteFirestoreClient(":memory:")
    db = Database(client=client, cache_ttl=120)
    client.prewarm(force=True)
    # Player + stale game state across collections.
    client.collection("civilizations").document("111").set(
        {"name": "Testland", "user_id": "111",
         "owned_territories": ["Bavaria (Germany)"]})
    client.collection("territories").document(
        "Bavaria (Germany)").set({"owner_id": "111"})
    for col in GAME_COLLECTIONS[2:]:
        client.collection(col).document("x").set({"stale": True})
    client.collection("config").document("bot_countries").set(
        {"enabled": True, "target_count": 20})
    client.collection("guild_settings").document("g1").set(
        {"engine": "python"})
    # Warm every cache layer with pre-wipe data.
    assert db.get_all_civilizations()
    assert db.get_all_territories()
    return db, client


def test_fullreset_wipes_all_and_bots_reseed_historic():
    db, client = _seeded_world()
    # Unflushed write-behind write right before the wipe.
    client.collection("civilizations").document("222").set(
        {"name": "Ghost", "user_id": "222",
         "owned_territories": ["Saxony (Germany)"]})

    assert db.full_reset() is True

    for col in GAME_COLLECTIONS:
        docs = list(client.collection(col).stream())
        assert docs == [], f"{col} not wiped: {[d.id for d in docs]}"
    # Config / guild settings deliberately kept.
    assert client.collection("config").document(
        "bot_countries").get().exists
    assert client.collection("guild_settings").document(
        "g1").get().exists
    # No stale bulk snapshot, no dirty resurrection after a flush.
    assert db.get_all_civilizations() == []
    assert db._bulk_cache.get_stale("civilizations") in (None, [])
    db.flush_db()
    assert list(client.collection("civilizations").stream()) == []

    seeded = bc.seed_bots(db)
    assert len(seeded) == 20
    civs = {c["name"]: c for c in db.get_all_civilizations()}
    assert "Soviet Union" in civs and "British Empire" in civs
    assert "German Empire" in civs and "Kingdom of Prussia" in civs
    soviet = set(civs["Soviet Union"]["owned_territories"])
    assert any(p.endswith("(Russia)") for p in soviet)
    british = set(civs["British Empire"]["owned_territories"])
    assert any(p.endswith("(Australia)") for p in british)
    # Canada/India/UAE/Oman are British PUPPETS now: reserved at
    # seed (not direct British), puppet civs on first tick.
    assert not any(p.endswith("(Canada)") for p in british)
    assert "Yemen" in british
    assert not {"United Arab Emirates", "Oman"} & british
    ottoman = set(civs["Ottoman Empire"]["owned_territories"])
    assert "Yemen" not in ottoman
    # Player land from before the wipe is not owned by anyone stale.
    territories = db.get_all_territories()
    assert territories["Bavaria (Germany)"]["owner_id"] != "111"


def test_tick_reseeds_after_wipe_and_second_reset_is_clean():
    db, client = _seeded_world()
    assert db.full_reset() is True
    result = bc.tick(db, force=True)
    assert len(result.get("seeded") or []) == 20
    assert bc.list_bots(db)

    # Reset again: bots gone, reseed again, same clean slate.
    assert db.full_reset() is True
    assert db.get_all_civilizations() == []
    seeded = bc.seed_bots(db)
    assert len(seeded) == 20
    names = {c["name"] for c in db.get_all_civilizations()}
    assert len(names) == 20 and "Testland" not in names
