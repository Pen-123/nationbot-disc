"""Bot countries: seeding, tiers, tick, wars, respawn, odds, loot."""
import random
from datetime import timedelta

from bot import bot_countries as bc
from bot.database import Database
from bot.turso_shim import TursoFirestoreClient
from bot.utils import iso_utc, utcnow
from tests.test_victory_and_perf import _CountingTurso


def test_seed_idempotent_and_never_overwrites_player(db):
    db.create_civilization("1000", "Cyprusland")
    db.update_civilization("1000", {"owned_territories": ["Cyprus"]})
    db.client.collection("territories").document("Cyprus").set(
        {"owner_id": "1000"})
    seeded = bc.seed_bots(db, rng=random.Random(1))
    assert len(seeded) == 36
    bots = bc.list_bots(db)
    assert len(bots) == 36
    tiers = [bc.tier_of(b) for b in bots]
    # Roster tiers (8/7/5) plus 16 extra countries.
    assert tiers.count("easy") >= 8
    assert tiers.count("medium") >= 7
    assert tiers.count("hard") >= 5
    assert all(b.get("ideology") in bc.BOT_IDEOLOGIES
               for b in bots)
    claimed = [p for b in bots for p in b["owned_territories"]]
    assert "Cyprus" not in claimed
    assert len(claimed) == len(set(claimed))  # no overlaps
    # Idempotent: second seed adds nothing.
    assert bc.seed_bots(db, rng=random.Random(2)) == []
    assert len(bc.list_bots(db)) == 36


def test_tier_labels_and_odds(db):
    bc.seed_bots(db, rng=random.Random(1))
    hard = next(b for b in bc.list_bots(db)
                if b["name"] == "Napoleonic France")
    assert bc.bot_label(hard) == "🤖 Napoleonic France 🔴 (HARD)"
    easy = next(b for b in bc.list_bots(db)
                if bc.tier_of(b) == "easy")
    assert "🟢 (EASY)" in bc.bot_label(easy)
    # Fresh player (25 soldiers) vs easy: low but nonzero, not
    # green yet; trained player (500) vs easy: green.
    pct, dot, _ = bc.conquer_odds(25, 1, easy)
    assert 0 < pct < 30
    assert dot in ("🟡", "🔴")
    pct, dot, text = bc.conquer_odds(500, 2, easy)
    assert dot == "🟢" and text == "easily conquerable" and pct >= 65
    pct, dot, _ = bc.conquer_odds(500, 2, hard)
    assert dot == "🔴"


def test_tick_one_batched_write_and_income():
    fake = _CountingTurso()
    client = TursoFirestoreClient(
        "libsql://x.turso.io", "tok", transport=fake)
    db = Database(client=client)
    bc.seed_bots(db, rng=random.Random(3))
    gold_before = {b["name"]: b["resources"]["gold"]
                   for b in bc.list_bots(db)}
    bc.tick(db, rng=random.Random(4), force=True)  # puppet creation
    gold_before = {b["name"]: b["resources"]["gold"]
                   for b in bc.list_bots(db)}
    fake.trips = 0
    result = bc.tick(db, rng=random.Random(5), force=True)
    # Reads are cache/bulk served; main writes = ONE batch
    # pipeline. Defensive auto-joins are batched too
    # (join_coalition_many: one transaction + one war-name pass
    # for every ally pile-in) — per-ally join transactions were
    # the dominant cost (79+ trips when historic-pact allies
    # piled into several wars; ~20-27 after batching).
    # 36-bot world: force-tick trips scale with bots;
    # live loop caps due bots at 3/wake-up.
    assert fake.trips <= 42, f"tick trips: {fake.trips}"
    assert result["writes"] >= 15
    # Income landed in aggregate: buffed bots now SPEND much of
    # it same-tick (paid mobilization/tech/fleets), so per-bot
    # gold can fall; gold + army value must rise overall.
    bots_after = bc.list_bots(db)
    assert sum(b["resources"]["gold"] for b in bots_after) \
        + 20 * sum(b["military"]["soldiers"]
                   for b in bots_after) \
        > sum(gold_before.values())


def test_bot_vs_bot_war_creates_war_doc(db):
    bc.seed_bots(db, rng=random.Random(5))
    # Force aggression: run ticks until a war appears (bounded).
    war = None
    for i in range(60):
        bc.tick(db, rng=random.Random(100 + i), force=True)
        wars = [d.to_dict() for d in
                db.client.collection("wars").stream()]
        if wars:
            war = wars[0]
            break
    assert war is not None, "no bot war declared in 60 ticks"
    assert war["result"] in ("ongoing", "peace", "attacker_won")
    assert war.get("war_name")
    # Battles resolve in tick and log for warpreview.
    for i in range(10):
        bc.tick(db, rng=random.Random(200 + i), force=True)
    wars = [d.to_dict() for d in db.client.collection("wars").stream()]
    assert any((w.get("war_score") or {}).get("battles", 0) > 0
               for w in wars)


def test_resolve_target_by_name(db):
    bc.seed_bots(db, rng=random.Random(1))
    target_id, civ = bc.resolve_target(db, "Kingdom of Prussia")
    assert target_id == "bot:kingdom-of-prussia"
    assert civ["name"] == "Kingdom of Prussia"
    target_id, _ = bc.resolve_target(db, "<@123456789012345678>")
    assert target_id == "123456789012345678"
    assert bc.resolve_target(db, "No Such Nation")[0] is None


def test_respawn_after_wipe(db):
    bc.seed_bots(db, rng=random.Random(1))
    bot = bc.list_bots(db)[0]
    # Wipe it long ago.
    db.update_civilization(bot["user_id"], {
        "owned_territories": [],
        "bot_wiped_at": iso_utc(utcnow() - timedelta(hours=7))})
    for province in bot["owned_territories"]:
        db.client.collection("territories").document(province).delete()
    db.invalidate_bulk_cache()
    result = bc.tick(db, rng=random.Random(9), force=True)
    revived = db.get_civilization(bot["user_id"])
    assert revived["owned_territories"]
    assert revived["is_bot"] is True
    assert any("new bot country" in e for e in result["events"])


def test_respawn_name_never_stacks_reborn():
    bloated = ("Kingdom of Bohemia Reborn 2"
               + " Reborn" * 40)
    assert bc.clean_respawn_base(bloated) == "Kingdom of Bohemia"
    assert bc.clean_respawn_base("Bohemia Reborn") == "Bohemia"
    assert bc.clean_respawn_base("Bohemia Reborn 3") == "Bohemia"
    assert bc.clean_respawn_base("Bohemia") == "Bohemia"
    # Bloated stored name respawns clean, one Reborn max.
    name = bc.respawn_fallback_name(bloated, {bloated.lower()})
    assert name == "Kingdom of Bohemia Reborn"
    # Repeated wipes increment the number at the END instead of
    # appending another Reborn each time.
    used = {"bohemia reborn"}
    assert bc.respawn_fallback_name("Bohemia Reborn", used) \
        == "Bohemia Reborn 2"
    used.add("bohemia reborn 2")
    assert bc.respawn_fallback_name("Bohemia Reborn 2", used) \
        == "Bohemia Reborn 3"
    # Simulate 50 wipe/respawn cycles: name stays bounded.
    current, taken = "Bohemia", set()
    for _ in range(50):
        taken = {current.lower()}
        current = bc.respawn_fallback_name(current, taken)
        assert current.count("Reborn") == 1
        assert len(current) <= bc.MAX_BOT_NAME_LENGTH


def test_bot_name_length_capped():
    long_base = "Kingdom of " + "Verylongname " * 10
    name = bc.respawn_fallback_name(long_base, set())
    assert len(name) <= bc.MAX_BOT_NAME_LENGTH
    assert name.endswith(" Reborn")
    doc = bc._bot_doc(long_base + " Reborn" * 20, "easy",
                      "#123456", ["Cyprus"], iso_utc(utcnow()))
    assert doc["name"].count("Reborn") == 1
    assert len(doc["name"]) <= bc.MAX_BOT_NAME_LENGTH
    # Normal names pass through untouched.
    assert bc.normalize_bot_name("Kingdom of Prussia") \
        == "Kingdom of Prussia"
    assert bc.normalize_bot_name("Bohemia Reborn") \
        == "Bohemia Reborn"


def test_bloated_live_bot_name_normalized_on_tick(db):
    bc.seed_bots(db, rng=random.Random(1))
    bot = bc.list_bots(db)[0]
    bloated = "Kingdom of Bohemia Reborn 2" + " Reborn" * 40
    db.update_civilization(bot["user_id"], {"name": bloated})
    db.invalidate_bulk_cache()
    bc.tick(db, rng=random.Random(9), force=True)
    renamed = db.get_civilization(bot["user_id"])
    assert renamed["name"] == "Kingdom of Bohemia Reborn"
    assert renamed["former_name"] == bloated
    assert renamed["owned_territories"]  # land untouched


def test_respawn_homes_are_real_provinces():
    from bot.regions import ALL_PROVINCES
    assert set(bc.RESPAWN_HOMES) == set(bc._RESPAWN_NAMES)
    for name, home in bc.RESPAWN_HOMES.items():
        assert home in ALL_PROVINCES, (name, home)


def test_respawn_spawns_near_historic_home():
    # Hamburg rises in Hanover/Germany, Sicily in Sicily/Italy —
    # never Madagascar/Mexico like the old random spawn.
    hamburg = bc._spawn_cluster(
        "Free City of Hamburg", 4, set(), random.Random(1))
    assert hamburg[0] == "Hanover (Germany)"
    assert all("(Germany)" in p or p in ("Denmark", "Netherlands")
               for p in hamburg), hamburg
    sicily = bc._spawn_cluster(
        "Kingdom of Sicily", 2, set(), random.Random(1))
    assert sicily[0] == "Sicily (Italy)"
    assert all("(Italy)" in p or p == "Malta" for p in sicily), sicily


def test_respawn_home_taken_picks_nearest_free():
    # Home + all its land neighbours claimed: spawn starts at
    # the nearest free province to home, still in the region.
    home = bc.RESPAWN_HOMES["Free City of Hamburg"]
    claimed = {home} | set(bc._adjacent_provinces(home, sea=True))
    provinces = bc._spawn_cluster(
        "Free City of Hamburg", 2, claimed, random.Random(1))
    assert provinces and provinces[0] not in claimed
    # Nearest free to Hanover is in/around Germany, not overseas.
    assert any(k in provinces[0] for k in
               ("Germany", "Poland", "Netherlands", "Denmark",
                "Belgium", "France", "Czechia", "Austria")), provinces
    # Home alone taken: a direct neighbour wins.
    provinces = bc._spawn_cluster(
        "Kingdom of Sicily", 1, {"Sicily (Italy)"},
        random.Random(1))
    assert provinces[0] in bc._adjacent_provinces(
        "Sicily (Italy)", sea=True)


def test_extra_bots_seed_near_historic_home(db):
    # Admin count above roster: first extra is Hamburg, and it
    # must land in/near Germany even on a fresh map.
    seeded = bc.seed_bots(db, rng=random.Random(1), force_count=21)
    assert "Free City of Hamburg" in seeded
    hamburg = next(b for b in bc.list_bots(db)
                   if b["name"] == "Free City of Hamburg")
    assert any("(Germany)" in p or p in ("Denmark", "Netherlands")
               for p in hamburg["owned_territories"]), \
        hamburg["owned_territories"]


def test_anti_farm_loot():
    easy = {"is_bot": True, "bot_tier": "easy"}
    hard = {"is_bot": True, "bot_tier": "hard"}
    assert bc.loot_multiplier(easy, 0) == 0.6
    assert bc.loot_multiplier(easy, 3) < 0.2
    assert bc.loot_multiplier(hard, 5) == 1.8


def test_easy_bots_never_declare_on_players(db):
    db.create_civilization("1000", "Richland")
    db.update_civilization("1000", {
        "owned_territories": ["Cyprus"],
        "resources": {"gold": 99999, "food": 0, "stone": 0,
                      "wood": 0},
        "military": {"soldiers": 1, "spies": 0, "tech_level": 1}})
    bc.seed_bots(db, rng=random.Random(1))
    for i in range(30):
        bc.tick(db, rng=random.Random(300 + i), force=True)
    wars = [d.to_dict() for d in db.client.collection("wars").stream()]
    bots_by_id = {b["user_id"]: b for b in bc.list_bots(db)}
    for war in wars:
        attacker = bots_by_id.get(str(war["attacker_id"]))
        if attacker and str(war["defender_id"]) == "1000":
            # EASY never declares on players; MEDIUM/HARD may
            # (buff rounds: mediums hunt weak neighbours too).
            assert bc.tier_of(attacker) in ("medium", "hard")


def test_fresh_player_balance_vs_tiers(db):
    """Round A sim: Cyprus 1-prov fresh player, first hour/day 1."""
    from bot import config
    from bot.tutorial import TOTAL_REWARD
    bc.seed_bots(db, rng=random.Random(1))
    bots = bc.list_bots(db)
    easies = [b for b in bots if bc.tier_of(b) == "easy"]
    easy = min(easies, key=lambda b: b["military"]["soldiers"])
    hard = next(b for b in bots if bc.tier_of(b) == "hard")
    # Start: 500 gold, 25 soldiers (create_civilization defaults).
    start_soldiers = config.STARTING_RESOURCES["soldiers"]
    start_gold = config.STARTING_RESOURCES["gold"]
    cost = config.MILITARY["soldier_buy_cost"]
    # Minute 0: even EASY is not a free win (no instant farm).
    assert bc.conquer_odds(start_soldiers, 1, easy)[1] != "🟢"
    # After tutorial (1,200g) + starting gold spent on soldiers:
    # green vs EASY on day 1.
    day1_soldiers = start_soldiers + (start_gold + TOTAL_REWARD) // cost
    pct, dot, _ = bc.conquer_odds(day1_soldiers, 1, easy)
    assert dot == "🟢", (day1_soldiers, pct)
    # Most EASY historic bots are green on day 1 (Nejd's 12 Saudi
    # provinces make it the one tougher EASY).
    green = sum(1 for b in easies
                if bc.conquer_odds(day1_soldiers, 1, b)[1] == "🟢")
    assert green >= len(easies) - 1, green
    # HARD stays scary for a day-1 army.
    assert bc.conquer_odds(day1_soldiers, 1, hard)[1] == "🔴"
    # Bot income/recruit caps keep tiers ordered and bounded.
    for tier in ("easy", "medium", "hard"):
        t = bc.TIERS[tier]
        assert t["army_cap"] > t["soldiers"]
    assert (bc.TIERS["easy"]["army_cap"] < bc.TIERS["medium"]["army_cap"]
            < bc.TIERS["hard"]["army_cap"])


def test_bots_have_generated_flags_and_extra_count(db):
    seeded = bc.seed_bots(db, rng=random.Random(1), force_count=18)
    assert len(seeded) == 18  # roster 15 + 3 generated extras
    for bot in bc.list_bots(db):
        assert bot["flag_image_b64"]
        assert bot["flag_format"] == "png"
    assert bc.make_flag_b64("#2E5AAC", "hard")


def test_core_land_disjoint_and_egypt_in_egypt(db):
    seen = {}
    for name in bc.CORE_LAND:
        for province in bc.core_provinces(name):
            assert province not in seen, (province, name)
            seen[province] = name
    bc.seed_bots(db, rng=random.Random(1))
    bots = {b["name"]: b for b in bc.list_bots(db)}
    egypt = bots["Kingdom of Egypt"]["owned_territories"]
    # Egypt actually holds Egypt (all 5 regions), not Sudan.
    assert sum(p.endswith("(Egypt)") for p in egypt) == 5
    assert "Sudan" not in egypt
    mamluk = bots["Mamluk Sultanate"]["owned_territories"]
    assert set(mamluk) == {"Syria", "Lebanon", "Palestine",
                           "Jordan"}
    # Every bot holds its core on a fresh world, except provinces
    # reserved for another empire's historic puppet (Sardinia ->
    # Castile, Corsica -> Genoa, Cyprus -> Mamluk tribute...).
    puppet_land = set()
    for _ov, _ps in bc.HISTORIC_PUPPETS.items():
        for _pn, _t, _e in _ps:
            puppet_land.update(bc.puppet_provinces(_pn))
    for name, bot in bots.items():
        assert set(bc.core_provinces(name)) - puppet_land <= set(
            bot["owned_territories"]), name


def test_identity_repatriates_core_from_bot_not_player(db):
    bc.seed_bots(db, rng=random.Random(1))
    bots = {b["name"]: b for b in bc.list_bots(db)}
    egypt, mamluk = bots["Kingdom of Egypt"], bots["Mamluk Sultanate"]
    # Simulate the old live world: Mamluk holds Egypt states,
    # Egypt bot stranded in Sudan, both on identity v7.  A
    # player holds Cairo — that must never be taken.
    db.create_civilization("2000", "Playerland")
    db.update_civilization("2000",
                           {"owned_territories": ["Cairo (Egypt)"]})
    egypt_states = [p for p in egypt["owned_territories"]
                    if p != "Cairo (Egypt)"]
    db.update_civilization(mamluk["user_id"], {
        "owned_territories": egypt_states,
        "identity_version": 7})
    db.update_civilization(egypt["user_id"], {
        "owned_territories": ["Sudan"], "identity_version": 7})
    db.invalidate_bulk_cache()
    bc.tick(db, rng=random.Random(3))
    egypt = db.get_civilization(egypt["user_id"])
    mamluk = db.get_civilization(mamluk["user_id"])
    assert "Cairo (Egypt)" not in egypt["owned_territories"]
    assert sum(p.endswith("(Egypt)")
               for p in egypt["owned_territories"]) == 4
    # Sudan is now Egypt's historic puppet civ, carved from Egypt.
    assert "Sudan" not in egypt["owned_territories"]
    sudan = db.get_civilization(bc.bot_id("Sudan"))
    assert sudan and sudan["puppet_of"] == egypt["user_id"]
    assert "Sudan" in sudan["owned_territories"]
    assert not any(p.endswith("(Egypt)")
                   for p in mamluk["owned_territories"])
    assert egypt["identity_version"] == bc.IDENTITY_VERSION


def test_reborn_name_never_stacks():
    absurd = ("Kingdom of Bohemia Reborn 2"
              + " Reborn" * 40)
    assert bc.strip_reborn_suffix(absurd) == "Kingdom of Bohemia"
    assert bc.reborn_name(absurd, set()) == \
        "Kingdom of Bohemia Reborn"
    # Reborn + Reborn 2 held by others -> Reborn 3, never stacked.
    used = {"kingdom of bohemia reborn",
            "kingdom of bohemia reborn 2"}
    assert bc.reborn_name(absurd, used) == \
        "Kingdom of Bohemia Reborn 3"
    # Idempotent: feeding the result back changes nothing.
    once = bc.reborn_name(absurd, set())
    assert bc.reborn_name(once, set()) == once
    assert bc.normalize_reborn_name("Kingdom of Bohemia", set()) \
        == "Kingdom of Bohemia"


def test_stacked_reborn_still_finds_home():
    absurd = ("Kingdom of Bohemia Reborn 2"
              + " Reborn" * 40)
    # Was: home lookup stripped one suffix, missed, random spawn
    # (Bohemia in Turkmenistan).
    assert bc._home_province(absurd) == "Czechia"
    provinces = bc._spawn_cluster(absurd, 2, set(),
                                  random.Random(1))
    assert provinces[0] == "Czechia"


def test_normalize_bot_names_migration(db):
    absurd = ("Kingdom of Bohemia Reborn 2"
              + " Reborn" * 40)
    db.create_civilization("bot:bohemia", absurd)
    db.update_civilization("bot:bohemia", {"is_bot": True})
    db.create_civilization("42", absurd)  # player: untouched
    db.invalidate_bulk_cache()
    renamed = bc.normalize_bot_names(db)
    assert renamed == [(absurd, "Kingdom of Bohemia Reborn")]
    assert db.get_civilization("bot:bohemia")["name"] == \
        "Kingdom of Bohemia Reborn"
    assert db.get_civilization("42")["name"] == absurd
    # Idempotent on reboot.
    db.invalidate_bulk_cache()
    assert bc.normalize_bot_names(db) == []
