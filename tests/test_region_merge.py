"""Region merge (2026-12-27): 745 state provinces -> 292.

Aahil: "simplify the provinces there's so many provinces fr
it's gonna be so hard" -> merge states into big regions (not
cluster capture). Covers counts, old-state mapping, contiguity,
adjacency, bot seeding/partition, live migration conflicts,
expand-by-famous-name, and odds sanity.
"""
import json
import random
from pathlib import Path

from bot import adjacency, bot_countries as bc, region_migration
from bot.regions import (ALL_PROVINCES, OLD_STATE_TO_REGION,
                         PARENT_STATES, REGION_MEMBERS,
                         resolve_province, states_of)

ROOT = Path(__file__).resolve().parent.parent
META = json.loads((ROOT / "data/region_members.json").read_text())


def test_province_counts_simplified():
    assert 280 <= len(ALL_PROVINCES) <= 330
    assert len(ALL_PROVINCES) == 292
    regions = [p for states in PARENT_STATES.values()
               for p in states]
    assert len(regions) == 146
    assert len(PARENT_STATES) == 26
    for parent, states in PARENT_STATES.items():
        assert 4 <= len(states) <= 8, (parent, states)
    assert states_of("Germany") == [
        "Bavaria (Germany)", "Baden-Württemberg (Germany)",
        "Rhineland (Germany)", "Central Germany (Germany)",
        "Saxony (Germany)", "Brandenburg (Germany)",
        "Hanover (Germany)"]


def test_every_old_state_maps_to_exactly_one_region():
    assert len(OLD_STATE_TO_REGION) == 599
    seen = []
    for region, info in META["regions"].items():
        assert region in ALL_PROVINCES
        for member in info["members"]:
            assert OLD_STATE_TO_REGION[member] == region
            seen.append(member)
    assert len(seen) == len(set(seen)) == 599


def test_regions_contiguous():
    member_adjacency = META["member_adjacency"]
    sea = set()
    for a, b in adjacency._SEA_PAIRS:
        sea.add((a, b))
        sea.add((b, a))
    # Kaliningrad is a genuine exclave inside Northwest Russia.
    allowed_disconnected = {"Kaliningrad (Russia)"}
    for region, info in META["regions"].items():
        members = info["members"]
        if len(members) < 2:
            continue
        seen = {members[0]}
        stack = [members[0]]
        while stack:
            cur = stack.pop()
            for nb in members:
                if nb in seen:
                    continue
                if nb in (member_adjacency.get(cur) or []) \
                        or (cur, nb) in sea:
                    seen.add(nb)
                    stack.append(nb)
        missing = set(members) - seen - allowed_disconnected
        assert not missing, (region, missing)


def test_adjacency_symmetric_no_isolates():
    land = adjacency.land_adjacency()
    for prov in ALL_PROVINCES:
        assert adjacency.neighbors(prov), prov
        for nb in land.get(prov) or []:
            if nb in ALL_PROVINCES:
                assert prov in (land.get(nb) or set()), \
                    (prov, nb)


def test_famous_names_resolve():
    assert resolve_province("Bavaria") == "Bavaria (Germany)"
    assert resolve_province("Saxony") == "Saxony (Germany)"
    assert resolve_province("Berlin") == "Brandenburg (Germany)"
    assert resolve_province("Upper Silesia") == \
        "Silesia (Poland)"
    assert resolve_province("Germany") == \
        "Brandenburg (Germany)"
    assert resolve_province("Texas (United States)") == \
        "Texas (United States)"
    assert resolve_province("Cairo (Egypt)") == "Cairo (Egypt)"


def test_seeding_counts_and_polish_partition(db):
    bc.seed_bots(db, rng=random.Random(1))
    bots = {b["name"]: b for b in bc.list_bots(db)}
    soviet = bots["Soviet Union"]["owned_territories"]
    british = bots["British Empire"]["owned_territories"]
    # Direct land only: republics/Canada/India/UAE/Oman are
    # puppets (created on first tick, reserved at seed).
    assert len(soviet) == 8, len(soviet)
    assert 25 <= len(british) <= 32, len(british)
    assert "Yemen" in british
    for prov in ("United Arab Emirates", "Oman"):
        assert prov not in british  # British puppets now
    # Polish partition: disjoint and sensible.
    prussia = set(bots["Kingdom of Prussia"]
                  ["owned_territories"])
    german = set(bots["German Empire"]["owned_territories"])
    commonwealth = set(
        bots["Polish-Lithuanian Commonwealth"]
        ["owned_territories"])
    # East Prussia reserved for PLC's Duchy of Prussia puppet.
    assert prussia == {"Brandenburg (Germany)",
                       "Greater Poland (Poland)"}
    assert {"Pomerania (Poland)", "Silesia (Poland)",
            "Bavaria (Germany)"} <= german
    assert commonwealth == {"Central Poland (Poland)",
                            "Eastern Poland (Poland)",
                            "Lesser Poland (Poland)"}
    assert not (prussia & german)
    assert not (prussia & commonwealth)
    assert not (german & commonwealth)
    # Egypt core is all Egypt regions; Mamluk Levant outside it.
    egypt = bots["Kingdom of Egypt"]["owned_territories"]
    assert sum(p.endswith("(Egypt)") for p in egypt) == 5
    assert set(bots["Mamluk Sultanate"]["owned_territories"]) \
        == {"Syria", "Lebanon", "Palestine", "Jordan"}
    # Genoa direct: Liguria; Corsica is its puppet (reserved).
    assert set(bots["Republic of Genoa"]["owned_territories"]) \
        == {"Liguria (Italy)"}
    # No overlaps anywhere.
    claimed = [p for b in bots.values()
               for p in b["owned_territories"]]
    assert len(claimed) == len(set(claimed))


def test_odds_sanity_after_merge(db):
    bc.seed_bots(db, rng=random.Random(1))
    bots = {b["name"]: b for b in bc.list_bots(db)}
    easy = bots["Kingdom of Egypt"]
    pct, dot, _ = bc.conquer_odds(25, 1, easy)
    assert 0 < pct < 65  # fresh player: not green yet
    pct, dot, text = bc.conquer_odds(500, 2, easy)
    assert dot == "🟢" and pct >= 65
    pct, dot, _ = bc.conquer_odds(
        500, 2, bots["Soviet Union"])
    assert dot == "🔴"


def _seed_civ(db, uid, name, territories, gold=1000, bot=False,
              tier=None):
    db.create_civilization(str(uid), name)
    updates = {"owned_territories": list(territories),
               "resources": {"gold": gold, "food": 0,
                             "stone": 0, "wood": 0}}
    if bot:
        updates.update({"is_bot": True, "bot_tier": tier})
    db.update_civilization(str(uid), updates)
    for prov in territories:
        db.client.collection("territories").document(prov).set(
            {"owner_id": str(uid)})
    db.invalidate_bulk_cache()


def test_migration_player_beats_bot_majority(db):
    # Player holds 1 Bavarian... Saxony member state, bot holds
    # the other; player wins the region, bot gets no comp.
    _seed_civ(db, "100", "Playerland", ["Saxony (Germany)"])
    _seed_civ(db, "bot:x", "Botland", ["Saxony-Anhalt (Germany)"],
              bot=True, tier="medium")
    result = region_migration.migrate_regions(db, force=True)
    assert result["migrated"]
    player = db.get_civilization("100")
    bot = db.get_civilization("bot:x")
    assert player["owned_territories"] == ["Saxony (Germany)"]
    assert "Saxony (Germany)" not in bot["owned_territories"]
    assert result["compensated"] == {}
    territories = db.get_all_territories()
    assert territories["Saxony (Germany)"]["owner_id"] == "100"
    assert "Saxony-Anhalt (Germany)" not in territories


def test_migration_two_players_majority_and_compensation(db):
    # Rhineland members: NRW, Rhineland-Palatinate, Saarland.
    _seed_civ(db, "100", "Bigland",
              ["North Rhine-Westphalia (Germany)",
               "Rhineland-Palatinate (Germany)"], gold=1000)
    _seed_civ(db, "200", "Smalland", ["Saarland (Germany)"],
              gold=1000)
    result = region_migration.migrate_regions(db, force=True)
    big = db.get_civilization("100")
    small = db.get_civilization("200")
    assert big["owned_territories"] == ["Rhineland (Germany)"]
    assert small["owned_territories"] == []
    assert result["compensated"] == {
        "200": region_migration.COMPENSATION_PER_STATE}
    assert small["resources"]["gold"] == \
        1000 + region_migration.COMPENSATION_PER_STATE
    assert "Rhineland (Germany)" in \
        small["region_migration_note"]
    # Idempotent: second run pays nothing again.
    again = region_migration.migrate_regions(db, force=True)
    assert not again["migrated"]
    assert db.get_civilization("200")["resources"]["gold"] == \
        small["resources"]["gold"]


def test_migration_bot_vs_bot_majority_and_core_tiebreak(db):
    # Majority: bot A holds 2 of 3 Rhineland states.
    _seed_civ(db, "bot:a", "Bot A",
              ["North Rhine-Westphalia (Germany)",
               "Saarland (Germany)"], bot=True, tier="easy")
    _seed_civ(db, "bot:b", "Bot B",
              ["Rhineland-Palatinate (Germany)"],
              bot=True, tier="easy")
    # Tie in Central Germany (1-1): German Empire core wins.
    _seed_civ(db, "bot:german-empire", "German Empire",
              ["Thuringia (Germany)"], bot=True, tier="hard")
    _seed_civ(db, "bot:c", "Bot C", ["Hesse (Germany)"],
              bot=True, tier="easy")
    region_migration.migrate_regions(db, force=True)
    assert db.get_civilization("bot:a")["owned_territories"] \
        == ["Rhineland (Germany)"]
    assert db.get_civilization("bot:b")["owned_territories"] \
        == []
    assert db.get_civilization(
        "bot:german-empire")["owned_territories"] \
        == ["Central Germany (Germany)"]
    assert db.get_civilization("bot:c")["owned_territories"] \
        == []


def test_migration_already_migrated_noop(db):
    _seed_civ(db, "100", "Playerland", ["Bavaria (Germany)"],
              gold=1000)
    result = region_migration.migrate_regions(db, force=True)
    assert not result["migrated"]
    assert db.get_civilization("100")["resources"]["gold"] \
        == 1000
