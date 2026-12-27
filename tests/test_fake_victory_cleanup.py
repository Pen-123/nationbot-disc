"""Phantom-victory cleanup: achievement + 5,000 gold removed once,
idempotently; legit winners untouched. Plus lag diagnostics/trips.
"""
import sqlite3

from bot.civilization import CivilizationManager
from bot.database import Database
from bot.prestige import prestige_pct_for
from bot.turso_shim import TursoFirestoreClient
from bot.utils import utcnow
from tests.test_victory_and_perf import _CountingTurso


def _aahil_case(db, uid="1000", gold_bonus=5000, flag=True):
    """Cyprus, 1 province, 0 soldiers, Victorious + 5k from the bug."""
    db.create_civilization(uid, "Cyprusland")
    civ = db.get_civilization(uid)
    start_gold = civ["resources"]["gold"]
    db.update_civilization(uid, {
        "owned_territories": ["Cyprus"],
        "military": {"soldiers": 0, "spies": 0, "tech_level": 1},
        "victory_achieved": flag,
        "resources": {**civ["resources"],
                      "gold": start_gold + gold_bonus},
    })
    db.client.collection("achievements").document(uid).set({
        "user_id": uid,
        "unlocked": {"victorious": "2026-12-27T00:00:00",
                     "first_steps": "2026-12-27T00:00:00"}})
    return start_gold


def test_cleanup_removes_achievement_and_5k_once(db):
    start_gold = _aahil_case(db)
    report = db.cleanup_fake_victory("1000")
    assert report["cleaned"] is True
    assert report["achievement_removed"] is True
    assert report["gold_deducted"] == 5000
    assert report["victory_flag_cleared"] is True
    civ = db.get_civilization("1000")
    assert civ["resources"]["gold"] == start_gold
    assert civ["victory_achieved"] is False
    assert civ["fake_victory_cleaned_at"]
    unlocked = db.get_achievements("1000")
    assert "victorious" not in unlocked
    assert "first_steps" in unlocked  # other achievements kept
    # Idempotent: second run is a no-op, gold untouched.
    again = db.cleanup_fake_victory("1000")
    assert again["cleaned"] is False
    assert again["reason"] == "already_cleaned"
    assert db.get_civilization("1000")["resources"]["gold"] == start_gold


def test_cleanup_when_flag_already_self_healed(db):
    start_gold = _aahil_case(db, flag=False)
    report = db.cleanup_fake_victory("1000")
    assert report["cleaned"] is True
    assert report["gold_deducted"] == 5000
    assert db.get_civilization("1000")["resources"]["gold"] == start_gold


def test_cleanup_gold_floor_at_zero(db):
    _aahil_case(db, gold_bonus=0)
    civ = db.get_civilization("1000")
    db.update_civilization("1000", {
        "resources": {**civ["resources"], "gold": 1200}})
    report = db.cleanup_fake_victory("1000")
    assert report["cleaned"] is True
    assert report["gold_deducted"] == 1200
    assert db.get_civilization("1000")["resources"]["gold"] == 0


def test_legit_winner_untouched(db):
    # Big civ: 20 provinces + victory flag + achievement = real.
    db.create_civilization("2000", "Empire")
    db.update_civilization("2000", {
        "owned_territories": [f"P{i}" for i in range(20)],
        "victory_achieved": True})
    db.client.collection("achievements").document("2000").set({
        "user_id": "2000", "unlocked": {"victorious": "2026-01-01"}})
    gold = db.get_civilization("2000")["resources"]["gold"]
    report = db.cleanup_fake_victory("2000")
    assert report["cleaned"] is False
    civ = db.get_civilization("2000")
    assert civ["victory_achieved"] is True
    assert civ["resources"]["gold"] == gold
    assert "victorious" in db.get_achievements("2000")


def test_nothing_to_clean(db):
    db.create_civilization("3000", "Normal")
    report = db.cleanup_fake_victory("3000")
    assert report["cleaned"] is False
    assert report["reason"] == "nothing_to_clean"


def _turso_db():
    fake = _CountingTurso()
    client = TursoFirestoreClient(
        "libsql://x.turso.io", "tok", transport=fake)
    return Database(client=client), fake


def test_db_ping_reports_backend_host_latency():
    db, _fake = _turso_db()
    db.create_civilization("1000", "Cyprusland")
    info = db.db_ping()
    assert info["ok"] is True
    assert info["host"] == "x.turso.io"
    assert info["ping_ms"] is not None
    assert info["stats"]["trips"] >= 1
    assert info["stats"]["cache"] is not None
    assert "tok" not in str(info)


def test_warm_gather_path_trip_count():
    """End-to-end .gather DB calls (sync equivalents, warm cache):
    critical path must stay <=3 trips; hooks counted separately."""
    db, fake = _turso_db()
    mgr = CivilizationManager(db)
    db.create_civilization("1000", "Cyprusland")
    db.update_civilization("1000", {"owned_territories": ["Cyprus"]})
    # Warm every cache the command touches.
    db.get_testing_mode()
    db.get_command_cooldown("1000", "gather")
    mgr.get_civilization("1000")
    prestige_pct_for(db, "1000")
    db.get_daily_quest_profile("1000")
    db.get_achievements("1000")

    def trips(fn):
        fake.trips = 0
        fn()
        return fake.trips

    critical = 0
    critical += trips(db.get_testing_mode)                 # cached
    critical += trips(lambda: db.get_command_cooldown("1000", "gather"))
    critical += trips(lambda: mgr.check_civil_war_risk("1000"))
    critical += trips(lambda: mgr.get_civilization("1000"))
    critical += trips(lambda: mgr.get_employment_rate("1000"))
    critical += trips(
        lambda: mgr.calculate_total_modifier("1000", "luck"))
    critical += trips(lambda: prestige_pct_for(db, "1000"))
    critical += trips(lambda: mgr.update_resources("1000", {"gold": 5}))
    critical += trips(
        lambda: db.set_command_cooldown("1000", "gather", utcnow()))
    assert critical <= 3, f"warm gather critical path: {critical} trips"

    # Post-command hooks (async, off the reply path).
    hooks = 0
    hooks += trips(lambda: db.increment_daily_quest_counters(
        "1000", "2026-12-27", ["gather"]))
    hooks += trips(lambda: (db.get_daily_quest_profile("1000"),
                            db.get_achievements("1000")))
    assert hooks <= 2, f"warm hooks: {hooks} trips"
