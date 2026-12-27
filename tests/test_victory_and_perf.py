"""Regression: false Conquest victory on fresh world + DB trip counts.

Bug (2026-12-27): victory progress counted only CLAIMED provinces as
the world total, so the first player (Cyprus, 1/1) instantly achieved
Conquest victory and the 5,000-gold Victorious achievement.
"""
import json
import sqlite3

from bot.achievements import civ_stats, evaluate
from bot.database import Database
from bot.regions import ALL_PROVINCES
from bot.turso_shim import TursoFirestoreClient, _hrana_value


def _fresh_cyprus(db, uid="1000"):
    db.create_civilization(uid, "Cyprusland")
    db.update_civilization(uid, {
        "owned_territories": ["Cyprus"],
        "military": {"soldiers": 0, "spies": 0, "tech_level": 1},
    })
    db.client.collection("territories").document("Cyprus").set(
        {"owner": uid})
    return db.get_civilization(uid)


def test_fresh_civ_no_victory(db):
    _fresh_cyprus(db)
    assert db.check_victory("1000") is None
    progress = db.get_victory_progress("1000")
    assert progress["conquest"]["total"] == len(ALL_PROVINCES)
    assert progress["conquest"]["completed"] is False
    assert progress["domination"]["progress"] < 0.01


def test_fresh_civ_only_first_steps_achievement(db):
    civ = _fresh_cyprus(db)
    newly, _rows = evaluate(civ_stats(civ, {}), [])
    assert [a["id"] for a in newly] == ["first_steps"]
    assert newly[0]["reward_gold"] == 250


def test_brand_new_civ_no_achievements(db):
    db.create_civilization("1001", "Newland")
    civ = db.get_civilization("1001")
    newly, _ = evaluate(civ_stats(civ, {}), [])
    assert newly == []


def test_false_victory_flag_self_heals(db):
    _fresh_cyprus(db)
    db.update_civilization("1000", {"victory_achieved": True})
    assert db.revoke_false_victory("1000") is True
    assert db.get_civilization("1000")["victory_achieved"] is False
    # idempotent / no flag -> no-op
    assert db.revoke_false_victory("1000") is False


# ---------------------------------------------------------------- trips
class _Resp:
    def __init__(self, body):
        self._b = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._b


class _CountingTurso:
    """Fake Hrana transport over in-memory sqlite; counts pipelines."""

    def __init__(self):
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        self.trips = 0

    def _run_stmt(self, stmt):
        args = [_hrana_value(a) for a in stmt.get("args", [])]
        cur = self.conn.execute(stmt["sql"], args)
        return [[({"type": "null"} if v is None else
                  {"type": "integer", "value": str(v)}
                  if isinstance(v, int) else
                  {"type": "text", "value": v}) for v in row]
                for row in cur.fetchall()]

    def __call__(self, method, url, headers, payload):
        self.trips += 1
        results = []
        for req in payload["requests"]:
            if req["type"] == "close":
                results.append({"type": "ok",
                                "response": {"type": "close"}})
                continue
            if req["type"] == "batch":
                # Hrana batch: conditional steps over one connection.
                step_results, step_errors, outcomes = [], [], []
                for step in req["batch"]["steps"]:
                    cond = step.get("condition")
                    run = True
                    if cond:
                        if cond["type"] == "ok":
                            run = outcomes[cond["step"]] == "ok"
                        elif cond["type"] == "not":
                            inner = cond["cond"]
                            run = not (inner["type"] == "ok"
                                       and outcomes[inner["step"]]
                                       == "ok")
                    if not run:
                        step_results.append(None)
                        step_errors.append(None)
                        outcomes.append("skipped")
                        continue
                    try:
                        rows = self._run_stmt(step["stmt"])
                        step_results.append({"rows": rows})
                        step_errors.append(None)
                        outcomes.append("ok")
                    except Exception as e:
                        step_results.append(None)
                        step_errors.append({"message": str(e)})
                        outcomes.append("error")
                results.append({"type": "ok", "response": {
                    "type": "batch", "result": {
                        "step_results": step_results,
                        "step_errors": step_errors}}})
                continue
            rows = self._run_stmt(req["stmt"])
            results.append({"type": "ok", "response": {
                "type": "execute", "result": {"rows": rows}}})
        return _Resp({"baton": "b", "results": results})


def _turso_db():
    fake = _CountingTurso()
    client = TursoFirestoreClient(
        "libsql://x.turso.io", "tok", transport=fake)
    return Database(client=client), fake


def test_warm_command_trip_counts():
    db, fake = _turso_db()
    db.create_civilization("1000", "Cyprusland")
    db.update_civilization("1000", {"owned_territories": ["Cyprus"]})

    def trips(fn):
        fake.trips = 0
        fn()
        return fake.trips

    # Warm reads are cache-served: 0 HTTP trips (was 1 each + TLS).
    assert trips(lambda: db.get_civilization("1000")) == 0
    assert trips(lambda: db.check_victory("1000")) <= 1
    # Single-doc update: 1 upsert (was BEGIN/SELECT/UPSERT/COMMIT/close=5).
    assert trips(lambda: db.update_civilization(
        "1000", {"job": "Miner"})) == 1
    # Transactional gather: 1 (was 6).
    assert trips(lambda: db.adjust_resources_transactional(
        "1000", {"food": 50})) == 1
    # Batch of 3: one Hrana batch pipeline = 1 (was 9, then 2).
    def batch():
        b = db.client.batch()
        for i in range(3):
            b.set(db.client.collection("config").document(f"k{i}"),
                  {"v": i})
        b.commit()
    assert trips(batch) == 1
    # Scan cache: second scan of same collection is free.
    list(db.client.collection("wars").stream())
    assert trips(lambda: list(
        db.client.collection("wars").stream())) == 0
    # Write-through: cached read reflects the write immediately.
    db.update_civilization("1000", {"job": "Farmer"})
    assert db.get_civilization("1000")["job"] == "Farmer"


def test_transaction_rollback_writes_nothing():
    db, fake = _turso_db()
    db.create_civilization("1000", "Cyprusland")
    gold = db.get_civilization("1000")["resources"]["gold"]

    def boom(txn):
        ref = db.client.collection("civilizations").document("1000")
        civ = ref.get(transaction=txn).to_dict()
        civ["resources"]["gold"] = 999999
        txn.set(ref, civ)
        raise RuntimeError("boom")

    try:
        db.client.run_transaction(boom)
    except RuntimeError:
        pass
    assert db.get_civilization("1000")["resources"]["gold"] == gold
