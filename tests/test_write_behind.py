"""Prewarm + write-behind + Turso copy tool (latency masking).

Live context: X Systems host AWS EU, Turso ap-south-1 Mumbai,
1 trip 400-1000ms.  Commands must reply from cache; durability is
batched behind them.
"""
import json
import os
import time

import pytest

from bot.turso_shim import SqliteFirestoreClient, TursoFirestoreClient


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload

    def raise_for_status(self):
        return None


def _val(v):
    if v is None:
        return {"type": "null"}
    if isinstance(v, int):
        return {"type": "integer", "value": str(v)}
    return {"type": "text", "value": str(v)}


class FakeTurso:
    """In-memory Hrana-ish transport backed by a real sqlite shim
    table, counting HTTP trips.  Can be told to fail writes."""

    def __init__(self):
        self.store = SqliteFirestoreClient(":memory:")
        self.store._ensure_schema()
        self.trips = 0
        self.fail_writes = 0  # fail next N write pipelines

    def __call__(self, method, url, headers, payload):
        self.trips += 1
        results = []
        for req in payload["requests"]:
            if req["type"] == "close":
                results.append({"type": "ok",
                                "response": {"type": "close"}})
                continue
            if req["type"] == "batch":
                steps = req["batch"]["steps"]
                sqls = [s["stmt"]["sql"] for s in steps]
                if self.fail_writes and any(
                        s.startswith(("INSERT", "DELETE"))
                        for s in sqls):
                    self.fail_writes -= 1
                    raise ConnectionError("simulated Turso outage")
                # Execute non-BEGIN/COMMIT/ROLLBACK steps for real.
                conn = self.store._transport
                for step in steps:
                    sql = step["stmt"]["sql"]
                    if sql.startswith(("BEGIN", "COMMIT", "ROLLBACK")):
                        continue
                    args = [self._arg(a)
                            for a in step["stmt"].get("args", [])]
                    conn.execute(sql, args)
                results.append({"type": "ok", "response": {
                    "type": "batch", "result": {"step_errors": []}}})
                continue
            sql = req["stmt"]["sql"]
            args = [self._arg(a) for a in req["stmt"].get("args", [])]
            if self.fail_writes and sql.startswith(("INSERT", "DELETE")):
                self.fail_writes -= 1
                raise ConnectionError("simulated Turso outage")
            rows = self.store._transport.execute(sql, args)
            results.append({"type": "ok", "response": {
                "type": "execute", "result": {
                    "cols": [], "affected_row_count": 0,
                    "last_insert_rowid": None,
                    "rows": [[_val(c) for c in row] for row in rows]}}})
        return _Resp({"baton": None, "base_url": None,
                      "results": results})

    @staticmethod
    def _arg(a):
        if a["type"] == "integer":
            return int(a["value"])
        if a["type"] == "null":
            return None
        return a["value"]


def make_client(fake, **kw):
    kw.setdefault("write_behind", True)
    return TursoFirestoreClient("libsql://x.turso.io", "tok",
                                transport=fake, **kw)


def test_write_behind_replies_before_flush_and_reads_dirty():
    fake = FakeTurso()
    client = make_client(fake)
    ref = client.collection("civilizations").document("u1")
    ref.set({"name": "Cyprus", "resources": {"gold": 500}})
    # No write trip happened; dirty pending; reads see it anyway.
    assert client.stats()["cache"]["dirty"] == 1
    assert ref.get().to_dict()["resources"]["gold"] == 500
    assert [d.id for d in client.collection("civilizations").stream()] \
        == ["u1"]
    # Update merges against dirty state, still no flush.
    ref.update({"resources.gold": 700})
    assert ref.get().to_dict()["resources"]["gold"] == 700
    # Force flush: exactly one more trip, durable in backing store.
    trips_before = fake.trips
    assert client.flush() == 1
    assert fake.trips - trips_before == 1
    rows = fake.store._transport.execute(
        "SELECT data FROM documents WHERE collection='civilizations'")
    assert json.loads(rows[0][0])["resources"]["gold"] == 700
    assert client.stats()["cache"]["dirty"] == 0


def test_flush_batches_many_docs_one_trip():
    fake = FakeTurso()
    client = make_client(fake)
    for i in range(20):
        client.collection("wars").document(f"w{i}").set({"n": i})
    assert client.stats()["cache"]["dirty"] == 20
    trips_before = fake.trips
    assert client.flush() == 20
    assert fake.trips - trips_before == 1  # one batched pipeline


def test_transaction_write_behind_atomic_in_cache():
    fake = FakeTurso()
    client = make_client(fake)
    a = client.collection("civilizations").document("a")
    b = client.collection("civilizations").document("b")
    a.set({"gold": 100})
    b.set({"gold": 0})
    client.flush()

    def move(txn):
        txn.update(a, {"gold": 40})
        txn.update(b, {"gold": 60})
    client.run_transaction(move)
    assert a.get().to_dict()["gold"] == 40
    assert b.get().to_dict()["gold"] == 60
    assert client.stats()["cache"]["dirty"] == 2
    client.flush()
    assert client.stats()["cache"]["dirty"] == 0


def test_flush_retry_after_failure_keeps_dirty():
    fake = FakeTurso()
    client = make_client(fake)
    client.collection("c").document("d").set({"v": 1})
    fake.fail_writes = 1
    with pytest.raises(ConnectionError):
        client.flush()
    # Nothing lost: still dirty, still readable, retry succeeds.
    assert client.stats()["cache"]["dirty"] == 1
    assert client.collection("c").document("d").get().to_dict() == {"v": 1}
    assert client.flush() == 1
    assert client.stats()["cache"]["flush_errors"] == 1


def test_kill_switch_synchronous(monkeypatch):
    monkeypatch.setenv("NATIONBOT_WRITE_BEHIND", "0")
    fake = FakeTurso()
    client = TursoFirestoreClient("libsql://x.turso.io", "tok",
                                  transport=fake, write_behind=True)
    assert client.write_behind is False
    client.collection("c").document("d").set({"v": 2})
    rows = fake.store._transport.execute(
        "SELECT data FROM documents WHERE collection='c'")
    assert json.loads(rows[0][0]) == {"v": 2}  # already durable


def test_prewarm_one_trip_then_zero_trip_reads():
    fake = FakeTurso()
    seed = SqliteFirestoreClient(":memory:")
    # Seed backing store directly (as if previous deploy wrote it).
    for coll, doc, data in [
            ("civilizations", "u1", {"name": "Cyprus"}),
            ("civilizations", "u2", {"name": "Kingdom of Prussia"}),
            ("wars", "w1", {"result": "ongoing"}),
            ("territories", "Cyprus", {"owner_id": "u1"})]:
        fake.store.collection(coll).document(doc).set(data)
    client = make_client(fake)
    report = client.prewarm()
    assert report["docs"] == 4
    assert report["trips"] <= 2  # schema + one full scan
    trips = fake.trips
    assert client.collection("civilizations").document("u1") \
        .get().to_dict()["name"] == "Cyprus"
    assert len(list(client.collection("civilizations").stream())) == 2
    assert list(client.collection("alliances").stream()) == []
    assert fake.trips == trips  # zero trips after prewarm
    stats = client.stats()["cache"]
    assert stats["prewarmed"] and stats["prewarm_docs"] == 4
    assert stats["hit_rate"] is not None


def test_background_flusher_flushes_within_window(monkeypatch):
    import bot.turso_shim as shim
    monkeypatch.setattr(shim, "_FLUSH_INTERVAL_S", 0.2)
    fake = FakeTurso()
    client = make_client(fake)
    client.collection("c").document("d").set({"v": 3})
    deadline = time.time() + 5
    while time.time() < deadline:
        if client.stats()["cache"]["dirty"] == 0:
            break
        time.sleep(0.1)
    assert client.stats()["cache"]["dirty"] == 0
    rows = fake.store._transport.execute(
        "SELECT data FROM documents WHERE collection='c'")
    assert json.loads(rows[0][0]) == {"v": 3}


def test_copy_tool_sqlite_pair_and_dry_run(tmp_path):
    from tools.copy_turso_db import copy_documents
    old = SqliteFirestoreClient(str(tmp_path / "old.db"))
    new = SqliteFirestoreClient(str(tmp_path / "new.db"))
    old.collection("civilizations").document("u1").set({"name": "A"})
    old.collection("civilizations").document("u2").set({"name": "B"})
    old.collection("wars").document("w1").set({"result": "ongoing"})
    logs = []
    report = copy_documents(old, new, dry_run=True, log=logs.append)
    assert report["dry_run"] and report["docs"] == 3
    assert list(new.collection("civilizations").stream()) == []
    report = copy_documents(old, new, log=logs.append)
    assert report["verified"] and report["docs"] == 3
    assert new.collection("civilizations").document("u2") \
        .get().to_dict() == {"name": "B"}
    # Idempotent re-run.
    assert copy_documents(old, new, log=logs.append)["verified"]


def test_copy_tool_env_guard_no_tokens_printed(capsys):
    from tools.copy_turso_db import main
    with pytest.raises(SystemExit):
        main(["--dry-run"], env={})
    out = capsys.readouterr()
    assert "token" not in (out.out + out.err).lower() or \
        "never printed" in (out.out + out.err)
