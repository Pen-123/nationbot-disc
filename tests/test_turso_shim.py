"""Tests for bot.turso_shim (SqliteFirestoreClient / TursoFirestoreClient)
and tools.migrate_firestore_to_turso pure functions.

No network, no credentials: SQLite runs in-memory (or tmp files), the Turso
client is only ever constructed with a fake injected transport, and backend
selection is exercised through backend_from_env/make_client_from_env with
plain dict envs (never constructing a real Firestore client).
"""
import copy
import json
import threading
from datetime import datetime, timezone

import pytest

from bot.turso_shim import (
    SqliteFirestoreClient,
    TursoFirestoreClient,
    backend_from_env,
    make_client_from_env,
)

try:  # real sentinels, exactly as bot/database.py produces them
    from firebase_admin import firestore as _fs
except Exception:  # pragma: no cover
    from google.cloud import firestore as _fs

Increment = _fs.Increment
ArrayUnion = _fs.ArrayUnion
ArrayRemove = _fs.ArrayRemove
try:
    DESCENDING = _fs.Query.DESCENDING
    ASCENDING = _fs.Query.ASCENDING
except Exception:  # pragma: no cover
    DESCENDING, ASCENDING = "DESCENDING", "ASCENDING"


@pytest.fixture
def client():
    return SqliteFirestoreClient(":memory:")


def ids(snaps):
    return [s.id for s in snaps]


def add_ref(result):
    """collection.add() -> ref, tolerating Firestore's (timestamp, ref)."""
    if isinstance(result, tuple):
        return result[-1]
    return result


# ---------------------------------------------------------------- CRUD

def test_crud_roundtrip_and_snapshot_attrs(client):
    ref = client.collection("civilizations").document("u1")
    assert not ref.get().exists
    ref.set({"name": "Alpha", "resources": {"gold": 500}})
    snap = ref.get()
    assert snap.exists
    assert snap.id == "u1"
    assert snap.to_dict() == {"name": "Alpha", "resources": {"gold": 500}}
    assert snap.reference.id == "u1"
    assert snap.reference.get().to_dict()["name"] == "Alpha"
    path = getattr(snap.reference, "path", None)
    if path is not None:
        assert "civilizations" in path and "u1" in path
    ref.delete()
    assert not ref.get().exists
    ref.delete()  # deleting a missing doc is a no-op, not an error


def test_missing_snapshot(client):
    snap = client.collection("civilizations").document("nope").get()
    assert snap.exists is False
    assert snap.id == "nope"
    assert snap.to_dict() is None


def test_auto_id_document_and_add(client):
    r1 = client.collection("events").document()
    r2 = client.collection("events").document()
    assert r1.id and r2.id and r1.id != r2.id
    r1.set({"type": "war"})
    assert r1.get().to_dict() == {"type": "war"}

    ref = add_ref(client.collection("events").add({"type": "peace"}))
    assert ref.id
    assert ref.get().to_dict() == {"type": "peace"}
    assert sorted(s.to_dict()["type"]
                  for s in client.collection("events").stream()) == ["peace", "war"]


def test_numeric_doc_id_coerced_to_str(client):
    client.collection("civilizations").document(123).set({"name": "Num"})
    snap = client.collection("civilizations").document("123").get()
    assert snap.exists and snap.id == "123"


def test_collections_are_isolated(client):
    client.collection("a").document("x").set({"v": 1})
    client.collection("b").document("x").set({"v": 2})
    assert client.collection("a").document("x").get().to_dict() == {"v": 1}
    assert client.collection("b").document("x").get().to_dict() == {"v": 2}
    assert list(client.collection("never_written").stream()) == []


# ------------------------------------------------------- set/update merge

def test_set_overwrite_vs_merge(client):
    ref = client.collection("c").document("d")
    ref.set({"a": 1, "b": 2})
    ref.set({"a": 10})                       # overwrite: b gone
    assert ref.get().to_dict() == {"a": 10}
    ref.set({"b": 20}, merge=True)           # merge: a kept
    assert ref.get().to_dict() == {"a": 10, "b": 20}


def test_set_merge_creates_missing_doc(client):
    ref = client.collection("c").document("new")
    ref.set({"a": 1}, merge=True)
    assert ref.get().to_dict() == {"a": 1}


def test_nested_dict_merge(client):
    ref = client.collection("civilizations").document("u1")
    ref.set({"resources": {"gold": 500, "food": 300}, "name": "A"})
    ref.set({"resources": {"gold": 450}}, merge=True)
    data = ref.get().to_dict()
    assert data["resources"] == {"gold": 450, "food": 300}  # food survives
    assert data["name"] == "A"


def test_update_and_dotted_keys(client):
    ref = client.collection("civilizations").document("u1")
    ref.set({"name": "A", "resources": {"gold": 500, "food": 300},
             "union": {"name": "Old", "role": "member"}})
    ref.update({"name": "B"})
    ref.update({"resources.gold": 999})
    ref.update({"union.name": "New"})
    ref.update({"fresh.deep.key": 7})        # creates intermediate maps
    data = ref.get().to_dict()
    assert data["name"] == "B"
    assert data["resources"] == {"gold": 999, "food": 300}
    assert data["union"] == {"name": "New", "role": "member"}
    assert data["fresh"] == {"deep": {"key": 7}}


def test_update_missing_doc_raises(client):
    with pytest.raises(Exception):
        client.collection("c").document("ghost").update({"a": 1})


# ---------------------------------------------------------------- queries

@pytest.fixture
def seeded(client):
    rows = {
        "a": {"name": "Alpha", "score": 10, "region": "Europe",
              "members": ["u1", "u2"]},
        "b": {"name": "Beta", "score": 20, "region": "Europe",
              "members": ["u2", "u3"]},
        "c": {"name": "Gamma", "score": 30, "region": "Asia",
              "members": ["u3"]},
        "d": {"name": "Delta", "region": "Asia", "members": []},  # no score
    }
    for doc_id, data in rows.items():
        client.collection("alliances").document(doc_id).set(data)
    return client


@pytest.mark.parametrize("op,value,expected", [
    ("==", "Europe", {"a", "b"}),
    ("!=", "Europe", {"c", "d"}),
    ("<", 20, {"a"}),
    ("<=", 20, {"a", "b"}),
    (">", 20, {"c"}),
    (">=", 20, {"b", "c"}),
])
def test_where_operators(seeded, op, value, expected):
    field = "region" if op in ("==", "!=") else "score"
    got = {s.id for s in seeded.collection("alliances")
           .where(field, op, value).stream()}
    assert got == expected


def test_where_in(seeded):
    got = {s.id for s in seeded.collection("alliances")
           .where("region", "in", ["Asia", "Africa"]).stream()}
    assert got == {"c", "d"}


def test_where_array_contains_members(seeded):
    got = {s.id for s in seeded.collection("alliances")
           .where("members", "array_contains", "u2").stream()}
    assert got == {"a", "b"}
    got = {s.id for s in seeded.collection("alliances")
           .where("members", "array_contains", "nobody").stream()}
    assert got == set()


def test_chained_where(seeded):
    got = ids(seeded.collection("alliances")
              .where("region", "==", "Europe")
              .where("score", ">=", 20).stream())
    assert got == ["b"]


def test_where_missing_field_excluded(seeded):
    # 'd' has no score: excluded from comparisons and from != as well
    for op, value in [("==", 10), ("!=", 10), ("<", 100), (">", 0)]:
        got = {s.id for s in seeded.collection("alliances")
               .where("score", op, value).stream()}
        assert "d" not in got, op


def test_order_by_asc_desc_and_missing_excluded(seeded):
    asc = ids(seeded.collection("alliances").order_by("score").stream())
    assert asc == ["a", "b", "c"]            # d (no score) excluded
    desc = ids(seeded.collection("alliances")
               .order_by("score", direction=DESCENDING).stream())
    assert desc == ["c", "b", "a"]
    asc2 = ids(seeded.collection("alliances")
               .order_by("score", direction=ASCENDING).stream())
    assert asc2 == ["a", "b", "c"]


def test_limit_and_order_limit(seeded):
    assert len(list(seeded.collection("alliances").limit(2).stream())) == 2
    top = ids(seeded.collection("alliances")
              .order_by("score", direction=DESCENDING).limit(2).stream())
    assert top == ["c", "b"]
    # where + order + limit in either chaining order
    q = (seeded.collection("alliances").limit(1)
         .order_by("score", direction=DESCENDING)
         .where("region", "==", "Europe"))
    assert ids(q.stream()) == ["b"]


def test_query_branching_does_not_mutate_base(seeded):
    base = seeded.collection("alliances").where("region", "==", "Europe")
    assert {s.id for s in base.where("score", ">", 15).stream()} == {"b"}
    assert {s.id for s in base.stream()} == {"a", "b"}


# --------------------------------------------------------------- sentinels

def test_increment_top_level_and_missing_field(client):
    ref = client.collection("daily_quests").document("u1_2027-01-01")
    ref.set({"counters": {"wars": 2}}, merge=True)
    ref.update({"count": Increment(3)})      # missing field starts at 0
    ref.update({"count": Increment(-1)})
    assert ref.get().to_dict()["count"] == 2


def test_increment_nested_resources_gold(client):
    ref = client.collection("civilizations").document("u1")
    ref.set({"resources": {"gold": 500, "food": 300}})
    ref.update({"resources": {"gold": Increment(-120)}})
    assert ref.get().to_dict()["resources"] == {"gold": 380, "food": 300}
    ref.update({"resources.gold": Increment(20)})
    assert ref.get().to_dict()["resources"]["gold"] == 400
    # nested Increment creating a missing subfield (quest-counter shape)
    q = client.collection("daily_quests").document("u1_d")
    q.set({"user_id": "u1", "counters": {"wars": Increment(1)}},
          merge=True)
    q.set({"counters": {"wars": Increment(1), "trades": Increment(1)}},
          merge=True)
    assert q.get().to_dict()["counters"] == {"wars": 2, "trades": 1}


def test_array_union_dedupes(client):
    ref = client.collection("alliances").document("a1")
    ref.set({"members": ["u1", "u2"], "join_requests": ["u3"]})
    ref.update({"members": ArrayUnion(["u2", "u3", "u3"]),
                "join_requests": ArrayRemove(["u3"])})
    data = ref.get().to_dict()
    assert data["members"] == ["u1", "u2", "u3"]
    assert data["join_requests"] == []
    # union onto a missing field creates it
    ref.update({"tags": ArrayUnion(["x", "x", "y"])})
    assert ref.get().to_dict()["tags"] == ["x", "y"]


def test_array_remove(client):
    ref = client.collection("alliances").document("a1")
    ref.set({"members": ["u1", "u2", "u3", "u2"]})
    ref.update({"members": ArrayRemove(["u2", "ghost"])})
    assert ref.get().to_dict()["members"] == ["u1", "u3"]


# ----------------------------------------------------------- subcollections

def test_subcollection_isolation(client):
    u1 = client.collection("civilizations").document("u1")
    u2 = client.collection("civilizations").document("u2")
    u1.set({"name": "One"})
    u2.set({"name": "Two"})
    u1.collection("cooldowns").document("war").set({"until": 111})
    u2.collection("cooldowns").document("war").set({"until": 222})
    u1.collection("cards").document("1").set({"status": "pending"})

    assert u1.collection("cooldowns").document("war").get() \
        .to_dict() == {"until": 111}
    assert u2.collection("cooldowns").document("war").get() \
        .to_dict() == {"until": 222}
    assert ids(u1.collection("cooldowns").stream()) == ["war"]
    assert ids(u1.collection("cards").stream()) == ["1"]
    # subcollection docs don't leak into the parent collection listing
    assert {s.id for s in client.collection("civilizations").stream()} \
        == {"u1", "u2"}
    # deleting one user's cooldown leaves the other's alone
    u1.collection("cooldowns").document("war").delete()
    assert not u1.collection("cooldowns").document("war").get().exists
    assert u2.collection("cooldowns").document("war").get().exists


# ------------------------------------------------------------------- batch

def test_batch_commit_and_delete(client):
    client.collection("c").document("keep").set({"v": 0})
    client.collection("c").document("gone").set({"v": 0})
    batch = client.batch()
    batch.set(client.collection("c").document("new"), {"v": 1})
    batch.update(client.collection("c").document("keep"), {"v": 2})
    batch.delete(client.collection("c").document("gone"))
    # nothing visible before commit
    assert not client.collection("c").document("new").get().exists
    assert client.collection("c").document("keep").get().to_dict() == {"v": 0}
    batch.commit()
    assert client.collection("c").document("new").get().to_dict() == {"v": 1}
    assert client.collection("c").document("keep").get().to_dict() == {"v": 2}
    assert not client.collection("c").document("gone").get().exists


def test_batch_set_merge_and_sentinel(client):
    ref = client.collection("c").document("d")
    ref.set({"a": 1, "n": 5})
    batch = client.batch()
    batch.set(ref, {"b": 2, "n": Increment(5)}, merge=True)
    batch.commit()
    assert ref.get().to_dict() == {"a": 1, "b": 2, "n": 10}


def test_batch_failure_is_atomic(client):
    client.collection("c").document("a").set({"v": 1})
    batch = client.batch()
    batch.set(client.collection("c").document("b"), {"v": 2})
    batch.update(client.collection("c").document("ghost"), {"v": 3})
    with pytest.raises(Exception):
        batch.commit()
    # the earlier set must not have been applied
    assert not client.collection("c").document("b").get().exists
    assert client.collection("c").document("a").get().to_dict() == {"v": 1}


# ------------------------------------------------------------- transactions

def test_transaction_commit_and_return_value(client):
    ref = client.collection("c").document("d")
    ref.set({"balance": 100})

    def fn(txn):
        snap = ref.get(transaction=txn)
        txn.update(ref, {"balance": snap.to_dict()["balance"] - 40})
        return "done"

    assert client.run_transaction(fn) == "done"
    assert ref.get().to_dict() == {"balance": 60}


def test_transaction_set_delete(client):
    a = client.collection("c").document("a")
    b = client.collection("c").document("b")
    a.set({"v": 1})

    def fn(txn):
        txn.set(b, {"v": 2})
        txn.delete(a)

    client.run_transaction(fn)
    assert not a.get().exists
    assert b.get().to_dict() == {"v": 2}


def test_transaction_rollback_on_exception(client):
    a = client.collection("c").document("a")
    b = client.collection("c").document("b")
    a.set({"v": 1})

    def fn(txn):
        txn.update(a, {"v": 99})
        txn.set(b, {"v": 2})
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        client.run_transaction(fn)
    assert a.get().to_dict() == {"v": 1}     # no partial writes
    assert not b.get().exists


def test_transaction_read_your_writes(client):
    ref = client.collection("c").document("d")
    ref.set({"balance": 100, "name": "A"})
    seen = {}

    def fn(txn):
        txn.update(ref, {"balance": 70})
        seen["after_update"] = ref.get(transaction=txn).to_dict()
        new = client.collection("c").document("fresh")
        txn.set(new, {"x": 1})
        seen["fresh"] = new.get(transaction=txn).to_dict()
        txn.delete(ref)
        seen["deleted_exists"] = ref.get(transaction=txn).exists

    client.run_transaction(fn)
    assert seen["after_update"]["balance"] == 70
    assert seen["after_update"]["name"] == "A"
    assert seen["fresh"] == {"x": 1}
    assert seen["deleted_exists"] is False
    assert not ref.get().exists


def test_concurrent_double_spend_exactly_one_wins(client):
    from bot.database import Database
    db = Database(client=client, cache_ttl=0)
    assert db.create_civilization("u1", "Spendy")   # starts with 500 gold
    barrier = threading.Barrier(2)
    results = []

    def spend():
        barrier.wait(timeout=10)
        results.append(db.spend_resources_transactional("u1", {"gold": 400}))

    threads = [threading.Thread(target=spend) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert sorted(ok for ok, _ in results) == [False, True]
    assert db.get_civilization("u1")["resources"]["gold"] == 100


def test_thread_safety_increment_smoke(client):
    ref = client.collection("counters").document("hits")
    ref.set({"n": 0})
    per_thread, n_threads = 25, 8

    def bump():
        for _ in range(per_thread):
            ref.update({"n": Increment(1)})

    threads = [threading.Thread(target=bump) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert ref.get().to_dict()["n"] == per_thread * n_threads


def test_thread_safety_transactional_counter(client):
    ref = client.collection("counters").document("txn")
    ref.set({"n": 0})

    def bump():
        def fn(txn):
            snap = ref.get(transaction=txn)
            txn.update(ref, {"n": snap.to_dict()["n"] + 1})
        client.run_transaction(fn)

    threads = [threading.Thread(target=lambda: [bump() for _ in range(10)])
               for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert ref.get().to_dict()["n"] == 60


# ------------------------------------------------------------- JSON fidelity

def test_json_round_trip_types(client):
    data = {
        "int": 42, "neg": -7, "float": 3.25, "whole_float": 2.0,
        "true": True, "false": False, "nothing": None,
        "big": 2 ** 62 + 12345,
        "text": "héllo 🌍 ünïcode",
        "list": [1, "two", 3.5, True, None, {"nested": [1, 2]}],
        "nested": {"a": {"b": {"c": [True, None]}}},
        "empty_list": [], "empty_dict": {}, "empty_str": "",
    }
    ref = client.collection("c").document("types")
    ref.set(copy.deepcopy(data))
    got = ref.get().to_dict()
    assert got == data
    assert got["true"] is True and got["false"] is False
    assert isinstance(got["int"], int) and not isinstance(got["int"], bool)
    assert isinstance(got["float"], float)
    assert got["big"] == 2 ** 62 + 12345


def test_mutation_isolation(client):
    ref = client.collection("c").document("d")
    payload = {"resources": {"gold": 500}, "members": ["u1"]}
    ref.set(payload)
    payload["resources"]["gold"] = -1        # mutating input after set
    payload["members"].append("evil")
    assert ref.get().to_dict() == {"resources": {"gold": 500},
                                   "members": ["u1"]}
    out = ref.get().to_dict()                # mutating returned dict
    out["resources"]["gold"] = -1
    out["members"].append("evil")
    assert ref.get().to_dict() == {"resources": {"gold": 500},
                                   "members": ["u1"]}


def test_sqlite_file_persistence(tmp_path):
    path = str(tmp_path / "nationbot.db")
    c1 = SqliteFirestoreClient(path)
    c1.collection("civilizations").document("u1").set({"name": "Persist"})
    c2 = SqliteFirestoreClient(path)
    assert c2.collection("civilizations").document("u1").get() \
        .to_dict() == {"name": "Persist"}


# ---------------------------------------------------------- backend selection

def test_backend_from_env_defaults_to_firestore():
    assert backend_from_env({}) == "firestore"
    assert backend_from_env({"DATABASE_BACKEND": "firestore"}) == "firestore"
    assert backend_from_env({"DATABASE_BACKEND": "sqlite"}) == "sqlite"
    assert backend_from_env({"DATABASE_BACKEND": "turso"}) == "turso"


def test_make_client_sqlite_from_env(tmp_path):
    env = {"DATABASE_BACKEND": "sqlite", "SQLITE_PATH": ":memory:", "SQLITE_DATABASE_PATH": ":memory:",
           "DATABASE_PATH": ":memory:", "SQLITE_DB_PATH": ":memory:"}
    c = make_client_from_env(env)
    assert isinstance(c, SqliteFirestoreClient)
    c.collection("c").document("d").set({"v": 1})
    assert c.collection("c").document("d").get().to_dict() == {"v": 1}


def test_make_client_sqlite_file_url(tmp_path):
    db_file = tmp_path / "env.db"
    url = f"file:{db_file}"
    env = {"DATABASE_BACKEND": "sqlite", "SQLITE_PATH": url, "SQLITE_DATABASE_PATH": url,
           "DATABASE_PATH": url, "SQLITE_DB_PATH": url}
    c = make_client_from_env(env)
    c.collection("c").document("d").set({"v": 9})
    assert SqliteFirestoreClient(str(db_file)).collection("c") \
        .document("d").get().to_dict() == {"v": 9}


def test_make_client_firestore_returns_none():
    # None = "caller keeps using real Firestore"; nothing is constructed.
    assert make_client_from_env({}) is None
    assert make_client_from_env({"DATABASE_BACKEND": "firestore"}) is None
    with pytest.raises(ValueError):
        backend_from_env({"DATABASE_BACKEND": "bogus"})


def test_make_client_turso_from_env_no_network():
    env = {"DATABASE_BACKEND": "turso",
           "TURSO_DATABASE_URL": "libsql://example.turso.io",
           "TURSO_AUTH_TOKEN": "test-token"}
    c = make_client_from_env(env)   # construction must not touch network
    assert isinstance(c, TursoFirestoreClient)
    with pytest.raises(ValueError):
        make_client_from_env({"DATABASE_BACKEND": "turso"})
    with pytest.raises(ValueError):
        make_client_from_env({"DATABASE_BACKEND": "turso",
                              "TURSO_DATABASE_URL": "https://x.turso.io"})


def test_database_selects_sqlite_backend_from_env(monkeypatch):
    from bot.database import Database
    monkeypatch.setenv("DATABASE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_DB_PATH", ":memory:")
    db = Database(cache_ttl=0)
    assert isinstance(db.client, SqliteFirestoreClient)
    assert db.create_civilization("u1", "Envland")
    assert db.get_civilization("u1")["name"] == "Envland"


def test_turso_client_construction_no_network():
    def transport(*args, **kwargs):
        raise AssertionError("no network at construction")
    c = TursoFirestoreClient("https://example.turso.io", "tok",
                             transport=transport)
    assert c is not None


def test_make_client_turso_file_url_rejected_sqlite_file_url_ok(tmp_path):
    db_file = tmp_path / "turso-file.db"
    # A file: URL under the turso backend is a config error, not a
    # silent local database.
    with pytest.raises(ValueError):
        make_client_from_env({"DATABASE_BACKEND": "turso",
                              "TURSO_DATABASE_URL": f"file:{db_file}",
                              "TURSO_AUTH_TOKEN": "tok"})
    # ...but the same file: URL selects the local file under sqlite.
    c = make_client_from_env({"DATABASE_BACKEND": "sqlite",
                              "TURSO_DATABASE_URL": f"file:{db_file}"})
    assert isinstance(c, SqliteFirestoreClient)
    c.collection("c").document("d").set({"v": 3})
    assert SqliteFirestoreClient(str(db_file)).collection("c") \
        .document("d").get().to_dict() == {"v": 3}


# ------------------------------------------------------------- Turso transport

class _FakeResponse:
    def __init__(self, payload):
        self._payload = payload
        self.status_code = 200
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        return None


def _hrana_value(v):
    if v is None:
        return {"type": "null"}
    if isinstance(v, bool):
        return {"type": "integer", "value": str(int(v))}
    if isinstance(v, int):
        return {"type": "integer", "value": str(v)}
    if isinstance(v, float):
        return {"type": "float", "value": v}
    return {"type": "text", "value": str(v)}


def test_turso_transport_pipeline_shape_and_parse():
    """Fake transport(method, url, headers, payload) captures the Hrana
    /v2/pipeline request and returns canned rows shaped like the shim's
    documents(collection, id, data) table; get/stream must parse them."""
    calls = []
    canned_doc = {"name": "Remote", "resources": {"gold": 500}}

    def transport(method, url, headers, payload):
        calls.append((method, url, headers, payload))
        results = []
        for req in payload["requests"]:
            if req["type"] != "execute":
                results.append({"type": "ok",
                                "response": {"type": req["type"]}})
                continue
            sql = req["stmt"]["sql"]
            if sql.startswith("SELECT id, data"):
                cols = [{"name": "id"}, {"name": "data"}]
                rows = [[_hrana_value("u1"),
                         _hrana_value(json.dumps(canned_doc))]]
            elif sql.startswith("SELECT data"):
                cols = [{"name": "data"}]
                rows = [[_hrana_value(json.dumps(canned_doc))]]
            else:  # schema DDL etc.
                cols, rows = [], []
            results.append({"type": "ok", "response": {
                "type": "execute", "result": {
                    "cols": cols, "rows": rows,
                    "affected_row_count": 0, "last_insert_rowid": None}}})
        return _FakeResponse({"baton": None, "base_url": None,
                              "results": results})

    client = TursoFirestoreClient("libsql://example.turso.io", "sekrit",
                                  transport=transport)
    assert calls == []                       # no network at construction
    snap = client.collection("civilizations").document("u1").get()
    assert snap.exists and snap.id == "u1"
    assert snap.to_dict() == canned_doc

    docs = list(client.collection("civilizations").stream())
    assert [d.id for d in docs] == ["u1"]
    assert docs[0].to_dict() == canned_doc

    for method, url, headers, payload in calls:
        assert method == "POST"
        assert url == "https://example.turso.io/v2/pipeline"
        assert headers["Authorization"] == "Bearer sekrit"
        assert "baton" in payload and "requests" in payload
    stmts = [r["stmt"] for _, _, _, p in calls for r in p["requests"]
             if r["type"] == "execute"]
    select = [s for s in stmts if s["sql"].startswith("SELECT data")][0]
    assert select["args"] == [{"type": "text", "value": "civilizations"},
                               {"type": "text", "value": "u1"}]


# ----------------------------------------------------------------- migration

def _migration_module():
    try:
        from tools import migrate_firestore_to_turso as mod
    except Exception:
        import importlib.util
        import pathlib
        path = (pathlib.Path(__file__).resolve().parent.parent
                / "tools" / "migrate_firestore_to_turso.py")
        if not path.exists():
            pytest.skip("tools/migrate_firestore_to_turso.py not present yet")
        spec = importlib.util.spec_from_file_location(
            "migrate_firestore_to_turso", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    return mod


def test_migration_round_trip(fake_client):
    mod = _migration_module()
    fake_client.seed("civilizations", "u1",
                     {"name": "Alpha", "resources": {"gold": 500},
                      "members": ["u1"]})
    fake_client.seed("civilizations", "u2", {"name": "Beta"})
    fake_client.seed("territories", "Europe", {"owner_id": "u1"})
    fake_client.seed("alliances", "a1",
                     {"name": "Pact", "members": ["u1", "u2"]})
    fake_client.seed("civilizations/u1/cooldowns", "war", {"until": 123})

    collections = ["civilizations", "territories", "alliances"]
    backup = mod.export_collections(fake_client, collections)
    assert backup["counts"]["civilizations"] == 2
    assert backup["collections"]["civilizations"]["u1"]["name"] == "Alpha"
    # subcollections ride along under their full path key
    assert backup["collections"]["civilizations/u1/cooldowns"]["war"] \
        == {"until": 123}

    dest = SqliteFirestoreClient(":memory:")
    counts = mod.import_backup(dest, backup)
    assert counts["civilizations"] == 2
    assert counts["territories"] == 1 and counts["alliances"] == 1

    # spot-check the imported data through the shim itself
    assert dest.collection("civilizations").document("u1").get() \
        .to_dict() == {"name": "Alpha", "resources": {"gold": 500},
                       "members": ["u1"]}
    assert dest.collection("territories").document("Europe").get() \
        .to_dict() == {"owner_id": "u1"}
    assert dest.collection("alliances").document("a1").get() \
        .to_dict()["members"] == ["u1", "u2"]

    # subcollection landed under the right parent
    assert dest.collection("civilizations").document("u1") \
        .collection("cooldowns").document("war").get().to_dict() \
        == {"until": 123}

    verdict = mod.verify_counts(dest, backup)
    assert verdict["civilizations"] == {"expected": 2, "actual": 2,
                                         "ok": True}
    assert all(v["ok"] for v in verdict.values())

    # idempotent re-import: same counts, no duplicates, data unchanged
    mod.import_backup(dest, backup)
    assert len(list(dest.collection("civilizations").stream())) == 2
    assert dest.collection("civilizations").document("u1").get() \
        .to_dict()["resources"]["gold"] == 500


def test_migration_empty_collection(fake_client):
    mod = _migration_module()
    fake_client.seed("civilizations", "u1", {"name": "Solo"})
    backup = mod.export_collections(
        fake_client, ["civilizations", "nonexistent_collection"])
    dest = SqliteFirestoreClient(":memory:")
    mod.import_backup(dest, backup)
    assert dest.collection("civilizations").document("u1").get().exists
    assert list(dest.collection("nonexistent_collection").stream()) == []


# --------------------------------------------------------------- end-to-end

@pytest.fixture
def shim_db(client):
    from bot.database import Database
    return Database(client=client, cache_ttl=0)


def test_e2e_create_get_spend(shim_db):
    assert shim_db.create_civilization("u1", "Alpha")
    assert not shim_db.create_civilization("u1", "Again")  # already exists
    civ = shim_db.get_civilization("u1")
    assert civ["name"] == "Alpha"
    assert civ["resources"]["gold"] == 500
    assert civ["user_id"] == "u1"
    # card-selection subcollection written by create_civilization
    assert shim_db.get_card_selection("u1", 1)["status"] == "pending"

    ok, resources = shim_db.spend_resources_transactional("u1", {"gold": 200})
    assert ok and resources["gold"] == 300
    ok, reason = shim_db.spend_resources_transactional("u1", {"gold": 9999})
    assert not ok and reason == "insufficient"
    assert shim_db.get_civilization("u1")["resources"]["gold"] == 300
    ok, _ = shim_db.adjust_resources_transactional("u1", {"gold": 50})
    assert ok
    assert shim_db.get_civilization("u1")["resources"]["gold"] == 350


def test_e2e_bulk_reads_and_full_reset(shim_db, client):
    shim_db.create_civilization("u1", "Alpha")
    shim_db.create_civilization("u2", "Beta")
    client.collection("territories").document("Europe") \
        .set({"owner_id": "u1"})
    client.collection("market_listings").document("m1") \
        .set({"status": "active"})

    civs = shim_db.get_all_civilizations()
    assert {c["user_id"] for c in civs} == {"u1", "u2"}
    assert shim_db.get_all_territories() == {"Europe": {"owner_id": "u1"}}

    assert shim_db.full_reset() is True
    assert list(client.collection("civilizations").stream()) == []
    assert list(client.collection("territories").stream()) == []
    assert list(client.collection("market_listings").stream()) == []
    assert shim_db.get_civilization("u1") is None


def test_e2e_alliance_array_sentinels(shim_db, client):
    assert shim_db.create_alliance("Pact", "u1")       # uses collection.add
    alliance = shim_db.get_alliance_by_name("Pact")
    assert alliance["members"] == ["u1"]
    assert shim_db.add_alliance_member(alliance["id"], "u2")   # ArrayUnion
    assert shim_db.add_alliance_member(alliance["id"], "u2")   # deduped
    assert shim_db.find_alliance_for_user("u2")["name"] == "Pact"
    members = shim_db.get_alliance(alliance["id"])["members"]
    assert members == ["u1", "u2"]


def test_e2e_quest_counter_increments(shim_db):
    day = "2027-01-01"
    assert shim_db.increment_daily_quest_counters("u1", day, ["wars"])
    assert shim_db.increment_daily_quest_counters("u1", day, ["wars", "trades"])
    state = shim_db.get_daily_quest_state("u1", day)
    assert state["counters"] == {"wars": 2, "trades": 1}


def test_e2e_events_ordered(shim_db):
    shim_db.log_event("u1", "war", "First", "d1")
    shim_db.log_event("u1", "peace", "Second", "d2")
    events = shim_db.get_recent_events(limit=10)
    assert [e["title"] for e in events] == ["Second", "First"]


def test_e2e_delete_civilization_cleans_up(shim_db, client):
    shim_db.create_civilization("u1", "Alpha")
    shim_db.create_civilization("u2", "Beta")
    shim_db.create_alliance("Pact", "u1")
    alliance = shim_db.get_alliance_by_name("Pact")
    shim_db.add_alliance_member(alliance["id"], "u2")
    client.collection("civilizations").document("u1") \
        .collection("cooldowns").document("war").set({"until": 1})

    assert shim_db.delete_civilization("u1") is True
    assert shim_db.get_civilization("u1") is None
    # ArrayRemove inside the delete batch removed u1 from the alliance
    assert shim_db.get_alliance(alliance["id"])["members"] == ["u2"]
    assert list(client.collection("civilizations").document("u1")
                .collection("cooldowns").stream()) == []
    assert shim_db.get_civilization("u2")["name"] == "Beta"


def test_e2e_market_flow_on_shim(shim_db, client):
    """Representative real-code flow (bot.market) running on the shim:
    escrow on list, atomic buy with tax, double-buy rejected."""
    from bot.market import buy_listing, create_listing

    def seed_civ(uid, name, gold=5000, wood=1000):
        client.collection("civilizations").document(str(uid)).set({
            "name": name, "region": "Europe",
            "resources": {"gold": gold, "food": 1000, "wood": wood,
                          "stone": 1000},
            "population": {"citizens": 1000, "employed": 500,
                           "happiness": 80, "hunger": 10},
            "military": {"soldiers": 100, "spies": 5, "tech_level": 2},
            "territory": {"land_size": 600_000},
            "owned_territories": [], "bonuses": {}, "hyper_items": [],
            "union": None, "victory_achieved": False,
        })

    seed_civ(111, "Selleria")
    seed_civ(222, "Buyeria")
    seed_civ(333, "Thirdia")
    now = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)

    listed = create_listing(shim_db, 111, "wood", 200, 400, now=now)
    assert listed["status"] == "ok"
    lid = listed["listing"]["id"]
    seller = client.collection("civilizations").document("111").get().to_dict()
    assert seller["resources"]["wood"] == 800          # escrow deducted

    bought = buy_listing(shim_db, 222, lid, now=now)
    assert bought["status"] == "ok"
    assert (bought["price"], bought["tax"], bought["payout"]) == (400, 20, 380)
    buyer = client.collection("civilizations").document("222").get().to_dict()
    seller = client.collection("civilizations").document("111").get().to_dict()
    assert buyer["resources"]["gold"] == 4600
    assert buyer["resources"]["wood"] == 1200
    assert seller["resources"]["gold"] == 5380

    again = buy_listing(shim_db, 333, lid, now=now)
    assert again["reason"] == "already_closed"
    third = client.collection("civilizations").document("333").get().to_dict()
    assert third["resources"]["gold"] == 5000          # uncharged


def test_quota_breaker_inert_on_sqlite_backend(monkeypatch, tmp_path):
    """Polish-round quota breaker must not pause Turso/SQLite backend."""
    from bot.database import Database
    monkeypatch.setenv("DATABASE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "q.db"))
    db = Database()
    assert db.backend == "sqlite"
    assert db.breaker.enabled is False
    assert db.breaker.note_error(Exception("429 Quota exceeded")) is False
    assert db.breaker.is_open() is False


def test_heartbeat_stale_predecessor_no_false_warning(tmp_path, caplog):
    # Restart: previous process stamp is fresh (<120s) but dead.
    # First sighting = candidate info only, no warning/flag.
    import logging
    import time as _time
    c = SqliteFirestoreClient(str(tmp_path / "hb.db"))
    c.collection("config").document("instance_heartbeat").set(
        {"instance": "deadbeef0000", "ts": _time.time() - 30})
    with caplog.at_level(logging.INFO, logger="bot.turso_shim"):
        c._heartbeat()
    assert c._cache.other_instance_seen is False
    assert "SECOND BOT INSTANCE" not in caplog.text
    assert "previous instance heartbeat" in caplog.text
    assert "age 30s" in caplog.text or "age 31s" in caplog.text
    # Our stamp now owns the doc; next beat sees ourselves.
    c._heartbeat()
    assert c._cache.other_instance_seen is False


def test_heartbeat_real_second_instance_confirmed(tmp_path, caplog):
    # Other instance overwrites OUR stamp -> confirmed warning.
    import logging
    import time as _time
    c = SqliteFirestoreClient(str(tmp_path / "hb2.db"))
    c._heartbeat()  # we stamp first
    c.collection("config").document("instance_heartbeat").set(
        {"instance": "otherlive000",
         "ts": c._last_heartbeat_ts + 5})
    with caplog.at_level(logging.WARNING, logger="bot.turso_shim"):
        c._heartbeat()
    assert c._cache.other_instance_seen is True
    assert "SECOND BOT INSTANCE confirmed" in caplog.text
