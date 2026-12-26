"""Firestore-API shim backed by SQLite (local) or Turso/libSQL (remote HTTP).

NationBot talks to ``db.client`` with a small slice of the Firestore API
(collections/documents/where/order_by/limit/stream, batch, transactions and
the Increment/ArrayUnion/ArrayRemove sentinels).  This module implements
that slice on top of a single SQL table::

    documents(collection TEXT, id TEXT, data TEXT,
              PRIMARY KEY (collection, id))

``data`` is the document encoded as JSON.  Subcollections are encoded in
the collection path, e.g. ``civilizations/{uid}/cooldowns``.  Queries scan
one collection and filter/sort in Python, which is fine at NationBot's
scale (hundreds of documents per collection, and the bulk-read cache sits
in front of the hot paths).

Two transports share one SQL execution core:

* :class:`SqliteFirestoreClient` -- stdlib ``sqlite3``, one connection
  guarded by a lock, WAL for file databases.
* :class:`TursoFirestoreClient` -- Turso's Hrana-over-HTTP API:
  ``POST {base}/v2/pipeline`` with a Bearer token, typed statement args,
  and the ``baton`` field to keep a session (and therefore a transaction)
  alive across requests.  See https://docs.turso.tech/sdk/http/reference

Backend selection from the environment (see :func:`make_client_from_env`):

* ``DATABASE_BACKEND=turso``  + ``TURSO_DATABASE_URL`` + ``TURSO_AUTH_TOKEN``
* ``DATABASE_BACKEND=sqlite`` + ``SQLITE_DATABASE_PATH`` (or a ``file:`` URL in
  ``TURSO_DATABASE_URL``, or ``nationbot.db`` by default)
* unset / ``firestore`` -- :func:`make_client_from_env` returns ``None``
  and the caller keeps using real Firestore.

Semantics deliberately mirror ``tests/conftest.py``'s fake client (the
behaviour the test-suite was written against) where it differs from real
Firestore, notably: nested dicts merge recursively on ``update()`` and on
``set(merge=True)``, and ``update()`` on a missing document raises
:class:`DocumentNotFound` (a ``KeyError`` subclass, like the fake).
"""

from __future__ import annotations

import base64
import copy
import json
import logging
import os
import random
import sqlite3
import string
import threading
import time
from datetime import date, datetime, timezone

logger = logging.getLogger(__name__)

__all__ = [
    "SqliteFirestoreClient",
    "TursoFirestoreClient",
    "DocumentNotFound",
    "TursoError",
    "backend_from_env",
    "make_client_from_env",
]

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS documents ("
    "collection TEXT NOT NULL, id TEXT NOT NULL, data TEXT NOT NULL, "
    "PRIMARY KEY (collection, id))"
)
_UPSERT = (
    "INSERT INTO documents (collection, id, data) VALUES (?, ?, ?) "
    "ON CONFLICT (collection, id) DO UPDATE SET data = excluded.data"
)
_AUTO_ID_ALPHABET = string.ascii_letters + string.digits


class DocumentNotFound(KeyError):
    """``update()`` target does not exist (Firestore's NotFound).

    Subclasses ``KeyError`` to match the test fake; no caller in the
    codebase catches a more specific type.
    """


class TursoError(RuntimeError):
    """A statement failed on the Turso/libSQL HTTP endpoint."""


# ────────────────────────────────────────────────────────────────
# VALUE ENCODING (document dict <-> JSON text)
# ────────────────────────────────────────────────────────────────

_TAG = "__nationbot_type__"


def _encode_value(value):
    """Make a document value JSON-safe, tag-encoding datetimes/dates/bytes."""
    if isinstance(value, datetime):
        return {_TAG: "datetime", "value": value.isoformat()}
    if isinstance(value, date):
        return {_TAG: "date", "value": value.isoformat()}
    if isinstance(value, (bytes, bytearray)):
        return {_TAG: "bytes",
                "value": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, dict):
        return {str(k): _encode_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode_value(v) for v in value]
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"Unsupported document value type: {type(value).__name__}")


def _decode_value(value):
    if isinstance(value, dict):
        if set(value) == {_TAG, "value"}:
            kind, raw = value[_TAG], value["value"]
            if kind == "datetime":
                return datetime.fromisoformat(raw)
            if kind == "date":
                return date.fromisoformat(raw)
            if kind == "bytes":
                return base64.b64decode(raw)
        return {k: _decode_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_decode_value(v) for v in value]
    return value


def _encode_doc(data):
    return json.dumps(_encode_value(data), separators=(",", ":"),
                      ensure_ascii=False)


def _decode_doc(text):
    return _decode_value(json.loads(text))


# ────────────────────────────────────────────────────────────────
# SENTINELS + MERGE SEMANTICS
# ────────────────────────────────────────────────────────────────
# Detected structurally (class name + attribute) so this module never has
# to import firebase_admin: Increment/Maximum/Minimum carry ``_value``,
# ArrayUnion/ArrayRemove carry ``_values``, and DELETE_FIELD /
# SERVER_TIMESTAMP are Sentinel instances distinguished by description.

def _sentinel_kind(value):
    name = type(value).__name__
    if name in ("Increment", "Maximum", "Minimum") and hasattr(value, "_value"):
        return name
    if name in ("ArrayUnion", "ArrayRemove") and hasattr(value, "_values"):
        return name
    if name == "Sentinel":
        desc = getattr(value, "description", "") or ""
        if "delete" in desc.lower():
            return "DeleteField"
        if "timestamp" in desc.lower():
            return "ServerTimestamp"
    return None


def _contains_sentinel(value):
    if _sentinel_kind(value):
        return True
    if isinstance(value, dict):
        return any(_contains_sentinel(v) for v in value.values())
    return False


def _resolve_sentinel(kind, sentinel, existing):
    """Concrete value for a sentinel applied over ``existing`` (or missing)."""
    if kind == "Increment":
        base = existing if isinstance(existing, (int, float)) \
            and not isinstance(existing, bool) else 0
        return base + sentinel._value
    if kind in ("Maximum", "Minimum"):
        if not isinstance(existing, (int, float)) or isinstance(existing, bool):
            return sentinel._value
        return max(existing, sentinel._value) if kind == "Maximum" \
            else min(existing, sentinel._value)
    if kind == "ArrayUnion":
        result = list(existing) if isinstance(existing, list) else []
        for item in sentinel._values:
            item = copy.deepcopy(item)
            if not any(_values_equal(item, have) for have in result):
                result.append(item)
        return result
    if kind == "ArrayRemove":
        result = list(existing) if isinstance(existing, list) else []
        return [have for have in result
                if not any(_values_equal(have, gone)
                           for gone in sentinel._values)]
    if kind == "ServerTimestamp":
        return datetime.now(timezone.utc)
    raise AssertionError(kind)  # DeleteField is handled by the caller


def _merge_into(target, updates):
    """Recursively merge ``updates`` into ``target`` in place.

    Nested dicts merge (conftest ``_merge_into`` semantics); sentinels
    resolve against the value already in ``target``.
    """
    for key, value in updates.items():
        kind = _sentinel_kind(value)
        if kind == "DeleteField":
            target.pop(key, None)
        elif kind:
            target[key] = _resolve_sentinel(kind, value, target.get(key))
        elif isinstance(value, dict):
            node = target.get(key)
            if not isinstance(node, dict):
                node = target[key] = {}
            _merge_into(node, value)
        else:
            target[key] = copy.deepcopy(value)
    return target


def _resolve_against(data, existing):
    """Copy of ``data`` with sentinels resolved against ``existing``.

    Used for ``set(merge=False)``: plain fields replace wholesale, but a
    sentinel (e.g. Increment) still applies to the stored value, as in
    real Firestore.
    """
    result = {}
    existing = existing if isinstance(existing, dict) else {}
    for key, value in data.items():
        kind = _sentinel_kind(value)
        if kind == "DeleteField":
            continue
        if kind:
            result[key] = _resolve_sentinel(kind, value, existing.get(key))
        elif isinstance(value, dict) and _contains_sentinel(value):
            result[key] = _resolve_against(value, existing.get(key))
        else:
            result[key] = copy.deepcopy(value)
    return result


def _apply_update(existing, updates):
    """New document after ``update(updates)``; dotted keys are field paths."""
    result = copy.deepcopy(existing)
    for key, value in updates.items():
        parts = str(key).split(".")
        node = result
        for part in parts[:-1]:
            child = node.get(part)
            if not isinstance(child, dict):
                child = node[part] = {}
            node = child
        _merge_into(node, {parts[-1]: value})
    return result


# ────────────────────────────────────────────────────────────────
# COMPARISON (Firestore-ish type ordering for where/order_by)
# ────────────────────────────────────────────────────────────────

_MISSING = object()


def _field_value(data, field):
    node = data
    for part in str(field).split("."):
        if not isinstance(node, dict) or part not in node:
            return _MISSING
        node = node[part]
    return node


def _values_equal(a, b):
    # bool is its own Firestore type, distinct from numbers; 1 == 1.0.
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(
            _values_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(
            _values_equal(a[k], b[k]) for k in a)
    return a == b


def _sort_key(value):
    """Firestore type order: null < bool < number < timestamp < string <
    bytes < array < map.  Returns a comparable tuple."""
    if value is None:
        return (0, 0)
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float)):
        return (2, float(value))
    if isinstance(value, datetime):
        aware = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return (3, aware.timestamp())
    if isinstance(value, date):
        return (3, datetime(value.year, value.month, value.day,
                            tzinfo=timezone.utc).timestamp())
    if isinstance(value, str):
        return (4, value)
    if isinstance(value, (bytes, bytearray)):
        return (5, bytes(value))
    if isinstance(value, list):
        return (6, tuple(_sort_key(v) for v in value))
    if isinstance(value, dict):
        return (7, tuple((k, _sort_key(value[k])) for k in sorted(value)))
    return (8, repr(value))


def _matches(actual, op, value):
    if actual is _MISSING:
        return False  # every operator, incl. !=, excludes missing fields
    if op == "==":
        return _values_equal(actual, value)
    if op == "!=":
        return not _values_equal(actual, value)
    if op in ("<", "<=", ">", ">="):
        a, b = _sort_key(actual), _sort_key(value)
        return {"<": a < b, "<=": a <= b, ">": a > b, ">=": a >= b}[op]
    if op == "array_contains":
        return isinstance(actual, list) and any(
            _values_equal(item, value) for item in actual)
    if op == "array_contains_any":
        return isinstance(actual, list) and any(
            _values_equal(item, want) for item in actual for want in value)
    if op == "in":
        return any(_values_equal(actual, want) for want in value)
    if op == "not-in":
        return not any(_values_equal(actual, want) for want in value)
    raise ValueError(f"Unsupported where operator: {op!r}")


# ────────────────────────────────────────────────────────────────
# SQL TRANSPORTS
# ────────────────────────────────────────────────────────────────
# A transport executes one SQL statement, optionally inside a session
# (an open transaction).  ``session=None`` means a one-shot statement in
# autocommit mode.  All transport calls happen under the client lock.

class _SqliteTransport:
    def __init__(self, path):
        self.path = str(path)
        uri = self.path.startswith("file:")
        if not uri and self.path != ":memory:":
            parent = os.path.dirname(os.path.abspath(self.path))
            os.makedirs(parent, exist_ok=True)
        self._conn = sqlite3.connect(
            self.path, check_same_thread=False, isolation_level=None,
            timeout=30.0, uri=uri)
        self._conn.execute("PRAGMA busy_timeout = 30000")
        if self.path != ":memory:":
            try:
                self._conn.execute("PRAGMA journal_mode = WAL")
            except sqlite3.Error:
                logger.warning("Could not enable WAL for %s", self.path)

    def execute(self, sql, params=(), session=None):
        cursor = self._conn.execute(sql, tuple(params))
        return [tuple(row) for row in cursor.fetchall()]

    def begin(self):
        self.execute("BEGIN IMMEDIATE")
        return True  # session marker; the connection itself is the session

    def commit(self, session):
        self.execute("COMMIT")

    def rollback(self, session):
        self.execute("ROLLBACK")

    def close(self):
        self._conn.close()


def _hrana_arg(value):
    """Python value -> Hrana typed value (numbers travel as strings)."""
    if value is None:
        return {"type": "null"}
    if isinstance(value, bool):
        return {"type": "integer", "value": str(int(value))}
    if isinstance(value, int):
        return {"type": "integer", "value": str(value)}
    if isinstance(value, float):
        return {"type": "float", "value": repr(value)}
    if isinstance(value, str):
        return {"type": "text", "value": value}
    if isinstance(value, (bytes, bytearray)):
        return {"type": "blob",
                "base64": base64.b64encode(bytes(value)).decode("ascii")}
    raise TypeError(f"Unsupported SQL parameter type: {type(value).__name__}")


def _hrana_value(value):
    kind = value.get("type")
    if kind == "null":
        return None
    if kind == "integer":
        return int(value["value"])
    if kind == "float":
        return float(value["value"])
    if kind == "text":
        return value["value"]
    if kind == "blob":
        raw = value.get("base64", "")
        return base64.b64decode(raw + "=" * (-len(raw) % 4))
    raise TursoError(f"Unknown Hrana value type: {kind!r}")


def _normalize_turso_base(url):
    base = str(url).strip().rstrip("/")
    for scheme in ("libsql://", "turso://", "wss://", "ws://"):
        if base.startswith(scheme):
            base = "https://" + base[len(scheme):]
            break
    else:
        if "://" not in base:
            base = "https://" + base
    if base.endswith("/v2/pipeline"):
        base = base[: -len("/v2/pipeline")]
    return base


class _TursoTransport:
    """Hrana-over-HTTP: POST {base}/v2/pipeline, Bearer auth.

    One-shot statements send ``[execute, close]``; a session omits the
    close and threads the returned ``baton`` (and ``base_url``, when the
    server provides one) through subsequent requests so BEGIN IMMEDIATE /
    COMMIT / ROLLBACK act on one server-side connection.
    """

    def __init__(self, url, token=None, transport=None, timeout=30.0):
        self.base_url = _normalize_turso_base(url)
        self._token = token
        self._transport = transport or self._requests_transport
        self._timeout = timeout

    def _requests_transport(self, method, url, headers, payload):
        import requests  # lazy: sqlite-only installs need not have it
        return requests.request(method, url, headers=headers, json=payload,
                                timeout=self._timeout)

    def _pipeline(self, requests_list, session=None):
        base = (session or {}).get("base_url") or self.base_url
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        payload = {"baton": (session or {}).get("baton"),
                   "requests": requests_list}
        response = self._transport(
            "POST", base + "/v2/pipeline", headers, payload)
        if hasattr(response, "raise_for_status"):
            response.raise_for_status()
        body = response.json()
        if session is not None:
            session["baton"] = body.get("baton")
            if body.get("base_url"):
                session["base_url"] = _normalize_turso_base(body["base_url"])
        results = []
        for entry in body.get("results", []):
            if entry.get("type") == "error":
                error = entry.get("error") or {}
                raise TursoError(
                    f"{error.get('message', 'Turso statement failed')}"
                    + (f" ({error['code']})" if error.get("code") else ""))
            results.append(entry.get("response") or {})
        return results

    def execute(self, sql, params=(), session=None):
        stmt = {"sql": sql}
        if params:  # Hrana: omit args entirely when empty, never null
            stmt["args"] = [_hrana_arg(p) for p in params]
        requests_list = [{"type": "execute", "stmt": stmt}]
        if session is None:
            requests_list.append({"type": "close"})
        responses = self._pipeline(requests_list, session)
        result = (responses[0].get("result") or {}) if responses else {}
        return [tuple(_hrana_value(cell) for cell in row)
                for row in result.get("rows", [])]

    def begin(self):
        session = {"baton": None, "base_url": None}
        self.execute("BEGIN IMMEDIATE", session=session)
        return session

    def commit(self, session):
        try:
            self.execute("COMMIT", session=session)
        finally:
            self._close(session)

    def rollback(self, session):
        try:
            self.execute("ROLLBACK", session=session)
        finally:
            self._close(session)

    def _close(self, session):
        try:
            self._pipeline([{"type": "close"}], session)
        except Exception:
            logger.debug("Turso session close failed", exc_info=True)

    def close(self):
        pass  # stateless HTTP; sessions close themselves


# ────────────────────────────────────────────────────────────────
# CLIENT CORE
# ────────────────────────────────────────────────────────────────

class _BaseClient:
    """Firestore-shaped client over a SQL transport.

    Thread-safety: one re-entrant lock per client serializes every
    operation, and ``run_transaction`` holds it for the whole callback,
    so the dashboard thread and bot threads can never interleave a
    read-modify-write.  (Cross-process safety comes from the database
    itself: BEGIN IMMEDIATE + WAL/busy_timeout, or Turso's writer lock.)
    """

    def __init__(self, transport):
        self._transport = transport
        self._lock = threading.RLock()
        self._local = threading.local()
        self._schema_ready = False
        # Counters mirroring the test fake (stream reads, doc writes).
        self.reads = 0
        self.writes = 0

    # -- plumbing ---------------------------------------------------
    def _ensure_schema(self):
        if not self._schema_ready:
            self._transport.execute(_SCHEMA)
            self._schema_ready = True

    def _active_txn(self):
        return getattr(self._local, "txn", None)

    def _session(self):
        txn = self._active_txn()
        if txn is not None:
            return txn._session
        return getattr(self._local, "atomic_session", None)

    def _begin(self):
        # BEGIN IMMEDIATE can still lose a cross-process race; retry
        # briefly on lock contention instead of failing the operation.
        delay = 0.05
        for attempt in range(6):
            try:
                return self._transport.begin()
            except Exception as exc:
                msg = str(exc).lower()
                if attempt == 5 or ("lock" not in msg and "busy" not in msg):
                    raise
                time.sleep(delay)
                delay *= 2

    def _atomic(self, fn):
        """Run ``fn(session)`` in a transaction unless already in one."""
        with self._lock:
            self._ensure_schema()
            session = self._session()
            if session is not None:
                # Inside run_transaction / a batch / another atomic op on
                # this thread: join it instead of nesting BEGIN.
                return fn(session)
            session = self._begin()
            self._local.atomic_session = session
            try:
                result = fn(session)
            except BaseException:
                self._local.atomic_session = None
                try:
                    self._transport.rollback(session)
                except Exception:
                    logger.warning("Rollback failed", exc_info=True)
                raise
            self._local.atomic_session = None
            self._transport.commit(session)
            return result

    def _read_doc(self, collection, doc_id, session):
        rows = self._transport.execute(
            "SELECT data FROM documents WHERE collection = ? AND id = ?",
            (collection, doc_id), session=session)
        return _decode_doc(rows[0][0]) if rows else None

    def _write_doc(self, collection, doc_id, data, session):
        self._transport.execute(
            _UPSERT, (collection, doc_id, _encode_doc(data)), session=session)
        self.writes += 1

    def _delete_doc(self, collection, doc_id, session):
        self._transport.execute(
            "DELETE FROM documents WHERE collection = ? AND id = ?",
            (collection, doc_id), session=session)
        self.writes += 1

    def _scan(self, collection, session):
        rows = self._transport.execute(
            "SELECT id, data FROM documents WHERE collection = ? ORDER BY id",
            (collection,), session=session)
        return [(row[0], _decode_doc(row[1])) for row in rows]

    # -- document operations (session=None => one-shot / autocommit) --
    def _get(self, ref):
        with self._lock:
            self._ensure_schema()
            data = self._read_doc(ref.collection_name, ref.id, self._session())
        return DocumentSnapshot(ref, data)

    def _set(self, ref, data, merge=False):
        if not isinstance(data, dict):
            raise TypeError("Document data must be a dict")
        if not merge and not _contains_sentinel(data):
            # Single upsert statement: atomic without a transaction.
            with self._lock:
                self._ensure_schema()
                self._write_doc(ref.collection_name, ref.id,
                                copy.deepcopy(data), self._session())
            return

        def apply(session):
            existing = self._read_doc(ref.collection_name, ref.id, session)
            if merge:
                new = _merge_into(copy.deepcopy(existing) or {}, data)
            else:
                new = _resolve_against(data, existing)
            self._write_doc(ref.collection_name, ref.id, new, session)

        self._atomic(apply)

    def _update(self, ref, data):
        if not isinstance(data, dict) or not data:
            raise ValueError("update() requires a non-empty dict")

        def apply(session):
            existing = self._read_doc(ref.collection_name, ref.id, session)
            if existing is None:
                raise DocumentNotFound(
                    f"No document to update: {ref.collection_name}/{ref.id}")
            self._write_doc(ref.collection_name, ref.id,
                            _apply_update(existing, data), session)

        self._atomic(apply)

    def _delete(self, ref):
        with self._lock:
            self._ensure_schema()
            self._delete_doc(ref.collection_name, ref.id, self._session())

    def _stream(self, query):
        with self._lock:
            self._ensure_schema()
            self.reads += 1
            docs = self._scan(query.collection_name, self._session())
        for field, op, value in query._filters:
            docs = [(i, d) for i, d in docs
                    if _matches(_field_value(d, field), op, value)]
        # order_by excludes documents missing the field (Firestore rule).
        for field, descending in reversed(query._orders):
            docs = [(i, d) for i, d in docs
                    if _field_value(d, field) is not _MISSING]
            docs.sort(key=lambda item: _sort_key(_field_value(item[1], field)),
                      reverse=descending)
        if query._offset:
            docs = docs[query._offset:]
        if query._limit is not None:
            docs = docs[:query._limit]
        return iter([
            DocumentSnapshot(
                DocumentReference(self, query.collection_name, doc_id), data)
            for doc_id, data in docs])

    # -- public Firestore surface ------------------------------------
    def collection(self, name):
        name = str(name).strip("/")
        if not name:
            raise ValueError("Collection name must be non-empty")
        return CollectionReference(self, name)

    def batch(self):
        return WriteBatch(self)

    def transaction(self):
        """Manual transaction: BEGINs lazily on first use; call
        ``commit()``/``rollback()`` (or use as a context manager).
        Prefer :meth:`run_transaction`, which ``Database`` uses."""
        return Transaction(self)

    def run_transaction(self, fn):
        """Run ``fn(txn)`` atomically; roll back if it raises.

        Reads via ``ref.get(transaction=txn)`` (or plain ``ref.get()`` on
        the same thread) see the transaction's own writes.  Nested
        ``run_transaction`` on the same thread raises ``RuntimeError`` --
        audited callers never nest, and silently joining would break the
        inner callback's rollback expectations.
        """
        with self._lock:
            if self._active_txn() is not None:
                raise RuntimeError(
                    "Nested run_transaction on the same thread is not "
                    "supported; use the outer transaction object")
            self._ensure_schema()
            txn = Transaction(self)
            txn._begin()
            self._local.txn = txn
            try:
                result = fn(txn)
            except BaseException:
                self._local.txn = None
                txn._rollback_quietly()
                raise
            self._local.txn = None
            txn._commit()
            return result

    def seed(self, collection, doc_id, data):
        """Test/migration helper, mirroring the fake client."""
        self.collection(collection).document(str(doc_id)).set(data)

    def close(self):
        with self._lock:
            self._transport.close()


class SqliteFirestoreClient(_BaseClient):
    """Firestore shim on a local SQLite file (or ``:memory:``)."""

    def __init__(self, path=":memory:"):
        super().__init__(_SqliteTransport(path))
        self.path = str(path)


class TursoFirestoreClient(_BaseClient):
    """Firestore shim on a remote Turso/libSQL database over HTTP.

    ``url`` may be ``libsql://…``, ``turso://…`` or ``https://…``.
    ``transport(method, url, headers, json)`` may be injected (tests);
    it must return a response-like object with ``.json()`` and
    ``.raise_for_status()``.  Defaults to ``requests``.
    """

    def __init__(self, url, token=None, transport=None, timeout=30.0):
        super().__init__(_TursoTransport(url, token, transport, timeout))
        self.url = self._transport.base_url


# ────────────────────────────────────────────────────────────────
# REFERENCES / SNAPSHOTS / QUERY
# ────────────────────────────────────────────────────────────────

class DocumentSnapshot:
    def __init__(self, reference, data):
        self.reference = reference
        self.id = reference.id
        self._data = copy.deepcopy(data) if data is not None else None

    @property
    def exists(self):
        return self._data is not None

    def to_dict(self):
        return copy.deepcopy(self._data)

    def get(self, field_path):
        value = _field_value(self._data or {}, field_path)
        return None if value is _MISSING else copy.deepcopy(value)

    def __repr__(self):
        return f"<DocumentSnapshot {self.reference.path} exists={self.exists}>"


class DocumentReference:
    def __init__(self, client, collection_name, doc_id):
        self._client = client
        self.collection_name = collection_name
        self.id = str(doc_id)

    @property
    def path(self):
        return f"{self.collection_name}/{self.id}"

    @property
    def parent(self):
        return CollectionReference(self._client, self.collection_name)

    def collection(self, name):
        name = str(name).strip("/")
        if not name:
            raise ValueError("Collection name must be non-empty")
        return CollectionReference(
            self._client, f"{self.collection_name}/{self.id}/{name}")

    def get(self, transaction=None):
        if transaction is not None:
            return transaction.get(self)
        return self._client._get(self)

    def set(self, data, merge=False):
        self._client._set(self, data, merge=merge)

    def update(self, data):
        self._client._update(self, data)

    def delete(self):
        self._client._delete(self)

    def __eq__(self, other):
        return (isinstance(other, DocumentReference)
                and other._client is self._client
                and other.collection_name == self.collection_name
                and other.id == self.id)

    def __hash__(self):
        return hash((id(self._client), self.collection_name, self.id))

    def __repr__(self):
        return f"<DocumentReference {self.path}>"


class Query:
    def __init__(self, client, collection_name, filters=(), orders=(),
                 limit_n=None, offset_n=0):
        self._client = client
        self.collection_name = collection_name
        self._filters = tuple(filters)
        self._orders = tuple(orders)
        self._limit = limit_n
        self._offset = offset_n

    def _clone(self, **changes):
        state = dict(filters=self._filters, orders=self._orders,
                     limit_n=self._limit, offset_n=self._offset)
        state.update(changes)
        return Query(self._client, self.collection_name, **state)

    def where(self, field=None, op=None, value=None, **kwargs):
        # Accept both where("f", "==", v) and the keyword spellings
        # (field_path=/op_string=) used by newer google-cloud-firestore.
        field = kwargs.pop("field_path", field)
        op = kwargs.pop("op_string", op)
        if kwargs:
            raise TypeError(f"Unexpected where() arguments: {sorted(kwargs)}")
        if field is None or op is None:
            raise TypeError("where() requires a field, operator and value")
        return self._clone(filters=self._filters + ((str(field), op, value),))

    def order_by(self, field, direction="ASCENDING"):
        descending = str(direction).upper().startswith("DESC")
        return self._clone(
            orders=self._orders + ((str(field), descending),))

    def limit(self, n):
        return self._clone(limit_n=int(n))

    def offset(self, n):
        return self._clone(offset_n=int(n))

    def stream(self):
        return self._client._stream(self)

    def get(self, transaction=None):
        return list(self.stream())


class CollectionReference(Query):
    @property
    def id(self):
        return self.collection_name.rsplit("/", 1)[-1]

    @property
    def path(self):
        return self.collection_name

    def document(self, doc_id=None):
        if doc_id is None:
            doc_id = "".join(random.choices(_AUTO_ID_ALPHABET, k=20))
        doc_id = str(doc_id)
        if not doc_id:
            raise ValueError("Document id must be non-empty")
        return DocumentReference(self._client, self.collection_name, doc_id)

    def add(self, data):
        """Create a document with an auto id; returns ``(timestamp, ref)``
        like real Firestore (audited callers ignore the return value)."""
        ref = self.document()
        ref.set(data)
        return datetime.now(timezone.utc), ref


# ────────────────────────────────────────────────────────────────
# BATCH + TRANSACTION
# ────────────────────────────────────────────────────────────────

class WriteBatch:
    """Queued writes applied atomically on ``commit()``."""

    def __init__(self, client):
        self._client = client
        self._ops = []

    def _check(self, ref):
        if ref._client is not self._client:
            raise ValueError("Document reference belongs to another client")

    def set(self, ref, data, merge=False):
        self._check(ref)
        self._ops.append(lambda: self._client._set(ref, data, merge=merge))
        return self

    def update(self, ref, data):
        self._check(ref)
        self._ops.append(lambda: self._client._update(ref, data))
        return self

    def delete(self, ref):
        self._check(ref)
        self._ops.append(lambda: self._client._delete(ref))
        return self

    def commit(self):
        ops, self._ops = self._ops, []
        if not ops:
            return
        # _atomic joins an enclosing transaction on this thread, else
        # wraps the whole batch in BEGIN IMMEDIATE … COMMIT.
        def apply(_session):
            for op in ops:
                op()
        self._client._atomic(apply)


class Transaction:
    """One atomic unit.  Writes go to the database immediately inside
    BEGIN IMMEDIATE, so reads see this transaction's own writes and an
    exception rolls everything back."""

    def __init__(self, client):
        self._client = client
        self._session = None
        self._done = False

    def _begin(self):
        if self._session is None and not self._done:
            self._session = self._client._begin()

    def _commit(self):
        if self._session is not None:
            session, self._session = self._session, None
            self._done = True
            self._client._transport.commit(session)

    def _rollback_quietly(self):
        if self._session is not None:
            session, self._session = self._session, None
            self._done = True
            try:
                self._client._transport.rollback(session)
            except Exception:
                logger.warning("Transaction rollback failed", exc_info=True)

    def _ensure_active(self, ref=None):
        if self._done:
            raise RuntimeError("Transaction already committed/rolled back")
        if ref is not None and ref._client is not self._client:
            raise ValueError("Document reference belongs to another client")
        # Manual transactions (client.transaction()) begin lazily and
        # register as this thread's active txn so plain ref operations
        # and _atomic join them instead of opening a second BEGIN.
        with self._client._lock:
            if self._session is None:
                self._client._ensure_schema()
                self._begin()
                if self._client._active_txn() is None:
                    self._client._local.txn = self

    def get(self, ref):
        self._ensure_active(ref)
        with self._client._lock:
            data = self._client._read_doc(
                ref.collection_name, ref.id, self._session)
        return DocumentSnapshot(ref, data)

    def set(self, ref, data, merge=False):
        self._ensure_active(ref)
        self._client._set(ref, data, merge=merge)

    def update(self, ref, data):
        self._ensure_active(ref)
        self._client._update(ref, data)

    def delete(self, ref):
        self._ensure_active(ref)
        self._client._delete(ref)

    def commit(self):
        with self._client._lock:
            if self._client._active_txn() is self:
                self._client._local.txn = None
            self._commit()

    def rollback(self):
        with self._client._lock:
            if self._client._active_txn() is self:
                self._client._local.txn = None
            self._rollback_quietly()

    def __enter__(self):
        self._ensure_active()
        return self

    def __exit__(self, exc_type, *exc):
        if exc_type is None:
            self.commit()
        else:
            self.rollback()
        return False


# ────────────────────────────────────────────────────────────────
# ENVIRONMENT-BASED SELECTION
# ────────────────────────────────────────────────────────────────

_BACKEND_ALIASES = {
    "": "firestore",
    "firestore": "firestore",
    "firebase": "firestore",
    "turso": "turso",
    "libsql": "turso",
    "sqlite": "sqlite",
    "sqlite3": "sqlite",
    "local": "sqlite",
}


def backend_from_env(env=None):
    """``"turso"``, ``"sqlite"`` or ``"firestore"`` (the default).

    Raises ``ValueError`` on an unrecognised ``DATABASE_BACKEND`` rather
    than silently falling back to Firestore on a typo.
    """
    env = os.environ if env is None else env
    raw = str(env.get("DATABASE_BACKEND") or "").strip().lower()
    try:
        return _BACKEND_ALIASES[raw]
    except KeyError:
        raise ValueError(
            f"Unknown DATABASE_BACKEND={raw!r}; "
            "expected 'turso', 'sqlite' or 'firestore'") from None


def make_client_from_env(env=None):
    """Client for the configured backend, or ``None`` for Firestore."""
    env = os.environ if env is None else env
    backend = backend_from_env(env)
    if backend == "firestore":
        return None
    if backend == "turso":
        url = (env.get("TURSO_DATABASE_URL") or "").strip()
        token = (env.get("TURSO_AUTH_TOKEN") or "").strip()
        if not url:
            raise ValueError(
                "DATABASE_BACKEND=turso requires TURSO_DATABASE_URL")
        if url.startswith("file:"):
            raise ValueError(
                "TURSO_DATABASE_URL is a file: URL; "
                "use DATABASE_BACKEND=sqlite for a local database")
        if not token:
            raise ValueError(
                "DATABASE_BACKEND=turso requires TURSO_AUTH_TOKEN")
        return TursoFirestoreClient(url, token)
    # sqlite
    path = (env.get("SQLITE_DATABASE_PATH")
            or env.get("SQLITE_DB_PATH") or "").strip()
    if not path:
        url = (env.get("TURSO_DATABASE_URL") or "").strip()
        if url.startswith("file:"):
            path = url[len("file:"):]
            if path.startswith("//") and not path.startswith("///"):
                path = path[2:]  # file://host/path -> host/path is wrong;
                # file://relative.db is the common accidental spelling
            elif path.startswith("///"):
                path = path[2:]  # file:///abs/path -> /abs/path
        elif url and "://" not in url:
            path = url
    return SqliteFirestoreClient(path or "nationbot.db")
