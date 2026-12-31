"""Firestore-API shim backed by SQLite (local) or Turso/libSQL (remote HTTP).

NationBot talks to ``db.client`` with a small slice of the Firestore API
(collections/documents/where/order_by/limit/stream, batch, transactions and
the Increment/ArrayUnion/ArrayRemove sentinels).  This module implements
that slice on top of a single SQL table::

    documents(collection TEXT, id TEXT, data TEXT,
              PRIMARY KEY (collection, id))

``data`` is the document encoded as JSON.  Subcollections are encoded in
the collection path, e.g. ``civilizations/{uid}/cooldowns``.  Queries scan one collection and filter/sort in Python, which is fine
at NationBot's scale.  A write-through in-process doc/scan cache sits
in front (single-instance deployment; TTL backstop), transactions are
buffered and flushed as BEGIN + one batched pipeline, and the Turso
transport reuses one keepalive HTTP session — a warm command costs
0-2 HTTP round trips instead of one fresh-TLS request per statement.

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
import uuid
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

    trips = 0  # statement count (local: no HTTP, kept for stats parity)

    def execute(self, sql, params=(), session=None):
        self.trips += 1
        cursor = self._conn.execute(sql, tuple(params))
        return [tuple(row) for row in cursor.fetchall()]

    def execute_txn(self, statements):
        """Run [(sql, params), ...] atomically (BEGIN IMMEDIATE..COMMIT)."""
        self.execute("BEGIN IMMEDIATE")
        try:
            for sql, params in statements:
                self.execute(sql, params)
        except BaseException:
            self.execute("ROLLBACK")
            raise
        self.execute("COMMIT")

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


def _pipeline_op(requests_list):
    """Short op label for slow-trip logs (never args/token)."""
    for req in requests_list or []:
        if req.get("type") == "execute":
            sql = (req.get("stmt") or {}).get("sql", "")
            return " ".join(sql.split()[:4]) or "execute"
        if req.get("type") == "batch":
            steps = (req.get("batch") or {}).get("steps") or []
            return f"batch({len(steps)} steps)"
    return "pipeline"


class _TursoTransport:
    """Hrana-over-HTTP: POST {base}/v2/pipeline, Bearer auth.

    One-shot statements send ``[execute, close]``; a session omits the
    close and threads the returned ``baton`` (and ``base_url``, when the
    server provides one) through subsequent requests so BEGIN IMMEDIATE /
    COMMIT / ROLLBACK act on one server-side connection.
    """

    def __init__(self, url, token=None, transport=None, timeout=15.0):
        self.base_url = _normalize_turso_base(url)
        self._token = token
        self._injected = transport is not None
        self._transport = transport or self._requests_transport
        self._timeout = timeout
        self._http = None  # lazy requests.Session (keepalive pool)
        self.trips = 0     # HTTP pipeline round trips (perf stats)
        # Latency stats for .dbping / slow-trip logs: on a strong host
        # a minute-per-command can only be round-trip latency x count,
        # so measure every trip instead of guessing.
        self.slow_trips = 0
        self.errors = 0
        self.last_ms = None
        self.max_ms = 0.0
        self._total_ms = 0.0
        self.started_at = time.time()

    @property
    def host(self):
        from urllib.parse import urlparse
        return urlparse(self.base_url).netloc or self.base_url

    def latency_stats(self):
        return {
            "trips": self.trips,
            "slow_trips": self.slow_trips,
            "errors": self.errors,
            "last_ms": (round(self.last_ms, 1)
                        if self.last_ms is not None else None),
            "avg_ms": (round(self._total_ms / self.trips, 1)
                       if self.trips else None),
            "max_ms": round(self.max_ms, 1) if self.trips else None,
            "host": self.host,
            "uptime_s": round(time.time() - self.started_at),
        }

    def ping(self):
        """One SELECT 1 round trip; returns elapsed ms (float)."""
        started = time.monotonic()
        self.execute("SELECT 1")
        return (time.monotonic() - started) * 1000

    def _requests_transport(self, method, url, headers, payload):
        # One pooled Session for the process: requests.request() opened a
        # fresh TCP+TLS connection per statement, which on Render->Turso
        # cost more than the query itself.  Connect-only retries are safe
        # (request never reached the server); read retries are not.
        if self._http is None:
            import requests  # lazy: sqlite-only installs need not have it
            from requests.adapters import HTTPAdapter
            from requests.packages.urllib3.util.retry import Retry
            session = requests.Session()
            adapter = HTTPAdapter(
                pool_connections=4, pool_maxsize=8,
                max_retries=Retry(total=2, connect=2, read=0,
                                  backoff_factor=0.2))
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            self._http = session
        # (connect, read): a dead route / broken IPv6 path must fail
        # in seconds, not hang a command for the full read timeout.
        timeout = self._timeout
        if isinstance(timeout, (int, float)):
            timeout = (min(5.0, float(timeout)), float(timeout))
        return self._http.request(method, url, headers=headers,
                                  json=payload, timeout=timeout)

    def _pipeline(self, requests_list, session=None):
        base = (session or {}).get("base_url") or self.base_url
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        payload = {"baton": (session or {}).get("baton"),
                   "requests": requests_list}
        self.trips += 1
        started = time.monotonic()
        try:
            response = self._transport(
                "POST", base + "/v2/pipeline", headers, payload)
            if hasattr(response, "raise_for_status"):
                response.raise_for_status()
            body = response.json()
        except BaseException:
            self.errors += 1
            raise
        finally:
            elapsed_ms = (time.monotonic() - started) * 1000
            self.last_ms = elapsed_ms
            self._total_ms += elapsed_ms
            self.max_ms = max(self.max_ms, elapsed_ms)
            if elapsed_ms > 1000:
                self.slow_trips += 1
                logger.warning(
                    "Slow Turso trip: %.0fms host=%s op=%s",
                    elapsed_ms, self.host,
                    _pipeline_op(requests_list))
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

    def execute_txn(self, statements):
        """Run [(sql, params), ...] atomically in ONE HTTP trip.

        Hrana ``batch`` steps carry conditions: BEGIN IMMEDIATE, then
        each statement gated on the previous step being ok, COMMIT
        gated on the last statement, ROLLBACK gated on COMMIT not
        running — the same shape libsql clients use for batch writes.
        Previously BEGIN was its own request, so every multi-doc
        transaction paid 2x the host<->Turso latency; on a far-region
        database that alone was seconds per command.
        """
        def step(sql, params=(), condition=None):
            stmt = {"sql": sql}
            if params:
                stmt["args"] = [_hrana_arg(p) for p in params]
            entry = {"stmt": stmt}
            if condition is not None:
                entry["condition"] = condition
            return entry

        steps = [step("BEGIN IMMEDIATE")]
        for sql, params in statements:
            steps.append(step(sql, params,
                              {"type": "ok", "step": len(steps) - 1}))
        commit_step = len(steps)
        steps.append(step("COMMIT",
                          condition={"type": "ok",
                                     "step": commit_step - 1}))
        steps.append(step("ROLLBACK",
                          condition={"type": "not",
                                     "cond": {"type": "ok",
                                              "step": commit_step}}))
        responses = self._pipeline(
            [{"type": "batch", "batch": {"steps": steps}},
             {"type": "close"}])
        result = (responses[0].get("result") or {}) if responses else {}
        for error in result.get("step_errors") or []:
            if error:
                raise TursoError(
                    f"{error.get('message', 'Turso statement failed')}"
                    + (f" ({error['code']})" if error.get("code")
                       else ""))

    def close(self):
        if self._http is not None:
            self._http.close()
            self._http = None


# ────────────────────────────────────────────────────────────────
# DOC/SCAN CACHE (write-through, single-instance)
# ────────────────────────────────────────────────────────────────
# Render runs ONE bot instance (+ dashboard thread, possibly its own
# Database/client in the same process), so an in-process cache shared by
# clients pointing at the same database is coherent: every write through
# any of them updates/invalidates it.  TTLs only bound staleness from a
# hypothetical external writer.  NATIONBOT_DOC_CACHE=0 disables.

# Long TTLs are safe here: one bot instance, every write goes through
# this cache (write-through), so entries only go stale if an EXTERNAL
# writer touches the DB.  The old 30s/20s TTLs meant any command run
# a minute after the last one re-paid a cold read for every doc it
# touched (civ, cooldown, prestige, quests, achievements, ...) —
# sequential round trips that stack up to a minute on a far-region
# database.  Do NOT run two bot instances against one database.
# With prewarm + write-behind the cache is authoritative in-process;
# TTLs are only a backstop vs an external writer, and the flusher
# background-refreshes the whole table periodically (off command path),
# merging around dirty docs.  Stale-while-revalidate in effect.
_DOC_TTL = 3600.0
_NEG_TTL = 300.0
_SCAN_TTL = 3600.0
_FLUSH_INTERVAL_S = 2.0       # write-behind batching window
_FLUSH_MAX_DIRTY = 100        # flush early under load
_REFRESH_INTERVAL_S = 600.0   # background full-table refresh
_HEARTBEAT_INTERVAL_S = 60.0
_KNOWN_COLLECTIONS = (
    "civilizations", "territories", "wars", "alliances", "peace_offers",
    "trade_requests", "alliance_invitations", "messages", "events",
    "territory_history", "industrial_revolutions", "unions", "navy",
    "airforce", "cards", "cooldowns", "daily_quests",
    "daily_quest_profiles", "achievements", "espionage", "choice_events",
    "seasons", "season_results", "tutorial_progress", "daily_streaks",
    "market_listings", "market_sellers", "prestige", "ceasefires",
    "auctions", "auction_sellers", "extra_economy", "alliance_proposals",
    "trade_proposals", "military_tech", "training", "borders",
    "player_countryballs", "active_managers", "union_requests",
    "annex_requests", "coalitions", "province_campaigns",
    "pacts", "pact_invites", "ai_agents", "ai_agent_log",
    "alliance_wars",
    "config", "guild_settings", "notification_prefs",
)


class _DocCache:
    def __init__(self):
        self._lock = threading.Lock()
        self._docs = {}   # (collection, id) -> (ts, data|None)
        self._scans = {}  # collection -> (ts, [(id, data)])
        self.hits = 0
        self.misses = 0
        # Write-behind state, shared by every client on this database
        # so bot+dashboard see unflushed writes and one flusher owns
        # durability.  dirty: (collection, id) -> data|None (delete).
        self.dirty = {}
        self.dirty_since = None
        self.flush_lock = threading.Lock()
        self.flusher_started = False
        self.last_flush_at = None
        self.last_flush_ms = None
        self.flush_count = 0
        self.flush_errors = 0
        self.prewarmed = False
        self.prewarm_docs = 0
        self.prewarm_ms = None
        self.other_instance_seen = False

    def stats(self):
        with self._lock:
            total = self.hits + self.misses
            return {"docs": len(self._docs), "scans": len(self._scans),
                    "hits": self.hits, "misses": self.misses,
                    "hit_rate": (round(self.hits / total, 3)
                                 if total else None),
                    "dirty": len(self.dirty),
                    "last_flush_ago_s": (
                        round(time.time() - self.last_flush_at, 1)
                        if self.last_flush_at else None),
                    "last_flush_ms": self.last_flush_ms,
                    "flush_count": self.flush_count,
                    "flush_errors": self.flush_errors,
                    "prewarmed": self.prewarmed,
                    "prewarm_docs": self.prewarm_docs,
                    "prewarm_ms": self.prewarm_ms,
                    "other_instance_seen": self.other_instance_seen}

    def get_doc(self, collection, doc_id):
        """(hit, data) — data None means known-missing."""
        with self._lock:
            entry = self._docs.get((collection, doc_id))
            if entry is None:
                self.misses += 1
                return False, None
            ts, data = entry
            ttl = _DOC_TTL if data is not None else _NEG_TTL
            if time.monotonic() - ts >= ttl:
                self.misses += 1
                return False, None
            self.hits += 1
            return True, copy.deepcopy(data)

    def put_doc(self, collection, doc_id, data):
        with self._lock:
            self._docs[(collection, doc_id)] = (
                time.monotonic(), copy.deepcopy(data))
            self._scans.pop(collection, None)

    def get_scan(self, collection):
        with self._lock:
            entry = self._scans.get(collection)
            if entry is None or time.monotonic() - entry[0] >= _SCAN_TTL:
                return None
            return [(i, copy.deepcopy(d)) for i, d in entry[1]]

    def put_scan(self, collection, docs):
        with self._lock:
            self._scans[collection] = (
                time.monotonic(),
                [(i, copy.deepcopy(d)) for i, d in docs])
            for doc_id, data in docs:
                if (collection, doc_id) in self.dirty:
                    continue  # unflushed local write wins over DB row
                self._docs[(collection, doc_id)] = (
                    time.monotonic(), copy.deepcopy(data))

    def mark_dirty(self, collection, doc_id, data):
        with self._lock:
            if not self.dirty:
                self.dirty_since = time.monotonic()
            self.dirty[(collection, doc_id)] = copy.deepcopy(data)

    def dirty_snapshot(self):
        with self._lock:
            return dict(self.dirty)

    def clear(self):
        """Full wipe of cached state (fullreset). Caller must flush
        first: dirty entries are dropped, not persisted."""
        with self._lock:
            self._docs.clear()
            self._scans.clear()
            self.dirty.clear()
            self.dirty_since = None
            self.prewarmed = False
            self.prewarm_docs = 0


_SHARED_CACHES = {}
_SHARED_CACHES_LOCK = threading.Lock()


def _cache_for(key):
    if os.getenv("NATIONBOT_DOC_CACHE") == "0":
        return None
    if key is None:
        return _DocCache()  # private cache (tests / :memory:)
    with _SHARED_CACHES_LOCK:
        cache = _SHARED_CACHES.get(key)
        if cache is None:
            cache = _SHARED_CACHES[key] = _DocCache()
        return cache


# ────────────────────────────────────────────────────────────────
# CLIENT CORE
# ────────────────────────────────────────────────────────────────

class _BaseClient:
    """Firestore-shaped client over a SQL transport.

    Thread-safety: one re-entrant lock per client serializes every
    operation, and ``run_transaction`` holds it for the whole callback,
    so bot/dashboard threads can never interleave a read-modify-write.

    Transactions/batches are BUFFERED: reads resolve from the pending
    overlay, then the doc cache, then one fetch; writes accumulate and
    flush as BEGIN + one batched pipeline (2 HTTP trips on Turso,
    however many docs).  A single-doc update is one upsert statement.
    Atomicity vs other processes still comes from BEGIN IMMEDIATE at
    flush; the read-modify-write window is safe in-process because the
    client lock is held throughout.
    """

    def __init__(self, transport, cache_key=None, write_behind=False):
        self._transport = transport
        self._lock = threading.RLock()
        self._local = threading.local()
        self._schema_ready = False
        self._cache = _cache_for(cache_key)
        # Write-behind needs the shared cache as the authoritative
        # store; without a cache (NATIONBOT_DOC_CACHE=0) stay sync.
        self.write_behind = bool(write_behind and self._cache is not None)
        self._instance_id = uuid.uuid4().hex[:12]
        self._last_heartbeat_ts = 0.0
        self._heartbeat_candidate = None
        # Counters mirroring the test fake (stream reads, doc writes).
        self.reads = 0
        self.writes = 0

    def stats(self):
        out = {"trips": getattr(self._transport, "trips", 0),
               "reads": self.reads, "writes": self.writes}
        latency = getattr(self._transport, "latency_stats", None)
        if callable(latency):
            out.update(latency())
        out["cache"] = (self._cache.stats()
                        if self._cache is not None else None)
        out["write_behind"] = self.write_behind
        return out

    def clear_cache(self):
        """Drop doc/scan/dirty cache (fullreset; flush first)."""
        if self._cache is not None:
            self._cache.clear()

    def ping(self):
        """One round trip to the backend; returns elapsed ms."""
        with self._lock:
            self._ensure_schema()
            ping = getattr(self._transport, "ping", None)
            if callable(ping):
                return ping()
            started = time.monotonic()
            self._transport.execute("SELECT 1")
            return (time.monotonic() - started) * 1000

    # -- plumbing ---------------------------------------------------
    def _ensure_schema(self):
        if not self._schema_ready:
            self._transport.execute(_SCHEMA)
            self._schema_ready = True

    def _active_txn(self):
        return getattr(self._local, "txn", None)

    def _pending(self):
        """Buffered writes {(collection, id): data|None} or None."""
        return getattr(self._local, "pending", None)

    def _read_doc(self, collection, doc_id):
        pending = self._pending()
        if pending is not None and (collection, doc_id) in pending:
            return copy.deepcopy(pending[(collection, doc_id)])
        if self._cache is not None:
            dirty = self._cache.dirty_snapshot()
            if (collection, doc_id) in dirty:
                return copy.deepcopy(dirty[(collection, doc_id)])
            hit, data = self._cache.get_doc(collection, doc_id)
            if hit:
                return data
        rows = self._transport.execute(
            "SELECT data FROM documents WHERE collection = ? AND id = ?",
            (collection, doc_id))
        data = _decode_doc(rows[0][0]) if rows else None
        if self._cache is not None:
            self._cache.put_doc(collection, doc_id, data)
        return data

    def _write_doc(self, collection, doc_id, data):
        self.writes += 1
        pending = self._pending()
        if pending is not None:
            pending[(collection, doc_id)] = copy.deepcopy(data)
            return
        if self.write_behind:
            self._cache.put_doc(collection, doc_id, data)
            self._cache.mark_dirty(collection, doc_id, data)
            self._ensure_flusher()
            return
        self._transport.execute(
            _UPSERT, (collection, doc_id, _encode_doc(data)))
        if self._cache is not None:
            self._cache.put_doc(collection, doc_id, data)

    def _delete_doc(self, collection, doc_id):
        self.writes += 1
        pending = self._pending()
        if pending is not None:
            pending[(collection, doc_id)] = None
            return
        if self.write_behind:
            self._cache.put_doc(collection, doc_id, None)
            self._cache.mark_dirty(collection, doc_id, None)
            self._ensure_flusher()
            return
        self._transport.execute(
            "DELETE FROM documents WHERE collection = ? AND id = ?",
            (collection, doc_id))
        if self._cache is not None:
            self._cache.put_doc(collection, doc_id, None)

    def _scan(self, collection):
        pending = self._pending()
        dirty = (self._cache.dirty_snapshot()
                 if self._cache is not None else {})
        if dirty and any(c == collection for c, _ in dirty):
            # Merge unflushed writes over the cached scan (or DB scan
            # if uncached) so scans never miss/ resurrect dirty docs.
            base = None
            if self._cache is not None:
                base = self._cache.get_scan(collection)
            if base is None:
                rows = self._transport.execute(
                    "SELECT id, data FROM documents "
                    "WHERE collection = ? ORDER BY id", (collection,))
                base = [(r[0], _decode_doc(r[1])) for r in rows]
            by_id = dict(base)
            for (c, doc_id), data in dirty.items():
                if c != collection:
                    continue
                if data is None:
                    by_id.pop(doc_id, None)
                else:
                    by_id[doc_id] = copy.deepcopy(data)
            if pending is not None:
                for (c, doc_id), data in pending.items():
                    if c != collection:
                        continue
                    if data is None:
                        by_id.pop(doc_id, None)
                    else:
                        by_id[doc_id] = copy.deepcopy(data)
            return sorted(by_id.items())
        touched = pending is not None and any(
            c == collection for c, _ in pending)
        if not touched and self._cache is not None:
            cached = self._cache.get_scan(collection)
            if cached is not None:
                return cached
        rows = self._transport.execute(
            "SELECT id, data FROM documents WHERE collection = ? ORDER BY id",
            (collection,))
        docs = [(row[0], _decode_doc(row[1])) for row in rows]
        if touched:
            by_id = dict(docs)
            for (c, doc_id), data in pending.items():
                if c != collection:
                    continue
                if data is None:
                    by_id.pop(doc_id, None)
                else:
                    by_id[doc_id] = copy.deepcopy(data)
            return sorted(by_id.items())
        if self._cache is not None:
            self._cache.put_scan(collection, docs)
        return docs

    def _flush_pending(self, pending):
        """Persist buffered writes atomically; update cache on success.
        Write-behind: merge into the shared dirty set + cache and
        return immediately — the background flusher makes it durable
        in one batched pipeline.  Atomicity in-process is preserved
        because the client lock was held for the whole transaction
        and reads resolve dirty-first."""
        if not pending:
            return
        if self.write_behind:
            for (collection, doc_id), data in pending.items():
                self._cache.put_doc(collection, doc_id, data)
                self._cache.mark_dirty(collection, doc_id, data)
            self._ensure_flusher()
            return
        statements = []
        for (collection, doc_id), data in pending.items():
            if data is None:
                statements.append((
                    "DELETE FROM documents WHERE collection = ? AND id = ?",
                    (collection, doc_id)))
            else:
                statements.append((
                    _UPSERT, (collection, doc_id, _encode_doc(data))))
        if len(statements) == 1:
            self._transport.execute(*statements[0])
        else:
            # BEGIN can lose a cross-process race; retry briefly.
            delay = 0.05
            for attempt in range(6):
                try:
                    self._transport.execute_txn(statements)
                    break
                except Exception as exc:
                    msg = str(exc).lower()
                    if attempt == 5 or ("lock" not in msg
                                        and "busy" not in msg):
                        raise
                    time.sleep(delay)
                    delay *= 2
        if self._cache is not None:
            for (collection, doc_id), data in pending.items():
                self._cache.put_doc(collection, doc_id, data)

    def _buffered(self, fn):
        """Run fn() with writes buffered, flush atomically at the end.
        Joins an enclosing buffer (transaction/batch) on this thread."""
        with self._lock:
            self._ensure_schema()
            if self._pending() is not None:
                return fn()
            pending = {}
            self._local.pending = pending
            try:
                result = fn()
            except BaseException:
                self._local.pending = None
                raise
            self._local.pending = None
            self._flush_pending(pending)
            return result


    # -- prewarm / write-behind flusher -------------------------------
    def prewarm(self, force=False):
        """Load the ENTIRE documents table into cache in one trip.

        At NationBot scale (hundreds of docs) one scan beats dozens of
        per-collection scans; afterwards every read is a cache hit and
        commands pay zero DB trips.  Idempotent per shared cache.
        Returns {docs, collections, ms, trips} or None if no cache."""
        if self._cache is None:
            return None
        if self._cache.prewarmed and not force:
            return {"docs": self._cache.prewarm_docs, "cached": True}
        if os.getenv("NATIONBOT_PREWARM") == "0" and not force:
            return None
        with self._lock:
            self._ensure_schema()
            trips_before = getattr(self._transport, "trips", 0)
            started = time.monotonic()
            rows = self._transport.execute(
                "SELECT collection, id, data FROM documents "
                "ORDER BY collection, id")
            by_collection = {}
            for collection, doc_id, text in rows:
                by_collection.setdefault(collection, []).append(
                    (doc_id, _decode_doc(text)))
            # Dirty (unflushed) docs win: put_scan skips them, and the
            # scan merge in _scan overlays them.
            for collection, docs in by_collection.items():
                self._cache.put_scan(collection, docs)
            for collection in _KNOWN_COLLECTIONS:
                if collection not in by_collection:
                    self._cache.put_scan(collection, [])
            ms = round((time.monotonic() - started) * 1000, 1)
            self._cache.prewarmed = True
            self._cache.prewarm_docs = len(rows)
            self._cache.prewarm_ms = ms
            trips = getattr(self._transport, "trips", 0) - trips_before
            logger.info(
                "DB prewarm: %d docs / %d collections in %.0fms "
                "(%d trip%s); cache authoritative, write_behind=%s",
                len(rows), len(by_collection), ms, trips,
                "" if trips == 1 else "s", self.write_behind)
            if self.write_behind:
                self._ensure_flusher()
            return {"docs": len(rows),
                    "collections": len(by_collection),
                    "ms": ms, "trips": trips}

    def _ensure_flusher(self):
        cache = self._cache
        if cache is None or cache.flusher_started:
            return
        with cache._lock:
            if cache.flusher_started:
                return
            cache.flusher_started = True
        thread = threading.Thread(
            target=self._flusher_loop, name="nationbot-db-flusher",
            daemon=True)
        thread.start()
        import atexit
        atexit.register(self._flush_quietly)

    def _flush_quietly(self):
        try:
            self.flush()
        except Exception:
            logger.exception("write-behind flush at exit failed")

    def flush(self):
        """Force-flush all dirty docs now (1 pipeline trip).
        Returns number of docs flushed.  Critical ops (fullreset,
        export, shutdown) call this; normal commands never wait."""
        cache = self._cache
        if cache is None:
            return 0
        with cache.flush_lock:
            with cache._lock:
                snapshot = dict(cache.dirty)
                cache.dirty.clear()
                cache.dirty_since = None
            if not snapshot:
                return 0
            started = time.monotonic()
            try:
                self._persist(snapshot)
            except BaseException:
                # Re-merge for retry; newer dirty writes win.
                with cache._lock:
                    for key, data in snapshot.items():
                        cache.dirty.setdefault(key, data)
                    if cache.dirty_since is None:
                        cache.dirty_since = time.monotonic()
                    cache.flush_errors += 1
                raise
            ms = round((time.monotonic() - started) * 1000, 1)
            with cache._lock:
                cache.last_flush_at = time.time()
                cache.last_flush_ms = ms
                cache.flush_count += 1
            return len(snapshot)

    def _persist(self, snapshot):
        statements = []
        for (collection, doc_id), data in snapshot.items():
            if data is None:
                statements.append((
                    "DELETE FROM documents WHERE collection = ? "
                    "AND id = ?", (collection, doc_id)))
            else:
                statements.append((
                    _UPSERT, (collection, doc_id, _encode_doc(data))))
        with self._lock:
            self._ensure_schema()
            if len(statements) == 1:
                self._transport.execute(*statements[0])
            else:
                self._transport.execute_txn(statements)

    def _flusher_loop(self):
        backoff = _FLUSH_INTERVAL_S
        last_refresh = time.monotonic()
        last_heartbeat = 0.0
        while True:
            time.sleep(0.5)
            cache = self._cache
            try:
                dirty_n = len(cache.dirty)
                age = (time.monotonic() - cache.dirty_since
                       if cache.dirty_since else 0)
                if dirty_n and (age >= _FLUSH_INTERVAL_S
                                or dirty_n >= _FLUSH_MAX_DIRTY):
                    n = self.flush()
                    if n:
                        logger.debug(
                            "write-behind flush: %d docs in %sms",
                            n, cache.last_flush_ms)
                    backoff = _FLUSH_INTERVAL_S
                now = time.monotonic()
                if now - last_heartbeat >= _HEARTBEAT_INTERVAL_S:
                    last_heartbeat = now
                    self._heartbeat()
                if now - last_refresh >= _REFRESH_INTERVAL_S:
                    last_refresh = now
                    self.prewarm(force=True)
            except Exception:
                logger.exception(
                    "write-behind flusher error; retrying in %.0fs",
                    backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    def _heartbeat(self):
        """Single-instance guard: stamp config/instance_heartbeat
        directly (bypassing dirty); warn if another instance is
        actively writing the same DB (cache would diverge).

        A fresh foreign heartbeat alone does NOT prove a second
        instance: after a restart, the previous process's stamp
        is <120s old and used to false-warn every quick restart.
        So the first sighting is only a candidate (info log with
        age); it is confirmed only if that instance overwrites
        OUR stamp on a later beat — a dead predecessor cannot.
        other_instance_seen (admin warning) is set on confirm
        only, keeping write-behind safety signalling honest."""
        try:
            with self._lock:
                self._ensure_schema()
                rows = self._transport.execute(
                    "SELECT data FROM documents WHERE collection = ? "
                    "AND id = ?", ("config", "instance_heartbeat"))
                now = time.time()
                if rows:
                    other = _decode_doc(rows[0][0]) or {}
                    other_id = other.get("instance")
                    other_ts = float(other.get("ts") or 0)
                    age = now - other_ts
                    if other_id != self._instance_id and age < 120:
                        confirmed = (
                            self._last_heartbeat_ts
                            and other_ts > self._last_heartbeat_ts)
                        if confirmed:
                            if not self._cache.other_instance_seen:
                                logger.warning(
                                    "SECOND BOT INSTANCE confirmed "
                                    "on this database (heartbeat %s, "
                                    "age %.0fs, overwrote our stamp). "
                                    "Write-behind cache assumes ONE "
                                    "instance — stop the other one "
                                    "or set "
                                    "NATIONBOT_WRITE_BEHIND=0.",
                                    other_id, age)
                            self._cache.other_instance_seen = True
                        elif self._heartbeat_candidate != other_id:
                            self._heartbeat_candidate = other_id
                            logger.info(
                                "previous instance heartbeat %s "
                                "(age %.0fs) — likely the process "
                                "before this restart; will only warn "
                                "if it overwrites our stamp (real "
                                "second instance)", other_id, age)
                self._last_heartbeat_ts = now
                self._transport.execute(
                    _UPSERT, ("config", "instance_heartbeat",
                              _encode_doc({
                                  "instance": self._instance_id,
                                  "ts": now})))
        except Exception:
            logger.debug("heartbeat failed", exc_info=True)

    # -- document operations -----------------------------------------
    def _get(self, ref):
        with self._lock:
            self._ensure_schema()
            data = self._read_doc(ref.collection_name, ref.id)
        return DocumentSnapshot(ref, data)

    def _set(self, ref, data, merge=False):
        if not isinstance(data, dict):
            raise TypeError("Document data must be a dict")
        with self._lock:
            self._ensure_schema()
            if not merge and not _contains_sentinel(data):
                self._write_doc(ref.collection_name, ref.id,
                                copy.deepcopy(data))
                return
            existing = self._read_doc(ref.collection_name, ref.id)
            if merge:
                new = _merge_into(copy.deepcopy(existing) or {}, data)
            else:
                new = _resolve_against(data, existing)
            self._write_doc(ref.collection_name, ref.id, new)

    def _update(self, ref, data):
        if not isinstance(data, dict) or not data:
            raise ValueError("update() requires a non-empty dict")
        with self._lock:
            self._ensure_schema()
            existing = self._read_doc(ref.collection_name, ref.id)
            if existing is None:
                raise DocumentNotFound(
                    f"No document to update: {ref.collection_name}/{ref.id}")
            self._write_doc(ref.collection_name, ref.id,
                            _apply_update(existing, data))

    def _delete(self, ref):
        with self._lock:
            self._ensure_schema()
            self._delete_doc(ref.collection_name, ref.id)

    def _stream(self, query):
        with self._lock:
            self._ensure_schema()
            self.reads += 1
            docs = self._scan(query.collection_name)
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
        """Manual buffered transaction: writes flush atomically on
        ``commit()`` (or context-manager exit); ``rollback()`` discards.
        Prefer :meth:`run_transaction`, which ``Database`` uses."""
        return Transaction(self)

    def run_transaction(self, fn):
        """Run ``fn(txn)`` atomically; discard writes if it raises.

        Reads via ``ref.get(transaction=txn)`` (or plain ``ref.get()`` on
        the same thread) see the transaction's own writes.  Nested
        ``run_transaction`` on the same thread raises ``RuntimeError``.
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
        try:
            self.flush()
        except Exception:
            logger.exception("flush on close failed")
        with self._lock:
            self._transport.close()


class SqliteFirestoreClient(_BaseClient):
    """Firestore shim on a local SQLite file (or ``:memory:``)."""

    def __init__(self, path=":memory:"):
        # Shared cache only for real files (bot+dashboard same process);
        # :memory: databases are per-client by definition.
        key = None
        if str(path) != ":memory:" and not str(path).startswith("file:"):
            key = ("sqlite", os.path.abspath(str(path)))
        super().__init__(_SqliteTransport(path), cache_key=key)
        self.path = str(path)


class TursoFirestoreClient(_BaseClient):
    """Firestore shim on a remote Turso/libSQL database over HTTP.

    ``url`` may be ``libsql://…``, ``turso://…`` or ``https://…``.
    ``transport(method, url, headers, json)`` may be injected (tests);
    it must return a response-like object with ``.json()`` and
    ``.raise_for_status()``.  Defaults to ``requests``.
    """

    def __init__(self, url, token=None, transport=None, timeout=15.0,
                 write_behind=None):
        transport_obj = _TursoTransport(url, token, transport, timeout)
        # Injected transports (tests) get a private cache; the real
        # transport shares one per database URL across bot/dashboard.
        key = None if transport is not None else (
            "turso", transport_obj.base_url)
        if write_behind is None:
            # Default ON for the real remote DB (400-1000ms/trip live);
            # off for injected test transports unless asked.
            write_behind = transport is None
        if os.getenv("NATIONBOT_WRITE_BEHIND") == "0":
            write_behind = False
        super().__init__(transport_obj, cache_key=key,
                         write_behind=write_behind)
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
    """Queued writes applied atomically on ``commit()`` (buffered:
    computed against cache/pending, flushed in one batched pipeline)."""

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
        # _buffered joins an enclosing transaction on this thread, else
        # flushes the whole batch atomically.  A failing op (e.g. update
        # of a missing doc) raises before anything is written.
        def apply():
            for op in ops:
                op()
        self._client._buffered(apply)


class Transaction:
    """Buffered atomic unit: writes accumulate in the client's pending
    overlay (reads see them) and flush on commit; rollback discards.
    ``run_transaction`` holds the client lock for the whole callback, so
    read-modify-write cannot interleave in-process."""

    def __init__(self, client):
        self._client = client
        self._pending = None
        self._done = False

    def _begin(self):
        if self._pending is None and not self._done:
            self._pending = {}
            self._client._local.pending = self._pending

    def _commit(self):
        if self._pending is not None:
            pending, self._pending = self._pending, None
            self._done = True
            if self._client._pending() is pending:
                self._client._local.pending = None
            self._client._flush_pending(pending)

    def _rollback_quietly(self):
        if self._pending is not None:
            pending, self._pending = self._pending, None
            self._done = True
            if self._client._pending() is pending:
                self._client._local.pending = None

    def _ensure_active(self, ref=None):
        if self._done:
            raise RuntimeError("Transaction already committed/rolled back")
        if ref is not None and ref._client is not self._client:
            raise ValueError("Document reference belongs to another client")
        with self._client._lock:
            if self._pending is None:
                self._client._ensure_schema()
                self._begin()
                if self._client._active_txn() is None:
                    self._client._local.txn = self

    def get(self, ref):
        self._ensure_active(ref)
        with self._client._lock:
            data = self._client._read_doc(ref.collection_name, ref.id)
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
