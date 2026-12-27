"""Small thread-safe TTL cache used for bulk Firestore reads.

The bot (asyncio thread + worker threads) and the Flask dashboard thread
share one Database instance per process, so every access is lock-guarded.
Values are deep-copied on both store and load: callers mutate civ dicts
in place all over the codebase, and that must never corrupt the cache.

Expired/invalidated entries are retained as a *stale snapshot* (see
``get_stale``): quota survival depends on serving the last known bulk
data instead of re-querying Firestore on every loop tick / page hit.
Only a handful of keys ever live here, so retention is bounded.
"""
import copy
import threading
import time


class TTLCache:
    def __init__(self, ttl_seconds: float = 120.0, clock=time.monotonic):
        self.ttl = float(ttl_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._entries = {}  # key -> (stored_at, value) fresh-or-stale
        self._fresh = set()  # keys not invalidated since stored

    def get(self, key):
        """Fresh value only (within TTL and not invalidated)."""
        if self.ttl <= 0:
            return None
        with self._lock:
            entry = self._entries.get(key)
            if entry is None or key not in self._fresh:
                return None
            stored_at, value = entry
            if self._clock() - stored_at >= self.ttl:
                return None  # retained for get_stale()
            return copy.deepcopy(value)

    def get_stale(self, key, max_age=None):
        """Last stored value regardless of TTL/invalidation, or None.

        ``max_age`` (seconds) bounds how old a snapshot may be; None
        means any age (quota emergency: stale beats empty/crash).
        Works even when ttl<=0 (cache disabled for freshness) so
        opt-in stale callers still get a snapshot.
        """
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            stored_at, value = entry
            if max_age is not None and self._clock() - stored_at > max_age:
                return None
            return copy.deepcopy(value)

    def age(self, key):
        with self._lock:
            entry = self._entries.get(key)
            return None if entry is None else self._clock() - entry[0]

    def set(self, key, value):
        with self._lock:
            self._entries[key] = (self._clock(), copy.deepcopy(value))
            self._fresh.add(key)
        return value

    def invalidate(self, *keys):
        """Mark not-fresh (next get() misses) but RETAIN the snapshot
        for get_stale() — writes are frequent in active play, and
        deleting the snapshot on every write is what forced loops and
        the dashboard to re-stream whole collections constantly."""
        with self._lock:
            if not keys:
                self._fresh.clear()
            for key in keys:
                self._fresh.discard(key)

    def clear(self):
        """Drop entries AND stale snapshots (fullreset: pre-wipe
        data must never be served again, even as stale)."""
        with self._lock:
            self._entries.clear()
            self._fresh.clear()
