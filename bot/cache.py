"""Small thread-safe TTL cache used for bulk Firestore reads.

The bot (asyncio thread + worker threads) and the Flask dashboard thread
share one Database instance per process, so every access is lock-guarded.
Values are deep-copied on both store and load: callers mutate civ dicts
in place all over the codebase, and that must never corrupt the cache.
"""
import copy
import threading
import time


class TTLCache:
    def __init__(self, ttl_seconds: float = 12.0, clock=time.monotonic):
        self.ttl = float(ttl_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._entries = {}  # key -> (stored_at, value)

    def get(self, key):
        if self.ttl <= 0:
            return None
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            stored_at, value = entry
            if self._clock() - stored_at >= self.ttl:
                del self._entries[key]
                return None
            return copy.deepcopy(value)

    def set(self, key, value):
        if self.ttl <= 0:
            return value
        with self._lock:
            self._entries[key] = (self._clock(), copy.deepcopy(value))
        return value

    def invalidate(self, *keys):
        with self._lock:
            if not keys:
                self._entries.clear()
            for key in keys:
                self._entries.pop(key, None)
