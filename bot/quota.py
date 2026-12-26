"""Firestore quota (429 RESOURCE_EXHAUSTED) circuit breaker.

Free-tier Firestore has a daily read quota (50k reads/day). When it is
blown, every query 429s until midnight Pacific — and naive loops /
dashboard hits keep hammering it, filling logs with tracebacks and
serving empty data as if nobody plays. This breaker is the shared
"stop asking" switch:

- Any layer that sees a quota error calls ``breaker.record_failure(exc)``.
- The breaker opens for 5 min, then 15, then 60 (exponential backoff,
  capped). While open, loops skip their tick, bulk reads serve the last
  stale snapshot, the dashboard shows a quota notice, and commands get
  a friendly "try again later" instead of crashing/empty replies.
- After the window, the next attempt is a half-open probe: success
  closes the breaker (``record_success``), another 429 reopens it at
  the next backoff step.
- ``record_failure`` returns True only for the first failure of a
  window, so callers log ONE clear warning per window, not spam.

One process-wide shared instance (``shared_breaker``) is the default so
the bot and the Flask dashboard thread — which each build their own
Database — still trip/observe the same breaker. Tests inject their own
instance with a fake clock via ``Database(..., breaker=...)``.
"""
import logging
import threading
import time

logger = logging.getLogger(__name__)

BACKOFF_SECONDS = (300, 900, 3600)  # 5 -> 15 -> 60 minutes

QUOTA_MESSAGE = (
    "⏳ The database hit its daily quota (Firestore free-tier read "
    "limit), so commands are paused for a bit. Your civilization is "
    "safe — please try again later. (Quota resets at midnight Pacific.)"
)


class QuotaExceededError(Exception):
    """Raised instead of a raw 429 so callers can reply friendly."""

    def __init__(self, message=QUOTA_MESSAGE):
        super().__init__(message)


def is_quota_error(exc) -> bool:
    """True for Firestore/gRPC quota exhaustion, however it surfaces.

    firebase-admin surfaces it as
    ``google.api_core.exceptions.ResourceExhausted`` (a GoogleAPICallError
    with ``code == 429``); the underlying gRPC error carries
    ``StatusCode.RESOURCE_EXHAUSTED``. Match by class name / status /
    message too so tests can fake it without google-cloud imports.
    """
    if exc is None:
        return False
    if isinstance(exc, QuotaExceededError):
        return True
    if type(exc).__name__ == "ResourceExhausted":
        return True
    for attr in ("code", "status_code", "grpc_status_code"):
        value = getattr(exc, attr, None)
        if value == 429 or str(value).upper().endswith("RESOURCE_EXHAUSTED"):
            return True
    status = getattr(exc, "status", None)
    if status is not None and "RESOURCE_EXHAUSTED" in str(status).upper():
        return True
    text = str(exc)
    return "RESOURCE_EXHAUSTED" in text or "Quota exceeded" in text


class QuotaCircuitBreaker:
    """Thread-safe breaker with injectable clock (tests use fake time)."""

    def __init__(self, clock=time.monotonic, backoffs=BACKOFF_SECONDS,
                 enabled=True):
        # enabled=False: inert breaker for non-Firestore backends
        # (Turso/SQLite have no daily read quota to protect).
        self.enabled = enabled
        self._clock = clock
        self._backoffs = tuple(backoffs) or BACKOFF_SECONDS
        self._lock = threading.Lock()
        self._open_until = 0.0
        self._level = 0  # index into backoffs for the NEXT opening
        self._failures = 0

    def is_open(self) -> bool:
        if not self.enabled:
            return False
        with self._lock:
            return self._clock() < self._open_until

    def remaining_seconds(self) -> float:
        with self._lock:
            return max(0.0, self._open_until - self._clock())

    @property
    def failures(self) -> int:
        with self._lock:
            return self._failures

    def record_failure(self, exc=None) -> bool:
        """Open/reopen the breaker. Returns True if this is the first
        failure of a new window (caller should log one warning)."""
        with self._lock:
            now = self._clock()
            self._failures += 1
            if now < self._open_until:
                return False  # already open: no log spam, no extension
            backoff = self._backoffs[min(self._level,
                                          len(self._backoffs) - 1)]
            self._level = min(self._level + 1, len(self._backoffs) - 1)
            self._open_until = now + backoff
            return True

    def record_success(self):
        with self._lock:
            self._open_until = 0.0
            self._level = 0

    def reset(self):
        with self._lock:
            self._open_until = 0.0
            self._level = 0
            self._failures = 0

    def note_error(self, exc, context="Firestore") -> bool:
        """If exc is a quota error, trip the breaker (logging once per
        window) and return True; otherwise return False."""
        if not self.enabled:
            return False
        if not is_quota_error(exc):
            return False
        if self.record_failure(exc):
            logger.warning(
                "Firestore quota exceeded (429 RESOURCE_EXHAUSTED) in %s — "
                "pausing non-essential queries/loops for ~%d min, serving "
                "stale cache where possible. Daily quota resets at "
                "midnight Pacific; code cannot restore today's quota.",
                context, round(self.remaining_seconds() / 60))
        return True


# Process-wide default: bot + dashboard thread share one breaker even
# though they construct separate Database objects.
shared_breaker = QuotaCircuitBreaker()
