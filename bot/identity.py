"""Discord username capture for the dashboard.

Civ docs historically stored only ``user_id`` + nation ``name``, so the
website could not show *who* leads a nation. New civs store
``discord_username`` / ``discord_display_name`` at creation; existing
civs are backfilled opportunistically on command completion by
:class:`UsernameRefresher`.

Quota rules (Firestore free tier is the binding constraint):
- At most one check per user per ``REFRESH_INTERVAL`` (default 24h),
  throttled in memory — the common case (same user spamming commands)
  costs zero DB reads/writes.
- A check is one single-doc read; a write happens only when the stored
  username/display name is missing or changed.
- Skipped entirely while the quota circuit breaker is open (and the
  throttle is not consumed, so it retries once quota recovers).
- Failures are swallowed: identity backfill must never break a command.
  The dashboard's live in-memory snapshot covers display meanwhile.
"""
import logging
import threading
import time

logger = logging.getLogger(__name__)

REFRESH_INTERVAL = 24 * 60 * 60  # seconds; max ~1 write/user/day


def author_names(author):
    """(username, display_name) from a discord.py author/member-like
    object, or (None, None). Username is the unique @handle
    (``author.name``); display name may be a guild nickname."""
    username = getattr(author, "name", None)
    display = getattr(author, "display_name", None) or username
    username = str(username).strip() if username else None
    display = str(display).strip() if display else None
    return username or None, display or None


class UsernameRefresher:
    """Throttled, quota-aware backfill of discord_username on civ docs.

    ``db`` is the sync Database (get_civilization / update_civilization
    / breaker). ``maybe_refresh`` is synchronous and blocking — call it
    from a worker thread (asyncio.to_thread), never the event loop.
    """

    def __init__(self, db, interval=REFRESH_INTERVAL, clock=time.monotonic):
        self.db = db
        self.interval = interval
        self._clock = clock
        self._last_check = {}  # user_id -> monotonic ts of last check
        self._lock = threading.Lock()

    def maybe_refresh(self, author):
        """Backfill/refresh the author's stored username if due.

        Returns True only when a write was made. Never raises.
        """
        try:
            if author is None or getattr(author, "bot", False):
                return False
            user_id = str(author.id)
            username, display = author_names(author)
            if not username:
                return False
            breaker = getattr(self.db, "breaker", None)
            if breaker is not None and breaker.is_open():
                return False  # quota: skip, don't consume throttle
            now = self._clock()
            with self._lock:
                last = self._last_check.get(user_id)
                if last is not None and now - last < self.interval:
                    return False
                # Claim the slot before IO so concurrent command
                # completions for this user don't double-check/write.
                self._last_check[user_id] = now
            civ = self.db.get_civilization(user_id)
            if not civ:
                return False  # no nation yet; creation stores it
            updates = {}
            if civ.get("discord_username") != username:
                updates["discord_username"] = username
            if display and civ.get("discord_display_name") != display:
                updates["discord_display_name"] = display
            if not updates:
                return False  # already current: no write
            return bool(self.db.update_civilization(user_id, updates))
        except Exception:
            logger.debug("Username refresh failed", exc_info=True)
            return False
