"""Notification preferences: per-user pings + per-server mutes.

Categories: wars, rebels, economy (plus master "all"). Default
everything ON.

Semantics (announcements are server-wide posts, so the two
levels do different things):
- Per-user (.notifications [category] on/off): controls whether
  YOU get pinged. An announcement in a category you muted still
  posts for everyone else, but your <@id> mention is replaced
  with your nation name — no ping.
- Per-server (.notifications server [category] on/off, server
  admins): muted categories do not post in that server at all.

Never suppressed, at either level: critical capital-fall /
war-warning announcements (🚨 / 🏛️💥 / CAPITAL FALLEN) — a
player silently losing their capital overnight is exactly the
Free Norge incident. Direct command replies and actionable
pings (proposals, mail, espionage, market sales) are NOT routed
through here and are never muted.

Persistence: per-user in the notification_prefs collection,
per-server in guild_settings (both Turso-backed via the shim).
All reads fail open (default on) — a DB hiccup must never mute
the game.
"""
import logging
import re

logger = logging.getLogger(__name__)

CATEGORIES = ("wars", "rebels", "economy")
USER_COLLECTION = "notification_prefs"
_CRITICAL = ("🚨", "🏛️💥", "CAPITAL FALLEN")
_MENTION_RE = re.compile(r"<@!?(\d+)>")

_KEYWORDS = {
    "rebels": ("rebel", "rebellion", "uprising", "independence",
               "unrest", "seized"),
    "economy": ("gold", "market", "loan", "bank", "tribute",
                "trade", "auction", "company", "stock", "tax",
                "debt", "dividend", "forge", "inflation"),
    "wars": ("war", "declared", "justify", "justified", "attack",
             "capital", "peace", "annex", "puppet", "conquer",
             "battle", "invad", "siege", "crumbl"),
}


def categorize(text):
    """Announcement category: rebels > economy > wars > other.
    Rebels first (a rebellion is also a war), economy before
    wars (a loan-default war mention is still economy news)."""
    low = (text or "").lower()
    for category in ("rebels", "economy", "wars"):
        if any(k in low for k in _KEYWORDS[category]):
            return category
    return "other"


def is_critical(text):
    return any(k in (text or "") for k in _CRITICAL)


def _clean(prefs):
    prefs = prefs if isinstance(prefs, dict) else {}
    return {c: bool(prefs.get(c, True))
            for c in CATEGORIES + ("all",)}


def user_prefs(db, user_id):
    try:
        doc = db.client.collection(USER_COLLECTION) \
            .document(str(user_id)).get()
        if doc.exists:
            return _clean((doc.to_dict() or {}).get("notifications"))
    except Exception:
        logger.debug("notification prefs read failed", exc_info=True)
    return _clean(None)


def set_user_pref(db, user_id, category, enabled):
    prefs = user_prefs(db, user_id)
    prefs[category] = bool(enabled)
    db.client.collection(USER_COLLECTION) \
        .document(str(user_id)).set(
            {"notifications": prefs}, merge=True)
    return prefs


def server_prefs(db, guild_id):
    if not guild_id:
        return _clean(None)
    try:
        doc = db.client.collection("guild_settings") \
            .document(str(guild_id)).get()
        if doc.exists:
            return _clean((doc.to_dict() or {}).get("notifications"))
    except Exception:
        logger.debug("server notification prefs read failed",
                     exc_info=True)
    return _clean(None)


def set_server_pref(db, guild_id, category, enabled):
    prefs = server_prefs(db, guild_id)
    prefs[category] = bool(enabled)
    db.client.collection("guild_settings") \
        .document(str(guild_id)).set(
            {"notifications": prefs}, merge=True)
    return prefs


def _enabled(prefs, category):
    if not prefs.get("all", True):
        return False
    if category == "other":
        return True
    return bool(prefs.get(category, True))


def apply(db, text, guild_id=None):
    """Filter one announcement. Returns text to post (mentions
    of muted users de-pinged) or None to not post at all
    (server-muted category). Critical always posts untouched."""
    if not text or is_critical(text):
        return text
    category = categorize(text)
    if guild_id and not _enabled(server_prefs(db, guild_id),
                                  category):
        return None

    def _deping(match):
        user_id = match.group(1)
        if _enabled(user_prefs(db, user_id), category):
            return match.group(0)
        try:
            civ = db.get_civilization(user_id)
            name = (civ or {}).get("name")
        except Exception:
            name = None
        return f"**{name}**" if name else "leader"

    return _MENTION_RE.sub(_deping, text)


def status_lines(prefs):
    def mark(on):
        return "🔔 on" if on else "🔕 off"
    lines = [f"• all (master): {mark(prefs['all'])}"]
    for category in CATEGORIES:
        effective = prefs["all"] and prefs[category]
        lines.append(f"• {category}: {mark(effective)}")
    return lines
