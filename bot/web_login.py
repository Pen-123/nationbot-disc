"""Website login link codes (Operation D-T-A, website-first).

Discord OAuth2 needs a redirect URI registered in the Developer
Portal, which must match EXACTLY — so it breaks every time the
Cloudflare quick-tunnel hostname changes. This module is the
fallback that works on ANY current URL: ``.link`` in Discord
issues a one-time code, the player types it on ``/app``, and the
dashboard sets the same signed session cookie OAuth would.

Security:
- Codes are 8 chars from a 32-symbol unambiguous alphabet
  (40 bits) drawn with ``secrets``; shown once, to the owner.
- Only an HMAC-SHA256 of the code is stored (doc id = hash), so
  a DB leak does not leak usable codes. The HMAC key comes from
  ``WEB_LOGIN_SECRET`` / ``FLASK_SECRET_KEY`` /
  ``DISCORD_CLIENT_SECRET`` env, else a per-process random key
  (codes live 10 minutes and bot+dashboard share one process,
  so that is safe; set FLASK_SECRET_KEY for multi-process).
- One-time: redemption deletes the doc inside the same
  transaction that validates it. Issuing a new code deletes the
  player's previous ones. Expired codes redeem as invalid.
"""
import hashlib
import hmac
import os
import secrets
import time

COLLECTION = "web_login_codes"
CODE_TTL_SECONDS = 600          # 10 minutes
SESSION_TTL_SECONDS = 7 * 24 * 3600
# No 0/O/1/I/L/U — codes get read off a Discord message by eye.
_ALPHABET = "ABCDEFGHJKMNPQRSTVWXYZ23456789"
_PROCESS_KEY = secrets.token_bytes(32)


def _hmac_key():
    for var in ("WEB_LOGIN_SECRET", "FLASK_SECRET_KEY",
                "DISCORD_CLIENT_SECRET"):
        value = (os.getenv(var) or "").strip()
        if value:
            return value.encode()
    return _PROCESS_KEY


def normalize_code(raw):
    """User-typed code -> canonical form, or None if malformed."""
    if not isinstance(raw, str):
        return None
    cleaned = "".join(raw.upper().split()).replace("-", "")
    if len(cleaned) != 8 or any(c not in _ALPHABET for c in cleaned):
        return None
    return cleaned


def code_hash(normalized):
    return hmac.new(_hmac_key(), normalized.encode(),
                    hashlib.sha256).hexdigest()


def generate_code():
    raw = "".join(secrets.choice(_ALPHABET) for _ in range(8))
    return f"{raw[:4]}-{raw[4:]}"


def issue_code(db, user_id, username=None, display_name=None,
               now=None):
    """Store a fresh code for user_id (replacing any previous).
    Returns the display code, or None on DB failure. The plain
    code is never stored or logged."""
    now = time.time() if now is None else now
    display = generate_code()
    digest = code_hash(normalize_code(display))
    try:
        # Invalidate this player's earlier codes first.
        for doc in (db.client.collection(COLLECTION)
                    .where("user_id", "==", str(user_id)).stream()):
            doc.reference.delete()
        db.client.collection(COLLECTION).document(digest).set({
            "user_id": str(user_id),
            "username": str(username or "")[:64],
            "display_name": str(display_name or username or "")[:64],
            "created_at": now,
            "expires_at": now + CODE_TTL_SECONDS,
        })
    except Exception:
        return None
    return display


def redeem_code(db, raw_code, now=None):
    """Validate + consume a code atomically. Returns
    {user_id, username, display_name} or None (unknown, expired,
    already used, malformed — deliberately indistinguishable)."""
    normalized = normalize_code(raw_code)
    if normalized is None or db is None:
        return None
    now = time.time() if now is None else now
    digest = code_hash(normalized)

    def _mutate(docs):
        doc = docs.get((COLLECTION, digest))
        if not doc:
            return (None, [])
        # Consume either way: expired codes die here too.
        writes = [("delete", COLLECTION, digest, None)]
        try:
            expires = float(doc.get("expires_at") or 0)
        except (TypeError, ValueError):
            expires = 0
        if expires <= now or not doc.get("user_id"):
            return (None, writes)
        return ({
            "user_id": str(doc["user_id"]),
            "username": str(doc.get("username") or "")[:64],
            "display_name": str(doc.get("display_name") or "")[:64],
        }, writes)

    ok, result = db.transact_documents([(COLLECTION, digest)],
                                       _mutate)
    return result if ok else None
