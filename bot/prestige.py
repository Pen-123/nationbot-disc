"""Prestige-lite: reset your civ for permanent prestige points.

Storage: NEW collection `prestige`, doc per user:
    {points, prestiges, pending_token, pending_points,
     last_token, last_points, last_prestige_at}
It must NOT live on the civ doc -- prestige deletes that doc. It also
survives .reset (same reason achievements do) and is untouched by
delete_civilization. Coordinator: add "prestige" to full_reset's
collection list so a new season wipes it like achievements.

Buff: +1% gather yield and +1% civilization power per point,
effective points capped at 25 (+25%/+25%). Points may accrue past
the cap (shown, but no extra buff) so late prestiges aren't wasted
silently. Balance vs wonders: all 8 wonders = +55% power / +30%
gather, and prestiging DELETES your wonders, so prestige is a
long-run compounding choice, not a stack-on-top: +25% cap sits
below the wonder totals it replaces.

Points per prestige (gain capped at 15):
    floor(sqrt(power / 35000)) + territories // 10 + wonders_owned
  (divisor is 1000 x the x35 power rescale, bot.power.POWER_SCALE,
  so points are unchanged) fresh civ (~9,870 power) = 0
  (ineligible); 420k power/5 terr/2 wonders = 5; 3.5M power/20
  terr/8 wonders = 20 -> capped 15. Two endgame
  prestiges reach the +25% buff cap; midgame prestiges give ~+5%.

Safety / idempotency (claim-then-delete):
  1. One transaction re-reads civ + prestige, verifies the civ is
     the exact incarnation the player confirmed (created_at token),
     refuses union members (delete_civilization does not clean the
     other members' union docs -- leaving first is required), and
     grants points while recording pending_token = that civ.
  2. delete_civilization (existing machinery: releases territories,
     removes alliances/wars/trades/messages, deletes cards/cooldowns/
     industrial doc) + explicit wipe of military_tech/navy/airforce/
     training, which delete_civilization leaves behind (a plain
     .reset currently KEEPS branch tech, ships, planes, training --
     prestige must not, or it is farmable with kept military).
  3. pending_token cleared.
  Double-confirm: second call finds no civ -> grants nothing.
  Crash/failure between 1 and 2: pending_token remains; re-running
  .prestige on the same civ completes the delete WITHOUT re-granting.
  Kept: achievements + titles (separate collection), prestige,
  daily-quest profile. Lost: everything on the civ doc (resources,
  population, military incl. tech_level, wonders, hyper_items,
  bonuses/revolution, ideology/region, land), owned territories,
  branch tech, navy, airforce, training, cards, alliances.
"""
import logging
import math
from datetime import datetime, timezone

from bot.wonders import owned_ids as _wonder_ids

logger = logging.getLogger(__name__)

COLLECTION = "prestige"
BUFF_CAP_POINTS = 25          # +25% gather, +25% power, max
MAX_GAIN_PER_PRESTIGE = 15
# Docs delete_civilization does NOT wipe but prestige must.
WIPE_COLLECTIONS = ("military_tech", "navy", "airforce", "training")


def points_for(power, territories, wonders):
    """Prestige points a civ with these stats would earn (0 = not
    eligible yet). Pure; see module docstring for the formula."""
    try:
        power = max(0, int(power or 0))
        territories = max(0, int(territories or 0))
        wonders = max(0, int(wonders or 0))
    except (TypeError, ValueError):
        return 0
    from bot.power import POWER_SCALE
    raw = int(math.sqrt(power / (1000 * POWER_SCALE))) \
        + territories // 10 + wonders
    return min(MAX_GAIN_PER_PRESTIGE, raw)


def prestige_pct(points):
    """Effective +% buff (gather and power) for a points total."""
    try:
        points = int(points or 0)
    except (TypeError, ValueError):
        points = 0
    return max(0, min(BUFF_CAP_POINTS, points))


def prestige_multiplier(points):
    """1.0 .. 1.25 multiplier for gather/power hooks."""
    return 1 + prestige_pct(points) / 100


def apply_prestige(amount, points):
    """Scale an amount by the prestige buff (floored, never negative)."""
    pct = prestige_pct(points)
    if not pct:
        return int(amount)
    return max(0, int(amount * (1 + pct / 100)))


def status_line(points, prestiges=0):
    """One-line display for .status / leaderboard ('' when none)."""
    try:
        points = int(points or 0)
    except (TypeError, ValueError):
        points = 0
    if points <= 0:
        return ""
    line = f"🌟 Prestige: {points} pts (+{prestige_pct(points)}% " \
           f"gather & power)"
    if prestiges:
        line += f" · {int(prestiges)} prestige(s)"
    return line


def get_prestige(db, user_id):
    """Prestige doc as a dict with defaults ({}-safe, never raises)."""
    try:
        doc = db.client.collection(COLLECTION) \
            .document(str(user_id)).get()
        data = (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        logger.exception("get_prestige failed for %s", user_id)
        data = {}
    return {"points": int(data.get("points") or 0),
            "prestiges": int(data.get("prestiges") or 0),
            "pending_token": data.get("pending_token"),
            "pending_points": int(data.get("pending_points") or 0),
            "last_points": int(data.get("last_points") or 0),
            "last_prestige_at": data.get("last_prestige_at")}


def get_all_prestige_points(db):
    """{user_id: points} for every prestige doc, in ONE collection
    stream. Leaderboard/dashboard power assembly used to read one
    prestige doc per civ (twice, on the leaderboard); this replaces
    N doc reads with a single bulk read. {}-safe, never raises —
    on failure every civ counts as 0 points, matching get_prestige's
    per-doc fallback."""
    points = {}
    try:
        for doc in db.client.collection(COLLECTION).stream():
            data = doc.to_dict() or {}
            try:
                points[str(doc.id)] = int(data.get("points") or 0)
            except (TypeError, ValueError):
                points[str(doc.id)] = 0
    except Exception:
        logger.exception("get_all_prestige_points failed")
        return {}
    return points


def prestige_pct_for(db, user_id):
    """Sync helper for buff hooks (power calc / gather). One doc read;
    callers that already hold the prestige doc should use prestige_pct."""
    return prestige_pct(get_prestige(db, user_id)["points"])


def civ_token(civ):
    """Identity of one civ incarnation, for confirm/claim matching."""
    civ = civ or {}
    return civ.get("created_at") or f"legacy:{civ.get('name', '')}"


def preview(db, user_id, power):
    """What .prestige would do right now (no writes)."""
    civ = db.get_civilization(str(user_id))
    prestige = get_prestige(db, user_id)
    if not civ:
        return {"civ": None, "prestige": prestige, "points": 0,
                "eligible": False, "reason": "no_civilization"}
    members = ((civ.get("union") or {}).get("members")) or []
    points = points_for(power, len(civ.get("owned_territories") or []),
                        len(_wonder_ids(civ)))
    pending = prestige["pending_token"] == civ_token(civ)
    if len(members) >= 2:
        reason = "union"
    elif pending:
        reason = "pending"       # already granted; finish the delete
        points = prestige["pending_points"]
    elif points < 1:
        reason = "ineligible"
    else:
        reason = "eligible"
    return {"civ": civ, "prestige": prestige, "points": points,
            "eligible": reason in ("eligible", "pending"),
            "reason": reason, "token": civ_token(civ),
            "territories": len(civ.get("owned_territories") or []),
            "wonders": len(_wonder_ids(civ))}


def perform_prestige(db, user_id, power, expected_token=None):
    """Grant + reset, idempotently. Returns dict(ok, reason, points,
    total_points, prestiges). See module docstring for the protocol.
    Caller should hold the per-user lock (cog does)."""
    user_id = str(user_id)
    outcome = {}

    def _claim(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        civ_doc = civ_ref.get(transaction=txn)
        if not civ_doc.exists:
            return {"ok": False, "reason": "no_civilization",
                    "points": 0}
        civ = civ_doc.to_dict() or {}
        token = civ_token(civ)
        if expected_token is not None and token != expected_token:
            return {"ok": False, "reason": "changed", "points": 0}
        members = ((civ.get("union") or {}).get("members")) or []
        if len(members) >= 2:
            return {"ok": False, "reason": "union", "points": 0}
        p_ref = db.client.collection(COLLECTION).document(user_id)
        p_doc = p_ref.get(transaction=txn)
        data = (p_doc.to_dict() or {}) if p_doc.exists else {}
        total = int(data.get("points") or 0)
        count = int(data.get("prestiges") or 0)
        if data.get("pending_token") == token:
            # Already granted for this exact civ (double-confirm /
            # earlier delete failed): complete the delete, grant 0.
            outcome.update(points=int(data.get("pending_points") or 0),
                           total_points=total, prestiges=count,
                           already_granted=True)
            return {"ok": True, "reason": "pending"}
        points = points_for(
            power, len(civ.get("owned_territories") or []),
            len(_wonder_ids(civ)))
        if points < 1:
            return {"ok": False, "reason": "ineligible", "points": 0,
                    "total_points": total, "prestiges": count}
        total += points
        count += 1
        txn.set(p_ref, {
            "points": total, "prestiges": count,
            "pending_token": token, "pending_points": points,
            "last_token": token, "last_points": points,
            "last_prestige_at": datetime.now(timezone.utc).isoformat(),
        }, merge=True)
        outcome.update(points=points, total_points=total,
                       prestiges=count, already_granted=False)
        return {"ok": True, "reason": "granted"}

    try:
        claim = db._run_transaction(_claim)
    except Exception:
        logger.exception("prestige claim failed for %s", user_id)
        return {"ok": False, "reason": "error", "points": 0}
    if not claim or not claim.get("ok"):
        return {**(claim or {"ok": False, "reason": "error"}),
                "points": (claim or {}).get("points", 0)}

    # Grant is durable; now the destructive half. delete_civilization
    # releases territories and cleans alliances/wars/etc. The extra
    # wipes cover docs it leaves behind (see module docstring).
    if not db.delete_civilization(user_id):
        return {"ok": False, "reason": "delete_failed",
                "points": outcome.get("points", 0),
                "total_points": outcome.get("total_points", 0),
                "prestiges": outcome.get("prestiges", 0)}
    for collection in WIPE_COLLECTIONS:
        try:
            db.client.collection(collection).document(user_id).delete()
        except Exception:
            logger.exception("prestige wipe of %s/%s failed",
                             collection, user_id)
    try:
        db.client.collection(COLLECTION).document(user_id).set(
            {"pending_token": None, "pending_points": 0}, merge=True)
    except Exception:
        # Harmless: pending token names a deleted civ; a future civ
        # has a different created_at, so it can never match again.
        logger.exception("prestige pending-clear failed for %s", user_id)
    db.invalidate_bulk_cache()
    return {"ok": True, "reason": "prestiged",
            "points": outcome.get("points", 0),
            "total_points": outcome.get("total_points", 0),
            "prestiges": outcome.get("prestiges", 0),
            "already_granted": outcome.get("already_granted", False)}
