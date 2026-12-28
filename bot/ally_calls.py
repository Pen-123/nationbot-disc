"""Bot alliance odds + call-to-war (.coalition call) odds.

Pure-ish helpers: every function takes civ dicts (+ db for scans) and
returns (probability, [(factor_label, delta), ...]) so the command
layer can SHOW why a bot said yes/no instead of a bare coin flip.

Relationship memory lives on civ docs:
  civ["relations"] = {other_uid: points}   (+trade, +ally, +coalition)
  civ["betrayals"] = {other_uid: iso}      (they broke an alliance)
  civ["ally_reject_cooldowns"] = {bot_uid: iso_until}
  civ["call_reject_cooldowns"] = {"<ally_uid>:<war_id>":
                                  {"until": iso, "score": int}}
"""
import logging
import math
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

ALLY_REJECT_COOLDOWN_HOURS = 6
CALL_REJECT_COOLDOWN_HOURS = 6
CALL_SCORE_SHIFT_RETRY = 10  # war-score swing that reopens a call


def strength(civ):
    mil = (civ or {}).get("military") or {}
    return max(1.0, (mil.get("soldiers", 0) or 0)
               * (1 + 0.25 * ((mil.get("tech_level", 1) or 1) - 1))
               + 15 * len((civ or {}).get("owned_territories") or []))


def _clamp(p, lo=0.02, hi=0.97):
    return max(lo, min(hi, p))


def relation_points(civ, other_id):
    return ((civ or {}).get("relations") or {}).get(str(other_id), 0) or 0


def bump_relation(db, uid, other_id, points):
    """Best-effort relationship memory on both civ docs."""
    for a, b in ((uid, other_id), (other_id, uid)):
        try:
            civ = db.get_civilization(str(a)) or {}
            rel = dict(civ.get("relations") or {})
            rel[str(b)] = (rel.get(str(b), 0) or 0) + points
            db.client.collection("civilizations").document(
                str(a)).update({"relations": rel})
        except Exception:
            logger.exception("relation bump failed %s/%s", a, b)


def _recent_war(db, a_id, b_id, days=14):
    try:
        for doc in db.client.collection("wars").stream():
            w = doc.to_dict() or {}
            if {str(w.get("attacker_id")), str(w.get("defender_id"))} \
                    != {str(a_id), str(b_id)}:
                continue
            if w.get("result") == "ongoing":
                return True
            ended = parse_iso_utc(w.get("ended_at") or "")
            if ended and utcnow() - ended < timedelta(days=days):
                return True
    except Exception:
        logger.exception("recent war scan failed")
    return False


def ally_accept_chance(db, proposer_id, proposer_civ, bot_id, bot_civ):
    """Odds a bot accepts .ally. Returns (p, factors)."""
    from bot import bot_countries as bc
    from bot import coalition as coal
    tier = bc.tier_of(bot_civ)
    base = bc.TIERS[tier]["ally_accept"]
    factors = [(f"{tier.upper()} bot base", base)]
    p = base
    ratio = strength(proposer_civ) / strength(bot_civ)
    delta = max(-0.20, min(0.20, 0.12 * math.log2(max(ratio, 0.05))))
    if abs(delta) >= 0.01:
        factors.append((f"your strength vs theirs ({ratio:.1f}×)", delta))
        p += delta
    existing = len(coal.alliance_member_ids(db, bot_id))
    if existing:
        delta = -0.10 * existing
        factors.append((f"already has {existing} ally/allies", delta))
        p += delta
    rel = relation_points(bot_civ, proposer_id)
    if rel:
        delta = max(-0.15, min(0.20, 0.03 * rel))
        factors.append((f"past dealings ({rel:+d})", delta))
        p += delta
    betrayed = parse_iso_utc(
        ((bot_civ or {}).get("betrayals") or {}).get(str(proposer_id))
        or "")
    if betrayed and utcnow() - betrayed < timedelta(days=30):
        factors.append(("you broke an alliance with them before", -0.30))
        p -= 0.30
    elif _recent_war(db, proposer_id, bot_id):
        factors.append(("you fought them recently", -0.25))
        p -= 0.25
    # Shared enemy = natural allies.
    try:
        my_enemies = set()
        their_enemies = set()
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            w = doc.to_dict() or {}
            pair = {str(w.get("attacker_id")), str(w.get("defender_id"))}
            if str(proposer_id) in pair:
                my_enemies |= pair - {str(proposer_id)}
            if str(bot_id) in pair:
                their_enemies |= pair - {str(bot_id)}
        if my_enemies & their_enemies:
            factors.append(("you share an enemy", 0.15))
            p += 0.15
    except Exception:
        logger.exception("shared enemy scan failed")
    return _clamp(p), factors


def call_accept_chance(db, caller_id, caller_civ, ally_id, ally_civ,
                       war, enemy_id, enemy_civ, side_civs=(),
                       enemy_side_civs=()):
    """Odds a bot ally answers .coalition call. Returns (p, factors).

    side_civs / enemy_side_civs: civ dicts already fighting each side
    (principals + coalition), used for combined-strength odds."""
    from bot import adjacency, bot_countries as bc
    tier = bc.tier_of(ally_civ)
    loyalty = {"easy": 0.75, "medium": 0.60, "hard": 0.45}[tier]
    factors = [(f"{tier.upper()} loyalty", loyalty)]
    p = loyalty
    defensive = str(war.get("defender_id")) == str(
        war.get("_caller_principal", caller_id))
    if defensive:
        factors.append(("defensive war — you were attacked", 0.20))
        p += 0.20
    ours = strength(ally_civ) + sum(strength(c) for c in side_civs)
    theirs = sum(strength(c) for c in enemy_side_civs) \
        or strength(enemy_civ)
    ratio = ours / max(1.0, theirs)
    delta = max(-0.35, min(0.25, 0.18 * math.log2(max(ratio, 0.05))))
    factors.append((f"combined strength vs enemy ({ratio:.1f}×)", delta))
    p += delta
    ally_land = ally_civ.get("owned_territories") or []
    enemy_land = (enemy_civ or {}).get("owned_territories") or []
    if adjacency.land_borders(ally_land, enemy_land):
        factors.append(("borders the enemy", 0.10))
        p += 0.10
    elif adjacency.sea_borders(ally_land, enemy_land) \
            and (ally_civ.get("navy_ships") or 0) > 0:
        factors.append(("can reach them by sea (has a navy)", 0.05))
        p += 0.05
    else:
        factors.append(("no border/naval reach to the enemy", -0.25))
        p -= 0.25
    # Ally busy in another war?
    try:
        busy = 0
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            w = doc.to_dict() or {}
            if doc.id == str(war.get("id")):
                continue
            if str(ally_id) in (str(w.get("attacker_id")),
                                str(w.get("defender_id"))):
                busy += 1
        if busy:
            delta = -0.15 * busy
            factors.append((f"already fighting {busy} other war(s)",
                            delta))
            p += delta
    except Exception:
        logger.exception("ally busy scan failed")
    rel = relation_points(ally_civ, caller_id)
    if rel:
        delta = max(-0.10, min(0.15, 0.02 * rel))
        factors.append((f"past dealings ({rel:+d})", delta))
        p += delta
    # War score: joining a losing side is less attractive (unless
    # defensive desperation, already counted above).
    points = ((war.get("war_score") or {}).get("points") or {})
    principal = str(war.get("_caller_principal", caller_id))
    diff = (points.get(principal, 0) or 0) \
        - (points.get(str(enemy_id), 0) or 0)
    if diff <= -20:
        factors.append((f"your side is losing ({diff:+d})", -0.10))
        p -= 0.10
    elif diff >= 20:
        factors.append((f"your side is winning ({diff:+d})", 0.05))
        p += 0.05
    return _clamp(p, 0.03, 0.97), factors


def format_factors(factors):
    lines = []
    for i, (label, delta) in enumerate(factors):
        if i == 0:
            lines.append(f"• {label}: {delta:.0%}")
        else:
            lines.append(f"• {label}: {delta:+.0%}")
    return "\n".join(lines)


# ---- cooldowns -----------------------------------------------------------

def ally_cooldown_left(caller_civ, bot_id):
    until = parse_iso_utc(
        ((caller_civ or {}).get("ally_reject_cooldowns") or {})
        .get(str(bot_id)) or "")
    if until and until > utcnow():
        return until - utcnow()
    return None


def set_ally_cooldown(db, caller_id, bot_id):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("ally_reject_cooldowns") or {})
        cds[str(bot_id)] = iso_utc(
            utcnow() + timedelta(hours=ALLY_REJECT_COOLDOWN_HOURS))
        db.client.collection("civilizations").document(
            str(caller_id)).update({"ally_reject_cooldowns": cds})
    except Exception:
        logger.exception("ally cooldown write failed")


PEACE_REJECT_COOLDOWN_HOURS = 1


def peace_cooldown_left(caller_civ, bot_id):
    """Shared bot-peace rejection cooldown across .peace /
    .simplepeace / .ceasefire / .peacedraft / .wars buttons —
    instant rolls used to be rerollable by spamming."""
    until = parse_iso_utc(
        ((caller_civ or {}).get("peace_reject_cooldowns") or {})
        .get(str(bot_id)) or "")
    if until and until > utcnow():
        return until - utcnow()
    return None


def set_peace_cooldown(db, caller_id, bot_id):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("peace_reject_cooldowns") or {})
        cds[str(bot_id)] = iso_utc(
            utcnow() + timedelta(hours=PEACE_REJECT_COOLDOWN_HOURS))
        db.client.collection("civilizations").document(
            str(caller_id)).update({"peace_reject_cooldowns": cds})
    except Exception:
        logger.exception("peace cooldown write failed")


def call_cooldown_left(caller_civ, ally_id, war):
    entry = ((caller_civ or {}).get("call_reject_cooldowns") or {}) \
        .get(f"{ally_id}:{war.get('id')}") or {}
    until = parse_iso_utc(entry.get("until") or "")
    if not until or until <= utcnow():
        return None
    points = ((war.get("war_score") or {}).get("points") or {})
    now_score = sum(points.values())
    if abs(now_score - (entry.get("score") or 0)) \
            >= CALL_SCORE_SHIFT_RETRY:
        return None  # war shifted enough: they will reconsider
    return until - utcnow()


def set_call_cooldown(db, caller_id, ally_id, war):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("call_reject_cooldowns") or {})
        points = ((war.get("war_score") or {}).get("points") or {})
        cds[f"{ally_id}:{war.get('id')}"] = {
            "until": iso_utc(utcnow() + timedelta(
                hours=CALL_REJECT_COOLDOWN_HOURS)),
            "score": sum(points.values()),
        }
        db.client.collection("civilizations").document(
            str(caller_id)).update({"call_reject_cooldowns": cds})
    except Exception:
        logger.exception("call cooldown write failed")
