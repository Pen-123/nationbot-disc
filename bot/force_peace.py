"""Force peace: a winning principal ends the war unilaterally.

Aahil (2026-12-27): "you're winning and you wanna do peace but they
declining so you do force peace which forces peace also works against
bots but you have to be winning and taken most of their territory".

Eligibility (either path, at least 1 province captured in both):
  * captured >= 60% of the enemy's war-start provinces AND war-score
    lead >= 30 (score scale: +8 battle win, +15/province taken,
    +1 per 5 losses inflicted capped +6 — one capture battle nets
    roughly +20-25 lead, so +30 means a clear, sustained beating,
    not one lucky battle), OR
  * enemy is down to <= 2 provinces left AND you lead on war score
    (no grinding the last capital province just to end it).

Terms: war ends immediately, capturer KEEPS captured territory, no
tribute either way, coalitions dissolve, 24h truce (ceasefire doc —
the existing mechanic that blocks declare/attack) so the loser can't
instantly redeclare. Winner +10 happiness, loser -10 (normal peace
is +15 both; a capitulation is not a celebration for the loser).
Bots get no consent roll — that is the whole point — and bots do
not auto-force-peace (player command only, works AGAINST bots).

War-start snapshot: new wars store ``start_provinces``
{uid: [province, ...]} at declaration (database.declare_war and
bot-vs-X declarations in bot_countries). Older wars fall back to
net territories_taken from war_score / battles_log province captures:
denominator = enemy provinces left + net captured (labelled
estimated wherever shown).
"""
import logging
import math
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

CAPTURE_FRACTION = 0.60
SCORE_LEAD_MIN = 30
ENEMY_LEFT_MAX = 2
TRUCE_HOURS = 24
WINNER_HAPPINESS = 10
LOSER_HAPPINESS = -10


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _owned(civ):
    return [str(p) for p in ((civ or {}).get("owned_territories") or [])]


def start_snapshot(attacker_id, attacker_civ, defender_id, defender_civ):
    """War-doc fields snapshotting both sides' provinces at declare."""
    return {"start_provinces": {
        str(attacker_id): _owned(attacker_civ),
        str(defender_id): _owned(defender_civ),
    }}


def is_civil(war):
    war = war or {}
    return (war.get("war_type") == "civil" or war.get("type") == "civil"
            or str(war.get("defender_id") or "").startswith("rebels:"))


def find_principal_war(db, user_id, enemy_id):
    """Ongoing war where user/enemy are the two principals, or None.
    Also returns a coalition war between their sides as second value
    so callers can explain the principal-only rule."""
    user_id, enemy_id = str(user_id), str(enemy_id)
    coalition_war = None
    wars = []
    for doc in db.client.collection("wars").where(
            "result", "==", "ongoing").stream():
        data = doc.to_dict() or {}
        data["id"] = doc.id
        wars.append(data)
        pair = {str(data.get("attacker_id")), str(data.get("defender_id"))}
        if pair == {user_id, enemy_id}:
            return data, None
    try:
        from bot import coalition as _coal
        coalitions = _coal.active_coalitions(db)
        for war in wars:
            side_a = _coal.side_principal(war, coalitions, user_id)
            side_b = _coal.side_principal(war, coalitions, enemy_id)
            if side_a and side_b and side_a != side_b:
                coalition_war = war
                break
    except Exception:
        logger.exception("force peace coalition lookup failed")
    return None, coalition_war


def _captured_fallback(db, war, user_id, enemy_id, enemy_left):
    """(captured, denominator) for pre-snapshot wars."""
    from bot import war_score as _ws
    score = _ws.war_score_for(db, war) or {}
    taken = score.get("territories_taken") or {}
    net = _int(taken.get(str(user_id))) - _int(taken.get(str(enemy_id)))
    if net <= 0:
        # battles_log (last 20): province captures by outcome side.
        raw = (war.get("war_score") or {}).get("battles_log") or []
        mine = theirs = 0
        for battle in raw:
            if not battle.get("province_captured"):
                continue
            winner = None
            if battle.get("outcome") == "attacker":
                winner = str(war.get("attacker_id"))
            elif battle.get("outcome") == "defender":
                winner = str(war.get("defender_id"))
            if winner == str(user_id):
                mine += 1
            elif winner == str(enemy_id):
                theirs += 1
        net = max(net, mine - theirs)
    captured = max(0, net)
    return captured, enemy_left + captured


def eligibility(db, war, user_id, enemy_id, user_civ=None,
                enemy_civ=None):
    """Progress dict for user forcing peace on enemy in this war.

    Pure read; safe to call for display (.wars hint, embed)."""
    user_id, enemy_id = str(user_id), str(enemy_id)
    if user_civ is None:
        user_civ = db.get_civilization(user_id) or {}
    if enemy_civ is None:
        enemy_civ = db.get_civilization(enemy_id) or {}
    enemy_left = len(_owned(enemy_civ))
    snapshot = (war or {}).get("start_provinces") or {}
    enemy_start = snapshot.get(enemy_id)
    estimated = False
    if isinstance(enemy_start, list) and enemy_start:
        mine = set(_owned(user_civ))
        captured = sum(1 for p in enemy_start if str(p) in mine)
        denominator = len(enemy_start)
    else:
        captured, denominator = _captured_fallback(
            db, war, user_id, enemy_id, enemy_left)
        estimated = True
    fraction = (captured / denominator) if denominator else 0.0

    from bot import war_score as _ws
    score = _ws.war_score_for(db, war)
    lead = _ws.score_lead(score, user_id, enemy_id) if score else 0
    points = (score or {}).get("points") or {}

    main_path = (captured >= 1 and fraction >= CAPTURE_FRACTION
                 and lead >= SCORE_LEAD_MIN)
    rump_path = (captured >= 1 and enemy_left <= ENEMY_LEFT_MAX
                 and lead > 0)
    missing = []
    if not (main_path or rump_path):
        need_captured = math.ceil(CAPTURE_FRACTION * denominator) \
            if denominator else 1
        if captured < max(1, need_captured):
            missing.append(
                f"capture {max(1, need_captured) - captured} more "
                f"province(s) to reach 60% of their war-start land")
        if lead < SCORE_LEAD_MIN:
            missing.append(
                f"war-score lead is {lead:+d}, need +{SCORE_LEAD_MIN} "
                f"(win battles / take provinces)")
        if enemy_left > ENEMY_LEFT_MAX:
            missing.append(
                f"or reduce them to {ENEMY_LEFT_MAX} provinces "
                f"(they hold {enemy_left}) while ahead on score")
    return {
        "eligible": bool(main_path or rump_path),
        "path": "captured_60" if main_path else
                "rump" if rump_path else None,
        "captured": captured,
        "denominator": denominator,
        "fraction": fraction,
        "enemy_left": enemy_left,
        "lead": lead,
        "my_points": _int(points.get(user_id)),
        "enemy_points": _int(points.get(enemy_id)),
        "estimated": estimated,
        "missing": missing,
    }


def force_peace(db, user_id, enemy_id):
    """Execute forced peace. Returns result dict; never raises for
    ordinary refusals (status="error", reason=...)."""
    user_id, enemy_id = str(user_id), str(enemy_id)
    if user_id == enemy_id:
        return {"status": "error", "reason": "self"}
    war, coalition_war = find_principal_war(db, user_id, enemy_id)
    if war is None:
        if coalition_war is not None:
            return {"status": "error", "reason": "coalition_member"}
        return {"status": "error", "reason": "no_war"}
    if is_civil(war):
        return {"status": "error", "reason": "civil_war"}
    user_civ = db.get_civilization(user_id) or {}
    enemy_civ = db.get_civilization(enemy_id) or {}
    if not user_civ or not enemy_civ:
        return {"status": "error", "reason": "no_civilization"}
    progress = eligibility(db, war, user_id, enemy_id,
                           user_civ, enemy_civ)
    if not progress["eligible"]:
        return {"status": "error", "reason": "not_eligible",
                "progress": progress, "war": war}

    now = _now_iso()
    war_ref = db.client.collection("wars").document(str(war["id"]))

    def _txn(txn):
        doc = war_ref.get(transaction=txn)
        if not doc.exists or (doc.to_dict() or {}).get(
                "result") != "ongoing":
            return {"status": "error", "reason": "no_war"}
        civ_refs, civ_docs = {}, {}
        for uid in (user_id, enemy_id):
            ref = db.client.collection("civilizations").document(uid)
            civ_refs[uid] = ref
            civ_docs[uid] = ref.get(transaction=txn)
        txn.update(war_ref, {
            "result": "peace",
            "ended_at": now,
            "peace_kind": "forced",
            "capitulation": True,
            "forced_by": user_id,
            "force_peace": {
                "captured": progress["captured"],
                "enemy_start_provinces": progress["denominator"],
                "fraction": round(progress["fraction"], 3),
                "enemy_left": progress["enemy_left"],
                "score_lead": progress["lead"],
                "path": progress["path"],
                "truce_hours": TRUCE_HOURS,
                "at": now,
            },
        })
        for uid, delta in ((user_id, WINNER_HAPPINESS),
                           (enemy_id, LOSER_HAPPINESS)):
            doc = civ_docs.get(uid)
            if doc is None or not doc.exists:
                continue
            civ = doc.to_dict() or {}
            updates = {"last_active": now}
            population = dict(civ.get("population") or {})
            if "happiness" in population:
                population["happiness"] = max(
                    -100, min(100, _int(population["happiness"]) + delta))
                updates["population"] = population
            txn.update(civ_refs[uid], updates)
        return {"status": "ok"}

    try:
        result = db._run_transaction(_txn)
    except Exception:
        logger.exception("force peace failed %s vs %s", user_id, enemy_id)
        return {"status": "error", "reason": "failed"}
    if result.get("status") != "ok":
        return result

    # Truce: existing ceasefire mechanic blocks declare/attack.
    truce_created = False
    try:
        if not db.get_active_ceasefire(user_id, enemy_id):
            truce_created = bool(
                db.create_ceasefire(user_id, enemy_id, TRUCE_HOURS))
    except Exception:
        logger.exception("force peace truce creation failed")
    # Coalitions dissolve; pending peace offers are moot.
    dissolved = []
    try:
        from bot import coalition as _coal
        dissolved = _coal.dissolve_for_war(db, war["id"])
    except Exception:
        logger.exception("force peace coalition dissolve failed")
    try:
        for doc in db.client.collection("peace_offers").where(
                "status", "==", "pending").stream():
            data = doc.to_dict() or {}
            if {str(data.get("offerer_id")),
                    str(data.get("receiver_id"))} == {user_id, enemy_id}:
                doc.reference.update({"status": "superseded",
                                      "responded_at": now})
    except Exception:
        logger.exception("force peace offer cleanup failed")
    try:
        db.invalidate_bulk_cache("civilizations")
    except Exception:
        pass
    return {
        "status": "ok",
        "war": war,
        "progress": progress,
        "truce_hours": TRUCE_HOURS,
        "truce_created": truce_created,
        "coalitions_dissolved": len(dissolved),
        "winner_name": user_civ.get("name") or "Unknown",
        "loser_name": enemy_civ.get("name") or "Unknown",
    }
