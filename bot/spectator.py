"""Spectator mode: watch a war live without fighting in it.

Loop round 2. `.spectate <war/nation>` shows a live embed (score,
provinces, soldiers, recent battles, fleets/squadrons in theatre);
`.spectate follow <...>` subscribes the channel: the cog loop
posts an update whenever the battle count changes and, when the
war ends, the final result + the warpreview GIF. Follows live on
the follower's civ doc: civ["spectating"] = [{war_id, channel_id,
last_battles, followed_at}] (max 5). Anyone can spectate any war —
participants included; it grants no intel beyond the public
.wars/.warpreview data.
"""
import copy
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)
MAX_FOLLOWS = 5


def _now(now=None):
    return now or datetime.now(timezone.utc)


def all_wars(db, limit=100):
    wars = []
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            wars.append(data)
    except Exception:
        logger.exception("spectator war scan failed")
    wars.sort(key=lambda w: (w.get("result") != "ongoing",
                             str(w.get("declared_at") or "")),
              reverse=False)
    # ongoing first, then newest declared first within each group
    ongoing = [w for w in wars if w.get("result") == "ongoing"]
    finished = [w for w in wars if w.get("result") != "ongoing"]
    ongoing.sort(key=lambda w: str(w.get("declared_at") or ""),
                 reverse=True)
    finished.sort(key=lambda w: str(w.get("declared_at") or ""),
                  reverse=True)
    return (ongoing + finished)[:limit]


def get_war(db, war_id):
    try:
        doc = db.client.collection("wars").document(
            str(war_id)).get()
        if doc.exists:
            data = doc.to_dict() or {}
            data["id"] = doc.id
            return data
    except Exception:
        logger.exception("spectator get_war failed")
    return None


def resolve_war(db, text):
    """War id, war name, or a nation in a war -> war dict or None.
    Nation with several wars: their most recent ongoing one."""
    needle = str(text or "").strip()
    if not needle:
        wars = all_wars(db, 1)
        return wars[0] if wars else None
    war = get_war(db, needle)
    if war:
        return war
    wars = all_wars(db)
    lowered = needle.lower()
    for war in wars:
        if lowered == str(war.get("war_name") or "").lower():
            return war
    for war in wars:
        if lowered in str(war.get("war_name") or "").lower() and \
                war.get("war_name"):
            return war
    # Nation name / mention / bot id
    try:
        from bot.bot_countries import resolve_target
        target_id, _civ = resolve_target(db, needle)
    except Exception:
        target_id = None
    if target_id:
        mine = [w for w in wars if str(target_id) in
                (str(w.get("attacker_id")),
                 str(w.get("defender_id")))]
        if mine:
            return mine[0]
    return None


def war_snapshot(db, war):
    """Everything the live embed needs, as plain data."""
    from bot import task_forces
    from bot.war_score import war_score_for
    score = war_score_for(db, war) or {}
    points = score.get("points") or {}
    taken = score.get("territories_taken") or {}
    sides = []
    for side in ("attacker", "defender"):
        uid = str(war.get(f"{side}_id") or "")
        civ = db.get_civilization(uid) if uid and \
            not uid.startswith("rebels:") else None
        if civ is None and uid.startswith("rebels:"):
            name = (war.get("civil") or {}).get("rebel_name") \
                or "Rebels"
            sides.append({"id": uid, "name": name, "provinces": 0,
                          "soldiers": 0,
                          "points": int(points.get(uid) or 0),
                          "taken": int(taken.get(uid) or 0),
                          "units": []})
            continue
        civ = civ or {}
        sides.append({
            "id": uid,
            "name": civ.get("name") or war.get(f"{side}_name")
                    or "Unknown",
            "provinces": len(civ.get("owned_territories") or []),
            "soldiers": int((civ.get("military") or {})
                            .get("soldiers") or 0),
            "points": int(points.get(uid) or 0),
            "taken": int(taken.get(uid) or 0),
            "units": [task_forces.unit_line(u, civ)
                      for u in task_forces.state_of(civ)],
        })
    battles_log = list(score.get("battles_log") or [])
    return {
        "war_id": war.get("id"),
        "war_name": war.get("war_name") or "Unnamed War",
        "result": war.get("result"),
        "declared_at": war.get("declared_at"),
        "ended_at": war.get("ended_at"),
        "battles": int(score.get("battles") or len(battles_log)),
        "estimated": bool(score.get("estimated")),
        "sides": sides,
        "recent": battles_log[-5:],
        "last_battle": score.get("last_battle"),
    }


def snapshot_text(snap):
    """Plain-text live scoreboard (embed description / tests)."""
    a, d = snap["sides"]
    lines = [
        f"⚔️ **{a['name']}** {a['points']} — {d['points']} "
        f"**{d['name']}**"
        + (" (estimated)" if snap["estimated"] else ""),
        f"🗺️ Provinces: {a['name']} {a['provinces']} "
        f"(+{a['taken']} taken) · {d['name']} {d['provinces']} "
        f"(+{d['taken']} taken)",
        f"🪖 Soldiers: {a['soldiers']:,} vs {d['soldiers']:,} · "
        f"💥 {snap['battles']} battle(s)",
    ]
    if snap["result"] and snap["result"] != "ongoing":
        winner = a if snap["result"] == "attacker" else \
            d if snap["result"] == "defender" else None
        lines.append("🏁 **War over** — " + (
            f"**{winner['name']}** won." if winner
            else f"result: {snap['result']}."))
    for battle in snap["recent"]:
        if isinstance(battle, dict):
            outcome = battle.get("outcome")
            winner = battle.get("attacker_name") if outcome == \
                "attacker" else battle.get("defender_name") \
                if outcome == "defender" else None
            loser = battle.get("defender_name") if outcome == \
                "attacker" else battle.get("attacker_name") \
                if outcome == "defender" else None
            place = battle.get("province_captured") or \
                battle.get("territory")
            lines.append(
                (f"• {winner or '?'} beat {loser or '?'}"
                 if winner else "• drawn battle")
                + (f" at {place}" if place else "")
                + (f" ({battle['tactic']})"
                   if battle.get("tactic") else ""))
    for side in snap["sides"]:
        for line in side["units"]:
            lines.append(line)
    return "\n".join(lines)


def follows_of(civ):
    return copy.deepcopy(
        [f for f in (civ or {}).get("spectating") or []
         if isinstance(f, dict) and f.get("war_id")])


def follow(db, uid, war, channel_id, now=None):
    civ = db.get_civilization(str(uid))
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    follows = follows_of(civ)
    if any(f["war_id"] == war["id"] for f in follows):
        return {"status": "error", "reason": "already_following",
                "war_id": war["id"]}
    if len(follows) >= MAX_FOLLOWS:
        return {"status": "error", "reason": "max_follows",
                "max": MAX_FOLLOWS}
    from bot.war_score import war_score_for
    score = war_score_for(db, war) or {}
    follows.append({
        "war_id": war["id"], "channel_id": str(channel_id),
        "war_name": war.get("war_name"),
        "last_battles": int(score.get("battles") or 0),
        "followed_at": _now(now).isoformat()})
    db.update_civilization(str(uid), {"spectating": follows})
    return {"status": "ok", "war_id": war["id"],
            "war_name": war.get("war_name")}


def unfollow(db, uid, war_id=None):
    civ = db.get_civilization(str(uid))
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    follows = follows_of(civ)
    kept = [f for f in follows
            if war_id is not None and f["war_id"] != war_id]
    removed = len(follows) - len(kept)
    db.update_civilization(str(uid), {"spectating": kept})
    return {"status": "ok", "removed": removed}


def check_follows(db, civs=None):
    """[(uid, follow, snapshot, kind)] needing a channel post:
    kind='update' (new battles) or 'ended' (final + warpreview).
    Persists last_battles / drops ended follows as it goes, so a
    restart never re-posts."""
    out = []
    civs = civs if civs is not None else \
        (db.get_all_civilizations() or [])
    for civ in civs:
        follows = follows_of(civ)
        if not follows:
            continue
        uid = str(civ["user_id"])
        kept, changed = [], False
        for entry in follows:
            war = get_war(db, entry["war_id"])
            if war is None:
                changed = True
                continue
            snap = war_snapshot(db, war)
            if war.get("result") != "ongoing":
                out.append((uid, entry, snap, "ended", war))
                changed = True
                continue
            if snap["battles"] != int(entry.get("last_battles")
                                      or 0):
                entry = dict(entry, last_battles=snap["battles"])
                out.append((uid, entry, snap, "update", war))
                changed = True
            kept.append(entry)
        if changed:
            db.update_civilization(uid, {"spectating": kept})
    return out
