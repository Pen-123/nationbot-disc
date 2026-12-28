"""Rivalries & rematches (roadmap Next, 2026-12-28).

Head-to-head history is DERIVED from the existing ``wars``
collection — no new storage, no migration, and wars fought before
this round count too. A war's winner is read from its result +
war_score: annexation/puppet/liberation/forcepeace results name the
winner by convention (the settler), plain peace is decided by the
final score lead (a lead under WIN_LEAD is a draw), and an ongoing
war is just "current".

Revenge bonus: if you LOST your last finished war against a nation,
your next justification against them brews in half the time (the
grudge is already written — ``.rematch <nation>`` starts it in one
command) and the ready ping says so. No attack-math change: the
bonus is tempo, not a hidden damage multiplier.

All functions are synchronous; async callers use asyncio.to_thread.
"""
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

# Final score lead needed for a plain-peace war to count as a win.
WIN_LEAD = 30
# Results where the attacker/defender who settled is the winner.
# end_war is called (settler, loser, result) by annex/puppet/
# liberation and (winner, loser, "peace") by force-peace, so the
# stored attacker_id is not reliably the winner — war_score is.
SETTLEMENT_RESULTS = ("annexation", "puppet", "liberation")


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _points(war):
    return {str(k): _int(v) for k, v in
            (((war or {}).get("war_score") or {})
             .get("points") or {}).items()}


def war_winner(war):
    """Winner uid of a finished war, or None (draw / ongoing /
    untracked). Score decides; settlement results break a tie
    toward the side that took more provinces."""
    if not war or war.get("result") in (None, "ongoing"):
        return None
    a, d = str(war.get("attacker_id")), str(war.get("defender_id"))
    pts = _points(war)
    lead = pts.get(a, 0) - pts.get(d, 0)
    if lead >= WIN_LEAD:
        return a
    if lead <= -WIN_LEAD:
        return d
    if war.get("result") in SETTLEMENT_RESULTS:
        taken = {str(k): _int(v) for k, v in
                 (((war.get("war_score") or {})
                   .get("territories_taken") or {}).items())}
        if taken.get(a, 0) != taken.get(d, 0):
            return a if taken.get(a, 0) > taken.get(d, 0) else d
        if lead:
            return a if lead > 0 else d
    return None


def pair_wars(db, a_id, b_id):
    """Every war (any result) between the pair, oldest first."""
    pair = {str(a_id), str(b_id)}
    out = []
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            if {str(data.get("attacker_id")),
                    str(data.get("defender_id"))} == pair:
                data["id"] = doc.id
                out.append(data)
    except Exception:
        logger.exception("rivalry war scan failed")
    out.sort(key=lambda w: w.get("declared_at") or "")
    return out


def _record_from_wars(user_id, other_id, wars):
    wars = sorted(wars, key=lambda w: w.get("declared_at") or "")
    rec = {"wars": 0, "wins": 0, "losses": 0, "draws": 0,
           "ongoing": False, "provinces_taken": 0,
           "provinces_lost": 0, "points_for": 0,
           "points_against": 0, "last_war": None,
           "last_result": None, "revenge": False}
    for war in wars:
        rec["wars"] += 1
        pts = _points(war)
        rec["points_for"] += pts.get(user_id, 0)
        rec["points_against"] += pts.get(other_id, 0)
        taken = {str(k): _int(v) for k, v in
                 (((war.get("war_score") or {})
                   .get("territories_taken") or {}).items())}
        rec["provinces_taken"] += taken.get(user_id, 0)
        rec["provinces_lost"] += taken.get(other_id, 0)
        if war.get("result") == "ongoing":
            rec["ongoing"] = True
            rec["last_war"] = war
            continue
        winner = war_winner(war)
        if winner == user_id:
            rec["wins"] += 1
            rec["last_result"] = "win"
        elif winner == other_id:
            rec["losses"] += 1
            rec["last_result"] = "loss"
        else:
            rec["draws"] += 1
            rec["last_result"] = "draw"
        rec["last_war"] = war
    rec["revenge"] = rec["last_result"] == "loss" \
        and not rec["ongoing"]
    return rec



def head_to_head(db, user_id, other_id):
    """{wars, wins, losses, draws, ongoing, provinces_taken,
    provinces_lost, points_for, points_against, last_war,
    last_result: win|loss|draw|None, revenge: bool} for user vs
    other. ``revenge`` = lost the last finished war (rematch bonus
    armed)."""
    return _record_from_wars(str(user_id), str(other_id),
                             pair_wars(db, user_id, other_id))


def top_rivals(db, user_id, limit=5):
    """[(other_id, head_to_head)] ranked by wars fought, then by
    grudge (losses, provinces lost). One wars scan."""
    user_id = str(user_id)
    others = {}
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            a, d = str(data.get("attacker_id")), \
                str(data.get("defender_id"))
            if user_id not in (a, d):
                continue
            other = d if a == user_id else a
            if other.startswith("rebels:"):
                continue
            others.setdefault(other, []).append(
                dict(data, id=doc.id))
    except Exception:
        logger.exception("top rivals scan failed")
        return []
    rows = []
    for other, wars in others.items():
        # Reuse head_to_head math on the already-scanned wars by
        # temporarily narrowing pair_wars via a shim is overkill;
        # wars per pair are few, but avoid a rescan per rival.
        rec = _record_from_wars(user_id, other, wars)
        rows.append((other, rec))
    rows.sort(key=lambda r: (-r[1]["wars"], -r[1]["losses"],
                             -r[1]["provinces_lost"]))
    return rows[:limit]


def justify_seconds(db, user_id, other_id):
    """(seconds, revenge) — revenge rematches justify in half the
    normal time. Imported lazily to keep this module standalone."""
    from bot import war_goals as _wg
    rec = head_to_head(db, user_id, other_id)
    if rec["revenge"]:
        return max(10, _wg.JUSTIFY_SECONDS // 2), True
    return _wg.JUSTIFY_SECONDS, False


def make_justification(goal, seconds, now=None):
    """war_goals.make_justification with a custom brew time."""
    from bot import war_goals as _wg
    now = now or datetime.now(timezone.utc)
    entry = _wg.make_justification(goal, now=now)
    entry["ready_at"] = (now + timedelta(seconds=seconds)).isoformat()
    return entry
