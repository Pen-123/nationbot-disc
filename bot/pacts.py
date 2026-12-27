"""Pacts: HOI4-style factions.

A pact is a named faction with a leader, ONE per nation (unlike
bilateral alliances, which are unlimited). Members count as allies
for coalition calls / defensive auto-join (coalition.ally_ids
unions them in). The pact has one colour + flag: `.map pact`
paints every member in the pact colour with the pact name across
their combined land, flags mode uses the pact flag, and warpreview
shades pact-mates in the pact colour family. A pact can be turned
into a union by unanimous vote (existing union machinery).

Storage (additive, wiped by Database.full_reset):
  pacts/{id}: {name, leader_id, members[], color, flag_image_b64,
               created_at, union_vote: {proposer_id, accepts[],
               expires} | None}
  pact_invites/{id}: {pact_id, inviter_id, target_id, expires,
                      created_at}

All functions are synchronous; async callers use asyncio.to_thread.
"""
import logging
import random
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "pacts"
INVITES = "pact_invites"
INVITE_TTL_HOURS = 24
UNION_VOTE_TTL_HOURS = 24


def _now():
    return datetime.now(timezone.utc)


def _iso(dt=None):
    return (dt or _now()).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def all_pacts(db):
    out = []
    try:
        for doc in db.client.collection(COLLECTION).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            data["members"] = [str(m) for m in data.get("members") or []]
            out.append(data)
    except Exception:
        logger.exception("pact scan failed")
    return out


def pact_for(db, user_id):
    """The pact user_id belongs to, or None (one pact per nation)."""
    user_id = str(user_id)
    try:
        for doc in db.client.collection(COLLECTION).where(
                "members", "array_contains", user_id).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            data["members"] = [str(m) for m in data.get("members") or []]
            return data
    except Exception:
        logger.exception("pact lookup failed for %s", user_id)
    return None


def pact_by_name(db, name):
    wanted = str(name or "").strip().lower()
    for pact in all_pacts(db):
        if str(pact.get("name") or "").lower() == wanted:
            return pact
    return None


def pact_member_ids(db, user_id):
    pact = pact_for(db, user_id)
    if not pact:
        return set()
    return {m for m in pact["members"] if m != str(user_id)}


def pact_info_by_member(db):
    """{member_id: {name, color, flag_image_b64, leader_id}} for
    map/dashboard rendering."""
    out = {}
    for pact in all_pacts(db):
        info = {"name": pact.get("name"), "color": pact.get("color"),
                "flag_image_b64": pact.get("flag_image_b64"),
                "leader_id": str(pact.get("leader_id") or "")}
        for member in pact["members"]:
            out[member] = info
    return out


def create_pact(db, name, leader_id, color=None, flag_image_b64=None):
    """Create a pact led by leader_id. Returns pact dict or None
    (name taken / leader already in a pact)."""
    leader_id = str(leader_id)
    if pact_by_name(db, name) or pact_for(db, leader_id):
        return None
    pact_id = str(random.randint(100000, 999999))
    existing = {p["id"] for p in all_pacts(db)}
    while pact_id in existing:
        pact_id = str(random.randint(100000, 999999))
    data = {"name": name, "leader_id": leader_id,
            "members": [leader_id], "color": color,
            "flag_image_b64": flag_image_b64,
            "created_at": _iso(), "union_vote": None}
    try:
        db.client.collection(COLLECTION).document(pact_id).set(data)
    except Exception:
        logger.exception("pact create failed")
        return None
    return dict(data, id=pact_id)


def _save(db, pact):
    data = {k: v for k, v in pact.items() if k != "id"}
    db.client.collection(COLLECTION).document(pact["id"]).set(data)


def add_member(db, pact, user_id):
    user_id = str(user_id)
    if user_id in pact["members"] or pact_for(db, user_id):
        return False
    pact["members"].append(user_id)
    _save(db, pact)
    return True


def remove_member(db, pact, user_id):
    """Remove a member. Leader leaving passes leadership to the
    oldest remaining member; a pact under 2 members dissolves.
    Returns (removed, dissolved, new_leader_id|None)."""
    user_id = str(user_id)
    if user_id not in pact["members"]:
        return False, False, None
    pact["members"] = [m for m in pact["members"] if m != user_id]
    if len(pact["members"]) < 2:
        try:
            db.client.collection(COLLECTION).document(
                pact["id"]).delete()
        except Exception:
            logger.exception("pact dissolve failed")
        return True, True, None
    new_leader = None
    if str(pact.get("leader_id")) == user_id:
        pact["leader_id"] = pact["members"][0]
        new_leader = pact["leader_id"]
    # A pending union vote no longer matches the member list.
    pact["union_vote"] = None
    _save(db, pact)
    return True, False, new_leader


def update_pact(db, pact, **fields):
    pact.update(fields)
    _save(db, pact)
    return pact


# ---- invites -----------------------------------------------------------

def save_invite(db, pact_id, inviter_id, target_id):
    invite_id = str(random.randint(100000, 999999))
    data = {"pact_id": str(pact_id), "inviter_id": str(inviter_id),
            "target_id": str(target_id),
            "expires": _iso(_now() + timedelta(hours=INVITE_TTL_HOURS)),
            "created_at": _iso()}
    db.client.collection(INVITES).document(invite_id).set(data)
    return dict(data, id=invite_id)


def pending_invites_for(db, target_id):
    out = []
    try:
        for doc in db.client.collection(INVITES).where(
                "target_id", "==", str(target_id)).stream():
            data = doc.to_dict() or {}
            exp = _parse(data.get("expires"))
            if exp is not None and exp <= _now():
                continue
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("pact invite scan failed")
    return out


def pending_invite_between(db, pact_id, target_id):
    for invite in pending_invites_for(db, target_id):
        if str(invite.get("pact_id")) == str(pact_id):
            return invite
    return None


def delete_invite(db, invite_id):
    try:
        db.client.collection(INVITES).document(str(invite_id)).delete()
    except Exception:
        logger.exception("pact invite delete failed")


def combined_stats(db, pact):
    """Members + combined provinces/soldiers/gold/population."""
    rows = []
    totals = {"provinces": 0, "soldiers": 0, "gold": 0, "citizens": 0}
    for member in pact["members"]:
        civ = db.get_civilization(member) or {}
        provinces = len(civ.get("owned_territories") or [])
        soldiers = int((civ.get("military") or {}).get("soldiers") or 0)
        gold = int((civ.get("resources") or {}).get("gold") or 0)
        citizens = int((civ.get("population") or {}).get("citizens") or 0)
        rows.append({"id": member, "civ": civ, "provinces": provinces,
                     "soldiers": soldiers, "gold": gold,
                     "citizens": citizens,
                     "leader": member == str(pact.get("leader_id"))})
        totals["provinces"] += provinces
        totals["soldiers"] += soldiers
        totals["gold"] += gold
        totals["citizens"] += citizens
    return rows, totals
