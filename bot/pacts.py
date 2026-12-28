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


def find_pact(db, name):
    """Fuzzy pact lookup (QoL): exact, then unique prefix, then
    unique substring — `.pact info warsaw` just works. Returns
    (pact|None, candidate_names): candidates are the did-you-mean
    list when the match is ambiguous or missing."""
    wanted = str(name or "").strip().lower()
    pacts = all_pacts(db)
    if not wanted:
        return None, [p.get("name") for p in pacts]
    for pact in pacts:
        if str(pact.get("name") or "").lower() == wanted:
            return pact, []
    for tier in ("prefix", "substring", "word"):
        hits = []
        for pact in pacts:
            low = str(pact.get("name") or "").lower()
            if tier == "prefix" and low.startswith(wanted):
                hits.append(pact)
            elif tier == "substring" and wanted in low:
                hits.append(pact)
            elif tier == "word" and any(
                    word.startswith(wanted)
                    for word in low.replace("-", " ").split()):
                hits.append(pact)
        if len(hits) == 1:
            return hits[0], []
        if len(hits) > 1:
            return None, [p.get("name") for p in hits]
    return None, [p.get("name") for p in pacts]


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


# ---- historic pacts (Aahil 2026-12-28, WW1/WW2 mixed timeline) --
# Real members only; puppets of a member auto-join the overlord's
# pact (Warsaw = Soviet + all its republic puppets). One pact per
# nation, so overlapping blocs (Entente/Axis) are not seeded —
# their members already sit in NATO/Central Powers/Warsaw.
HISTORIC_PACTS = {
    "Warsaw Pact": {
        "leader": "Soviet Union", "color": "#C23B2E",
        "members": ["Soviet Union", "Ukraine", "Belarus",
                    "Kazakhstan", "Lithuania", "Latvia", "Estonia",
                    "Georgia", "Armenia", "Azerbaijan", "Uzbekistan",
                    "Turkmenistan", "Kyrgyzstan", "Tajikistan",
                    "Moldova"]},
    "NATO": {
        "leader": "British Empire", "color": "#27436E",
        "members": ["British Empire", "Napoleonic France",
                    "Canada", "Netherlands", "Belgium",
                    "Kingdom of Italy"]},
    "Central Powers": {
        "leader": "German Empire", "color": "#565D66",
        "members": ["German Empire", "Austrian Empire",
                    "Ottoman Empire", "Bulgaria"]},
}
# Player joining a historic pact: strength score =
# provinces*100 + soldiers/10 + gold/100.
JOIN_SCORE = 1200        # apply with .pact join <name>
INVITE_SCORE = 2500      # pact invites you unprompted
INVITE_COOLDOWN_DAYS = 7


def strength_score(civ):
    civ = civ or {}
    provinces = len(civ.get("owned_territories") or [])
    soldiers = int((civ.get("military") or {}).get("soldiers") or 0)
    gold = int((civ.get("resources") or {}).get("gold") or 0)
    return provinces * 100 + soldiers // 10 + gold // 100


def application_decision(applicant, member_civs, war_pairs=()):
    """Bot members vote on a .pact join application.

    Returns (accepted, reason). Needs JOIN_SCORE, no war with a
    member, and a majority of bot members not hostile
    (relations > -5)."""
    score = strength_score(applicant)
    if score < JOIN_SCORE:
        return False, (f"strength score {score:,} < {JOIN_SCORE:,} "
                       f"(provinces×100 + soldiers/10 + gold/100) "
                       f"— grow richer/stronger first")
    aid = str(applicant.get("user_id"))
    for pair in war_pairs or ():
        if aid in pair and pair & {str(c.get("user_id"))
                                   for c in member_civs}:
            return False, "you're at war with a pact member"
    bots = [c for c in member_civs if c.get("is_bot")]
    if not bots:
        return False, "no bot members to vote — ask the leader"
    yes = sum(1 for c in bots
              if ((c.get("relations") or {}).get(aid, 0) or 0) > -5)
    if yes * 2 <= len(bots):
        return False, f"bot members voted no ({yes}/{len(bots)} yes)"
    return True, f"strength {score:,}, bot vote {yes}/{len(bots)} yes"


def ensure_historic_pacts(db, civs, events=None, touch=None,
                          war_pairs=(), now=None, existing=None):
    """Seed Warsaw/NATO/Central Powers from bot civs; puppets
    auto-join their overlord's pact; strong/rich players get an
    invite offer (max 1/tick, 7-day cooldown). Never forces a
    player nation or steals a bot from another pact. Idempotent.
    ONE pact scan; saves only pacts that changed (tick DB budget).
    Returns list of created pact names."""
    now = now or _now()
    events = events if events is not None else []
    bots_by_name = {c.get("name"): c for c in civs if c.get("is_bot")}
    existing = existing if existing is not None else all_pacts(db)
    by_name = {str(p.get("name") or "").lower(): p for p in existing}
    member_of = {}
    for pact in existing:
        for m in pact["members"]:
            member_of[m] = pact
    dirty = []

    def _add(pact, user_id):
        user_id = str(user_id)
        if user_id in pact["members"] or user_id in member_of:
            return
        pact["members"].append(user_id)
        member_of[user_id] = pact
        if pact not in dirty:
            dirty.append(pact)

    created = []
    for name, spec in HISTORIC_PACTS.items():
        pact = by_name.get(name.lower())
        if pact is None:
            leader = bots_by_name.get(spec["leader"])
            if leader is None or str(leader["user_id"]) in member_of:
                continue
            pact_id = str(random.randint(100000, 999999))
            while any(p["id"] == pact_id for p in existing):
                pact_id = str(random.randint(100000, 999999))
            pact = {"id": pact_id, "name": name,
                    "leader_id": str(leader["user_id"]),
                    "members": [str(leader["user_id"])],
                    "color": spec["color"], "flag_image_b64": None,
                    "created_at": _iso(now), "union_vote": None,
                    "historic": True}
            existing.append(pact)
            by_name[name.lower()] = pact
            member_of[str(leader["user_id"])] = pact
            dirty.append(pact)
            created.append(name)
            events.append(
                f"🛡️ **{name}** formed — led by "
                f"**{spec['leader']}**. `.pact info {name}` · "
                f"strong nations may `.pact join {name}`.")
        for member_name in spec["members"]:
            civ = bots_by_name.get(member_name)
            if civ is not None:
                _add(pact, civ["user_id"])
    # Puppets follow their overlord into their pact.
    for civ in civs:
        overlord_id = civ.get("puppet_of")
        if not overlord_id or not civ.get("is_bot"):
            continue
        pact = member_of.get(str(overlord_id))
        if pact:
            _add(pact, civ["user_id"])
    for pact in dirty:
        _save(db, pact)
    # Invite offers to strong/rich players (not spammy).
    for civ in civs:
        if civ.get("is_bot") or not civ.get("user_id"):
            continue
        if strength_score(civ) < INVITE_SCORE:
            continue
        if str(civ["user_id"]) in member_of:
            continue
        until = _parse(civ.get("pact_invite_cooldown_until"))
        if until and until > now:
            continue
        if pending_invites_for(db, civ["user_id"]):
            continue
        for name in HISTORIC_PACTS:
            pact = by_name.get(name.lower())
            if not pact:
                continue
            member_ids = set(pact["members"])
            if any(str(civ["user_id"]) in pair and pair & member_ids
                   for pair in war_pairs or ()):
                continue
            save_invite(db, pact["id"], pact["leader_id"],
                        civ["user_id"])
            civ["pact_invite_cooldown_until"] = _iso(
                now + timedelta(days=INVITE_COOLDOWN_DAYS))
            if touch:
                touch(civ)
            events.append(
                f"🛡️ **{name}** invites **{civ.get('name')}** to "
                f"join (strength {strength_score(civ):,}) — "
                f"`.pact join` to accept, `.pact decline` to refuse.")
            return created
    return created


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
