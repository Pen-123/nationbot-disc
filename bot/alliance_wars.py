"""Alliance wars: pact vs pact (roadmap Next, 2026-12-28).

A pact leader declares war on another pact (``.pact war <pact>``).
This is NOT a parallel war system: it rides the existing pairwise
principal war (leader vs leader, normal ``.justify`` first — the
justification/annex/puppet/capital rules are untouched) plus the
existing coalition machinery. A pact war is war with EVERY member
of the enemy pact individually: every member of both pacts is
auto-joined as a co-belligerent on their leader's side — nobody is
skipped for lacking a border, a bilateral alliance with an enemy,
or being an enemy's puppet — and ``at_war``/``enemy_member_ids``
resolve member-vs-member relations from the alliance doc itself
(stored members plus anyone who joined either pact since), so
attack/justify/bot/agent eligibility covers the whole enemy pact
even for wars declared before this rule. Battles feed the
principal war's ``war_score`` as usual, so the SHARED alliance
score is just the sum of each side's points. Peace ends the whole
thing and truces every cross-pact pair, not just the leaders.

Coalition peace (``.pact peace``): the leader offers terms priced
from the shared score — white peace when even, tribute from the
losing leader when a side leads by >= PEACE_LEAD — through the
existing peace-offer transaction (tribute caps, union mirroring,
coalition dissolve, truce). A bot leader rolls the same
peace-accept chance as ``.wars`` offers; a player leader answers
with ``.pact peace accept|decline`` (or the normal ``.acceptpeace``).

Storage (additive, wiped by Database.full_reset):
  alliance_wars/{war_id}: {war_id, attacker_pact_id/name/leader_id,
    defender_pact_id/name/leader_id, attacker_members[],
    defender_members[], status: ongoing|ended, declared_at,
    ended_at,
    call_to_arms: {member_uid: {side, status: called|joined|rally|
      aid|neutral|expired, called_at, decided_at, aid_gold}},
    log: [{at, type, text, actor_id}, ...] capped at LOG_CAP}
  War log schema (website reads this + wars.war_score.battles_log
  + province_campaigns): type is one of declaration|join|rally|
  aid|neutral|battle|capture|peace; text is the war_theatre
  headline; at is ISO-8601 UTC. Plain (non-alliance) wars get the
  same capped ``log`` list on the wars doc via append_war_log.
The doc is keyed by the principal war id; if that war ends by any
path (annex/puppet/forcepeace/plain peace) the alliance war is
lazily marked ended on next read, like coalitions.

All functions are synchronous; async callers use asyncio.to_thread.
"""
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

COLLECTION = "alliance_wars"
# Shared-score lead needed before peace terms carry tribute.
PEACE_LEAD = 30
LOG_CAP = 100


def append_war_log(db, war_id, event_type, text, actor_id=None):
    """Append one capped log event {at, type, text, actor_id}.

    Lands on the alliance_wars doc when this war is an alliance
    war, else on the wars doc (plain wars get the same schema).
    Best-effort: a log failure never breaks the war action that
    triggered it. Returns True when written."""
    entry = {"at": _now_iso(), "type": str(event_type),
             "text": str(text)[:500],
             "actor_id": str(actor_id) if actor_id else None}
    for collection in (COLLECTION, "wars"):
        def mutator(docs, collection=collection):
            doc = docs.get((collection, str(war_id)))
            if not doc:
                return {"status": "missing"}, []
            log = (list(doc.get("log") or []) + [entry])[-LOG_CAP:]
            return {"status": "ok"}, [
                ("update", collection, str(war_id), {"log": log})]
        try:
            ok, result = db.transact_documents(
                [(collection, str(war_id))], mutator)
        except Exception:
            logger.exception("war log append failed")
            return False
        if ok and result and result.get("status") == "ok":
            return True
    return False


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# ---- reads ---------------------------------------------------------------

def _doc(db, war_id):
    try:
        snap = db.client.collection(COLLECTION).document(
            str(war_id)).get()
    except Exception:
        logger.exception("alliance war read failed")
        return None
    if not snap.exists:
        return None
    data = snap.to_dict() or {}
    data["id"] = snap.id
    return data


def _principal_war(db, a_id, b_id):
    """Ongoing pairwise war between the two leaders, or None."""
    pair = {str(a_id), str(b_id)}
    try:
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            data = doc.to_dict() or {}
            if {str(data.get("attacker_id")),
                    str(data.get("defender_id"))} == pair:
                data["id"] = doc.id
                return data
    except Exception:
        logger.exception("principal war scan failed")
    return None


def _war_ongoing(db, war_id):
    try:
        snap = db.client.collection("wars").document(
            str(war_id)).get()
        return snap.exists and \
            (snap.to_dict() or {}).get("result") == "ongoing"
    except Exception:
        logger.exception("war ongoing check failed")
        return False


def active_alliance_wars(db):
    """Ongoing alliance wars; lazily ends ones whose principal war
    is over (any peace path), mirroring coalition lazy-dissolve."""
    out = []
    try:
        docs = list(db.client.collection(COLLECTION).stream())
    except Exception:
        logger.exception("alliance war scan failed")
        return out
    for doc in docs:
        data = doc.to_dict() or {}
        data["id"] = doc.id
        if data.get("status") != "ongoing":
            continue
        if not _war_ongoing(db, data.get("war_id")):
            try:
                db.client.collection(COLLECTION).document(
                    doc.id).update({"status": "ended",
                                    "ended_at": _now_iso()})
            except Exception:
                logger.exception("alliance war lazy-end failed")
            continue
        out.append(data)
    return out


def alliance_war_for_pact(db, pact_id):
    for aw in active_alliance_wars(db):
        if str(pact_id) in (str(aw.get("attacker_pact_id")),
                            str(aw.get("defender_pact_id"))):
            return aw
    return None


def side_of(aw, pact_id):
    """'attacker'|'defender'|None for a pact in an alliance war."""
    if str(pact_id) == str(aw.get("attacker_pact_id")):
        return "attacker"
    if str(pact_id) == str(aw.get("defender_pact_id")):
        return "defender"
    return None


def _current_pact_members(db, pact_id):
    try:
        snap = db.client.collection("pacts").document(
            str(pact_id)).get()
        if snap.exists:
            return [str(m) for m in
                    (snap.to_dict() or {}).get("members") or []]
    except Exception:
        logger.exception("pact members read failed")
    return []


def sides(db, aw):
    """{side: [member_ids]} — everyone at war on each side.

    Stored declaration members plus current pact members, so a
    nation that joins either pact mid-war is pulled into the war
    (and one that left stays a belligerent until peace). Leaders
    are always included."""
    out = {}
    for side in ("attacker", "defender"):
        members = [str(m) for m in aw.get(f"{side}_members") or []]
        for m in _current_pact_members(
                db, aw.get(f"{side}_pact_id")):
            if m not in members:
                members.append(m)
        leader = str(aw.get(f"{side}_leader_id") or "")
        if leader and leader not in members:
            members.insert(0, leader)
        out[side] = members
    # A nation somehow on both sides (switched pacts mid-war)
    # fights for its current pact only.
    atk_pact = set(_current_pact_members(
        db, aw.get("attacker_pact_id")))
    def_pact = set(_current_pact_members(
        db, aw.get("defender_pact_id")))
    out["attacker"] = [m for m in out["attacker"]
                       if m not in def_pact or m in atk_pact]
    out["defender"] = [m for m in out["defender"]
                       if m not in atk_pact or m in def_pact]
    return out


def member_pairs(db, aw):
    """Every (attacker_member, defender_member) war pair."""
    s = sides(db, aw)
    return [(a, d) for a in s["attacker"] for d in s["defender"]
            if a != d]


def relation(db, a_id, b_id):
    """(alliance_war, side_of_a) when a/b are opposite members of
    an ongoing pact war, else None. This is the member-vs-member
    war relation: pact war means war with every enemy member."""
    a_id, b_id = str(a_id), str(b_id)
    if a_id == b_id:
        return None
    for aw in active_alliance_wars(db):
        s = sides(db, aw)
        if a_id in s["attacker"] and b_id in s["defender"]:
            return aw, "attacker"
        if a_id in s["defender"] and b_id in s["attacker"]:
            return aw, "defender"
    return None


def at_war(db, a_id, b_id):
    return relation(db, a_id, b_id) is not None


def same_side(db, a_id, b_id):
    a_id, b_id = str(a_id), str(b_id)
    for aw in active_alliance_wars(db):
        s = sides(db, aw)
        if (a_id in s["attacker"] and b_id in s["attacker"]) or \
                (a_id in s["defender"] and b_id in s["defender"]):
            return True
    return False


def enemy_member_ids(db, user_id):
    """Every enemy-pact member user_id is at war with (all pact
    wars), leaders included, de-duplicated."""
    user_id = str(user_id)
    out = []
    for aw in active_alliance_wars(db):
        s = sides(db, aw)
        for side, enemy in (("attacker", "defender"),
                            ("defender", "attacker")):
            if user_id in s[side]:
                for m in s[enemy]:
                    if m != user_id and m not in out:
                        out.append(m)
    return out


def all_member_pairs(db):
    """Set of frozenset pairs for every ongoing pact war."""
    pairs = set()
    for aw in active_alliance_wars(db):
        for a, d in member_pairs(db, aw):
            pairs.add(frozenset((a, d)))
    return pairs


def truce_all_pairs(db, aw, now=None):
    """Record the post-peace truce for EVERY cross-pact pair.
    Returns how many pairs were truced."""
    from bot import bot_diplomacy as _bd
    count = 0
    for a, d in member_pairs(db, aw):
        try:
            _bd.record_truce(db, a, d, now=now)
            count += 1
        except Exception:
            logger.exception("alliance peace truce failed %s/%s",
                             a, d)
    return count


def shared_score(db, aw):
    """(attacker_points, defender_points, war) — sum of war_score
    points over each side's members (principals + co-belligerents
    record points under their own uid on the principal war doc)."""
    war = None
    try:
        snap = db.client.collection("wars").document(
            str(aw.get("war_id"))).get()
        if snap.exists:
            war = snap.to_dict() or {}
            war["id"] = snap.id
    except Exception:
        logger.exception("alliance war score read failed")
    points = ((war or {}).get("war_score") or {}).get("points") or {}
    # sides() = stored members + CURRENT pact members, so a
    # mid-war joiner's captures/battles count in the shared
    # score (stored lists alone dropped their points).
    s = sides(db, aw)
    atk = sum(_int(points.get(str(m))) for m in s["attacker"])
    dfn = sum(_int(points.get(str(m))) for m in s["defender"])
    return atk, dfn, war


# ---- declare -------------------------------------------------------------

def _auto_join(db, war_id, pact, enemy_pact):
    """Join EVERY non-leader member to their leader's coalition.

    Pact war is war with every enemy member, so nobody is skipped:
    no border, a bilateral alliance with an enemy, or being an
    enemy's puppet does not exempt a pact member (the hostile
    guard lets the pact-war relation override ally/truce blocks).
    Returns (joined_ids, skipped[(uid, reason)]) — skipped only
    for genuine failures (e.g. already principal of the war)."""
    from bot import coalition as _coal
    leader = str(pact.get("leader_id"))
    joined, skipped = [], []
    eligible = [str(m) for m in pact.get("members") or []
                if str(m) != leader]
    # One batched transaction for the whole pact pile-in instead
    # of a join transaction + war-name rescan per member. Force:
    # the border precheck must not keep a pact member out of
    # their own pact's war.
    results = _coal.join_coalition_many(
        db, [(m, war_id, leader) for m in eligible], force=True)
    for member, result in zip(eligible, results):
        if result.get("status") == "ok":
            joined.append(member)
        elif result.get("reason") == "already_in":
            joined.append(member)  # already fighting on this side
        else:
            skipped.append((member, result.get("reason") or "failed"))
    return joined, skipped


def declare_alliance_war(db, attacker_pact, defender_pact):
    """Leader-vs-leader principal war + both pacts pile in.

    If the leaders are already at war, the alliance war attaches to
    that war (it was already justified). Otherwise the attacking
    leader needs a READY justification vs the defending leader —
    same rule as .declare, consumed the same way.

    Returns {status: ok|error, reason, alliance_war, war, joined,
    skipped, attached}. Reasons: same_pact, justification_none,
    justification_pending (+seconds), justification_expired,
    already_alliance_war, declare_failed."""
    atk_leader = str(attacker_pact.get("leader_id"))
    def_leader = str(defender_pact.get("leader_id"))
    if str(attacker_pact.get("id")) == str(defender_pact.get("id")):
        return {"status": "error", "reason": "same_pact"}
    for pact in (attacker_pact, defender_pact):
        existing = alliance_war_for_pact(db, pact.get("id"))
        if existing:
            return {"status": "error",
                    "reason": "already_alliance_war",
                    "alliance_war": existing,
                    "pact_name": pact.get("name")}
    war = _principal_war(db, atk_leader, def_leader)
    attached = war is not None
    if war is None:
        # Same guards .declare enforces — no truce-breaking, no
        # declaring on your ally/puppet/overlord via the pact door.
        atk_civ = db.get_civilization(atk_leader) or {}
        def_civ = db.get_civilization(def_leader) or {}
        if str(atk_civ.get("puppet_of") or "") == def_leader or \
                str(def_civ.get("puppet_of") or "") == atk_leader:
            return {"status": "error", "reason": "puppet"}
        from bot import coalition as _coal
        if def_leader in _coal.alliance_member_ids(db, atk_leader):
            return {"status": "error", "reason": "allied"}
        try:
            from bot import bot_diplomacy as _bd
            if _bd.truce_active(atk_civ, def_civ) or \
                    db.get_active_ceasefire(atk_leader, def_leader):
                return {"status": "error", "reason": "truce"}
        except Exception:
            logger.exception("alliance war truce check failed")
        from bot import war_goals as _wg
        civ = db.get_civilization(atk_leader) or {}
        state, entry, left = _wg.justification_status(civ, def_leader)
        if state != "ready":
            return {"status": "error",
                    "reason": f"justification_{state}",
                    "seconds": left}
        goal = (entry or {}).get("goal") or "conquest"
        war_id = db.declare_war(atk_leader, def_leader, "declared")
        if not war_id:
            return {"status": "error", "reason": "declare_failed"}
        just = dict(civ.get("war_justifications") or {})
        # Tombstone, not pop: dict updates deep-merge in the Turso
        # shim, so a popped key would resurrect as still-ready.
        just[def_leader] = {"goal": goal,
                            "expires_at": "1970-01-01T00:00:00+00:00"}
        db.update_civilization(
            atk_leader, {"war_justifications": just})
        try:
            db.client.collection("wars").document(str(war_id)).update(
                {"war_goal": goal})
        except Exception:
            logger.exception("alliance war goal stamp failed")
        war = {"id": str(war_id), "attacker_id": atk_leader,
               "defender_id": def_leader, "result": "ongoing",
               "war_goal": goal}
    # Sides follow the principal war's attacker/defender (attached
    # wars may have the defending pact's leader as attacker).
    if str(war.get("attacker_id")) == atk_leader:
        atk_pact, def_pact = attacker_pact, defender_pact
    else:
        atk_pact, def_pact = defender_pact, attacker_pact
    aw = {
        "war_id": str(war["id"]),
        "attacker_pact_id": str(atk_pact.get("id")),
        "attacker_pact_name": atk_pact.get("name"),
        "attacker_leader_id": str(atk_pact.get("leader_id")),
        "attacker_members": [str(m)
                             for m in atk_pact.get("members") or []],
        "defender_pact_id": str(def_pact.get("id")),
        "defender_pact_name": def_pact.get("name"),
        "defender_leader_id": str(def_pact.get("leader_id")),
        "defender_members": [str(m)
                             for m in def_pact.get("members") or []],
        "status": "ongoing",
        "declared_at": _now_iso(),
        "ended_at": None,
        "call_to_arms": {},
        "log": [],
    }
    db.client.collection(COLLECTION).document(
        str(war["id"])).set(aw)
    aw["id"] = str(war["id"])
    joined, skipped = [], []
    for pact, enemy in ((atk_pact, def_pact), (def_pact, atk_pact)):
        j, s = _auto_join(db, war["id"], pact, enemy)
        joined.extend(j)
        skipped.extend(s)
    from bot import war_theatre as _theatre
    append_war_log(
        db, war["id"], "declaration",
        _theatre.headline(
            "declaration", atk=atk_pact.get("name"),
            dfn=def_pact.get("name"), seed=f"declare:{war['id']}"),
        actor_id=atk_leader)
    for uid in joined:
        civ = db.get_civilization(uid) or {}
        append_war_log(
            db, war["id"], "join",
            _theatre.headline(
                "join", nation=civ.get("name") or uid,
                seed=f"join:{war['id']}:{uid}"),
            actor_id=uid)
    # Stamp the war doc so .wars/warpreview can tag it, with the
    # full member lists: every member is at war with every enemy
    # member, and surfaces reading only the war doc see that.
    try:
        db.client.collection("wars").document(str(war["id"])).update(
            {"alliance_war": {
                "attacker_pact": atk_pact.get("name"),
                "defender_pact": def_pact.get("name"),
                "attacker_members": aw["attacker_members"],
                "defender_members": aw["defender_members"],
                "member_pairs": [[a, d] for a, d in
                                 member_pairs(db, aw)]}})
    except Exception:
        logger.exception("alliance war stamp failed")
    return {"status": "ok", "alliance_war": aw, "war": war,
            "joined": joined, "skipped": skipped,
            "attached": attached}


# ---- coalition peace -----------------------------------------------------

def peace_terms(db, aw, offerer_pact):
    """Terms priced from the shared score, from the offerer's side.
    Returns {kind: white|tribute|offer, amount, lead, atk, dfn}
    where lead is the offerer side's shared-score lead."""
    from bot import war_score as _ws
    atk, dfn, _war = shared_score(db, aw)
    side = side_of(aw, offerer_pact.get("id"))
    lead = (atk - dfn) if side == "attacker" else (dfn - atk)
    offerer_points = atk if side == "attacker" else dfn
    enemy_points = dfn if side == "attacker" else atk
    if lead >= PEACE_LEAD:
        enemy_leader = aw.get("defender_leader_id") \
            if side == "attacker" else aw.get("attacker_leader_id")
        gold = _int(((db.get_civilization(str(enemy_leader)) or {})
                     .get("resources") or {}).get("gold"))
        return {"kind": "tribute",
                "amount": _ws.suggested_tribute(lead, gold),
                "lead": lead, "atk": atk, "dfn": dfn,
                "offerer_points": offerer_points,
                "enemy_points": enemy_points}
    if lead <= -PEACE_LEAD:
        offerer_leader = str(offerer_pact.get("leader_id"))
        gold = _int(((db.get_civilization(offerer_leader) or {})
                     .get("resources") or {}).get("gold"))
        amount = min(_ws.GOODWILL_MAX,
                     _ws.suggested_tribute(-lead, gold))
        return {"kind": "offer", "amount": amount,
                "lead": lead, "atk": atk, "dfn": dfn,
                "offerer_points": offerer_points,
                "enemy_points": enemy_points}
    return {"kind": "white", "amount": 0,
            "lead": lead, "atk": atk, "dfn": dfn,
                "offerer_points": offerer_points,
                "enemy_points": enemy_points}


def offer_alliance_peace(db, offerer_pact):
    """Create the peace offer leader-to-leader via war_score (caps,
    duplicate guard, principal check all inherited). Returns the
    war_score result plus terms/alliance_war/enemy_leader_id."""
    from bot import war_score as _ws
    aw = alliance_war_for_pact(db, offerer_pact.get("id"))
    if not aw:
        return {"status": "error", "reason": "no_alliance_war"}
    side = side_of(aw, offerer_pact.get("id"))
    enemy_leader = str(aw.get("defender_leader_id")
                       if side == "attacker"
                       else aw.get("attacker_leader_id"))
    terms = peace_terms(db, aw, offerer_pact)
    result = _ws.create_peace_offer(
        db, str(offerer_pact.get("leader_id")), enemy_leader,
        terms["kind"], terms["amount"])
    result.update(terms=terms, alliance_war=aw,
                   enemy_leader_id=enemy_leader)
    return result


def pending_alliance_peace(db, pact):
    """Pending peace offer addressed to this pact's leader from the
    enemy leader, or None."""
    from bot import war_score as _ws
    aw = alliance_war_for_pact(db, pact.get("id"))
    if not aw:
        return None, None
    side = side_of(aw, pact.get("id"))
    enemy_leader = str(aw.get("defender_leader_id")
                       if side == "attacker"
                       else aw.get("attacker_leader_id"))
    for offer in _ws.pending_offers_for(
            db, str(pact.get("leader_id"))):
        if str(offer.get("offerer_id")) == enemy_leader and \
                str(offer.get("receiver_id")) == \
                str(pact.get("leader_id")):
            return aw, offer
    return aw, None


def decide_alliance_peace(db, pact, accept):
    """Enemy leader answers. Accept runs the existing peace
    transaction + truce and ends the alliance war."""
    aw, offer = pending_alliance_peace(db, pact)
    if not aw:
        return {"status": "error", "reason": "no_alliance_war"}
    if not offer:
        return {"status": "error", "reason": "no_offer",
                "alliance_war": aw}
    leader = str(pact.get("leader_id"))
    if accept:
        from bot.bot_diplomacy import accept_bot_peace_offer
        result = accept_bot_peace_offer(db, offer["id"], leader)
    else:
        from bot import war_score as _ws
        result = _ws.decline_peace_offer(db, offer["id"], leader)
    if result.get("status") == "accepted":
        # Peace ends the war for EVERY member pair and truces
        # them all (3h), not just the two leaders — done inside
        # accept_bot_peace_offer; belt-and-braces if it missed.
        if not result.get("truced_pairs"):
            result["truced_pairs"] = truce_all_pairs(db, aw)
        try:
            db.client.collection(COLLECTION).document(
                str(aw["war_id"])).update(
                    {"status": "ended", "ended_at": _now_iso()})
        except Exception:
            logger.exception("alliance war end stamp failed")
        from bot import war_theatre as _theatre
        append_war_log(
            db, aw["war_id"], "peace",
            _theatre.headline(
                "peace", atk=aw.get("attacker_pact_name"),
                dfn=aw.get("defender_pact_name"),
                seed=f"peace:{aw['war_id']}"),
            actor_id=leader)
    result["alliance_war"] = aw
    return result


WAR_REQUEST_COOLDOWN_MINUTES = 10
SUICIDAL_RATIO = 2.5


def bot_leader_war_verdict(db, attacker_pact, defender_pact,
                           requester_id=None, now=None):
    """Bot pact leader instantly judges a human member's
    `.pact war <pact>` request (the leader can't be 'asked' in
    chat). Same numbers as the proactive bot war pass: pact
    strength ratio vs ideology-scaled appetite (≤1.8× base),
    hostile-ideology/grievance appetite bonus, hard suicidal
    cap, 12h per-pact war cooldown, 10-minute request
    anti-spam. Returns dict with approved + the numbers, so
    the command can show its working either way."""
    from datetime import timedelta

    from bot import pacts as _pacts
    from bot.bot_countries import ideology_behaviour
    now = now or datetime.now(timezone.utc)
    leader_id = str(attacker_pact.get("leader_id"))
    leader = db.get_civilization(leader_id) or {}
    verdict = {"approved": False, "reason": "not_bot_leader",
               "leader": leader}
    if not leader.get("is_bot"):
        return verdict

    def _power(pact):
        return sum(_pacts.strength_score(
            db.get_civilization(str(m)) or {})
            for m in pact.get("members") or [])

    own_power = _power(attacker_pact)
    enemy_power = _power(defender_pact)
    ratio = enemy_power / max(1, own_power)
    aggression = ideology_behaviour(leader)["aggression"]
    appetite = _pacts.BOT_ALLIANCE_WAR_MAX_RATIO * min(
        1.3, aggression)
    enemy_leader_id = str(defender_pact.get("leader_id"))
    enemy_leader = db.get_civilization(enemy_leader_id) or {}
    hostile = frozenset((
        str(leader.get("ideology") or ""),
        str(enemy_leader.get("ideology") or ""))) in \
        _pacts._HOSTILE_IDEOLOGIES
    relations = [leader]
    if requester_id:
        relations.append(
            db.get_civilization(str(requester_id)) or {})
    grievance = any(
        int((c.get("relations") or {}).get(enemy_leader_id)
            or 0) <= -2 for c in relations)
    if hostile:
        appetite += 0.3
    if grievance:
        appetite += 0.4
    appetite = min(SUICIDAL_RATIO, appetite)
    verdict.update({
        "own_power": own_power, "enemy_power": enemy_power,
        "ratio": round(ratio, 2), "appetite": round(appetite, 2),
        "aggression": aggression, "hostile_ideology": hostile,
        "grievance": grievance,
        "ideology": leader.get("ideology")})
    last_war = _pacts._parse(
        attacker_pact.get("last_alliance_war_at"))
    if last_war and now - last_war < timedelta(
            hours=_pacts.BOT_ALLIANCE_WAR_COOLDOWN_H):
        left = timedelta(
            hours=_pacts.BOT_ALLIANCE_WAR_COOLDOWN_H) - (
                now - last_war)
        verdict.update(reason="war_cooldown",
                       seconds=int(left.total_seconds()))
        return verdict
    last_req = _pacts._parse(
        attacker_pact.get("last_war_request_at"))
    if last_req and now - last_req < timedelta(
            minutes=WAR_REQUEST_COOLDOWN_MINUTES):
        left = timedelta(
            minutes=WAR_REQUEST_COOLDOWN_MINUTES) - (
                now - last_req)
        verdict.update(reason="request_cooldown",
                       seconds=int(left.total_seconds()))
        return verdict
    if ratio > SUICIDAL_RATIO:
        verdict["reason"] = "suicidal"
        return verdict
    if ratio > appetite:
        verdict["reason"] = "too_strong"
        return verdict
    verdict.update(approved=True, reason="approved")
    return verdict


def stamp_war_request(db, pact, requester_id, now=None):
    """Anti-spam stamp for bot-leader war requests."""
    from bot import pacts as _pacts
    pact["last_war_request_at"] = _pacts._iso(
        now or datetime.now(timezone.utc))
    pact["last_war_request_by"] = str(requester_id)
    _pacts._save(db, pact)


def stamp_alliance_war(db, pact, now=None):
    """12h per-pact alliance-war cooldown stamp (any declarer)."""
    from bot import pacts as _pacts
    pact["last_alliance_war_at"] = _pacts._iso(
        now or datetime.now(timezone.utc))
    _pacts._save(db, pact)


# ---- cleaner sway (espionage vs a bot pact leader) ----------------------
# A human member of a bot-led pact whose war request was declined
# (12h war cooldown / too-strong appetite) can pose as the palace
# cleaner and slip something in the leader's drink. Playful
# in-game espionage: low base risk, success overrides the
# cooldown/appetite decline and declares; the hard suicidal cap
# (>2.5x) still holds — no drink makes a leader suicidal.
CLEANER_BASE_CHANCE = 0.70
CLEANER_MIN_CHANCE, CLEANER_MAX_CHANCE = 0.35, 0.90
CLEANER_SUSPICION_PENALTY = 0.07   # per time caught, capped stack
CLEANER_SUSPICION_CAP = 5
CLEANER_CAUGHT_GOLD = 250
CLEANER_CAUGHT_HAPPINESS = 8
CLEANER_CAUGHT_RELATION = 15


def cleaner_sway_plan(db, attacker_pact, defender_pact,
                      requester_id, now=None):
    """Odds + eligibility for `.pact sneak <rival>`, no writes.

    Returns the bot-leader verdict numbers plus chance/caught
    risk and eligible/reason. Reasons: not_member,
    not_bot_leader (human-led pact), suicidal,
    already_alliance_war, not_declined (leader would approve
    normally — just run .pact war)."""
    import math
    now = now or datetime.now(timezone.utc)
    requester_id = str(requester_id)
    verdict = bot_leader_war_verdict(
        db, attacker_pact, defender_pact, requester_id, now=now)
    plan = dict(verdict)
    plan.update(eligible=False, chance=0.0, caught_risk=1.0,
                suspicion=min(CLEANER_SUSPICION_CAP, _int(
                    attacker_pact.get("cleaner_suspicion"))))
    if requester_id not in [str(m) for m in
                            attacker_pact.get("members") or []]:
        plan["reason"] = "not_member"
        return plan
    if verdict["reason"] == "not_bot_leader":
        plan["reason"] = "not_bot_leader"
        return plan
    if str(attacker_pact.get("leader_id")) == requester_id:
        plan["reason"] = "not_bot_leader"
        return plan
    for pact in (attacker_pact, defender_pact):
        if alliance_war_for_pact(db, pact.get("id")):
            plan["reason"] = "already_alliance_war"
            return plan
    if verdict["ratio"] > SUICIDAL_RATIO:
        plan["reason"] = "suicidal"
        return plan
    if verdict["approved"]:
        plan["reason"] = "not_declined"
        return plan
    leader = verdict.get("leader") or {}
    requester = db.get_civilization(requester_id) or {}
    a_mil = requester.get("military") or {}
    t_mil = leader.get("military") or {}
    spy_term = 0.06 * math.log2(
        (_int(a_mil.get("spies")) + 1)
        / (_int(t_mil.get("spies")) + 1))
    spy_term = max(-0.12, min(0.12, spy_term))
    tech_term = max(-0.08, min(0.08, 0.02 * (
        _int(a_mil.get("tech_level"), 1)
        - _int(t_mil.get("tech_level"), 1))))
    tier = str(leader.get("bot_tier") or "medium").lower()
    tier_term = {"easy": 0.0, "medium": -0.05,
                 "hard": -0.10}.get(tier, -0.05)
    chance = (CLEANER_BASE_CHANCE + spy_term + tech_term
              + tier_term
              - CLEANER_SUSPICION_PENALTY * plan["suspicion"])
    try:
        from bot import espionage as _esp
        if _esp.counterintel_active(leader, now):
            chance -= 0.10
    except Exception:
        logger.exception("cleaner counterintel check failed")
    chance = max(CLEANER_MIN_CHANCE,
                 min(CLEANER_MAX_CHANCE, chance))
    plan.update(eligible=True, reason=verdict["reason"],
                chance=round(chance, 3),
                caught_risk=round(1 - chance, 3),
                spy_term=round(spy_term, 3),
                tech_term=round(tech_term, 3),
                tier=tier)
    return plan


def attempt_cleaner_sway(db, attacker_pact, defender_pact,
                         requester_id, rng=None, now=None):
    """Roll the cleaner sway. Success declares the alliance war
    (cooldown/appetite overridden); caught applies penalties and
    raises leader suspicion. No attempt cooldown — retrying
    immediately is allowed, but each time caught stacks
    suspicion (-7% odds each, capped). Returns plan + outcome:
    declared|caught|blocked|declare_failed."""
    import random as _random

    from bot import pacts as _pacts
    now = now or datetime.now(timezone.utc)
    requester_id = str(requester_id)
    plan = cleaner_sway_plan(db, attacker_pact, defender_pact,
                             requester_id, now=now)
    if not plan["eligible"]:
        plan["outcome"] = "blocked"
        return plan
    roll = (rng or _random).random()
    plan["roll"] = round(roll, 3)
    if roll < plan["chance"]:
        result = bot_declare_alliance_war(
            db, attacker_pact, defender_pact)
        plan["declare"] = result
        if result.get("status") == "ok":
            stamp_alliance_war(db, attacker_pact, now=now)
            plan["outcome"] = "declared"
        else:
            plan["outcome"] = "declare_failed"
        return plan
    # Caught red-handed with the mop bucket.
    suspicion = min(CLEANER_SUSPICION_CAP,
                    plan["suspicion"] + 1)
    attacker_pact["cleaner_suspicion"] = suspicion
    _pacts._save(db, attacker_pact)
    requester = db.get_civilization(requester_id) or {}
    resources = dict(requester.get("resources") or {})
    gold_fine = min(CLEANER_CAUGHT_GOLD,
                    _int(resources.get("gold")))
    resources["gold"] = _int(resources.get("gold")) - gold_fine
    population = dict(requester.get("population") or {})
    population["happiness"] = max(
        0, _int(population.get("happiness"), 50)
        - CLEANER_CAUGHT_HAPPINESS)
    db.update_civilization(requester_id, {
        "resources": resources, "population": population})
    leader_id = str(attacker_pact.get("leader_id"))
    leader = db.get_civilization(leader_id) or {}
    relations = dict(leader.get("relations") or {})
    relations[requester_id] = _int(
        relations.get(requester_id)) - CLEANER_CAUGHT_RELATION
    db.update_civilization(leader_id, {"relations": relations})
    plan.update(outcome="caught", suspicion=suspicion,
                penalty={"gold": gold_fine,
                         "happiness": CLEANER_CAUGHT_HAPPINESS,
                         "relation": CLEANER_CAUGHT_RELATION})
    return plan


def bot_declare_alliance_war(db, attacker_pact, defender_pact,
                             goal="conquest"):
    """Declare path for a BOT pact leader (bot.ai_agents).

    Players must run .justify themselves; a bot leader instead gets
    its justification seeded ready here (its 10-minute deliberation
    is the justify timer), then the exact same
    declare_alliance_war machinery runs — truce/ally/puppet guards,
    coalition auto-join, shared score, war log. A justification
    already pending is respected (returns justification_pending so
    the agent retries next tick); an already-ready one is used
    as-is. Refuses non-bot leaders so this can never become a
    player justify bypass.

    Returns declare_alliance_war's result dict, plus
    bot_declared=True on success. Reasons add: not_bot_leader,
    bad_goal. After success, call the player members with
    bot.ally_calls.build_call_to_arms / send_call_to_arms
    (bot.commands.war_depth) using result["joined"]."""
    from datetime import timedelta

    from bot import war_goals as _wg
    if goal not in _wg.GOALS:
        return {"status": "error", "reason": "bad_goal"}
    atk_leader = str(attacker_pact.get("leader_id"))
    def_leader = str(defender_pact.get("leader_id"))
    atk_civ = db.get_civilization(atk_leader) or {}
    if not atk_civ.get("is_bot"):
        return {"status": "error", "reason": "not_bot_leader"}
    state, _entry, left = _wg.justification_status(
        atk_civ, def_leader)
    if state == "pending":
        return {"status": "error",
                "reason": "justification_pending", "seconds": left}
    if state != "ready":
        now = datetime.now(timezone.utc)
        just = dict(atk_civ.get("war_justifications") or {})
        just[def_leader] = {
            "goal": goal,
            "created_at": (now - timedelta(
                seconds=_wg.JUSTIFY_SECONDS)).isoformat(),
            "ready_at": now.isoformat(),
            "expires_at": (now + timedelta(
                minutes=_wg.JUSTIFY_EXPIRY_MINUTES)).isoformat(),
        }
        db.update_civilization(
            atk_leader, {"war_justifications": just})
    result = declare_alliance_war(db, attacker_pact, defender_pact)
    if result.get("status") == "ok":
        result["bot_declared"] = True
    return result
