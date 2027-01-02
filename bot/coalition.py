"""Coalitions: allies joining an existing war as co-belligerents.

Data model found in the existing code (2026-12-27):
  * Wars are pairwise docs in ``wars``: {attacker_id, defender_id,
    war_type, declared_at, ended_at, result: "ongoing"|"peace"|...}
    plus a ``war_score`` block written by bot/war_score.py
    ({points: {uid: int}, battles, losses_inflicted,
    territories_taken, last_battle}).
  * Alliances are docs in ``alliances``: {name, leader_id, members[]}
    — ``.ally @player <name>`` creates a 2-member alliance, so
    ".ally partners" and "alliance members" are the same thing.
  * Unions live on the civ doc: civ["union"] = {id, name, members[]}
    and share one economy/military.
  * Ceasefires are docs in ``ceasefires``: {civ_a, civ_b, expires_at}.

Coalition storage (additive, new collection ``coalitions``, wiped by
Database.full_reset): one doc per (war, side), id ``"<war_id>_<principal_id>"``::

    {war_id, side_principal_id, enemy_principal_id,
     members: [co-belligerent uids, NOT incl. the principal],
     formed_by, formed_at, updated_at,
     status: "active"|"dissolved", dissolved_at, dissolve_reason,
     events: [{at, kind: formed|joined|left, user_id}]}

Rules:
  * You may join the war of an ally (alliance member or union partner)
    on their side, against their enemy. The enemy's allies may form a
    counter-coalition on the other side of the same war.
  * Members are co-belligerents: hostile commands work against the
    enemy side (principal + their coalition), never against your own
    side, and battles feed the war's score (bot/war_score.py resolves
    coalition participants to the war doc).
  * Coordination buff: +5% attack power per participant on your side
    beyond the principal, capped at +20% (side of 2 = +5%, 5+ = +20%).
    Applies to .attack; shown in the battle message. Wonders stack to
    +55%, so this is meaningful but not dominant.
  * Joining is the joiner's own choice (confirm-with-numbers button in
    the command layer); the ally does not approve help — smoothness
    first, and the enemy is notified so it is never a stealth pile-on.
  * Leaving = separate peace: confirm button, -10 happiness (same as
    breaking an alliance), 24h before you may rejoin the same war.
    You keep your own separate wars, if any.
  * When the war ends the coalition dissolves automatically
    (Database.end_war + war_score peace transaction mark it; reads
    also lazily dissolve coalitions whose war is no longer ongoing,
    covering every other peace path).

All functions are synchronous; async callers use asyncio.to_thread.
"""
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "coalitions"
BUFF_PER_MEMBER = 0.05
BUFF_CAP = 0.20
LEAVE_HAPPINESS_COST = 10
REJOIN_COOLDOWN_HOURS = 24


def _now():
    return datetime.now(timezone.utc)


def _now_iso():
    return _now().isoformat()


def _parse_iso(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def coalition_id(war_id, principal_id):
    return f"{war_id}_{principal_id}"


def buff_for_side_size(participants):
    """Coordination buff fraction for a side with N participants
    (principal + coalition members). 1 -> 0, 2 -> 5%, 5+ -> 20%."""
    extra = max(0, int(participants) - 1)
    return min(BUFF_CAP, BUFF_PER_MEMBER * extra)


# ---- ally graph ---------------------------------------------------------

def union_members(civ, own_id):
    members = [str(m) for m in
               ((civ or {}).get("union") or {}).get("members") or []]
    return members if len(members) >= 2 and str(own_id) in members \
        else [str(own_id)]


def alliance_member_ids(db, user_id):
    """Everyone sharing an alliance doc with user_id (excl. self)."""
    user_id = str(user_id)
    allies = set()
    try:
        for doc in db.client.collection("alliances").where(
                "members", "array_contains", user_id).stream():
            for member in (doc.to_dict() or {}).get("members") or []:
                if str(member) != user_id:
                    allies.add(str(member))
    except Exception:
        logger.exception("alliance scan failed for %s", user_id)
    return allies


def alliances_for(db, user_id):
    """Every alliance/pact doc containing user_id (bilateral pacts
    and group alliances alike), each as dict with id."""
    user_id = str(user_id)
    out = []
    try:
        for doc in db.client.collection("alliances").where(
                "members", "array_contains", user_id).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("alliances scan failed for %s", user_id)
    return out


def ally_ids(db, user_id, civ=None):
    """Members of ALL your alliances/pacts + union partners
    (excl. self) — multiple bilateral alliances union together."""
    user_id = str(user_id)
    allies = alliance_member_ids(db, user_id)
    try:
        from bot import pacts as _pacts
        allies |= _pacts.pact_member_ids(db, user_id)
    except Exception:
        logger.exception("pact ally scan failed for %s", user_id)
    if civ is None:
        try:
            civ = db.get_civilization(user_id)
        except Exception:
            civ = None
    for member in union_members(civ, user_id):
        if member != user_id:
            allies.add(member)
    return allies


def are_allies(db, user_a, user_b, civ_a=None):
    return str(user_b) in ally_ids(db, user_a, civ_a)


# ---- coalition reads ----------------------------------------------------

def _all_coalitions(db):
    out = []
    try:
        for doc in db.client.collection(COLLECTION).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("coalition scan failed")
    return out


def _ongoing_war_ids(db):
    ids = set()
    try:
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            ids.add(doc.id)
    except Exception:
        logger.exception("ongoing war scan failed")
    return ids


def active_coalitions(db, war_id=None):
    """Active coalitions whose war is still ongoing.

    Lazily dissolves (and persists) coalitions whose war has ended,
    so every peace path — including ones that never call end_war —
    ends coalitions too."""
    ongoing = _ongoing_war_ids(db)
    active = []
    for coal in _all_coalitions(db):
        if coal.get("status") != "active":
            continue
        if war_id is not None and str(coal.get("war_id")) != str(war_id):
            continue
        if str(coal.get("war_id")) not in ongoing:
            dissolve_coalition(db, coal["id"], "war_ended")
            continue
        active.append(coal)
    return active


def coalition_for(db, war_id, principal_id):
    for coal in active_coalitions(db, war_id):
        if str(coal.get("side_principal_id")) == str(principal_id):
            return coal
    return None


def coalitions_for_user(db, user_id):
    """Active coalitions the user has joined (as co-belligerent)."""
    user_id = str(user_id)
    return [c for c in active_coalitions(db)
            if user_id in [str(m) for m in c.get("members") or []]]


def war_sides(war, coalitions):
    """{principal_id: [principal, *members]} for both sides."""
    sides = {}
    for principal in (str(war.get("attacker_id")),
                      str(war.get("defender_id"))):
        members = []
        for coal in coalitions or []:
            if str(coal.get("war_id")) == str(war.get("id")) and \
                    str(coal.get("side_principal_id")) == principal:
                members = [str(m) for m in coal.get("members") or []]
        sides[principal] = [principal] + [m for m in members
                                          if m != principal]
    return sides


def side_principal(war, coalitions, user_id):
    """Principal id of the side user_id fights on, or None."""
    user_id = str(user_id)
    for principal, participants in war_sides(war, coalitions).items():
        if user_id in participants:
            return principal
    return None


def _ongoing_wars(db):
    wars = []
    try:
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            wars.append(data)
    except Exception:
        logger.exception("ongoing war scan failed")
    wars.sort(key=lambda w: w.get("declared_at") or "")
    return wars


def war_between(db, user_a, user_b):
    """Ongoing war where a and b are on OPPOSITE sides (counting
    coalition membership), or None. Returns (war, coalitions).

    Pact wars count member-vs-member: every member of one pact is
    at war with every member of the enemy pact, resolved from the
    alliance-war doc even if a coalition join never landed (wars
    declared before all-members auto-join, mid-war pact joiners)."""
    user_a, user_b = str(user_a), str(user_b)
    coalitions = active_coalitions(db)
    wars = _ongoing_wars(db)
    for war in wars:
        side_a = side_principal(war, coalitions, user_a)
        side_b = side_principal(war, coalitions, user_b)
        if side_a and side_b and side_a != side_b:
            return war, coalitions
    try:
        from bot import alliance_wars as _aw
        found = _aw.relation(db, user_a, user_b)
        if found:
            aw, _side = found
            for war in wars:
                if str(war.get("id")) == str(aw.get("war_id")):
                    return war, coalitions
    except Exception:
        logger.exception("alliance war relation check failed")
    return None


def same_side(db, user_a, user_b):
    """True when a and b fight on the same side of some ongoing war
    (principal + coalition, or two coalition members)."""
    user_a, user_b = str(user_a), str(user_b)
    if user_a == user_b:
        return True
    coalitions = active_coalitions(db)
    for war in _ongoing_wars(db):
        side_a = side_principal(war, coalitions, user_a)
        if side_a and side_a == side_principal(war, coalitions, user_b):
            return True
    try:
        from bot import alliance_wars as _aw
        return _aw.same_side(db, user_a, user_b)
    except Exception:
        logger.exception("alliance same-side check failed")
        return False


def coordination_buff(db, user_id, enemy_id):
    """(buff_fraction, coalition_or_None) for user attacking enemy.

    Only counts when they are opposite sides of an ongoing war and the
    user's side has coalition members."""
    found = war_between(db, user_id, enemy_id)
    if not found:
        return 0.0, None
    war, coalitions = found
    principal = side_principal(war, coalitions, user_id)
    participants = war_sides(war, coalitions).get(principal, [])
    coal = next((c for c in coalitions
                 if str(c.get("war_id")) == str(war.get("id"))
                 and str(c.get("side_principal_id")) == principal), None)
    return buff_for_side_size(len(participants)), coal


# ---- join / leave / dissolve -------------------------------------------

def _territories(db, user_id):
    try:
        provinces = db.get_player_territories(str(user_id)) or []
    except Exception:
        provinces = []
    if provinces:
        return list(provinces)
    try:
        civ = db.get_civilization(str(user_id)) or {}
    except Exception:
        civ = {}
    return list(civ.get("owned_territories") or [])


def can_join_border(db, user_id, ally_id, enemy_id):
    """Coalition reachability: you border the enemy, or your ally
    does (you join their front; your own attacks still need your
    border). Returns (ok, you_border)."""
    from bot import adjacency
    enemy_land = _territories(db, enemy_id)
    if not enemy_land:
        return True, False  # legacy war, no land data: don't block
    you = adjacency.land_borders(_territories(db, user_id), enemy_land)
    if you:
        return True, True
    # A port reaches any enemy anywhere (expedition fleet).
    def _has_port(uid):
        try:
            civ = db.get_civilization(str(uid)) or {}
        except Exception:
            civ = {}
        return bool(civ.get("has_port"))
    if _has_port(user_id):
        return True, True
    # Naval reach counts too (expedition wars: Italy vs Egypt has
    # no land border, but a navy makes the front real).
    def _naval(uid):
        try:
            civ = db.get_civilization(str(uid)) or {}
        except Exception:
            civ = {}
        return bool((civ.get("navy_ships") or 0) > 0
                    and adjacency.sea_borders(
                        _territories(db, uid), enemy_land))
    if _naval(user_id):
        return True, True
    ally = adjacency.land_borders(_territories(db, ally_id), enemy_land)
    return ally or _naval(ally_id) or _has_port(ally_id), False


def joinable_wars(db, user_id, civ=None):
    """Wars of the user's allies that the user could join.

    Returns [{war, ally_id, enemy_id, coalition, side_size}] for every
    ongoing war where an ally is a principal, the user is not already
    a participant on either side, and the enemy is not the user's
    ally/union partner. Ceasefire checks stay in the command layer
    (it has the friendly-message context)."""
    user_id = str(user_id)
    allies = ally_ids(db, user_id, civ)
    if not allies:
        return []
    coalitions = active_coalitions(db)
    out = []
    for war in _ongoing_wars(db):
        if war.get("war_type") == "civil" or \
                str(war.get("defender_id") or "").startswith("rebels:"):
            continue  # nobody piles into a civil war
        sides = war_sides(war, coalitions)
        participants = [uid for side in sides.values() for uid in side]
        if user_id in participants:
            continue
        for principal, side in sides.items():
            if principal not in allies:
                continue
            enemy = (str(war.get("defender_id"))
                     if principal == str(war.get("attacker_id"))
                     else str(war.get("attacker_id")))
            if enemy in allies:
                continue  # never make someone fight their own ally
            border_ok, you_border = can_join_border(
                db, user_id, principal, enemy)
            if not border_ok:
                continue  # neither you nor ally borders the enemy
            coal = next((c for c in coalitions
                         if str(c.get("war_id")) == str(war.get("id"))
                         and str(c.get("side_principal_id")) == principal),
                        None)
            out.append({"war": war, "ally_id": principal,
                        "enemy_id": enemy, "coalition": coal,
                        "side_size": len(side),
                        "enemy_side_size": len(sides.get(enemy, [enemy]))})
    return out


def _join_border_precheck(db, user_id, war_id, principal_id):
    """Border/civil precheck for a join; error dict or None."""
    try:
        _pre = db.client.collection("wars").document(
            str(war_id)).get()
        if _pre.exists:
            _w = _pre.to_dict() or {}
            if _w.get("war_type") == "civil" or str(
                    _w.get("defender_id") or "").startswith("rebels:"):
                return {"status": "error", "reason": "civil_war"}
            _enemy = (str(_w.get("defender_id"))
                      if principal_id == str(_w.get("attacker_id"))
                      else str(_w.get("attacker_id")))
            _ok, _you = can_join_border(db, user_id, principal_id,
                                        _enemy)
            if not _ok:
                return {"status": "error", "reason": "no_border"}
    except Exception:
        logger.exception("coalition border check failed")
    return None


def _join_in_txn(db, txn, user_id, war_id, principal_id):
    """One join inside an open transaction (see join_coalition)."""
    war_ref = db.client.collection("wars").document(str(war_id))
    coal_ref = db.client.collection(COLLECTION).document(
        coalition_id(war_id, principal_id))
    war_doc = war_ref.get(transaction=txn)
    if not war_doc.exists or \
            (war_doc.to_dict() or {}).get("result") != "ongoing":
        return {"status": "error", "reason": "war_over"}
    war = war_doc.to_dict() or {}
    war["id"] = str(war_id)
    if war.get("war_type") == "civil" or str(
            war.get("defender_id") or "").startswith("rebels:"):
        return {"status": "error", "reason": "civil_war"}
    principals = {str(war.get("attacker_id")),
                  str(war.get("defender_id"))}
    if principal_id not in principals:
        return {"status": "error", "reason": "not_a_side"}
    enemy = (principals - {principal_id}).pop()
    if user_id in principals:
        return {"status": "error", "reason": "already_principal"}
    # Already in this war on either side? (Direct doc reads only —
    # no collection scans or lazy-dissolve writes inside the txn.
    # In a batched join these reads see earlier joins' pending
    # writes, so duplicate/opposite-side joins still reject.)
    for side in principals:
        other_ref = db.client.collection(COLLECTION).document(
            coalition_id(war_id, side))
        other = other_ref.get(transaction=txn)
        if other.exists:
            data = other.to_dict() or {}
            if data.get("status") == "active" and user_id in [
                    str(m) for m in data.get("members") or []]:
                return {"status": "error", "reason": "already_in",
                        "coalition": dict(data, id=other_ref.id)}
    coal_doc = coal_ref.get(transaction=txn)
    now = _now_iso()
    if coal_doc.exists:
        coal = coal_doc.to_dict() or {}
        if coal.get("status") == "active":
            members = [str(m) for m in coal.get("members") or []]
            left_at = _parse_iso(
                (coal.get("left_at") or {}).get(user_id))
            if left_at and _now() - left_at < timedelta(
                    hours=REJOIN_COOLDOWN_HOURS):
                return {"status": "error", "reason": "rejoin_cooldown",
                        "coalition": dict(coal, id=coal_ref.id)}
            if user_id not in members:
                members.append(user_id)
            events = list(coal.get("events") or []) + [
                {"at": now, "kind": "joined", "user_id": user_id}]
            txn.update(coal_ref, {"members": members,
                                  "events": events[-50:],
                                  "updated_at": now})
            coal.update(members=members, events=events[-50:],
                        updated_at=now, id=coal_ref.id)
            return {"status": "ok", "coalition": coal,
                    "created": False, "enemy_id": enemy}
        # Dissolved because everyone left: rejoin cooldown still
        # applies, then start fresh below.
        left_at = _parse_iso(
            (coal.get("left_at") or {}).get(user_id))
        if left_at and _now() - left_at < timedelta(
                hours=REJOIN_COOLDOWN_HOURS):
            return {"status": "error", "reason": "rejoin_cooldown",
                    "coalition": dict(coal, id=coal_ref.id)}
    coal = {
        "war_id": str(war_id),
        "side_principal_id": principal_id,
        "enemy_principal_id": enemy,
        "members": [user_id],
        "formed_by": user_id,
        "formed_at": now,
        "updated_at": now,
        "status": "active",
        "dissolved_at": None,
        "dissolve_reason": None,
        "left_at": {},
        "events": [{"at": now, "kind": "formed",
                    "user_id": user_id}],
    }
    txn.set(coal_ref, coal)
    coal["id"] = coal_ref.id
    return {"status": "ok", "coalition": coal, "created": True,
            "enemy_id": enemy}


def _upgrade_war_names(db, results, war_ids):
    """War-name upgrade once per distinct war that gained a member."""
    ok_wars = []
    for result, war_id in zip(results, war_ids):
        if result.get("status") == "ok" and \
                str(war_id) not in ok_wars:
            ok_wars.append(str(war_id))
    if not ok_wars:
        return
    try:
        from bot import war_names
        names = war_names.maybe_upgrade_many(db, ok_wars)
    except Exception:
        logger.exception("war name upgrade on coalition join failed")
        return
    for result, war_id in zip(results, war_ids):
        if result.get("status") == "ok":
            result["war_name"] = names.get(str(war_id))


def join_coalition(db, user_id, war_id, principal_id):
    """Add user_id as co-belligerent on principal's side of war_id.

    Re-validates inside the transaction (war still ongoing, not
    already a participant, rejoin cooldown after leaving). Ally
    relationship is checked by the caller (it needs civ context for
    the friendly message) and re-checked here against the alliance
    graph. Returns {status: ok|error, reason, coalition, created}."""
    user_id, principal_id = str(user_id), str(principal_id)
    pre = _join_border_precheck(db, user_id, war_id, principal_id)
    if pre is not None:
        return pre
    try:
        result = db._run_transaction(
            lambda txn: _join_in_txn(db, txn, user_id, war_id,
                                     principal_id))
    except Exception:
        logger.exception("join_coalition failed")
        return {"status": "error", "reason": "failed"}
    _upgrade_war_names(db, [result], [war_id])
    return result


def join_coalition_many(db, joins, force=False):
    """Batched join_coalition for [(user_id, war_id, principal_id)].

    All joins apply sequentially inside ONE transaction, so a tick
    where dozens of bot allies pile into a few wars pays one batched
    write pipeline instead of one transaction (plus one war-name
    rescan) per ally. Same per-join validation and result dicts,
    aligned with ``joins``; war names upgrade once per war.
    ``force`` skips the border precheck (pact-war auto-join: every
    pact member is in, border or not); civil-war and duplicate
    validation inside the transaction still applies."""
    joins = [(str(u), w, str(p)) for u, w, p in joins]
    results = [None] * len(joins)
    pending = []
    for i, (user_id, war_id, principal_id) in enumerate(joins):
        pre = None if force else _join_border_precheck(
            db, user_id, war_id, principal_id)
        if pre is not None:
            results[i] = pre
        else:
            pending.append(i)
    if pending:
        def _txn(txn):
            return {i: _join_in_txn(db, txn, *joins[i])
                    for i in pending}
        try:
            applied = db._run_transaction(_txn)
        except Exception:
            logger.exception("join_coalition_many failed")
            applied = {i: {"status": "error", "reason": "failed"}
                       for i in pending}
        for i, result in applied.items():
            results[i] = result
    _upgrade_war_names(db, results, [w for _u, w, _p in joins])
    return results

def leave_coalition(db, user_id, coalition_doc_id=None):
    """Separate peace: remove user from their coalition.

    With no id, leaves their only/latest coalition. Returns
    {status, coalition} — happiness cost is applied by the caller so
    it can go through the civ manager (union mirroring)."""
    user_id = str(user_id)
    mine = coalitions_for_user(db, user_id)
    if coalition_doc_id:
        mine = [c for c in mine if c["id"] == str(coalition_doc_id)]
    if not mine:
        return {"status": "error", "reason": "not_in_coalition"}
    coal = mine[-1]
    ref = db.client.collection(COLLECTION).document(coal["id"])

    def _txn(txn):
        doc = ref.get(transaction=txn)
        if not doc.exists:
            return {"status": "error", "reason": "not_in_coalition"}
        data = doc.to_dict() or {}
        members = [str(m) for m in data.get("members") or []]
        if user_id not in members or data.get("status") != "active":
            return {"status": "error", "reason": "not_in_coalition"}
        members = [m for m in members if m != user_id]
        left_at = dict(data.get("left_at") or {})
        left_at[user_id] = _now_iso()
        events = list(data.get("events") or []) + [
            {"at": _now_iso(), "kind": "left", "user_id": user_id}]
        updates = {"members": members, "left_at": left_at,
                   "events": events[-50:], "updated_at": _now_iso()}
        if not members:
            updates.update(status="dissolved",
                           dissolved_at=_now_iso(),
                           dissolve_reason="empty")
        txn.update(ref, updates)
        data.update(updates)
        data["id"] = coal["id"]
        return {"status": "ok", "coalition": data}

    try:
        return db._run_transaction(_txn)
    except Exception:
        logger.exception("leave_coalition failed")
        return {"status": "error", "reason": "failed"}


def dissolve_coalition(db, coalition_doc_id, reason="war_ended"):
    try:
        ref = db.client.collection(COLLECTION).document(
            str(coalition_doc_id))
        doc = ref.get()
        if not doc.exists or \
                (doc.to_dict() or {}).get("status") != "active":
            return False
        ref.update({"status": "dissolved", "dissolved_at": _now_iso(),
                    "dissolve_reason": reason,
                    "updated_at": _now_iso()})
        return True
    except Exception:
        logger.exception("dissolve_coalition failed")
        return False


def dissolve_for_war(db, war_id, reason="war_ended"):
    """Dissolve both sides' coalitions for a war. Returns the docs
    that were active (for notifications)."""
    dissolved = []
    for coal in _all_coalitions(db):
        if str(coal.get("war_id")) == str(war_id) and \
                coal.get("status") == "active":
            if dissolve_coalition(db, coal["id"], reason):
                dissolved.append(coal)
    return dissolved


def dissolve_for_pair(db, user_a, user_b, reason="war_ended"):
    """Dissolve coalitions of every war between the pair (any result).
    Used by Database.end_war, which ends wars by pair, not id."""
    dissolved = []
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            pair = {str(data.get("attacker_id")),
                    str(data.get("defender_id"))}
            if pair == {str(user_a), str(user_b)}:
                dissolved.extend(dissolve_for_war(db, doc.id, reason))
    except Exception:
        logger.exception("dissolve_for_pair failed")
    return dissolved


def is_principal_pair(db, user_a, user_b):
    """True when a/b are the two principals of an ongoing war (only
    they can end the whole war with peace; coalition members leave
    via separate peace instead)."""
    for war in _ongoing_wars(db):
        if {str(war.get("attacker_id")),
                str(war.get("defender_id"))} == {str(user_a), str(user_b)}:
            return True
    return False
