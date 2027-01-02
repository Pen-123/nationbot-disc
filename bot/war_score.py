"""War depth core: war score tracking + button-driven peace offers.

Storage (backwards-compatible, additive only — no new collection, so
Database.full_reset already cleans everything up via wars/peace_offers):

  * Score lives on the existing ``wars`` doc under ``war_score``:
        {"points": {user_id: int}, "battles": int,
         "losses_inflicted": {user_id: int},
         "territories_taken": {user_id: int},
         "last_battle": {...report fields...}, "updated_at": iso}
    Old war docs simply have no ``war_score``; display falls back to an
    estimate from ``territory_history`` (see estimate_from_history).
  * Peace offers reuse the existing ``peace_offers`` collection with the
    same shape military.py creates (offerer_id/receiver_id/status/
    offered_at/responded_at) plus diplomacy.py's ``type``/``terms``
    superset and a ``war_depth`` block:
        {"kind": "white"|"tribute"|"offer", "amount": gold,
         "payer_id": user_id, "payee_id": user_id, "war_id": id|None}
    ``terms.gold`` is set only when the receiver pays the offerer,
    matching diplomacy acceptpeace semantics; an offerer-pays goodwill
    offer keeps terms.gold = 0 so no legacy path can reverse it.

Accept/decline run in ONE Firestore transaction (Database._run_transaction,
the conquer_territory helper) spanning the offer doc, the war doc(s) and
both civilization docs (plus union member copies of resources, following
bot/espionage.py, so shared union totals stay in sync). The offer must
still be "pending" inside the transaction, so double-accept (button +
command, double-click, two devices) can never move tribute twice.

All functions here are synchronous; async callers wrap in asyncio.to_thread
(or bot.adb-style facade) exactly like other Database calls.
"""
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# ---- balance -----------------------------------------------------------
# Daily quest income is ~750-1,250 gold-equivalent (bot/quests.py), so a
# tribute is capped at roughly two good quest days and at a quarter of
# the payer's current gold: painful, never ruinous, never farmable.
TRIBUTE_MIN = 50
TRIBUTE_MAX = 2500
TRIBUTE_GOLD_FRACTION = 0.25
GOODWILL_MAX = 500          # cap when the offerer pays to end the war

# War score points per recorded battle.
POINTS_BATTLE_WIN = 8
POINTS_PER_5_LOSSES_INFLICTED = 1
POINTS_LOSSES_CAP_PER_BATTLE = 6
POINTS_TERRITORY_TAKEN = 15

PEACE_HAPPINESS = 15        # matches military/diplomacy peace semantics


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# ---- war score math (pure) ---------------------------------------------

def battle_points(won, enemy_losses, territories_taken=0):
    """Points one side earns from one battle."""
    points = POINTS_BATTLE_WIN if won else 0
    points += min(POINTS_LOSSES_CAP_PER_BATTLE,
                  max(0, _int(enemy_losses)) // 5
                  * POINTS_PER_5_LOSSES_INFLICTED)
    points += POINTS_TERRITORY_TAKEN * max(0, _int(territories_taken))
    return points


def suggested_tribute(score_lead, payer_gold):
    """Sane default tribute for the side that is ahead by score_lead.

    100 base + 25 per point of lead, clamped to [TRIBUTE_MIN,
    TRIBUTE_MAX] and to TRIBUTE_GOLD_FRACTION of the payer's gold
    (rounded down to a multiple of 10), never below TRIBUTE_MIN.
    """
    amount = 100 + 25 * max(0, _int(score_lead))
    amount = max(TRIBUTE_MIN, min(TRIBUTE_MAX, amount))
    gold_cap = int(max(0, _int(payer_gold)) * TRIBUTE_GOLD_FRACTION)
    gold_cap = (gold_cap // 10) * 10
    if gold_cap >= TRIBUTE_MIN:
        amount = min(amount, gold_cap)
    return max(TRIBUTE_MIN, amount)


def max_tribute(payer_gold):
    """Largest tribute that may be demanded of a payer with this gold."""
    gold_cap = int(max(0, _int(payer_gold)) * TRIBUTE_GOLD_FRACTION)
    return max(TRIBUTE_MIN, min(TRIBUTE_MAX, gold_cap))


def parse_war_score(war):
    """Normalised score dict for a war doc, or None if untracked yet."""
    raw = (war or {}).get("war_score")
    if not isinstance(raw, dict) or not raw.get("points"):
        return None
    points = {str(k): _int(v) for k, v in (raw.get("points") or {}).items()}
    return {
        "points": points,
        "battles": _int(raw.get("battles")),
        "losses_inflicted": {str(k): _int(v) for k, v in
                             (raw.get("losses_inflicted") or {}).items()},
        "territories_taken": {str(k): _int(v) for k, v in
                              (raw.get("territories_taken") or {}).items()},
        "last_battle": raw.get("last_battle") or None,
        "battles_log": list(raw.get("battles_log") or []),
        "estimated": False,
    }


def score_lead(score, user_id, opponent_id):
    """user's points minus opponent's (0 when untracked)."""
    if not score:
        return 0
    points = score.get("points") or {}
    return _int(points.get(str(user_id))) - _int(points.get(str(opponent_id)))


# ---- war lookup --------------------------------------------------------

def ongoing_wars_for(db, user_id):
    """Ongoing wars involving user_id (raw docs + id, no civ lookups)."""
    user_id = str(user_id)
    wars = []
    for doc in db.client.collection("wars").where(
            "result", "==", "ongoing").stream():
        data = doc.to_dict() or {}
        if user_id in (str(data.get("attacker_id")),
                       str(data.get("defender_id"))):
            data["id"] = doc.id
            wars.append(data)
    wars.sort(key=lambda w: w.get("declared_at") or "")
    return wars


def _ongoing_war_ids(db, a_id, b_id):
    """Ongoing wars where a/b are opposite sides — principals OR
    coalition co-belligerents (bot/coalition.py), so a coalition
    member's battle feeds the war they joined."""
    ids = []
    wars = []
    for doc in db.client.collection("wars").where(
            "result", "==", "ongoing").stream():
        data = doc.to_dict() or {}
        data["id"] = doc.id
        wars.append(data)
        pair = {str(data.get("attacker_id")), str(data.get("defender_id"))}
        if pair == {str(a_id), str(b_id)}:
            ids.append(doc.id)
    if ids:
        return ids
    try:
        from bot import coalition as _coal
        coalitions = _coal.active_coalitions(db)
        for war in wars:
            side_a = _coal.side_principal(war, coalitions, a_id)
            side_b = _coal.side_principal(war, coalitions, b_id)
            if side_a and side_b and side_a != side_b:
                ids.append(war["id"])
    except Exception:
        logger.exception("coalition war lookup failed")
    if ids:
        return ids
    # Pact-war fallback: a mid-war joiner (or failed auto-join)
    # has no coalition row, but is still at war with every enemy
    # member — their battles/captures must feed the shared score.
    try:
        from bot import alliance_wars as _aw
        rel = _aw.relation(db, a_id, b_id)
        if rel:
            ids.append(str(rel[0].get("war_id")))
    except Exception:
        logger.exception("alliance war lookup failed")
    return ids


def estimate_from_history(db, war):
    """Pre-tracking score estimate from territory_history.

    territory_history rows are {user_id, territory_name, action
    conquered|lost, claimed_at} with NO opponent recorded, so this can
    only count each belligerent's net province changes since the war was
    declared (against anyone). It is labelled estimated wherever shown
    and is replaced by real points as soon as a battle is recorded.
    Returns a parse_war_score-shaped dict, or None if no history rows.
    """
    declared_at = (war or {}).get("declared_at") or ""
    sides = [str(war.get("attacker_id")), str(war.get("defender_id"))]
    net = {uid: 0 for uid in sides}
    taken = {uid: 0 for uid in sides}
    seen = False
    for doc in db.client.collection("territory_history").stream():
        data = doc.to_dict() or {}
        uid = str(data.get("user_id"))
        if uid not in net:
            continue
        if declared_at and (data.get("claimed_at") or "") < declared_at:
            continue
        seen = True
        if data.get("action") == "conquered":
            net[uid] += 1
            taken[uid] += 1
        elif data.get("action") == "lost":
            net[uid] -= 1
    if not seen:
        return None
    return {
        "points": {uid: POINTS_TERRITORY_TAKEN * max(0, net[uid])
                   for uid in sides},
        "battles": 0,
        "losses_inflicted": {},
        "territories_taken": taken,
        "last_battle": None,
        "estimated": True,
    }


def war_score_for(db, war):
    """Recorded score if present, else territory_history estimate/None."""
    return parse_war_score(war) or estimate_from_history(db, war)


def latest_battle(db, user_id):
    """Most recent recorded last_battle across the user's wars, or None."""
    user_id = str(user_id)
    best = None
    for doc in db.client.collection("wars").stream():
        data = doc.to_dict() or {}
        if user_id not in (str(data.get("attacker_id")),
                           str(data.get("defender_id"))):
            continue
        battle = (data.get("war_score") or {}).get("last_battle")
        if battle and (best is None
                       or (battle.get("at") or "") > (best.get("at") or "")):
            best = {**battle, "war_name": data.get("war_name")}
    return best


# ---- recording battles (coordinator hooks call this) -------------------

def record_battle(db, attacker_id, defender_id, winner_id=None,
                  attacker_losses=0, defender_losses=0,
                  attacker_forces=None, defender_forces=None,
                  attacker_name=None, defender_name=None,
                  territory=None, territories_taken=0,
                  battle_kind=None, level=None, spoils=None,
                  tactic=None, province_captured=None):
    """Record one resolved battle on the pair's ongoing war doc.

    Transactional read-modify-write of that one doc; returns
    {"war_id", "points": {uid: total}, "delta": {uid: gained}} or None
    when there is no ongoing war between the pair (safe no-op, so hooks
    can call it unconditionally). territories_taken counts provinces the
    winner captured in this battle.
    """
    attacker_id, defender_id = str(attacker_id), str(defender_id)
    war_ids = _ongoing_war_ids(db, attacker_id, defender_id)
    if not war_ids:
        return None
    war_id = war_ids[0]  # declare_war prevents duplicates; oldest wins

    a_delta = battle_points(
        winner_id is not None and str(winner_id) == attacker_id,
        defender_losses,
        territories_taken if str(winner_id) == attacker_id else 0)
    d_delta = battle_points(
        winner_id is not None and str(winner_id) == defender_id,
        attacker_losses,
        territories_taken if str(winner_id) == defender_id else 0)
    outcome = ("attacker" if str(winner_id) == attacker_id else
               "defender" if str(winner_id) == defender_id else "draw")
    last_battle = {
        "at": _now_iso(), "attacker_id": attacker_id,
        "defender_id": defender_id,
        "attacker_name": attacker_name, "defender_name": defender_name,
        "attacker_forces": attacker_forces,
        "defender_forces": defender_forces,
        "attacker_losses": _int(attacker_losses),
        "defender_losses": _int(defender_losses),
        "outcome": outcome, "territory": territory,
        "battle_kind": battle_kind, "level": level,
        "tactic": tactic, "province_captured": province_captured,
        "spoils": spoils or {},
        "war_score_delta": {"attacker": a_delta, "defender": d_delta},
    }

    def _txn(txn):
        ref = db.client.collection("wars").document(war_id)
        doc = ref.get(transaction=txn)
        if not doc.exists:
            return None
        data = doc.to_dict() or {}
        if data.get("result") != "ongoing":
            return None  # war ended between lookup and transaction
        score = data.get("war_score") or {}
        points = {str(k): _int(v)
                  for k, v in (score.get("points") or {}).items()}
        points[attacker_id] = points.get(attacker_id, 0) + a_delta
        points[defender_id] = points.get(defender_id, 0) + d_delta
        inflicted = {str(k): _int(v) for k, v in
                     (score.get("losses_inflicted") or {}).items()}
        inflicted[attacker_id] = (inflicted.get(attacker_id, 0)
                                  + _int(defender_losses))
        inflicted[defender_id] = (inflicted.get(defender_id, 0)
                                  + _int(attacker_losses))
        taken = {str(k): _int(v) for k, v in
                 (score.get("territories_taken") or {}).items()}
        winner = str(winner_id)
        if territories_taken and winner in (attacker_id, defender_id):
            taken[winner] = taken.get(winner, 0) + _int(territories_taken)
        battles_log = (list(score.get("battles_log") or [])
                       + [last_battle])[-20:]
        txn.update(ref, {"war_score": {
            "points": points,
            "battles": _int(score.get("battles")) + 1,
            "losses_inflicted": inflicted,
            "territories_taken": taken,
            "last_battle": last_battle,
            "battles_log": battles_log,
            "updated_at": _now_iso(),
        }})
        return {"war_id": war_id, "points": points,
                "delta": {attacker_id: a_delta, defender_id: d_delta},
                "war_name": data.get("war_name"),
                "last_battle": last_battle}

    try:
        result = db._run_transaction(_txn)
    except Exception:
        logger.exception("record_battle failed for %s vs %s",
                         attacker_id, defender_id)
        return None
    if result:
        # War log (alliance_wars doc, else wars doc): headline for
        # .livewar + the website. Best-effort, never blocks battle.
        try:
            from bot import alliance_wars as _aw
            from bot import war_theatre as _theatre
            winner_name = (attacker_name
                           if outcome == "attacker"
                           else defender_name if outcome == "defender"
                           else None)
            points = result.get("points") or {}
            score = f"{points.get(attacker_id, 0)}–" \
                    f"{points.get(defender_id, 0)}"
            if province_captured or territories_taken:
                _aw.append_war_log(
                    db, war_id, "capture",
                    _theatre.headline(
                        "capture", nation=winner_name or "The victor",
                        province=province_captured or territory
                        or "a province",
                        seed=f"capture:{war_id}:{last_battle['at']}"),
                    actor_id=winner_id)
            _aw.append_war_log(
                db, war_id, "battle",
                _theatre.headline(
                    "battle",
                    nation=winner_name or "Neither side",
                    score=score,
                    seed=f"battle:{war_id}:{last_battle['at']}"),
                actor_id=winner_id)
        except Exception:
            logger.exception("battle war-log hook failed")
    return result


def record_territory_capture(db, victor_id, loser_id, territory):
    """Add territory points after a capture that resolves separately
    from the battle itself (military.py rolls province capture after
    _process_attack_victory returns). Does not count as a battle and
    grants no win/losses points — only POINTS_TERRITORY_TAKEN — and
    stamps the territory onto last_battle for the report image.
    Returns the new points dict, or None if no ongoing war."""
    victor_id, loser_id = str(victor_id), str(loser_id)
    war_ids = _ongoing_war_ids(db, victor_id, loser_id)
    if not war_ids:
        return None
    war_id = war_ids[0]

    def _txn(txn):
        ref = db.client.collection("wars").document(war_id)
        doc = ref.get(transaction=txn)
        if not doc.exists or (doc.to_dict() or {}).get("result") != "ongoing":
            return None
        score = (doc.to_dict() or {}).get("war_score") or {}
        points = {str(k): _int(v)
                  for k, v in (score.get("points") or {}).items()}
        points[victor_id] = points.get(victor_id, 0) + POINTS_TERRITORY_TAKEN
        taken = {str(k): _int(v) for k, v in
                 (score.get("territories_taken") or {}).items()}
        taken[victor_id] = taken.get(victor_id, 0) + 1
        last_battle = dict(score.get("last_battle") or {})
        if last_battle:
            last_battle["territory"] = territory
        txn.update(ref, {"war_score": {
            **score, "points": points, "territories_taken": taken,
            "last_battle": last_battle or None, "updated_at": _now_iso(),
        }})
        return points

    try:
        return db._run_transaction(_txn)
    except Exception:
        logger.exception("record_territory_capture failed for %s", victor_id)
        return None


# ---- peace offers ------------------------------------------------------

def pending_offers_for(db, user_id):
    """Pending peace_offers involving user_id (raw docs + id)."""
    user_id = str(user_id)
    offers = []
    for doc in db.client.collection("peace_offers").where(
            "status", "==", "pending").stream():
        data = doc.to_dict() or {}
        if user_id in (str(data.get("offerer_id")),
                       str(data.get("receiver_id"))):
            data["id"] = doc.id
            offers.append(data)
    offers.sort(key=lambda o: o.get("offered_at") or "")
    return offers


def create_peace_offer(db, offerer_id, receiver_id, kind="white",
                       amount=0):
    """Create a peace offer; returns {"status": ..., "offer_id": ...}.

    kind: "white" (no payment), "tribute" (receiver pays offerer),
    "offer" (offerer pays receiver goodwill). Amount is validated
    against TRIBUTE_MIN/MAX and the payer's gold fraction here, and
    re-checked for affordability inside the accept transaction.
    """
    offerer_id, receiver_id = str(offerer_id), str(receiver_id)
    if offerer_id == receiver_id:
        return {"status": "error", "reason": "self"}
    if kind not in ("white", "tribute", "offer"):
        return {"status": "error", "reason": "bad_kind"}
    war_ids = _ongoing_war_ids(db, offerer_id, receiver_id)
    if not war_ids:
        return {"status": "error", "reason": "no_war"}
    try:
        from bot import coalition as _coal
        if not _coal.is_principal_pair(db, offerer_id, receiver_id):
            # Coalition co-belligerent: only the war's principals can
            # end the whole war; members make a separate peace by
            # leaving the coalition.
            return {"status": "error", "reason": "coalition_member"}
    except Exception:
        logger.exception("coalition principal check failed")
    for offer in pending_offers_for(db, offerer_id):
        if (str(offer.get("offerer_id")) == offerer_id
                and str(offer.get("receiver_id")) == receiver_id):
            return {"status": "error", "reason": "duplicate",
                    "offer_id": offer["id"]}

    amount = _int(amount)
    if kind == "white":
        amount = 0
        payer_id = payee_id = None
    else:
        payer_id = receiver_id if kind == "tribute" else offerer_id
        payee_id = offerer_id if kind == "tribute" else receiver_id
        cap = TRIBUTE_MAX if kind == "tribute" else GOODWILL_MAX
        if amount < TRIBUTE_MIN or amount > cap:
            return {"status": "error", "reason": "amount_out_of_bounds",
                    "min": TRIBUTE_MIN, "max": cap}
        payer_civ = db.get_civilization(payer_id)
        payer_gold = _int((payer_civ or {}).get("resources", {}).get("gold"))
        allowed = max_tribute(payer_gold) if kind == "tribute" else cap
        if amount > allowed:
            return {"status": "error", "reason": "amount_too_large",
                    "max": allowed}

    ref = db.client.collection("peace_offers").document()
    ref.set({
        "offerer_id": offerer_id,
        "receiver_id": receiver_id,
        "status": "pending",
        "offered_at": _now_iso(),
        "responded_at": None,
        "type": "peace",
        "terms": {
            # Receiver-pays only, matching diplomacy acceptpeace.
            "gold": amount if kind == "tribute" else 0,
            "food": 0, "wood": 0, "stone": 0,
            "annex_territories": [], "ceasefire_hours": 0,
        },
        "war_depth": {
            "kind": kind, "amount": amount,
            "payer_id": payer_id, "payee_id": payee_id,
            "war_id": war_ids[0],
        },
    })
    return {"status": "ok", "offer_id": ref.id, "kind": kind,
            "amount": amount}


def _union_members(civ, own_id):
    members = ((civ or {}).get("union") or {}).get("members") or []
    ids = [str(own_id)] + [str(m) for m in members if str(m) != str(own_id)]
    return list(dict.fromkeys(ids))


def _decide_peace_offer(db, offer_id, receiver_id, accept):
    """Shared accept/decline transaction. Idempotent by status check."""
    receiver_id = str(receiver_id)
    offer_ref = db.client.collection("peace_offers").document(str(offer_id))
    snapshot = offer_ref.get()
    if not snapshot.exists:
        return {"status": "error", "reason": "not_found"}
    offer = snapshot.to_dict() or {}
    offerer_id = str(offer.get("offerer_id"))
    if str(offer.get("receiver_id")) != receiver_id:
        return {"status": "error", "reason": "not_recipient"}
    war_ids = _ongoing_war_ids(db, offerer_id, receiver_id)
    depth = offer.get("war_depth") or {}
    amount = _int(depth.get("amount")) if accept else 0
    payer_id = depth.get("payer_id")
    payee_id = depth.get("payee_id")

    def _txn(txn):
        # --- all reads first (Firestore transaction rule) ---
        offer_doc = offer_ref.get(transaction=txn)
        if not offer_doc.exists:
            return {"status": "error", "reason": "not_found"}
        current = offer_doc.to_dict() or {}
        if current.get("status") != "pending":
            return {"status": "error", "reason": "already_decided",
                    "offer_status": current.get("status")}
        if str(current.get("receiver_id")) != receiver_id:
            return {"status": "error", "reason": "not_recipient"}

        war_refs, war_docs = [], []
        for war_id in war_ids:
            ref = db.client.collection("wars").document(war_id)
            war_refs.append(ref)
            war_docs.append(ref.get(transaction=txn))
        ongoing = [ref for ref, doc in zip(war_refs, war_docs)
                   if doc.exists
                   and (doc.to_dict() or {}).get("result") == "ongoing"]
        if accept and not ongoing:
            return {"status": "error", "reason": "no_war"}

        civ_refs, civ_docs = {}, {}
        for uid in {offerer_id, receiver_id}:
            ref = db.client.collection("civilizations").document(uid)
            civ_refs[uid] = ref
            civ_docs[uid] = ref.get(transaction=txn)
        if accept and (not civ_docs[offerer_id].exists
                       or not civ_docs[receiver_id].exists):
            return {"status": "error", "reason": "no_civilization"}

        # Union member copies of resources must move with the principals.
        member_ids = set()
        if accept and amount > 0:
            for uid in (payer_id, payee_id):
                civ = civ_docs[uid].to_dict() if civ_docs[uid].exists else {}
                member_ids.update(_union_members(civ, uid))
            for uid in member_ids:
                if uid not in civ_refs:
                    ref = db.client.collection("civilizations").document(uid)
                    civ_refs[uid] = ref
                    civ_docs[uid] = ref.get(transaction=txn)
            payer_civ = civ_docs[payer_id].to_dict() or {}
            payer_gold = _int((payer_civ.get("resources") or {}).get("gold"))
            if payer_gold < amount:
                # Offer stays pending: payer can earn the gold or decline.
                return {"status": "error", "reason": "insufficient_gold",
                        "amount": amount, "payer_gold": payer_gold}

        # --- writes ---
        now = _now_iso()
        txn.update(offer_ref, {
            "status": "accepted" if accept else "rejected",
            "responded_at": now,
        })
        if not accept:
            return {"status": "declined", "offerer_id": offerer_id,
                    "receiver_id": receiver_id}
        for ref in ongoing:
            txn.update(ref, {"result": "peace", "ended_at": now})
        for uid in {offerer_id, receiver_id} | member_ids:
            doc = civ_docs.get(uid)
            if doc is None or not doc.exists:
                continue
            civ = doc.to_dict() or {}
            updates = {"last_active": now}
            if amount > 0 and uid in member_ids:
                resources = dict(civ.get("resources") or {})
                delta = 0
                payer_members = _union_members(
                    civ_docs[payer_id].to_dict() or {}, payer_id)
                payee_members = _union_members(
                    civ_docs[payee_id].to_dict() or {}, payee_id)
                if uid in payer_members:
                    delta -= amount
                if uid in payee_members:
                    delta += amount
                if delta:
                    resources["gold"] = max(
                        0, _int(resources.get("gold")) + delta)
                    updates["resources"] = resources
            if uid in (offerer_id, receiver_id):
                population = dict(civ.get("population") or {})
                if "happiness" in population:
                    population["happiness"] = max(
                        -100, min(100, _int(population["happiness"])
                                  + PEACE_HAPPINESS))
                    updates["population"] = population
            txn.update(civ_refs[uid], updates)
        return {"status": "accepted", "offerer_id": offerer_id,
                "receiver_id": receiver_id, "amount": amount,
                "payer_id": payer_id, "payee_id": payee_id,
                "kind": depth.get("kind", "white")}

    try:
        result = db._run_transaction(_txn)
    except Exception:
        logger.exception("peace offer decision failed for %s", offer_id)
        return {"status": "error", "reason": "failed"}
    if result.get("status") == "accepted":
        db.invalidate_bulk_cache("civilizations")
        # Peace dissolves both sides' coalitions for this war.
        try:
            from bot import coalition as _coal
            dissolved = []
            for war_id in war_ids:
                dissolved.extend(_coal.dissolve_for_war(db, war_id))
            if dissolved:
                result["coalitions_dissolved"] = [
                    {"id": c["id"],
                     "members": [str(m) for m in c.get("members") or []],
                     "side_principal_id": str(
                         c.get("side_principal_id"))}
                    for c in dissolved]
        except Exception:
            logger.exception("coalition dissolve on peace failed")
    return result


def accept_peace_offer(db, offer_id, receiver_id):
    """Accept transactionally: tribute moves once, war ends, +15 happiness
    both sides (existing peace semantics). Safe to call twice."""
    return _decide_peace_offer(db, offer_id, receiver_id, accept=True)


def decline_peace_offer(db, offer_id, receiver_id):
    """Decline: offer marked rejected, war continues. Safe to call twice."""
    return _decide_peace_offer(db, offer_id, receiver_id, accept=False)
