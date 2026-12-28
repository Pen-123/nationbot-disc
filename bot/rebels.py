"""Playable rebels (Round 6, roadmap Next).

Civil wars used to be one-sided: the government reclaimed rebel
provinces with ``.reclaim`` and the rebels were just a strength
number. Now any other player can JOIN the rebel side as a volunteer
commander:

- ``.rebels`` — list active civil wars you can join
- ``.rebels join <nation>`` — volunteer for that nation's rebels
- ``.rebels attack [province]`` — lead the rebels against a
  loyalist province (never the capital, never their last province)
- ``.rebels fund <gold>`` — bankroll the rebellion (+strength)
- ``.rebels leave`` / ``.rebels return`` / ``.return`` — go back
  to your original country anytime. Joining never replaces or
  deletes it: you volunteer from home (a regent/steward holds it),
  your gold/soldiers stay your nation's, rebels continue as a
  bot faction after you leave. No second economy to farm.
- ``.rebels amnesty`` — government only: pay 300 gold per rebel
  province to end your own civil war and keep all your land

Rebel victory: once rebels hold >= 75% of the civil-war split, the
rebellion wins — rebel provinces break away (unclaimed, ready for
a successor/.expand), the government keeps its loyalist land, and
every volunteer is paid 500 gold + 250 per battle won. The
government can still win the old way (``.reclaim`` everything);
volunteer records then clean themselves up lazily.

Storage: volunteers live on the government civ's ``civil_war``
dict (``volunteers: {uid: {...}}``) and each volunteer civ carries
``rebel_volunteer: {gov_id, ...}``. Every mutation is one
``transact_documents`` across the docs it touches. A volunteer's
own land is never at risk — only their soldiers and gold.
"""
import logging
import random
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

MIN_SOLDIERS = 25
ATTACK_COOLDOWN_SECONDS = 30
FUND_MIN = 100
FUND_MAX = 5000
AMNESTY_PER_PROVINCE = 300
VICTORY_SHARE = 0.75
REWARD_BASE = 500
REWARD_PER_WIN = 250
AMNESTY_CONSOLATION_PER_WIN = 100
INCITE_COST = 500
INCITE_UNREST = 40
SPAWN_UNREST = 70
MAX_ACTIVE_REBELLIONS = 3
REBEL_COOLDOWN_HOURS = 6


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(
        tzinfo=None).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _now(now):
    now = now or datetime.now(timezone.utc)
    return (now.replace(tzinfo=timezone.utc)
            if now.tzinfo is None else now)


def civil_war_of(civ):
    cw = (civ or {}).get("civil_war") or {}
    return cw if cw.get("active") else None


def rebel_share(cw):
    loyalist = len((cw or {}).get("loyalist_territories") or [])
    rebel = len((cw or {}).get("rebel_territories") or [])
    total = loyalist + rebel
    return rebel / total if total else 0.0


def volunteers_of(cw):
    vols = (cw or {}).get("volunteers") or {}
    return {str(k): dict(v) for k, v in vols.items()
            if isinstance(v, dict)}


def active_civil_wars(db):
    """[{gov_id, name, rebel_name, loyalist, rebel, strength,
    share, volunteers}] for every player civil war, biggest first."""
    from bot import civil_war as _cw
    out = []
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        logger.exception("rebels: civ scan failed")
        return out
    for civ in civs:
        cw = civil_war_of(civ)
        if not cw:
            continue
        out.append({
            "gov_id": str(civ.get("user_id") or ""),
            "name": civ.get("name") or "Unknown",
            "rebel_name": _cw.rebel_name(civ.get("name")),
            "loyalist": list(cw.get("loyalist_territories") or []),
            "rebel": list(cw.get("rebel_territories") or []),
            "strength": int(_num(cw.get("rebel_strength"))),
            "share": rebel_share(cw),
            "volunteers": len(volunteers_of(cw)),
            "is_bot": bool(civ.get("is_bot")),
        })
    out.sort(key=lambda w: -len(w["rebel"]))
    return out


def resolve_gov(db, query):
    """Fuzzy-match a nation with an active civil war by name.
    Returns the active_civil_wars row or None."""
    needle = (query or "").strip().lower()
    if not needle:
        return None
    wars = active_civil_wars(db)
    for tier in (
            lambda n: n == needle,
            lambda n: n.startswith(needle),
            lambda n: needle in n):
        for war in wars:
            if tier(war["name"].lower()):
                return war
    return None


def _happiness(civ, delta):
    population = dict((civ or {}).get("population") or {})
    population["happiness"] = max(
        0, min(100, int(_num(population.get("happiness"), 50))
               + delta))
    return population


def _gold(civ):
    return int(_num(((civ or {}).get("resources") or {}).get("gold")))


def _soldiers(civ):
    return int(_num(((civ or {}).get("military") or {})
                    .get("soldiers")))


def _with_gold(civ, gold):
    resources = dict((civ or {}).get("resources") or {})
    resources["gold"] = gold
    return resources


def _with_soldiers(civ, soldiers):
    military = dict((civ or {}).get("military") or {})
    military["soldiers"] = max(0, soldiers)
    return military


def _transact(db, specs, mutator):
    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def join_rebels(db, uid, gov_id, now=None):
    now, uid, gov_id = _now(now), str(uid), str(gov_id)
    if uid == gov_id:
        return {"status": "error", "reason": "own_war"}

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        gov = docs[("civilizations", gov_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        if not gov or not civil_war_of(gov):
            return {"status": "error", "reason": "no_war"}, []
        existing = mine.get("rebel_volunteer") or {}
        if existing.get("gov_id"):
            reason = ("already" if str(existing["gov_id"]) == gov_id
                      else "already_elsewhere")
            return ({"status": "error", "reason": reason,
                     "gov_name": existing.get("gov_name")}, [])
        cw = dict(civil_war_of(gov))
        volunteers = volunteers_of(cw)
        volunteers[uid] = {"name": mine.get("name") or "Unknown",
                           "joined_at": _iso(now), "wins": 0,
                           "losses": 0, "funded": 0}
        cw["volunteers"] = volunteers
        home_land = list(mine.get("owned_territories") or [])
        record = {"gov_id": gov_id,
                  "gov_name": gov.get("name") or "Unknown",
                  "joined_at": _iso(now), "wins": 0, "losses": 0,
                  "funded": 0, "last_attack_at": None,
                  # Original country is preserved, never replaced:
                  # snapshot proves what you return to.
                  "home_name": mine.get("name") or "Unknown",
                  "home_provinces": home_land,
                  "home_gold": _gold(mine)}
        return ({"status": "ok", "gov_name": record["gov_name"],
                 "home_name": record["home_name"],
                 "home_provinces": home_land,
                 "rebel": list(cw.get("rebel_territories") or []),
                 "strength": int(_num(cw.get("rebel_strength")))},
                [("update", "civilizations", gov_id,
                  {"civil_war": cw}),
                 ("update", "civilizations", uid,
                  {"rebel_volunteer": record})])

    return _transact(db, [("civilizations", uid),
                          ("civilizations", gov_id)], mutator)


def _volunteer_gov_id(db, uid):
    civ = db.get_civilization(str(uid)) or {}
    record = civ.get("rebel_volunteer") or {}
    return civ, (str(record["gov_id"]) if record.get("gov_id")
                 else None)


def leave_rebels(db, uid, now=None):
    uid = str(uid)
    _civ, gov_id = _volunteer_gov_id(db, uid)
    if not gov_id:
        return {"status": "error", "reason": "not_volunteer"}

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        gov = docs[("civilizations", gov_id)]
        if not mine or not (mine.get("rebel_volunteer") or {}):
            return {"status": "error",
                    "reason": "not_volunteer"}, []
        writes = [("update", "civilizations", uid,
                   {"rebel_volunteer": None})]
        cw = civil_war_of(gov) if gov else None
        if cw:
            cw = dict(cw)
            volunteers = volunteers_of(cw)
            # Tombstone, not pop: update() deep-merges nested
            # dicts (Turso shim + fake), so a removed key would
            # resurrect. volunteers_of() filters non-dicts.
            volunteers[uid] = None
            cw["volunteers"] = volunteers
            writes.append(("update", "civilizations", gov_id,
                           {"civil_war": cw}))
        record = mine.get("rebel_volunteer") or {}
        land = list(mine.get("owned_territories") or [])
        return {"status": "ok",
                "home_name": mine.get("name")
                or record.get("home_name") or "Unknown",
                "home_provinces": land,
                "home_gold": _gold(mine),
                "gov_name": record.get("gov_name"),
                "wins": int(_num(record.get("wins"))),
                "funded": int(_num(record.get("funded"))),
                # Original crumbled while away: return still
                # clears volunteer record; starter rescue applies.
                "crumbled": not land,
                "rebels_continue": bool(cw)}, writes

    return _transact(db, [("civilizations", uid),
                          ("civilizations", gov_id)], mutator)


def fund_rebels(db, uid, amount, now=None):
    uid = str(uid)
    try:
        amount = int(amount)
    except (TypeError, ValueError):
        return {"status": "error", "reason": "bad_amount"}
    if amount < FUND_MIN or amount > FUND_MAX:
        return {"status": "error", "reason": "range",
                "min": FUND_MIN, "max": FUND_MAX}
    _civ, gov_id = _volunteer_gov_id(db, uid)
    if not gov_id:
        return {"status": "error", "reason": "not_volunteer"}

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        gov = docs[("civilizations", gov_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        cw = civil_war_of(gov) if gov else None
        if not cw:
            return ({"status": "error", "reason": "war_over"},
                    [("update", "civilizations", uid,
                      {"rebel_volunteer": None})])
        if _gold(mine) < amount:
            return ({"status": "error", "reason": "insufficient",
                     "gold": _gold(mine)}, [])
        gain = max(1, amount // 10)
        cw = dict(cw)
        cw["rebel_strength"] = int(_num(
            cw.get("rebel_strength"))) + gain
        volunteers = volunteers_of(cw)
        if uid in volunteers:
            volunteers[uid]["funded"] = int(_num(
                volunteers[uid].get("funded"))) + amount
        cw["volunteers"] = volunteers
        record = dict(mine.get("rebel_volunteer") or {})
        record["funded"] = int(_num(record.get("funded"))) + amount
        return ({"status": "ok", "amount": amount, "gain": gain,
                 "strength": cw["rebel_strength"],
                 "gold": _gold(mine) - amount},
                [("update", "civilizations", gov_id,
                  {"civil_war": cw}),
                 ("update", "civilizations", uid,
                  {"resources": _with_gold(mine,
                                           _gold(mine) - amount),
                   "rebel_volunteer": record})])

    return _transact(db, [("civilizations", uid),
                          ("civilizations", gov_id)], mutator)


def _end_war_writes(docs, gov_id, gov, cw, outcome):
    """Writes that close a civil war. outcome: 'rebel_victory'
    (rebel provinces break away, volunteers paid in full) or
    'amnesty' (government keeps everything, volunteers get a
    consolation). Caller must include every volunteer civ and, for
    rebel victory, every rebel territory doc in the specs."""
    volunteers = volunteers_of(cw)
    writes = []
    payouts = {}
    for vol_id, vol in volunteers.items():
        wins = int(_num(vol.get("wins")))
        if outcome == "rebel_victory":
            payout = REWARD_BASE + REWARD_PER_WIN * wins
        else:
            payout = AMNESTY_CONSOLATION_PER_WIN * wins
        payouts[vol_id] = payout
        vol_civ = docs.get(("civilizations", vol_id))
        if vol_civ:
            writes.append(("update", "civilizations", vol_id, {
                "resources": _with_gold(vol_civ,
                                        _gold(vol_civ) + payout),
                "rebel_volunteer": None}))
    gov_updates = {"civil_war": None}
    if outcome == "rebel_victory":
        rebel = list(cw.get("rebel_territories") or [])
        owned = [t for t in (gov.get("owned_territories") or [])
                 if t not in rebel]
        gov_updates["owned_territories"] = owned
        gov_updates["population"] = _happiness(gov, -15)
        for province in rebel:
            writes.append(("delete", "territories", province, None))
    else:
        gov_updates["population"] = _happiness(gov, 5)
    writes.append(("update", "civilizations", gov_id, gov_updates))
    return writes, payouts


def _mirror_end(db, gov_id, gov, cw, victory):
    try:
        from bot import civil_war as _cw
        _cw.end_mirror(db, gov_id, gov, cw, victory)
    except Exception:
        logger.exception("rebels: civil mirror end failed")


def attack_rebels(db, uid, province=None, now=None, rng=None):
    """Volunteer leads the rebels against a loyalist province."""
    now, uid = _now(now), str(uid)
    rng = rng or random
    _civ, gov_id = _volunteer_gov_id(db, uid)
    if not gov_id:
        return {"status": "error", "reason": "not_volunteer"}
    # Pre-read (outside the transaction) to size the specs: a win
    # may end the war, which touches every volunteer + territory.
    gov_pre = db.get_civilization(gov_id) or {}
    cw_pre = civil_war_of(gov_pre) or {}
    specs = [("civilizations", uid), ("civilizations", gov_id)]
    for vol_id in volunteers_of(cw_pre):
        specs.append(("civilizations", vol_id))
    for prov in cw_pre.get("rebel_territories") or []:
        specs.append(("territories", prov))
    for prov in cw_pre.get("loyalist_territories") or []:
        specs.append(("territories", prov))

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        gov = docs[("civilizations", gov_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        record = dict(mine.get("rebel_volunteer") or {})
        cw = civil_war_of(gov) if gov else None
        if not cw:
            return ({"status": "error", "reason": "war_over"},
                    [("update", "civilizations", uid,
                      {"rebel_volunteer": None})])
        last = _parse(record.get("last_attack_at"))
        if last and (now - last).total_seconds() \
                < ATTACK_COOLDOWN_SECONDS:
            wait = ATTACK_COOLDOWN_SECONDS - int(
                (now - last).total_seconds())
            return ({"status": "error", "reason": "cooldown",
                     "wait": max(1, wait)}, [])
        if _soldiers(mine) < MIN_SOLDIERS:
            return ({"status": "error",
                     "reason": "not_enough_soldiers",
                     "min": MIN_SOLDIERS,
                     "soldiers": _soldiers(mine)}, [])
        loyalist = list(cw.get("loyalist_territories") or [])
        capital = gov.get("capital_province")
        targets = [t for t in loyalist if t != capital]
        if len(loyalist) <= 1 or not targets:
            return {"status": "error", "reason": "last_province",
                    "loyalist": loyalist}, []
        if province:
            needle = str(province).strip().lower()
            target = next((t for t in targets
                           if t.lower() == needle), None) or next(
                (t for t in targets if needle in t.lower()), None)
            if not target:
                return ({"status": "error",
                         "reason": "bad_province",
                         "targets": targets[:10]}, [])
        else:
            target = rng.choice(targets)
        cw = dict(cw)
        rebel_strength = int(_num(cw.get("rebel_strength")))
        rebel_power = (_soldiers(mine) + rebel_strength) \
            * rng.uniform(0.85, 1.15)
        gov_power = max(1, _soldiers(gov)) * rng.uniform(0.85, 1.15)
        record["last_attack_at"] = _iso(now)
        volunteers = volunteers_of(cw)
        if rebel_power > gov_power:
            loyalist.remove(target)
            rebel = list(cw.get("rebel_territories") or [])
            rebel.append(target)
            cw["loyalist_territories"] = loyalist
            cw["rebel_territories"] = rebel
            cw["rebel_wins"] = int(_num(cw.get("rebel_wins"))) + 1
            cw["rebel_strength"] = int(rebel_strength * 1.10) + 10
            losses = max(1, int(_soldiers(mine)
                                * rng.uniform(0.05, 0.12)))
            gov_losses = max(1, int(_soldiers(gov)
                                    * rng.uniform(0.05, 0.10)))
            record["wins"] = int(_num(record.get("wins"))) + 1
            if uid in volunteers:
                volunteers[uid]["wins"] = record["wins"]
            cw["volunteers"] = volunteers
            share = rebel_share(cw)
            result = {"status": "ok", "victory": True,
                      "province": target, "losses": losses,
                      "gov_losses": gov_losses,
                      "strength": cw["rebel_strength"],
                      "share": share,
                      "rebel_count": len(rebel),
                      "loyalist_count": len(loyalist),
                      "gov_name": gov.get("name")}
            my_updates = {
                "military": _with_soldiers(
                    mine, _soldiers(mine) - losses),
                "rebel_volunteer": record}
            if share >= VICTORY_SHARE:
                # Rebellion wins: provinces break away, every
                # volunteer (incl. attacker) paid + cleared. The
                # attacker's own write merges losses + payout.
                end_writes, payouts = _end_war_writes(
                    docs, gov_id, gov, cw, "rebel_victory")
                writes = []
                for action, coll, doc_id, data in end_writes:
                    if coll == "civilizations" and doc_id == uid:
                        data = dict(data)
                        data["military"] = my_updates["military"]
                    if coll == "civilizations" and doc_id == gov_id:
                        data = dict(data)
                        data["military"] = _with_soldiers(
                            gov, _soldiers(gov) - gov_losses)
                    writes.append((action, coll, doc_id, data))
                if not any(c == "civilizations" and d == uid
                           for _a, c, d, _d in writes):
                    writes.append(("update", "civilizations", uid,
                                   {"military":
                                    my_updates["military"],
                                    "rebel_volunteer": None}))
                result.update({"war_over": True,
                               "outcome": "rebel_victory",
                               "payout": payouts.get(uid, 0),
                               "payouts": payouts})
                return result, writes
            return result, [
                ("update", "civilizations", gov_id, {
                    "civil_war": cw,
                    "military": _with_soldiers(
                        gov, _soldiers(gov) - gov_losses),
                    "population": _happiness(gov, -3)}),
                ("update", "civilizations", uid, my_updates)]
        losses = max(1, int(_soldiers(mine)
                            * rng.uniform(0.10, 0.20)))
        cw["player_wins"] = int(_num(cw.get("player_wins"))) + 1
        cw["rebel_strength"] = max(5, int(rebel_strength * 0.95))
        record["losses"] = int(_num(record.get("losses"))) + 1
        if uid in volunteers:
            volunteers[uid]["losses"] = record["losses"]
        cw["volunteers"] = volunteers
        return ({"status": "ok", "victory": False,
                 "province": target, "losses": losses,
                 "strength": cw["rebel_strength"],
                 "share": rebel_share(cw),
                 "gov_name": gov.get("name")},
                [("update", "civilizations", gov_id,
                  {"civil_war": cw}),
                 ("update", "civilizations", uid, {
                     "military": _with_soldiers(
                         mine, _soldiers(mine) - losses),
                     "rebel_volunteer": record})])

    result = _transact(db, specs, mutator)
    if result.get("war_over"):
        _mirror_end(db, gov_id, gov_pre, cw_pre, victory=False)
        try:
            db.invalidate_bulk_cache("territories")
        except Exception:
            pass
    elif result.get("status") == "ok":
        try:
            from bot import civil_war as _cw
            gov_now = db.get_civilization(gov_id) or {}
            _cw.update_mirror(db, gov_id, gov_now,
                              civil_war_of(gov_now) or {},
                              battle_outcome="defender"
                              if result.get("victory")
                              else "attacker")
        except Exception:
            logger.exception("rebels: mirror update failed")
    return result


def amnesty(db, uid, now=None):
    """Government pays to end its own civil war, keeping all land."""
    uid = str(uid)
    civ_pre = db.get_civilization(uid) or {}
    cw_pre = civil_war_of(civ_pre)
    if not cw_pre:
        return {"status": "error", "reason": "no_war"}
    specs = [("civilizations", uid)] + [
        ("civilizations", vol_id)
        for vol_id in volunteers_of(cw_pre)]

    def mutator(docs):
        gov = docs[("civilizations", uid)]
        if not gov:
            return {"status": "error", "reason": "no_civ"}, []
        cw = civil_war_of(gov)
        if not cw:
            return {"status": "error", "reason": "no_war"}, []
        cost = AMNESTY_PER_PROVINCE * len(
            cw.get("rebel_territories") or [])
        if _gold(gov) < cost:
            return ({"status": "error", "reason": "insufficient",
                     "cost": cost, "gold": _gold(gov)}, [])
        writes, payouts = _end_war_writes(
            docs, uid, gov, cw, "amnesty")
        merged = []
        for action, coll, doc_id, data in writes:
            if coll == "civilizations" and doc_id == uid:
                data = dict(data)
                data["resources"] = _with_gold(gov, _gold(gov) - cost)
            merged.append((action, coll, doc_id, data))
        return ({"status": "ok", "cost": cost,
                 "gold": _gold(gov) - cost, "payouts": payouts},
                merged)

    result = _transact(db, specs, mutator)
    if result.get("status") == "ok":
        _mirror_end(db, uid, civ_pre, cw_pre, victory=True)
    return result


def unrest_of(civ):
    """0-100 rebel unrest: stored unrest + puppet resentment +
    empire size + low happiness."""
    civ = civ or {}
    land = len(civ.get("owned_territories") or [])
    happiness = int(_num((civ.get("population") or {})
                         .get("happiness"), 50))
    score = int(_num(civ.get("rebel_unrest")))
    score += int(_num(civ.get("puppet_unrest"))) // 2
    if civ.get("puppet_of"):
        score += 25
    if land >= 20:
        score += 20
    elif land >= 12:
        score += 12
    elif land >= 8:
        score += 6
    if happiness < 50:
        score += (50 - happiness) // 2
    return max(0, min(100, score))


def unrest_hotspots(db, limit=5):
    """Nations closest to rebellion (no active civil war)."""
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        return []
    out = []
    for civ in civs:
        land = civ.get("owned_territories") or []
        if len(land) < 3 or civil_war_of(civ):
            continue
        out.append({"gov_id": str(civ.get("user_id") or ""),
                    "name": civ.get("name") or "Unknown",
                    "unrest": unrest_of(civ),
                    "provinces": len(land),
                    "is_bot": bool(civ.get("is_bot")),
                    "puppet": bool(civ.get("puppet_of"))})
    out.sort(key=lambda h: (-h["unrest"], -h["provinces"]))
    return out[:limit]


def spawn_rebellion_on(civ, rng=None, now=None):
    """Mutate civ dict: start a civil war. Returns info or None.
    Rebels take ~1/3 of non-capital provinces."""
    rng = rng or random
    now = _now(now)
    land = list((civ or {}).get("owned_territories") or [])
    if len(land) < 3 or civil_war_of(civ):
        return None
    capital = civ.get("capital_province")
    pool = [p for p in land if p != capital] or land[1:]
    rng.shuffle(pool)
    count = max(1, min(len(pool) - 1 if len(pool) > 1 else 1,
                       round(len(land) / 3)))
    rebel = pool[:count]
    loyalist = [p for p in land if p not in rebel]
    if not loyalist or not rebel:
        return None
    strength = max(50, int(_soldiers(civ) * rng.uniform(0.35, 0.55)))
    civ["civil_war"] = {
        "active": True, "started_at": _iso(now),
        "loyalist_territories": loyalist,
        "rebel_territories": rebel,
        "rebel_strength": strength,
        "player_wins": 0, "rebel_wins": 0, "volunteers": {}}
    civ["last_civil_war_at"] = _iso(now)
    civ["rebel_unrest"] = 0
    return {"name": civ.get("name") or "Unknown",
            "rebel": rebel, "loyalist": loyalist,
            "strength": strength}


def tick_pass(civs, touch, events, rng=None, now=None, db=None):
    """Bot-tick rebel pass: unrest grows in puppets/big empires,
    rebellions actually spawn (announced, joinable)."""
    rng = rng or random
    now = _now(now)
    active = sum(1 for c in civs if civil_war_of(c))
    candidates = []
    for civ in civs:
        land = civ.get("owned_territories") or []
        if len(land) < 3 or civil_war_of(civ):
            continue
        # Seed + grow stored unrest so hotspots heat up over time.
        stored = int(_num(civ.get("rebel_unrest")))
        growth = 0
        if civ.get("puppet_of"):
            growth += 4
            stored = max(stored, 30)
        if len(land) >= 20:
            growth += 3
            stored = max(stored, 25)
        elif len(land) >= 12:
            growth += 2
            stored = max(stored, 15)
        happiness = int(_num((civ.get("population") or {})
                             .get("happiness"), 50))
        if happiness < 40:
            growth += 3
        if growth:
            civ["rebel_unrest"] = min(100, stored + growth)
            touch(civ)
        last = _parse(civ.get("last_civil_war_at"))
        if last and (now - last).total_seconds() \
                < REBEL_COOLDOWN_HOURS * 3600:
            continue
        candidates.append(civ)
    if active >= MAX_ACTIVE_REBELLIONS or not candidates:
        return 0
    candidates.sort(key=lambda c: -unrest_of(c))
    spawned = 0
    for civ in candidates:
        if active + spawned >= MAX_ACTIVE_REBELLIONS:
            break
        unrest = unrest_of(civ)
        # Clear rules: >=70 always rises; 45-69 chance scales;
        # if NO rebellion exists anywhere, the hottest nation
        # gets a pity roll so rebels are never absent for long.
        if unrest >= SPAWN_UNREST:
            chance = 1.0
        elif unrest >= 45:
            chance = (unrest - 35) / 100.0
        elif active == 0 and spawned == 0 and unrest >= 35:
            chance = 0.40
        else:
            continue
        if rng.random() > chance:
            continue
        info = spawn_rebellion_on(civ, rng=rng, now=now)
        if not info:
            continue
        spawned += 1
        touch(civ)
        if db is not None:
            try:
                from bot import civil_war as _cw
                war_id = _cw.start_mirror(
                    db, civ.get("user_id"), civ, civ["civil_war"])
                if war_id:
                    civ["civil_war"]["war_id"] = war_id
            except Exception:
                logger.exception("rebel mirror failed")
        events.append(
            f"🏴 **REBELLION in {info['name']}!** Rebels seized "
            f"{len(info['rebel'])} provinces "
            f"({', '.join(info['rebel'][:4])}). Join them: "
            f"`.rebels join {info['name']}`")
        if spawned >= 1 and active > 0:
            break  # one new rebellion per tick normally
    return spawned


def incite_rebels(db, uid, target_id, now=None, rng=None):
    """Pay gold to stir unrest; may spark a joinable rebellion."""
    now, uid, target_id = _now(now), str(uid), str(target_id)
    rng = rng or random
    if uid == target_id:
        return {"status": "error", "reason": "own_nation"}

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        target = docs[("civilizations", target_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        if not target:
            return {"status": "error", "reason": "no_target"}, []
        if civil_war_of(target):
            return ({"status": "error", "reason": "already",
                     "name": target.get("name")}, [])
        if len(target.get("owned_territories") or []) < 3:
            return ({"status": "error", "reason": "too_small",
                     "name": target.get("name")}, [])
        if _gold(mine) < INCITE_COST:
            return ({"status": "error", "reason": "insufficient",
                     "cost": INCITE_COST, "gold": _gold(mine)}, [])
        target = dict(target)
        target["rebel_unrest"] = min(
            100, int(_num(target.get("rebel_unrest")))
            + INCITE_UNREST)
        unrest = unrest_of(target)
        spawned = None
        if unrest >= SPAWN_UNREST or rng.random() < unrest / 150.0:
            spawned = spawn_rebellion_on(target, rng=rng, now=now)
        writes = [
            ("update", "civilizations", uid,
             {"resources": _with_gold(mine, _gold(mine)
                                      - INCITE_COST)}),
            ("update", "civilizations", target_id,
             {"rebel_unrest": target.get("rebel_unrest", 0),
              **({"civil_war": target["civil_war"],
                  "last_civil_war_at":
                  target["last_civil_war_at"]}
                 if spawned else {})})]
        return ({"status": "ok", "name": target.get("name"),
                 "unrest": unrest, "spawned": bool(spawned),
                 "rebel": (spawned or {}).get("rebel") or [],
                 "cost": INCITE_COST,
                 "gold": _gold(mine) - INCITE_COST}, writes)

    result = _transact(db, [("civilizations", uid),
                            ("civilizations", target_id)], mutator)
    if result.get("spawned"):
        try:
            from bot import civil_war as _cw
            target = db.get_civilization(target_id) or {}
            _cw.start_mirror(db, target_id, target,
                             civil_war_of(target) or {})
        except Exception:
            logger.exception("incite mirror failed")
    return result



def rebels_line(civ):
    """One .status line, or None when rebels aren't relevant."""
    cw = civil_war_of(civ)
    if cw:
        volunteers = len(volunteers_of(cw))
        return (f"🏴 Civil war: rebels hold "
                f"**{len(cw.get('rebel_territories') or [])}** "
                f"provinces ({rebel_share(cw):.0%}, victory at "
                f"{VICTORY_SHARE:.0%}), strength "
                f"{int(_num(cw.get('rebel_strength'))):,}"
                + (f", {volunteers} volunteer(s) against you"
                   if volunteers else "")
                + " — `.reclaim` to fight, `.rebels amnesty` "
                  "to settle")
    record = (civ or {}).get("rebel_volunteer") or {}
    if record.get("gov_id"):
        return (f"🏴 Rebel volunteer vs **{record.get('gov_name')}** "
                f"({int(_num(record.get('wins')))} wins) — "
                "`.rebels attack` / `.rebels fund 500` / "
                "`.return` home to "
                f"**{record.get('home_name') or 'your nation'}**")
    return None


def active_view(home, gov):
    """Active-faction view for a player riding with rebels.

    Pure (docs in, dict out) so .status/.card/.map all render the
    SAME rebel faction instead of the home country. None when not
    joined or the civil war is over (stale record)."""
    record = (home or {}).get("rebel_volunteer") or {}
    if not record.get("gov_id"):
        return None
    cw = civil_war_of(gov)
    if not cw:
        return None
    from bot import civil_war as _cw
    gov_name = (gov or {}).get("name") or record.get("gov_name") \
        or "Unknown"
    rebel = list(cw.get("rebel_territories") or [])
    loyalist = list(cw.get("loyalist_territories") or [])
    share = rebel_share(cw)
    strength = int(_num(cw.get("rebel_strength")))
    own_soldiers = _soldiers(home)
    return {
        "rebel_name": _cw.rebel_name(gov_name),
        "rebel_color": _cw.rebel_color((gov or {}).get("map_color")),
        "gov_id": str(record["gov_id"]),
        "gov_name": gov_name,
        "rebel_provinces": rebel,
        "loyalist_provinces": loyalist,
        "share": share,
        "victory_share": VICTORY_SHARE,
        "victory_progress": min(1.0, share / VICTORY_SHARE)
        if VICTORY_SHARE else 0.0,
        "strength": strength,
        "own_soldiers": own_soldiers,
        "army": strength + own_soldiers,
        "wins": int(_num(record.get("wins"))),
        "losses": int(_num(record.get("losses"))),
        "funded": int(_num(record.get("funded"))),
        "volunteers": len(volunteers_of(cw)),
        "home_name": (home or {}).get("name")
        or record.get("home_name") or "your nation",
        "home_provinces": list(
            (home or {}).get("owned_territories") or []),
        "home_gold": _gold(home),
    }


def active_view_for(db, uid, home=None):
    """active_view with DB reads; None when not with rebels."""
    home = home if home is not None else (
        db.get_civilization(str(uid)) or {})
    record = (home or {}).get("rebel_volunteer") or {}
    if not record.get("gov_id"):
        return None
    gov = db.get_civilization(str(record["gov_id"])) or {}
    return active_view(home, gov)


def home_line(view):
    return (f"🏠 Home: **{view['home_name']}** (regent) — "
            "`.return` to go back")


def status_text(view):
    """Rebel-faction .status body (shared by both status cmds)."""
    bar_len = 12
    filled = round(view["victory_progress"] * bar_len)
    bar = "█" * filled + "░" * (bar_len - filled)
    provs = ", ".join(view["rebel_provinces"][:8]) or "none"
    if len(view["rebel_provinces"]) > 8:
        provs += f" +{len(view['rebel_provinces']) - 8} more"
    return "\n".join([
        f"🏴 **{view['rebel_name']}** vs regime "
        f"**{view['gov_name']}**",
        f"🗺️ Rebel provinces: **{len(view['rebel_provinces'])}** "
        f"({provs}) · regime holds "
        f"{len(view['loyalist_provinces'])}",
        f"⚔️ Army: **{view['army']:,}** (rebel strength "
        f"{view['strength']:,} + your "
        f"{view['own_soldiers']:,} soldiers)",
        f"🏆 Victory: {bar} **{view['share']:.0%}** of the split "
        f"(win at {view['victory_share']:.0%})",
        f"🎖️ Your record: {view['wins']} wins · "
        f"{view['losses']} losses · funded "
        f"{view['funded']:,} gold · 🪙 war chest "
        f"{view['home_gold']:,}",
        "▶️ `.rebels attack` · `.rebels fund 500`",
        home_line(view),
    ])


def pseudo_civ(view, home):
    """Card-ready civ dict for the rebel faction."""
    civ = dict(home or {})
    civ.update({
        "name": view["rebel_name"],
        "owned_territories": list(view["rebel_provinces"]),
        "map_color": view["rebel_color"],
        "capital_province": (view["rebel_provinces"][0]
                             if view["rebel_provinces"] else None),
        "military": {"soldiers": view["army"],
                     "spies": 0, "tech_level": 1},
        "rebel_active": view,
        "puppet_of": None, "puppet_of_name": None,
        "flag_image_b64": None, "flag_format": None,
    })
    return civ
