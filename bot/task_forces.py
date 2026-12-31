"""Moving naval/air campaigns: fleets & squadrons as real units.

Loop round 2. Ships/planes stop being a number in a pool: deploy
them into a named fleet/squadron (max 3 of each, 20 ships / 30
planes per unit) that sits in a SEA ZONE, sails zone-to-zone over
real time (fleet 12 min/hop, squadron 4 min/hop, squadrons max
3 hops from base), burns hourly upkeep, and runs a mission:

  * blockade  (fleet)    — hourly: drain target gold (half to you),
                           set their blockaded flag; needs war
  * bombard   (either)   — hourly: kill target soldiers + gold
                           damage; needs war; air captures nothing
  * intercept (either)   — hourly: fight enemy units in the zone
                           (even at peace = "incident", relations hit)
  * patrol    (either)   — +happiness trickle at home, spots
                           enemy units in zone (reported in .fleet)

Deployed ships leave the navy/airforce pool (so .navalattack etc.
only use what's home) and come back on recall. A built port
(bot/port.py) = expedition fleet of 3 frigates with no ships,
25% faster sailing, free upkeep in home waters. Tech-branch
navy/air bonuses apply to unit strength. Bots deploy/move/
blockade/bombard on their own (tick_world, called by the cog
loop); bot fleets draw on their abstract navy_ships.

State: civ["task_forces"] = [unit, ...]; unit = {id, kind, name,
units:{type:count}, zone, path:[zone...], depart_at, arrive_at,
mission, target_id, target_name, last_effect_at, supplied,
expedition}. All timestamps ISO UTC; settle() advances movement
+ upkeep lazily so offline time counts, capped at 48h of upkeep.
"""
import copy
import logging
import random
from collections import Counter, deque
from datetime import datetime, timedelta, timezone

from bot.regions import (PROVINCE_TO_SUBREGION, expand_owned,
                         resolve_province)

logger = logging.getLogger(__name__)

SHIP_STRENGTH = {"frigate": 10, "destroyer": 20, "battleship": 40,
                 "aircraft_carrier": 50, "submarine": 15}
PLANE_STRENGTH = {"fighter": 15, "attacker": 25, "bomber": 40}
STRENGTH = {"fleet": SHIP_STRENGTH, "squadron": PLANE_STRENGTH}
POOL = {"fleet": "navy", "squadron": "airforce"}
MAX_UNITS = 3                 # per kind
MAX_SIZE = {"fleet": 20, "squadron": 30}
HOP_MINUTES = {"fleet": 12, "squadron": 4}
SQUADRON_RANGE = 3            # hops from home zone
UPKEEP = {"fleet": 2, "squadron": 3}        # gold / unit / hour
CAPITAL_UPKEEP = 5            # battleship/carrier/bomber
EFFECT_EVERY = timedelta(minutes=30)
MISSIONS = ("idle", "patrol", "blockade", "bombard", "intercept")
MISSION_KINDS = {"blockade": ("fleet",),
                 "bombard": ("fleet", "squadron"),
                 "intercept": ("fleet", "squadron"),
                 "patrol": ("fleet", "squadron"),
                 "idle": ("fleet", "squadron")}

# id -> (name, lon, lat, [subregions on its coast], [neighbour zones])
SEA_ZONES = {
    "north_atlantic": ("North Atlantic", -35, 35,
        ["Western Europe", "Northern Europe", "Central Europe",
         "Eastern North America", "West Africa"],
        ["south_atlantic", "caribbean", "mediterranean", "arctic"]),
    "south_atlantic": ("South Atlantic", -15, -20,
        ["West Africa", "Central Africa", "Southern Africa",
         "Brazil", "Eastern South America", "Southern Cone"],
        ["north_atlantic", "caribbean", "indian_ocean",
         "southern_ocean"]),
    "caribbean": ("Caribbean", -78, 16,
        ["Central America", "Central North America", "Mexico",
         "Northern South America", "Eastern North America"],
        ["north_atlantic", "south_atlantic", "north_pacific"]),
    "mediterranean": ("Mediterranean", 18, 36,
        ["Southern Europe", "Balkans", "Western Europe",
         "Middle East", "North Africa"],
        ["north_atlantic", "black_sea", "red_sea"]),
    "black_sea": ("Black Sea", 35, 43,
        ["Eastern Europe", "Balkans", "Middle East", "Central Asia"],
        ["mediterranean"]),
    "red_sea": ("Red Sea", 40, 20,
        ["Middle East", "North Africa", "East Africa"],
        ["mediterranean", "arabian_sea"]),
    "arabian_sea": ("Arabian Sea", 62, 15,
        ["Middle East", "South Asia", "East Africa"],
        ["red_sea", "persian_gulf", "indian_ocean"]),
    "persian_gulf": ("Persian Gulf", 51, 27, ["Middle East"],
        ["arabian_sea"]),
    "indian_ocean": ("Indian Ocean", 80, -25,
        ["East Africa", "Southern Africa", "South Asia",
         "Southeast Asia", "Australia"],
        ["arabian_sea", "south_atlantic", "south_china_sea",
         "south_pacific", "southern_ocean"]),
    "south_china_sea": ("South China Sea", 113, 13,
        ["Southeast Asia", "Northeast Asia"],
        ["indian_ocean", "east_china_sea", "south_pacific"]),
    "east_china_sea": ("East China Sea", 126, 29,
        ["Northeast Asia"],
        ["south_china_sea", "sea_of_japan", "north_pacific"]),
    "sea_of_japan": ("Sea of Japan", 135, 39,
        ["Northeast Asia", "Eastern Europe"],
        ["east_china_sea", "north_pacific", "arctic"]),
    "north_pacific": ("North Pacific", -165, 28,
        ["Western North America", "Mexico", "Northeast Asia",
         "Southeast Asia"],
        ["east_china_sea", "sea_of_japan", "south_pacific",
         "caribbean", "arctic"]),
    "south_pacific": ("South Pacific", -150, -22,
        ["Australia", "New Zealand", "Pacific Islands",
         "Western South America", "Southern Cone"],
        ["north_pacific", "south_china_sea", "indian_ocean",
         "southern_ocean"]),
    "arctic": ("Arctic Ocean", 0, 78,
        ["Northern Europe", "Eastern Europe", "Central Asia",
         "Western North America", "Eastern North America"],
        ["north_atlantic", "north_pacific", "sea_of_japan"]),
    "southern_ocean": ("Southern Ocean", 60, -55,
        ["Southern Cone", "Southern Africa", "Australia",
         "New Zealand", "Antarctic Peninsula", "East Antarctica",
         "West Antarctica"],
        ["south_atlantic", "indian_ocean", "south_pacific"]),
}
ZONE_ALIASES = {"atlantic": "north_atlantic", "pacific": "north_pacific",
                "med": "mediterranean", "gulf": "persian_gulf",
                "indian": "indian_ocean", "southern": "southern_ocean",
                "japan": "sea_of_japan", "china": "south_china_sea"}


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _parse(iso):
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def zone_name(zone_id):
    return SEA_ZONES.get(zone_id, (str(zone_id),))[0]


def resolve_zone(text):
    """User text -> zone id: id/name/alias, subregion, or province."""
    needle = str(text or "").strip().lower().replace("-", " ") \
        .replace("_", " ")
    if not needle:
        return None
    if needle in ZONE_ALIASES:
        return ZONE_ALIASES[needle]
    for zid, (name, *_rest) in SEA_ZONES.items():
        if needle in (zid.replace("_", " "), name.lower()):
            return zid
    for zid, (name, _lon, _lat, subs, _nb) in SEA_ZONES.items():
        if any(needle == s.lower() for s in subs):
            return zid
    province = resolve_province(text)
    if province:
        sub = PROVINCE_TO_SUBREGION.get(province)
        for zid, (_n, _lo, _la, subs, _nb) in SEA_ZONES.items():
            if sub in subs:
                return zid
    hits = [zid for zid, (name, *_r) in SEA_ZONES.items()
            if needle in name.lower()]
    return hits[0] if len(hits) == 1 else None


def zones_for_subregions(subregions):
    return [zid for zid, (_n, _lo, _la, subs, _nb)
            in SEA_ZONES.items() if set(subs) & set(subregions)]


def home_zone(civ):
    """Zone off the coast of the civ's commonest subregion."""
    subs = Counter(PROVINCE_TO_SUBREGION.get(p) for p in
                   expand_owned((civ or {}).get(
                       "owned_territories") or []))
    subs.pop(None, None)
    for sub, _count in subs.most_common():
        zones = zones_for_subregions([sub])
        if zones:
            return zones[0]
    region = str((civ or {}).get("region") or "")
    return resolve_zone(region) or "north_atlantic"


def coast_zones(civ):
    """Every zone touching this civ's land."""
    subs = {PROVINCE_TO_SUBREGION.get(p) for p in
            expand_owned((civ or {}).get("owned_territories")
                         or [])}
    return zones_for_subregions(subs - {None})


def path_between(start, dest):
    """Shortest zone path (excluding start, including dest) or None."""
    if start not in SEA_ZONES or dest not in SEA_ZONES:
        return None
    if start == dest:
        return []
    seen, queue = {start}, deque([(start, [])])
    while queue:
        zone, path = queue.popleft()
        for nb in SEA_ZONES[zone][4]:
            if nb == dest:
                return path + [nb]
            if nb not in seen:
                seen.add(nb)
                queue.append((nb, path + [nb]))
    return None


def unit_size(unit):
    return sum((unit.get("units") or {}).values())


def unit_strength(unit, civ=None):
    table = STRENGTH.get(unit.get("kind"), {})
    base = sum(table.get(t, 0) * n
               for t, n in (unit.get("units") or {}).items())
    bonus = 0
    if civ:
        try:
            from bot import tech_branches
            fx = tech_branches.effects(civ)
            bonus = fx["navy" if unit.get("kind") == "fleet"
                       else "air"]
        except Exception:
            bonus = 0
    strength = base * (1 + bonus / 100.0)
    if not unit.get("supplied", True):
        strength *= 0.5
    return strength


def upkeep_per_hour(unit, civ=None):
    total = 0
    for typ, n in (unit.get("units") or {}).items():
        rate = CAPITAL_UPKEEP if typ in (
            "battleship", "aircraft_carrier", "bomber") \
            else UPKEEP.get(unit.get("kind"), 2)
        total += rate * n
    if civ and civ.get("has_port") and unit.get("zone") == \
            home_zone(civ) and not unit.get("path"):
        return 0                      # port = free home upkeep
    return total


def state_of(civ):
    units = [u for u in (civ or {}).get("task_forces") or []
             if isinstance(u, dict) and u.get("kind") in STRENGTH]
    return copy.deepcopy(units)


def _hop_minutes(kind, civ):
    minutes = HOP_MINUTES[kind]
    if civ and civ.get("has_port") and kind == "fleet":
        minutes = int(minutes * 0.75)
    return max(1, minutes)


def settle(civ, now=None):
    """Advance movement + upkeep on a civ doc copy.

    Returns (units, gold_due, events). Caller persists units and
    deducts min(gold, gold_due); a shortfall marks units
    unsupplied (half strength, missions paused) instead of
    deleting ships. Upkeep clock lives on each unit so settling
    twice never double-charges."""
    now = _now(now)
    units, events, gold_due = state_of(civ), [], 0
    gold = ((civ or {}).get("resources") or {}).get("gold") or 0
    for unit in units:
        # --- movement (offline sailing counts) ---
        while unit.get("path"):
            arrive = _parse(unit.get("arrive_at"))
            if arrive is None or arrive > now:
                break
            unit["zone"] = unit["path"].pop(0)
            if unit["path"]:
                hop = timedelta(minutes=_hop_minutes(
                    unit["kind"], civ))
                unit["depart_at"] = arrive.isoformat()
                unit["arrive_at"] = (arrive + hop).isoformat()
            else:
                unit["depart_at"] = unit["arrive_at"] = None
                events.append(
                    f"{'🚢' if unit['kind'] == 'fleet' else '✈️'} "
                    f"**{unit['name']}** arrived in "
                    f"**{zone_name(unit['zone'])}**.")
                if unit.get("mission") == "recall":
                    unit["mission"] = "idle"
                    unit["recall_ready"] = True
        # --- upkeep ---
        since = _parse(unit.get("upkeep_at")) or now
        hours = min(48.0, max(0.0,
                              (now - since).total_seconds() / 3600))
        due = int(upkeep_per_hour(unit, civ) * hours)
        if due:
            gold_due += due
            unit["upkeep_at"] = now.isoformat()
        elif hours >= 1:
            unit["upkeep_at"] = now.isoformat()
    if gold_due > gold:
        newly = [u for u in units if upkeep_per_hour(u, civ)
                 and u.get("supplied", True)]
        for unit in units:
            if upkeep_per_hour(unit, civ):
                unit["supplied"] = False
        if newly:
            events.append("⚠️ Task-force upkeep unpaid — units are "
                          "unsupplied (half strength, missions "
                          "paused) until you have gold.")
    elif gold_due:
        for unit in units:
            unit["supplied"] = True
    return units, min(gold_due, max(0, gold)), events


def settle_and_persist(db, uid, now=None):
    civ = db.get_civilization(str(uid))
    if not civ:
        return None, []
    units, due, events = settle(civ, now)
    if units != (civ.get("task_forces") or []) or due:
        resources = dict(civ.get("resources") or {})
        resources["gold"] = max(0, (resources.get("gold") or 0) - due)
        db.update_civilization(str(uid), {
            "task_forces": units, "resources": resources})
        civ = dict(civ, task_forces=units, resources=resources)
    return civ, events


def _next_id(units, kind):
    used = {u.get("id") for u in units}
    for i in range(1, MAX_UNITS + 1):
        if f"{kind}{i}" not in used:
            return f"{kind}{i}"
    return None


def deploy(db, uid, kind, count=None, unit_type=None, now=None):
    """Pool -> new fleet/squadron in home waters. Port owners with
    no ships get a 3-frigate expedition fleet instead."""
    now, uid = _now(now), str(uid)
    if kind not in STRENGTH:
        return {"status": "error", "reason": "bad_kind"}
    pool_name = POOL[kind]
    outcome = {}

    def mutator(docs):
        civ = docs.get(("civilizations", uid))
        if not civ:
            return {"status": "error", "reason": "no_civilization"}, []
        units, _due, _ev = settle(civ, now)
        mine = [u for u in units if u["kind"] == kind]
        if len(mine) >= MAX_UNITS:
            return {"status": "error", "reason": "max_units",
                    "max": MAX_UNITS}, []
        pool = dict(docs.get((pool_name, uid)) or {})
        available = {t: int(pool.get(t) or 0)
                     for t in STRENGTH[kind]}
        expedition = False
        if sum(available.values()) == 0:
            ready = _parse(civ.get("expedition_ready_at"))
            if kind == "fleet" and civ.get("has_port") and \
                    not any(u.get("expedition") for u in units) and \
                    (ready is None or ready <= now):
                taken = {"frigate": 3}
                expedition = True
            else:
                return {"status": "error", "reason": "empty_pool",
                        "pool": pool_name}, []
        else:
            want = MAX_SIZE[kind] if count is None else max(
                1, min(int(count), MAX_SIZE[kind]))
            taken = {}
            order = [unit_type] if unit_type in STRENGTH[kind] \
                else list(STRENGTH[kind])
            for typ in order:
                take = min(available.get(typ, 0), want)
                if take:
                    taken[typ] = take
                    want -= take
                if want <= 0:
                    break
            if not taken:
                return {"status": "error", "reason": "empty_pool",
                        "pool": pool_name}, []
        unit_id = _next_id(units, kind)
        unit = {
            "id": unit_id, "kind": kind,
            "name": f"{civ.get('name', 'Unknown')} "
                    f"{'Fleet' if kind == 'fleet' else 'Squadron'} "
                    f"{unit_id[-1]}",
            "units": taken, "zone": home_zone(civ), "path": [],
            "depart_at": None, "arrive_at": None,
            "mission": "idle", "target_id": None,
            "target_name": None, "supplied": True,
            "expedition": expedition,
            "upkeep_at": now.isoformat(),
            "last_effect_at": now.isoformat(),
            "created_at": now.isoformat(),
        }
        units.append(unit)
        writes = [("update", "civilizations", uid,
                   {"task_forces": units})]
        if not expedition:
            for typ, n in taken.items():
                pool[typ] = max(0, int(pool.get(typ) or 0) - n)
            writes.append(("set", pool_name, uid, pool))
        outcome["unit"] = unit
        return {"status": "ok", "unit": unit}, writes

    ok, result = db.transact_documents(
        [("civilizations", uid), (pool_name, uid)], mutator)
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    return result


def _mutate_unit(db, uid, unit_id, fn, now=None):
    """settle + apply fn(unit, civ) -> result dict; persist units."""
    now, uid = _now(now), str(uid)
    civ, _events = settle_and_persist(db, uid, now)
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    units = state_of(civ)
    unit = next((u for u in units if u.get("id") == unit_id), None)
    if unit is None and unit_id in ("fleet", "squadron"):
        unit = next((u for u in units
                     if u["kind"] == unit_id), None)
    if unit is None:
        return {"status": "error", "reason": "no_unit",
                "units": [u["id"] for u in units]}
    result = fn(unit, civ, units)
    if result.get("status") == "ok":
        db.update_civilization(uid, {"task_forces": units})
        result["unit"] = unit
    return result


def order_move(db, uid, unit_id, dest_zone, now=None):
    now = _now(now)

    def fn(unit, civ, units):
        if dest_zone not in SEA_ZONES:
            return {"status": "error", "reason": "bad_zone"}
        start = unit["path"][-1] if unit.get("path") else unit["zone"]
        path = path_between(start, dest_zone)
        if path is None:
            return {"status": "error", "reason": "unreachable"}
        if unit["kind"] == "squadron":
            home_path = path_between(home_zone(civ), dest_zone)
            if home_path is None or len(home_path) > SQUADRON_RANGE:
                return {"status": "error", "reason": "out_of_range",
                        "range": SQUADRON_RANGE}
        if not path and not unit.get("path"):
            return {"status": "error", "reason": "already_there",
                    "zone": dest_zone}
        if unit.get("path"):
            # Re-route from the zone it's sailing to.
            unit["path"] = unit["path"][:1] + path
        else:
            unit["path"] = path
            hop = timedelta(minutes=_hop_minutes(unit["kind"], civ))
            unit["depart_at"] = now.isoformat()
            unit["arrive_at"] = (now + hop).isoformat()
        if unit.get("mission") in ("blockade", "bombard"):
            unit["mission"] = "idle"
            unit["target_id"] = unit["target_name"] = None
        return {"status": "ok", "path": list(unit["path"]),
                "eta_minutes": len(unit["path"]) *
                _hop_minutes(unit["kind"], civ)}
    return _mutate_unit(db, uid, unit_id, fn, now)


def set_mission(db, uid, unit_id, mission, target=None,
                at_war=False, now=None):
    """target: (target_id, target_civ) for blockade/bombard."""
    def fn(unit, civ, units):
        if mission not in MISSIONS:
            return {"status": "error", "reason": "bad_mission"}
        if unit["kind"] not in MISSION_KINDS[mission]:
            return {"status": "error", "reason": "wrong_kind",
                    "mission": mission}
        if unit.get("path"):
            return {"status": "error", "reason": "underway"}
        if mission in ("blockade", "bombard"):
            if not target:
                return {"status": "error", "reason": "no_target"}
            target_id, target_civ = target
            if str(target_id) == str(uid):
                return {"status": "error", "reason": "self"}
            if not at_war:
                return {"status": "error", "reason": "not_at_war"}
            if unit["zone"] not in coast_zones(target_civ):
                return {"status": "error", "reason": "not_on_coast",
                        "zone": unit["zone"],
                        "coast": coast_zones(target_civ)}
            unit["target_id"] = str(target_id)
            unit["target_name"] = (target_civ or {}).get("name")
        else:
            unit["target_id"] = unit["target_name"] = None
        unit["mission"] = mission
        unit["last_effect_at"] = _now(now).isoformat()
        return {"status": "ok", "mission": mission}
    return _mutate_unit(db, uid, unit_id, fn, now)


def recall(db, uid, unit_id, now=None):
    """Sail home, then ships/planes return to the pool (expedition
    frigates disband). Instant if already in home waters."""
    now = _now(now)
    civ, _ev = settle_and_persist(db, str(uid), now)
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    units = state_of(civ)
    unit = next((u for u in units if u.get("id") == unit_id), None)
    if unit is None and unit_id in ("fleet", "squadron"):
        unit = next((u for u in units if u["kind"] == unit_id), None)
    if unit is None:
        return {"status": "error", "reason": "no_unit"}
    home = home_zone(civ)
    if unit["zone"] != home or unit.get("path"):
        result = order_move(db, uid, unit["id"], home, now)
        if result.get("status") == "ok":
            _mutate_unit(db, uid, unit["id"],
                         lambda u, c, us: (u.update(
                             mission="recall", target_id=None,
                             target_name=None),
                             {"status": "ok"})[1], now)
            result["recalling"] = True
        return result
    return _disband(db, uid, unit, units, now)


def _disband(db, uid, unit, units, now):
    units = [u for u in units if u["id"] != unit["id"]]
    updates = {"task_forces": units}
    if unit.get("expedition"):
        updates["expedition_ready_at"] = (
            now + timedelta(hours=6)).isoformat()
    db.update_civilization(str(uid), updates)
    if not unit.get("expedition"):
        pool = POOL[unit["kind"]]
        if pool == "navy":
            db.update_navy(str(uid), dict(unit["units"]))
        else:
            db.update_airforce(str(uid), dict(unit["units"]))
    return {"status": "ok", "returned": dict(unit["units"]),
            "expedition": bool(unit.get("expedition"))}


def _damage_unit(unit, strength_loss, rng):
    """Remove units worth ~strength_loss (weakest first)."""
    table = STRENGTH[unit["kind"]]
    lost = {}
    remaining = strength_loss
    for typ in sorted(unit["units"], key=lambda t: table.get(t, 0)):
        while unit["units"].get(typ, 0) > 0 and remaining > 0:
            if rng.random() * table.get(typ, 10) > remaining and \
                    unit_size(unit) > 1:
                remaining = 0
                break
            unit["units"][typ] -= 1
            lost[typ] = lost.get(typ, 0) + 1
            remaining -= table.get(typ, 10)
        if unit["units"].get(typ, 0) <= 0:
            unit["units"].pop(typ, None)
    return lost


def _at_war(db, a_id, b_id):
    try:
        from bot.war_score import ongoing_wars_for
        return any({str(w.get("attacker_id")),
                    str(w.get("defender_id"))} ==
                   {str(a_id), str(b_id)}
                   for w in ongoing_wars_for(db, a_id))
    except Exception:
        return False


def tick_world(db, now=None, rng=None, civs=None):
    """One campaign tick for every civ with task forces + bot AI.

    Applies due mission effects (30-min cadence per unit),
    intercepts, bot deployment/orders. Returns event strings.
    Bounded: only civs that have units or are bots at war."""
    now, rng = _now(now), rng or random
    events = []
    civs = civs if civs is not None else \
        (db.get_all_civilizations() or [])
    by_id = {str(c["user_id"]): c for c in civs if c.get("user_id")}
    # settle everyone with units first (movement/upkeep)
    for civ in civs:
        if civ.get("task_forces"):
            settled, ev = settle_and_persist(
                db, str(civ["user_id"]), now)
            if settled:
                by_id[str(civ["user_id"])] = settled
                events.extend(ev)
    # recalled units that reached home waters disband to the pool
    for civ in list(by_id.values()):
        for unit in state_of(civ):
            if unit.get("recall_ready"):
                _disband(db, str(civ["user_id"]), unit,
                         state_of(civ), now)
                events.append(
                    f"🏠 **{unit['name']}** recalled — units back "
                    f"in port.")
                refreshed = db.get_civilization(
                    str(civ["user_id"]))
                if refreshed:
                    by_id[str(civ["user_id"])] = refreshed
                    civ = refreshed
    # bot AI: deploy + send at enemies
    for civ in list(by_id.values()):
        if civ.get("is_bot"):
            events.extend(_bot_orders(db, civ, by_id, now, rng))
            refreshed = db.get_civilization(str(civ["user_id"]))
            if refreshed:
                by_id[str(civ["user_id"])] = refreshed
    # mission effects
    for civ in list(by_id.values()):
        for unit in state_of(civ):
            if unit.get("path") or not unit.get("supplied", True):
                continue
            last = _parse(unit.get("last_effect_at")) or now
            if now - last < EFFECT_EVERY:
                continue
            event = _apply_mission(db, civ, unit, by_id, now, rng)
            if event:
                events.append(event)
            _stamp_effect(db, civ, unit, now)
            refreshed = db.get_civilization(str(civ["user_id"]))
            if refreshed:
                by_id[str(civ["user_id"])] = refreshed
                civ = refreshed
    return events


def _stamp_effect(db, civ, unit, now):
    fresh = db.get_civilization(str(civ["user_id"])) or civ
    units = state_of(fresh)
    for u in units:
        if u["id"] == unit["id"]:
            u["last_effect_at"] = now.isoformat()
            # keep combat losses written by _apply_mission
            u["units"] = unit["units"]
            if not u["units"]:
                units.remove(u)
            break
    db.update_civilization(str(civ["user_id"]),
                           {"task_forces": units})


def _apply_mission(db, civ, unit, by_id, now, rng):
    mission = unit.get("mission")
    uid = str(civ["user_id"])
    strength = unit_strength(unit, civ)
    if mission == "patrol":
        if unit["zone"] == home_zone(civ):
            pop = dict(civ.get("population") or {})
            pop["happiness"] = min(100, (pop.get("happiness") or 50)
                                   + 1)
            db.update_civilization(uid, {"population": pop})
        return None
    if mission == "intercept":
        enemies = []
        for other in by_id.values():
            if str(other["user_id"]) == uid:
                continue
            for ou in state_of(other):
                if ou["zone"] == unit["zone"] and not ou.get("path"):
                    enemies.append((other, ou))
        if not enemies:
            return None
        other, ou = enemies[0]
        war = _at_war(db, uid, other["user_id"])
        # Same narrowed battle roll as .attack (was U(0.7,1.3),
        # wide enough for a half-strength unit to win ~1 in 6).
        from bot.battle_tactics import DEFENDER_ROLL as _DR
        my_roll = strength * rng.uniform(*_DR)
        their_roll = unit_strength(ou, other) \
            * rng.uniform(*_DR)
        my_lost = _damage_unit(unit, their_roll * 0.25, rng)
        their_lost = _damage_unit(ou, my_roll * 0.25, rng)
        _persist_unit(db, other, ou)
        note = "" if war else " (peacetime incident! -15 relations)"
        if not war:
            _bump_relations(db, uid, other["user_id"], -15)
            _bump_relations(db, str(other["user_id"]), uid, -15)
        return (f"💥 **{unit['name']}** intercepted "
                f"**{ou['name']}** in {zone_name(unit['zone'])}: "
                f"lost {sum(my_lost.values())}, sank/shot down "
                f"{sum(their_lost.values())}.{note}")
    if mission in ("blockade", "bombard"):
        # Fresh read: by_id may be a stale bulk snapshot and we
        # are about to rewrite their gold/soldiers.
        target = db.get_civilization(str(unit.get("target_id"))) \
            or by_id.get(str(unit.get("target_id")))
        if not target or not _at_war(db, uid, target["user_id"]):
            _set_unit_mission(db, civ, unit, "idle")
            return (f"🕊️ **{unit['name']}** stood down — war with "
                    f"{unit.get('target_name') or 'target'} is over.")
        if unit["zone"] not in coast_zones(target):
            return None
        resources = dict(target.get("resources") or {})
        gold = resources.get("gold") or 0
        if mission == "blockade":
            drain = int(min(gold * 0.02, strength * 1.5))
            if drain <= 0:
                return None
            resources["gold"] = gold - drain
            db.update_civilization(str(target["user_id"]), {
                "resources": resources,
                "blockaded_until": (now + timedelta(hours=1))
                .isoformat(), "blockaded_by": civ.get("name")})
            mine = dict(civ.get("resources") or {})
            mine["gold"] = (mine.get("gold") or 0) + drain // 2
            db.update_civilization(uid, {"resources": mine})
            civ["resources"] = mine
            lost = _damage_unit(unit, strength * 0.02, rng)
            note = (f" Coastal guns sank "
                    f"{sum(lost.values())} of yours."
                    if lost else "")
            return (f"🚢 **{unit['name']}** blockaded "
                    f"**{target.get('name')}**: drained {drain:,}g "
                    f"of trade (you took {drain // 2:,}g).{note}")
        military = dict(target.get("military") or {})
        soldiers = military.get("soldiers") or 0
        kills = int(min(soldiers, strength * rng.uniform(0.4, 0.9)))
        damage = int(min(gold * 0.01, strength))
        military["soldiers"] = soldiers - kills
        resources["gold"] = gold - damage
        db.update_civilization(str(target["user_id"]), {
            "military": military, "resources": resources})
        icon = "✈️" if unit["kind"] == "squadron" else "🚢"
        # Return fire / AA: bombardment is not free farming.
        lost = _damage_unit(unit, strength * 0.03, rng)
        note = (f" AA/coastal fire destroyed "
                f"{sum(lost.values())} of yours." if lost else "")
        return (f"{icon} **{unit['name']}** bombarded "
                f"**{target.get('name')}**: {kills:,} soldiers "
                f"killed, {damage:,}g damage.{note}")
    return None


def _persist_unit(db, civ, unit):
    units = [u for u in state_of(civ) if u["id"] != unit["id"]]
    if unit["units"]:
        units.append(unit)
    db.update_civilization(str(civ["user_id"]),
                           {"task_forces": units})


def _set_unit_mission(db, civ, unit, mission):
    unit["mission"] = mission
    unit["target_id"] = unit["target_name"] = None
    _persist_unit(db, civ, unit)


def _bump_relations(db, uid, other_id, points):
    civ = db.get_civilization(str(uid))
    if not civ:
        return
    relations = dict(civ.get("relations") or {})
    relations[str(other_id)] = (relations.get(str(other_id)) or 0) \
        + points
    db.update_civilization(str(uid), {"relations": relations})


def _bot_orders(db, bot, by_id, now, rng):
    """Bots use campaigns: at war + navy_ships -> deploy a fleet,
    sail to the enemy coast, blockade; squadron bombards."""
    events = []
    uid = str(bot["user_id"])
    try:
        from bot.war_score import ongoing_wars_for
        wars = ongoing_wars_for(db, uid)
    except Exception:
        wars = []
    if not wars:
        return events
    war = wars[0]
    enemy_id = str(war["defender_id"]
                   if str(war["attacker_id"]) == uid
                   else war["attacker_id"])
    enemy = by_id.get(enemy_id)
    if not enemy:
        return events
    units = state_of(bot)
    fleet = next((u for u in units if u["kind"] == "fleet"), None)
    if fleet is None and (bot.get("navy_ships") or 0) > 0 and \
            rng.random() < 0.7:
        # Bot navy_ships is abstract: field them as frigates
        # without touching a pool bots don't have.
        ships = min(MAX_SIZE["fleet"], int(bot["navy_ships"]))
        fleet = {"id": "fleet1", "kind": "fleet",
                 "name": f"{bot.get('name')} Fleet 1",
                 "units": {"frigate": ships},
                 "zone": home_zone(bot), "path": [],
                 "depart_at": None, "arrive_at": None,
                 "mission": "idle", "target_id": None,
                 "target_name": None, "supplied": True,
                 "expedition": False, "upkeep_at": now.isoformat(),
                 "last_effect_at": now.isoformat(),
                 "created_at": now.isoformat()}
        units.append(fleet)
        db.update_civilization(uid, {"task_forces": units})
        events.append(f"🚢 **{bot.get('name')}** deployed a fleet "
                      f"of {ships} toward **{enemy.get('name')}**.")
    if fleet and not fleet.get("path"):
        coast = coast_zones(enemy)
        if coast and fleet["zone"] not in coast:
            result = order_move(db, uid, fleet["id"], coast[0], now)
            if result.get("status") == "ok":
                events.append(
                    f"🚢 **{fleet['name']}** sailing to "
                    f"{zone_name(coast[0])} to blockade "
                    f"**{enemy.get('name')}**.")
        elif coast and fleet.get("mission") != "blockade":
            set_mission(db, uid, fleet["id"], "blockade",
                        target=(enemy_id, enemy), at_war=True,
                        now=now)
            events.append(f"🚢 **{fleet['name']}** is blockading "
                          f"**{enemy.get('name')}**!")
    return events


def map_markers(civs):
    """[{kind, zone, lon, lat, label, owner}] for the map renderer."""
    markers = []
    for civ in civs or []:
        for unit in state_of(civ):
            zone = SEA_ZONES.get(unit.get("zone"))
            if not zone:
                continue
            markers.append({
                "kind": unit["kind"], "zone": unit["zone"],
                "lon": zone[1], "lat": zone[2],
                "label": f"{civ.get('name', '?')} "
                         f"{'fleet' if unit['kind'] == 'fleet' else 'sqdn'}"
                         f" x{unit_size(unit)}",
                "owner": str(civ.get("user_id")),
                "underway": bool(unit.get("path")),
                "mission": unit.get("mission")})
    return markers


def unit_line(unit, civ=None, now=None):
    now = _now(now)
    icon = "🚢" if unit["kind"] == "fleet" else "✈️"
    comp = ", ".join(f"{n} {t.replace('_', ' ')}"
                     for t, n in (unit.get("units") or {}).items())
    where = zone_name(unit["zone"])
    if unit.get("path"):
        arrive = _parse(unit.get("arrive_at"))
        mins = max(0, int(((arrive - now).total_seconds()
                           if arrive else 0) // 60))
        where += (f" → {' → '.join(zone_name(z) for z in unit['path'])}"
                  f" (next landfall {mins}m)")
    mission = unit.get("mission") or "idle"
    if unit.get("target_name"):
        mission += f" vs {unit['target_name']}"
    return (f"{icon} **{unit['name']}** (`{unit['id']}`) — {comp} · "
            f"⚔️{unit_strength(unit, civ):.0f} · 📍{where} · "
            f"🎯{mission} · upkeep "
            f"{upkeep_per_hour(unit, civ)}g/h"
            + ("" if unit.get("supplied", True) else " · ⚠️unsupplied")
            + (" · ⚓expedition" if unit.get("expedition") else ""))
