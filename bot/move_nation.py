"""Relocate your nation (.move).

Two price tiers (Aahil, 2026-12-28):
- 15,000 gold: pick a REGION (continent or subregion) — the bot
  picks a contiguous cluster of free land inside it.
- 25,000 gold: pick a SPECIFIC COUNTRY — cluster starts in that
  country (free provinces first), spilling to the nearest free
  land when the country itself doesn't have room.

Semantics: the player keeps their civilization (stats, army,
gold minus the fee); old territory becomes unclaimed; new
territory has the SAME province count as the old (minimum 1).
If the target can't fit that many free provinces, the move
fails and nothing is charged. Blocked while at war (incl.
civil war) and on a 7-day cooldown after each move.
"""
import logging
import random
from datetime import timedelta

from bot import adjacency
from bot.regions import (ALL_PROVINCES, PROVINCES,
                         PROVINCE_TO_SUBREGION, SUBREGION_TO_CONTINENT,
                         resolve_province, states_of)
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

REGION_COST = 15_000
COUNTRY_COST = 25_000
COOLDOWN_DAYS = 7
CONTINENTS = ["Europe", "Asia", "Africa", "North America",
              "South America", "Oceania"]


def resolve_destination(text):
    """User text -> (kind, label, cost) or None.

    kind "region": continent or subregion name (15k).
    kind "country": parent country or single province (25k);
    label is the canonical country/province name."""
    needle = str(text or "").strip().lower()
    if not needle:
        return None
    for continent in CONTINENTS:
        if continent.lower() == needle:
            return ("region", continent, REGION_COST)
    for subregion in PROVINCES:
        if subregion.lower() == needle:
            return ("region", subregion, REGION_COST)
    # Parent country (Germany, Japan...) before province match so
    # the whole country is the anchor, not just its capital.
    from bot.regions import PARENT_STATES
    for parent in PARENT_STATES:
        if parent.lower() == needle:
            return ("country", parent, COUNTRY_COST)
    province = resolve_province(text)
    if province:
        return ("country", province, COUNTRY_COST)
    return None


def _claimed_provinces(db, exclude_user_id):
    claimed = set()
    for province, data in (db.get_all_territories() or {}).items():
        owner = (data or {}).get("owner_id")
        if owner and str(owner) != str(exclude_user_id):
            claimed.add(province)
    for civ in db.get_all_civilizations() or []:
        if str(civ.get("user_id")) == str(exclude_user_id):
            continue
        claimed.update(civ.get("owned_territories") or [])
    return claimed


def _cluster_from(start, count, allowed, claimed):
    """BFS contiguous cluster of `count` free provinces from
    start, staying inside `allowed` (None = anywhere). Land
    adjacency first, sea links as fallback so islands work.
    Returns [] when count can't be reached from this start."""
    if start in claimed or (allowed is not None
                             and start not in allowed):
        return []
    chosen = [start]
    seen = {start}
    frontier = [start]
    while len(chosen) < count and frontier:
        nxt = []
        for province in frontier:
            for sea in (False, True):
                for adj in sorted(adjacency.neighbors(
                        province, sea=sea)):
                    if adj in seen or adj in claimed:
                        continue
                    if allowed is not None and adj not in allowed:
                        continue
                    seen.add(adj)
                    chosen.append(adj)
                    nxt.append(adj)
                    if len(chosen) >= count:
                        return chosen
        frontier = nxt
    return chosen if len(chosen) >= count else []


def plan_move(db, user_id, destination, rng=None):
    """Preview a move without charging. Returns dict with ok /
    error, kind, label, cost, old_provinces, new_provinces."""
    rng = rng or random
    resolved = resolve_destination(destination)
    if not resolved:
        return {"ok": False, "error": "unknown_destination"}
    kind, label, cost = resolved
    civ = db.get_civilization(str(user_id))
    if not civ:
        return {"ok": False, "error": "no_civilization"}
    old = list(civ.get("owned_territories") or [])
    count = max(1, len(old))
    claimed = _claimed_provinces(db, user_id)
    claimed.update(old)  # actually move: new land != old land
    if kind == "region":
        if label in CONTINENTS:
            allowed = {p for p in ALL_PROVINCES
                       if SUBREGION_TO_CONTINENT.get(
                           PROVINCE_TO_SUBREGION.get(p)) == label}
        else:
            allowed = set(PROVINCES.get(label) or [])
        free = [p for p in allowed if p not in claimed]
        rng.shuffle(free)
        new = []
        for start in free:
            new = _cluster_from(start, count, allowed, claimed)
            if new:
                break
    else:
        anchors = states_of(label) or [label]
        free_anchors = [p for p in anchors if p not in claimed]
        rng.shuffle(free_anchors)
        new = []
        for start in free_anchors:
            new = _cluster_from(start, count, None, claimed)
            if new:
                break
        if not new:
            # Country full/taken: nearest free land to it (BFS
            # over land+sea from every anchor province).
            seen = set(anchors)
            frontier = list(anchors)
            nearest = None
            while frontier and nearest is None:
                nxt = []
                for province in frontier:
                    for adj in sorted(adjacency.neighbors(
                            province, sea=True)):
                        if adj in seen:
                            continue
                        seen.add(adj)
                        if adj not in claimed:
                            nearest = adj
                            break
                        nxt.append(adj)
                    if nearest:
                        break
                frontier = nxt
            if nearest:
                new = _cluster_from(nearest, count, None, claimed)
    if not new:
        return {"ok": False, "error": "insufficient_land",
                "kind": kind, "label": label, "cost": cost,
                "needed": count}
    return {"ok": True, "kind": kind, "label": label,
            "cost": cost, "old_provinces": old,
            "new_provinces": new}


def execute_move(db, user_id, destination, rng=None, now=None):
    """Validate guards, charge atomically, swap territory.
    Returns plan dict plus ok/error; on any error nothing is
    charged and land is untouched."""
    now = now or utcnow()
    user_id = str(user_id)
    civ = db.get_civilization(user_id)
    if not civ:
        return {"ok": False, "error": "no_civilization"}
    if (civ.get("civil_war") or {}).get("active"):
        return {"ok": False, "error": "civil_war"}
    if len(((civ.get("union") or {}).get("members")) or []) >= 2:
        # Fee would bypass the union shared pool / desync copies.
        return {"ok": False, "error": "in_union"}
    wars = db.get_wars(user_id, status="ongoing",
                       resolve_names=False) or []
    if wars:
        return {"ok": False, "error": "at_war", "wars": len(wars)}
    last = parse_iso_utc(civ.get("last_move_at") or "")
    if last is not None and now - last < timedelta(
            days=COOLDOWN_DAYS):
        ready = last + timedelta(days=COOLDOWN_DAYS)
        return {"ok": False, "error": "cooldown",
                "ready_at": iso_utc(ready)}
    plan = plan_move(db, user_id, destination, rng=rng)
    if not plan["ok"]:
        return plan
    gold = (civ.get("resources") or {}).get("gold", 0)
    if gold < plan["cost"]:
        return {"ok": False, "error": "insufficient_gold",
                "cost": plan["cost"], "gold": gold,
                "kind": plan["kind"], "label": plan["label"]}
    new = plan["new_provinces"]
    # Charge + civ swap in ONE atomic write; guard re-checks the
    # cooldown inside the transaction so a double-confirm can't
    # move (or pay) twice.
    def _guard(fresh):
        last_fresh = parse_iso_utc(fresh.get("last_move_at") or "")
        return last_fresh is None or now - last_fresh >= timedelta(
            days=COOLDOWN_DAYS)

    ok, reason = db.spend_resources_transactional(
        user_id, {"gold": plan["cost"]},
        extra_updates={
            "owned_territories": list(new),
            "capital_province": new[0],
            "region": PROVINCE_TO_SUBREGION.get(new[0]),
            "last_move_at": iso_utc(now),
        }, guard=_guard)
    if not ok:
        return {"ok": False,
                "error": "insufficient_gold"
                if reason == "insufficient" else "cooldown",
                "cost": plan["cost"], "gold": gold,
                "kind": plan["kind"], "label": plan["label"]}
    # Territory docs: vacate old, claim new. Civ doc already
    # swapped atomically above; these mirror it for map/owner
    # lookups.
    batch = db.client.batch()
    for province in plan["old_provinces"]:
        batch.delete(db.client.collection("territories")
                     .document(province))
    for province in new:
        batch.set(db.client.collection("territories")
                  .document(province),
                  {"owner_id": user_id,
                   "conquered_at": iso_utc(now),
                   "previous_owner": None})
    batch.commit()
    db.invalidate_bulk_cache("civilizations", "territories")
    db._notify_civ_write(user_id)
    plan["gold_after"] = gold - plan["cost"]
    logger.info("Nation %s moved to %s (%s) for %d gold",
                user_id, plan["label"], plan["kind"], plan["cost"])
    return plan
