"""Starter land guarantee: new / landless players always get land.

Bug (2026-12-28): bots expanded over the whole map, a friend
.started and had no unclaimed province to .expand into — stuck
with 0 provinces. Fixes, in layers:

1. ``grant_starter_land`` — a civ with 0 provinces gets a
   contiguous cluster of STARTER_PROVINCES (3). Free land first;
   if the map is full, carve from the weakest bot (EASY first,
   then fewest soldiers/provinces — never player land, never a
   bot's capital, never leaving a bot with 0 provinces).
   Gold/soldiers are topped up to floors so the new nation can
   actually expand/attack (2,000 gold / 75 soldiers).
2. Bot expansion reserve (bot_countries tick): bots stop
   expanding into unclaimed land once only RESERVE_FRACTION
   (15%) of the map is unclaimed, leaving room for new players.
   Historic seeding/respawn/war capture are unchanged.
3. Rescue paths: .start / .expand / .move on a 0-province civ
   call this for free instead of dead-ending.
"""
import logging
import random

from bot import adjacency
from bot.regions import ALL_PROVINCES, PROVINCE_TO_SUBREGION
from bot.utils import iso_utc, utcnow

logger = logging.getLogger(__name__)

STARTER_PROVINCES = 3
RESERVE_FRACTION = 0.15
STARTER_GOLD_FLOOR = 2000
STARTER_SOLDIER_FLOOR = 75
_TIER_RANK = {"easy": 0, "medium": 1, "hard": 2}


def reserve_provinces(total=None):
    total = total or len(ALL_PROVINCES)
    return max(STARTER_PROVINCES, int(total * RESERVE_FRACTION))


def _cluster(start, count, allowed):
    """Contiguous cluster of `count` provinces from `allowed`
    starting at start (land adjacency first, sea fallback)."""
    if start not in allowed:
        return []
    chosen, seen, frontier = [start], {start}, [start]
    while len(chosen) < count and frontier:
        nxt = []
        for province in frontier:
            for sea in (False, True):
                for adj in sorted(adjacency.neighbors(province, sea=sea)):
                    if adj in seen or adj not in allowed:
                        continue
                    seen.add(adj)
                    chosen.append(adj)
                    nxt.append(adj)
                    if len(chosen) >= count:
                        return chosen
        frontier = nxt
    return chosen if len(chosen) >= count else []


def _ownership(db):
    """province -> owner_id from territory docs + civ docs."""
    owner = {}
    for province, data in (db.get_all_territories() or {}).items():
        oid = (data or {}).get("owner_id")
        if oid:
            owner[province] = str(oid)
    civs = {}
    for civ in db.get_all_civilizations() or []:
        uid = str(civ.get("user_id"))
        civs[uid] = civ
        for province in civ.get("owned_territories") or []:
            owner.setdefault(province, uid)
    return owner, civs


def plan_starter_land(db, user_id, rng=None):
    """Pick starter provinces without writing. Returns dict:
    provinces, carved_from (bot civ or None), source."""
    rng = rng or random
    user_id = str(user_id)
    owner, civs = _ownership(db)
    claimed = set(owner)
    free = [p for p in ALL_PROVINCES if p not in claimed]
    rng.shuffle(free)
    for start in free:
        cluster = _cluster(start, STARTER_PROVINCES, set(free))
        if cluster:
            return {"provinces": cluster, "carved_from": None,
                    "source": "free"}
    if free:  # some free land, just no full cluster: take what's free
        return {"provinces": free[:STARTER_PROVINCES],
                "carved_from": None, "source": "free"}
    # Map full: carve from the weakest bot.
    bots = [c for uid, c in civs.items()
            if c.get("is_bot") and uid != user_id
            and len(c.get("owned_territories") or []) > STARTER_PROVINCES]
    bots.sort(key=lambda c: (
        _TIER_RANK.get(str(c.get("bot_tier") or "medium").lower(), 1),
        (c.get("military") or {}).get("soldiers", 0),
        len(c.get("owned_territories") or [])))
    for bot in bots:
        owned = [p for p in (bot.get("owned_territories") or [])
                 if p != bot.get("capital_province")]
        rng.shuffle(owned)
        for start in owned:
            cluster = _cluster(start, STARTER_PROVINCES, set(owned))
            if cluster:
                return {"provinces": cluster, "carved_from": bot,
                        "source": "carved"}
    return {"provinces": [], "carved_from": None, "source": "none"}


def grant_starter_land(db, user_id, rng=None, now=None):
    """Grant starter land to a 0-province civ. Idempotent: a civ
    that already has land is returned untouched. Returns dict
    with provinces / carved_from_name / topped_up, or None when
    no civ / no land could be found (all-player full map).

    The grant runs in one transaction that re-reads the civ (and
    the carved bot + territory docs) at commit time. The old
    batch wrote whole resources/military dicts snapshotted before
    planning, so gold/soldiers earned (or spent) between the read
    and the commit were clobbered back to the snapshot, and a
    province claimed in between was silently overwritten. Now
    the top-up is a field-level max(current, floor) computed on
    the fresh doc, ownership is re-verified, and a lost race
    replans once instead of overwriting."""
    now = now or utcnow()
    user_id = str(user_id)
    for _attempt in range(2):
        civ = db.get_civilization(user_id)
        if not civ:
            return None
        if civ.get("owned_territories"):
            return {"provinces": list(civ["owned_territories"]),
                    "carved_from_name": None, "already": True,
                    "topped_up": False}
        plan = plan_starter_land(db, user_id, rng=rng)
        provinces = plan["provinces"]
        if not provinces:
            return None
        carved = plan["carved_from"]
        carved_id = str(carved.get("user_id")) if carved else None
        specs = [("civilizations", user_id)]
        if carved_id:
            specs.append(("civilizations", carved_id))
        specs += [("territories", province) for province in provinces]

        def _mutate(docs):
            fresh = docs.get(("civilizations", user_id))
            if fresh is None:
                return ({"status": "missing"}, [])
            if fresh.get("owned_territories"):
                return ({"status": "already",
                         "provinces": list(
                             fresh["owned_territories"])}, [])
            # Ownership re-check: free provinces must still be
            # free, carved ones must still be the bot's.
            for province in provinces:
                territory = docs.get(("territories", province))
                owner = (territory or {}).get("owner_id")
                expected = carved_id  # None for free land
                if owner is not None and str(owner) != str(expected):
                    return ({"status": "raced"}, [])
            writes = []
            if carved_id:
                bot = docs.get(("civilizations", carved_id))
                if bot is None:
                    return ({"status": "raced"}, [])
                owned = bot.get("owned_territories") or []
                if not all(p in owned for p in provinces):
                    return ({"status": "raced"}, [])
                remaining = [p for p in owned if p not in provinces]
                writes.append(("update", "civilizations", carved_id,
                               {"owned_territories": remaining}))
            # Field-level top-up on the FRESH doc: only the two
            # floored fields are written, as max(current, floor),
            # so concurrent changes to gold/soldiers/other
            # resources survive.
            resources = fresh.get("resources")
            military = fresh.get("military")
            gold = (resources or {}).get("gold") \
                if isinstance(resources, dict) else None
            soldiers = (military or {}).get("soldiers") \
                if isinstance(military, dict) else None
            if not isinstance(gold, (int, float)) \
                    or isinstance(gold, bool):
                gold = 0
            if not isinstance(soldiers, (int, float)) \
                    or isinstance(soldiers, bool):
                soldiers = 0
            updates = {"owned_territories": list(provinces),
                       "capital_province": provinces[0],
                       "region": PROVINCE_TO_SUBREGION.get(
                           provinces[0])}
            # Dotted field writes need the parent to be a map; a
            # malformed non-dict parent gets replaced wholesale.
            if isinstance(resources, dict):
                updates["resources.gold"] = max(
                    gold, STARTER_GOLD_FLOOR)
            else:
                updates["resources"] = {"gold": STARTER_GOLD_FLOOR}
            if isinstance(military, dict):
                updates["military.soldiers"] = max(
                    soldiers, STARTER_SOLDIER_FLOOR)
            else:
                updates["military"] = {
                    "soldiers": STARTER_SOLDIER_FLOOR}
            topped = gold < STARTER_GOLD_FLOOR \
                or soldiers < STARTER_SOLDIER_FLOOR
            writes.append(("update", "civilizations", user_id,
                           updates))
            for province in provinces:
                writes.append(("set", "territories", province, {
                    "owner_id": user_id,
                    "conquered_at": iso_utc(now),
                    "previous_owner": carved_id}))
            return ({"status": "granted", "topped_up": topped}, writes)

        ok, result = db.transact_documents(specs, _mutate)
        if not ok or not isinstance(result, dict):
            return None
        if result["status"] == "already":
            return {"provinces": result["provinces"],
                    "carved_from_name": None, "already": True,
                    "topped_up": False}
        if result["status"] == "missing":
            return None
        if result["status"] == "raced":
            continue  # replan against the new map, once
        db.invalidate_bulk_cache("civilizations", "territories")
        db._notify_civ_write(user_id)
        if carved_id:
            db._notify_civ_write(carved_id)
        logger.info("Starter land for %s: %s (source=%s carved=%s)",
                    user_id, provinces, plan["source"],
                    (carved or {}).get("name"))
        return {"provinces": provinces,
                "carved_from_name": (carved or {}).get("name"),
                "already": False,
                "topped_up": result["topped_up"],
                "source": plan["source"]}
    return None


def starter_text(result, civ_name="Your nation"):
    """Player-facing announcement for a grant."""
    provinces = ", ".join(f"**{p}**" for p in result["provinces"])
    if result.get("carved_from_name"):
        return (f"🗺️ The map was full, so {provinces} were carved "
                f"out of 🤖 **{result['carved_from_name']}** for "
                f"{civ_name} — starter land granted free, plus a "
                f"catch-up stockpile ({STARTER_GOLD_FLOOR:,} gold / "
                f"{STARTER_SOLDIER_FLOOR} soldiers minimum). "
                "`.expand` bordering land or `.bots` to pick a fight!")
    return (f"🗺️ Starter land granted: {provinces} "
            f"(capital **{result['provinces'][0]}**), plus a "
            f"catch-up stockpile ({STARTER_GOLD_FLOOR:,} gold / "
            f"{STARTER_SOLDIER_FLOOR} soldiers minimum). "
            "`.expand` bordering land or `.bots` to pick a fight!")
