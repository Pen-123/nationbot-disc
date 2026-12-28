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
    no civ / no land could be found (all-player full map)."""
    now = now or utcnow()
    user_id = str(user_id)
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
    batch = db.client.batch()
    if carved is not None:
        remaining = [p for p in (carved.get("owned_territories") or [])
                     if p not in provinces]
        batch.update(
            db.client.collection("civilizations")
              .document(str(carved.get("user_id"))),
            {"owned_territories": remaining})
    resources = dict(civ.get("resources") or {})
    military = dict(civ.get("military") or {})
    topped = False
    if resources.get("gold", 0) < STARTER_GOLD_FLOOR:
        resources["gold"] = STARTER_GOLD_FLOOR
        topped = True
    if military.get("soldiers", 0) < STARTER_SOLDIER_FLOOR:
        military["soldiers"] = STARTER_SOLDIER_FLOOR
        topped = True
    batch.update(
        db.client.collection("civilizations").document(user_id),
        {"owned_territories": provinces,
         "capital_province": provinces[0],
         "region": PROVINCE_TO_SUBREGION.get(provinces[0]),
         "resources": resources, "military": military})
    for province in provinces:
        batch.set(db.client.collection("territories").document(province),
                  {"owner_id": user_id, "conquered_at": iso_utc(now),
                   "previous_owner": (str(carved.get("user_id"))
                                      if carved else None)})
    batch.commit()
    db.invalidate_bulk_cache("civilizations", "territories")
    db._notify_civ_write(user_id)
    if carved is not None:
        db._notify_civ_write(str(carved.get("user_id")))
    logger.info("Starter land for %s: %s (source=%s carved=%s)",
                user_id, provinces, plan["source"],
                (carved or {}).get("name"))
    return {"provinces": provinces,
            "carved_from_name": (carved or {}).get("name"),
            "already": False, "topped_up": topped,
            "source": plan["source"]}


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
