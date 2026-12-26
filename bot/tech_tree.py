"""Tech tiers: honest presentation + research over the EXISTING tech.

Audit (2026-12-26): there is no branching tech tree. Tech is four flat
level tracks, each 1..10, each level's only prerequisite being the
previous level of the same track:

  general  civ["military"]["tech_level"]   .buytech, 2,000 gold/level
           (hardcoded in bot/commands/economy.py buy_tech_level)
  ground   military_tech/{uid}.ground_tech  .tech ground, 500 gold/level
  naval    military_tech/{uid}.naval_tech   .tech naval,  500 gold/level
  air      military_tech/{uid}.air_tech     .tech air,    500 gold/level
           (config.MILITARY["tech_upgrade_cost"], bot/commands/military.py)

`.tech` is already taken by the military cog, so the UI command is
`.techtree`. This module invents no new costs, levels or storage: it
reads the same docs and charges the same prices. Research is one
Firestore transaction (gold deduction + level grant, with the target
level re-checked inside) so a double-click / stale view cannot charge
twice or skip a locked tier -- the existing .tech/.buytech paths are
spend-then-grant and can do neither guarantee. Union members are
routed by the cog through the existing shared-state spend path (like
wonders/store), because a single-doc transaction would corrupt the
union's shared totals; research() below refuses union civs.
"""
import logging

from bot import config

logger = logging.getLogger(__name__)

MAX_LEVEL = 10
# Mirrors the hardcoded price in economy.py buy_tech_level (.buytech);
# there is no config entry for it. Keep in sync if .buytech reprices.
GENERAL_TECH_COST = 2000

TRACKS = [
    {"id": "general", "name": "General Tech", "emoji": "🔬",
     "cost": GENERAL_TECH_COST, "field": None,
     "blurb": "Overall tech level — gates drill/labor/trade/revolution, "
              "scales gather/tax. Same as `.buytech`."},
    {"id": "ground", "name": "Ground Tech", "emoji": "🪖",
     "cost": config.MILITARY["tech_upgrade_cost"], "field": "ground_tech",
     "blurb": "Soldiers / siege / spying strength. Same as `.tech ground`."},
    {"id": "naval", "name": "Naval Tech", "emoji": "🚢",
     "cost": config.MILITARY["tech_upgrade_cost"], "field": "naval_tech",
     "blurb": "Ships. Same as `.tech naval`."},
    {"id": "air", "name": "Air Tech", "emoji": "✈️",
     "cost": config.MILITARY["tech_upgrade_cost"], "field": "air_tech",
     "blurb": "Planes (attackers/bombers need Air Tech 3). "
              "Same as `.tech air`."},
]
BY_ID = {t["id"]: t for t in TRACKS}


def clamp_level(value):
    try:
        return max(1, min(MAX_LEVEL, int(value)))
    except (TypeError, ValueError):
        return 1


def current_levels(civ, military_tech):
    """{track_id: level} from a civ dict + military_tech dict ({}-safe;
    absent military_tech doc = all branches level 1, as
    Database.get_military_tech defaults)."""
    civ = civ or {}
    tech = military_tech or {}
    levels = {"general": clamp_level(
        (civ.get("military") or {}).get("tech_level", 1))}
    for track in TRACKS[1:]:
        levels[track["id"]] = clamp_level(tech.get(track["field"], 1))
    return levels


def tier_states(current):
    """Per-level state for one track: owned (<= current), available
    (current+1, prerequisite met), locked (> current+1, prerequisite
    is the previous level)."""
    current = clamp_level(current)
    states = []
    for level in range(1, MAX_LEVEL + 1):
        if level <= current:
            state = "owned"
        elif level == current + 1:
            state = "available"
        else:
            state = "locked"
        states.append({"level": level, "state": state,
                       "prerequisite": level - 1 if level > 1 else None})
    return states


def tier_line(current):
    """Compact one-line tier display, e.g. '✅1 ✅2 ▶3 🔒4 … 🔒10'."""
    icons = {"owned": "✅", "available": "▶️", "locked": "🔒"}
    return " ".join(f"{icons[s['state']]}{s['level']}"
                    for s in tier_states(current))


def research(db, user_id, track_id, target_level):
    """Research exactly `target_level` of a track, atomically.

    Returns dict(ok, reason, level, cost). Reasons: no_civilization,
    unknown_track, maxed, already (target already owned -- stale view /
    double-click, no charge), locked (prerequisite level not owned,
    no charge), insufficient, union (cog must use the shared path),
    error. Solo civs only; see module docstring.
    """
    user_id = str(user_id)
    track = BY_ID.get(track_id)
    if track is None:
        return {"ok": False, "reason": "unknown_track", "level": None,
                "cost": 0}
    cost = track["cost"]
    try:
        target_level = int(target_level)
    except (TypeError, ValueError):
        return {"ok": False, "reason": "locked", "level": None,
                "cost": cost}
    if target_level > MAX_LEVEL:
        return {"ok": False, "reason": "maxed", "level": MAX_LEVEL,
                "cost": cost}

    def _txn(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        civ_doc = civ_ref.get(transaction=txn)
        if not civ_doc.exists:
            return {"ok": False, "reason": "no_civilization",
                    "level": None, "cost": cost}
        civ = civ_doc.to_dict() or {}
        members = ((civ.get("union") or {}).get("members")) or []
        if len(members) >= 2:
            return {"ok": False, "reason": "union", "level": None,
                    "cost": cost}
        tech_ref = tech_data = None
        if track["field"]:
            tech_ref = db.client.collection("military_tech") \
                .document(user_id)
            tech_doc = tech_ref.get(transaction=txn)
            tech_data = (tech_doc.to_dict() or {}) if tech_doc.exists \
                else {}
            current = clamp_level(tech_data.get(track["field"], 1))
        else:
            current = clamp_level(
                (civ.get("military") or {}).get("tech_level", 1))
        if current >= target_level:
            return {"ok": False, "reason": "already", "level": current,
                    "cost": cost}
        if current < target_level - 1:
            return {"ok": False, "reason": "locked", "level": current,
                    "cost": cost}
        resources = dict(civ.get("resources") or {})
        if resources.get("gold", 0) < cost:
            return {"ok": False, "reason": "insufficient",
                    "level": current, "cost": cost}
        resources["gold"] = resources.get("gold", 0) - cost
        updates = {"resources": resources}
        if track["field"]:
            # NB: Database.update_military_tech's no-doc branch sets
            # level=amount (so a first .tech upgrade 1->1); writing the
            # absolute target here is correct for absent docs too.
            new_tech = {"ground_tech": 1, "naval_tech": 1, "air_tech": 1}
            new_tech.update(tech_data)
            new_tech[track["field"]] = target_level
            txn.set(tech_ref, new_tech)
        else:
            military = dict(civ.get("military") or {})
            military["tech_level"] = target_level
            updates["military"] = military
        txn.update(civ_ref, updates)
        return {"ok": True, "reason": "researched",
                "level": target_level, "cost": cost}

    try:
        result = db._run_transaction(_txn)
    except Exception:
        logger.exception("tech research failed for %s", user_id)
        return {"ok": False, "reason": "error", "level": None,
                "cost": cost}
    if result and result.get("ok"):
        db.invalidate_bulk_cache("civilizations")
    return result
