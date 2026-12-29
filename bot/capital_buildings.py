"""Capital buildings: seven levelled (1-3) buildings for your capital.

Storage: ``civ["capital_buildings"] = {building_id: level}``
(absent on old civs = none built). Builds are instant for a
gold + stone/wood cost — same deliberate choice as wonders: the
stockpile grind is the build time, no scheduler needed. Payment
+ level grant happen in one transaction, so double-clicking
cannot charge twice.

Effects are exposed as PURE helpers (civ dict -> multiplier) so
any hook site can read them without importing Discord or the DB:

    income_multiplier(civ)              Treasury  +4%/level tax/gold income
    inflation_decay_multiplier(civ)     Treasury  +25%/level faster decay
    food_multiplier(civ)                Granary   +6%/level food income
    food_loss_multiplier(civ)           Granary   -15%/level event losses
    recruit_cost_multiplier(civ)        Barracks  -6%/level (0.94^lvl)
    capital_defence_multiplier(civ)     Walls     +12%/level capital defence
    exchange_spread_multiplier(civ)     Market    -15%/level (0.85^lvl)
    spy_multiplier(civ)                 Observatory +8%/level spy success
    spy_cost_multiplier(civ)            Observatory -5%/level spy cost
    print_gold_inflation_multiplier(civ) Mint     -15%/level (0.85^lvl)
    print_gold_cooldown_multiplier(civ) Mint      -10%/level (0.90^lvl)

``effects(civ)`` returns all of them at once. Parent wires the
hooks (tax/gather, recruit, capital battle defence, exchange,
espionage, print-gold, inflation tick); until a hook reads a
helper, that building's bonus is documented-but-dormant, never
silently fake-applied. Living-world events already read
food_loss_multiplier.
"""

MAX_LEVEL = 3
RESOURCE_ICONS = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}

# costs[level-1] = cost to REACH that level from the previous one.
BUILDINGS = [
    {"id": "treasury", "name": "Treasury", "emoji": "🏦",
     "costs": [{"gold": 1500, "stone": 800},
               {"gold": 4000, "stone": 2000},
               {"gold": 9000, "stone": 4500}],
     "description": "+4% gold/tax income and +25% inflation decay "
                    "per level."},
    {"id": "granary", "name": "Granary", "emoji": "🌾",
     "costs": [{"gold": 1000, "wood": 800},
               {"gold": 2800, "wood": 2000},
               {"gold": 6500, "wood": 4500}],
     "description": "+6% food income and -15% food lost to drought/"
                    "plague events per level."},
    {"id": "barracks", "name": "Barracks", "emoji": "🎖️",
     "costs": [{"gold": 1200, "wood": 600, "stone": 400},
               {"gold": 3200, "wood": 1500, "stone": 1000},
               {"gold": 7500, "wood": 3500, "stone": 2500}],
     "description": "-6% recruit cost per level."},
    {"id": "walls", "name": "Capital Walls", "emoji": "🧱",
     "costs": [{"gold": 1000, "stone": 1200},
               {"gold": 3000, "stone": 3000},
               {"gold": 7000, "stone": 7000}],
     "description": "+12% defence when your capital province is "
                    "attacked, per level."},
    {"id": "market_hall", "name": "Market Hall", "emoji": "🏪",
     "costs": [{"gold": 1500, "wood": 800},
               {"gold": 4000, "wood": 2000},
               {"gold": 9000, "wood": 4500}],
     "description": "-15% exchange spread/fees per level."},
    {"id": "observatory", "name": "Observatory", "emoji": "🔭",
     "costs": [{"gold": 1500, "stone": 600, "wood": 400},
               {"gold": 4000, "stone": 1500, "wood": 1000},
               {"gold": 9000, "stone": 3500, "wood": 2500}],
     "description": "+8% spy success and -5% spy cost per level."},
    {"id": "mint", "name": "Mint", "emoji": "🪙",
     "costs": [{"gold": 2000, "stone": 800},
               {"gold": 5000, "stone": 2000},
               {"gold": 11000, "stone": 4500}],
     "description": "Printing gold causes -15% inflation and its "
                    "cooldown is -10% per level."},
]
BY_ID = {b["id"]: b for b in BUILDINGS}


def levels_of(civ):
    """{building_id: level 1-3} from a civ dict ({}-safe; junk
    ids/levels dropped or clamped)."""
    raw = (civ or {}).get("capital_buildings") or {}
    if not isinstance(raw, dict):
        return {}
    out = {}
    for bid, level in raw.items():
        if bid not in BY_ID:
            continue
        try:
            level = int(level)
        except (TypeError, ValueError):
            continue
        if level > 0:
            out[bid] = min(MAX_LEVEL, level)
    return out


def level_of(civ, building_id):
    return levels_of(civ).get(building_id, 0)


def cost_for(building_id, current_level):
    """Cost dict to go current_level -> +1, or None at max/unknown."""
    building = BY_ID.get(building_id)
    if not building or current_level >= MAX_LEVEL:
        return None
    return dict(building["costs"][max(0, int(current_level))])


def missing(civ, cost):
    resources = (civ or {}).get("resources") or {}
    return {r: amt - (resources.get(r, 0) or 0)
            for r, amt in (cost or {}).items()
            if (resources.get(r, 0) or 0) < amt}


def can_afford(civ, cost):
    return not missing(civ, cost)


def cost_text(cost):
    return ", ".join(f"{RESOURCE_ICONS.get(r, '📦')} {amt:,} {r}"
                     for r, amt in (cost or {}).items())


# ---- pure effect helpers (civ -> multiplier) --------------------
def income_multiplier(civ):
    return 1 + 0.04 * level_of(civ, "treasury")


def inflation_decay_multiplier(civ):
    return 1 + 0.25 * level_of(civ, "treasury")


def food_multiplier(civ):
    return 1 + 0.06 * level_of(civ, "granary")


def food_loss_multiplier(civ):
    return 0.85 ** level_of(civ, "granary")


def recruit_cost_multiplier(civ):
    return 0.94 ** level_of(civ, "barracks")


def capital_defence_multiplier(civ):
    return 1 + 0.12 * level_of(civ, "walls")


# US-spelling alias for hook sites that use "defense".
capital_defense_multiplier = capital_defence_multiplier
defence_multiplier = capital_defence_multiplier
defense_multiplier = capital_defence_multiplier


def exchange_spread_multiplier(civ):
    return 0.85 ** level_of(civ, "market_hall")


exchange_fee_multiplier = exchange_spread_multiplier


def spy_multiplier(civ):
    return 1 + 0.08 * level_of(civ, "observatory")


spy_success_multiplier = spy_multiplier


def spy_cost_multiplier(civ):
    return 0.95 ** level_of(civ, "observatory")


def print_gold_inflation_multiplier(civ):
    return 0.85 ** level_of(civ, "mint")


def print_gold_cooldown_multiplier(civ):
    return 0.90 ** level_of(civ, "mint")


_EFFECT_FNS = {
    "income": income_multiplier,
    "inflation_decay": inflation_decay_multiplier,
    "food": food_multiplier,
    "food_loss": food_loss_multiplier,
    "recruit_cost": recruit_cost_multiplier,
    "capital_defence": capital_defence_multiplier,
    "exchange_spread": exchange_spread_multiplier,
    "spy": spy_multiplier,
    "spy_cost": spy_cost_multiplier,
    "print_gold_inflation": print_gold_inflation_multiplier,
    "print_gold_cooldown": print_gold_cooldown_multiplier,
}


def effects(civ):
    """All multipliers at once: {effect_name: multiplier}."""
    return {name: fn(civ) for name, fn in _EFFECT_FNS.items()}


def building_multiplier(civ, effect_name):
    """One multiplier by name (1.0 for unknown names)."""
    fn = _EFFECT_FNS.get(effect_name)
    return fn(civ) if fn else 1.0


def suggest_building(query):
    """Fuzzy '.buildings build <x>' -> building dict or None
    ('market', 'wall', 'spy tower'...). Cheapest match first."""
    needle = str(query or "").strip().lower().replace(" ", "_")
    if not needle:
        return None
    if needle in BY_ID:
        return BY_ID[needle]
    aliases = {"wall": "walls", "market": "market_hall",
               "spy": "observatory", "food": "granary",
               "gold": "treasury", "army": "barracks"}
    if needle in aliases:
        return BY_ID[aliases[needle]]
    for building in BUILDINGS:
        name = building["name"].lower().replace(" ", "_")
        if needle in building["id"] or needle in name:
            return building
    return None


def build(db, user_id, building_id):
    """Build/upgrade one capital building, transactionally.

    Returns {"status": "ok", "building", "level", "cost"} or
    {"status": "error", "reason": "unknown"|"max_level"|
    "insufficient"|"no_civilization"|"failed", ...}."""
    building = BY_ID.get(building_id) or suggest_building(building_id)
    if not building:
        return {"status": "error", "reason": "unknown",
                "query": building_id}
    uid = str(user_id)
    outcome = {}

    def _mutate(docs):
        civ = docs.get(("civilizations", uid))
        if civ is None:
            return ({"status": "error", "reason": "no_civilization"},
                    [])
        level = level_of(civ, building["id"])
        cost = cost_for(building["id"], level)
        if cost is None:
            return ({"status": "error", "reason": "max_level",
                     "building": building, "level": level}, [])
        short = missing(civ, cost)
        if short:
            return ({"status": "error", "reason": "insufficient",
                     "building": building, "level": level,
                     "cost": cost, "missing": short}, [])
        resources = dict(civ.get("resources") or {})
        for resource, amt in cost.items():
            resources[resource] = (resources.get(resource, 0) or 0) - amt
        levels = levels_of(civ)
        levels[building["id"]] = level + 1
        outcome.update(level=level + 1, cost=cost)
        return ({"status": "ok", "building": building,
                 "level": level + 1, "cost": cost},
                [("update", "civilizations", uid,
                  {"resources": resources,
                   "capital_buildings": levels})])

    ok, result = db.transact_documents(
        [("civilizations", uid)], _mutate)
    if not ok or result is None:
        return {"status": "error", "reason": "failed",
                "building": building}
    return result


def status_lines(civ):
    """Lines for .status ([] when nothing built)."""
    levels = levels_of(civ)
    if not levels:
        return []
    parts = [f"{BY_ID[bid]['emoji']} {BY_ID[bid]['name']} "
             f"Lv{levels[bid]}"
             for bid in BY_ID if bid in levels]
    return ["🏛️ **Capital buildings:** " + " · ".join(parts)]


def list_lines(civ):
    """Full catalogue lines for .buildings, with your levels and
    next-level costs / shortfalls."""
    levels = levels_of(civ)
    lines = []
    for building in BUILDINGS:
        level = levels.get(building["id"], 0)
        pips = "●" * level + "○" * (MAX_LEVEL - level)
        if level >= MAX_LEVEL:
            nxt = "**MAX**"
        else:
            cost = cost_for(building["id"], level)
            short = missing(civ, cost)
            nxt = (f"next: {cost_text(cost)}"
                   + (f" (short {cost_text(short)})" if short
                      else " ✅"))
        lines.append(
            f"{building['emoji']} **{building['name']}** "
            f"`{building['id']}` {pips} Lv{level}/{MAX_LEVEL} — "
            f"{building['description']} {nxt}")
    return lines
