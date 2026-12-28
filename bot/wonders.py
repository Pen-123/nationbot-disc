"""Wonders: pure definitions + buff math (no Discord, no Firestore).

Eight unique-per-player wonders, built instantly for a big
multi-resource cost. Instant-with-big-cost is deliberate: a build-time
system would need a scheduler/completion sweep (and offline catch-up
rules) for zero gameplay gain here — the stockpile grind *is* the build
time. Payment + ownership grant happen in one Firestore transaction in
the cog, so double-clicking Build cannot charge twice.

Ownership is stored backwards-compatibly on the civilization doc as
``civ["wonders"] = [wonder_id, ...]`` (absent on old civs = none owned).

Balance audit (2026-12-26, against the live economy):
  start 500g/300f/100w/100s; store upgrades 500-3,000 gold;
  ships 1,000-6,000g, planes 3,000-8,000g; a full quest day pays
  ~750-1,250 gold-equivalent; achievement rewards 250-5,000 gold with
  "hold 100,000 gold" / "50,000 total resources" thresholds; policies
  40,000-500,000 gold; megaprojects 5,000,000+ gold (absurd endgame).
Wonders sit between the store and policies/megaprojects: 30k total
resources for the first, 600k for the capstone, ~1.47M for all eight —
a real mid/late-game sink that a quest-and-gather player can actually
reach, without touching megaproject territory.

Buffs are permanent, stack additively by type, and are applied at
existing hooks only:
  gather_pct        bot/commands/economy.py  (.gather yield)
  tax_pct           bot/commands/economy.py  (.tax, before the hard cap)
  happiness_points  bot/civilization.py      (effective happiness in
                                              apply_happiness_effects and
                                              the happiness term of power)
  power_pct         bot/civilization.py      (get_civilization_power,
                                              on top of defense_strength)
  quest_pct         bot/database.py          (claim_daily_quests reward,
                                              inside the claim transaction;
                                              streak bonus is NOT scaled)
"""

# Buff keys every wonder_buffs() result carries (0 when unowned).
BUFF_KEYS = ("gather_pct", "tax_pct", "happiness_points",
             "power_pct", "quest_pct")

BUFF_LABELS = {
    "gather_pct": ("🔍", "+{v}% gather yield"),
    "tax_pct": ("💰", "+{v}% tax income"),
    "happiness_points": ("😊", "+{v} effective happiness"),
    "power_pct": ("🛡️", "+{v}% civilization power/defense"),
    "quest_pct": ("📜", "+{v}% daily quest rewards"),
}

RESOURCE_ICONS = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}

WONDERS = [
    {"id": "hanging_gardens", "name": "Hanging Gardens", "emoji": "🌿",
     "cost": {"gold": 8_000, "food": 12_000, "wood": 6_000, "stone": 4_000},
     "buff": {"happiness_points": 10},
     "description": "Terraced gardens keep citizens content: "
                    "+10 effective happiness."},
    {"id": "great_pyramid", "name": "Great Pyramid", "emoji": "🔺",
     "cost": {"gold": 15_000, "food": 8_000, "wood": 8_000, "stone": 25_000},
     "buff": {"power_pct": 15},
     "description": "An eternal monument to your might: "
                    "+15% civilization power/defense."},
    {"id": "colossus", "name": "Colossus", "emoji": "🗿",
     "cost": {"gold": 25_000, "food": 10_000, "wood": 15_000, "stone": 20_000},
     "buff": {"gather_pct": 20},
     "description": "A giant statue guides your scouts home laden: "
                    "+20% gather yield."},
    {"id": "lighthouse", "name": "Lighthouse", "emoji": "🗼",
     "cost": {"gold": 40_000, "food": 15_000, "wood": 25_000, "stone": 15_000},
     "buff": {"tax_pct": 20},
     "description": "Trade ships flock to your light: +20% tax income."},
    {"id": "great_library", "name": "Great Library", "emoji": "📚",
     "cost": {"gold": 60_000, "food": 20_000, "wood": 30_000, "stone": 20_000},
     "buff": {"quest_pct": 25},
     "description": "Every daily deed is recorded and rewarded: "
                    "+25% daily quest rewards."},
    {"id": "statue_of_zeus", "name": "Statue of Zeus", "emoji": "⚡",
     "cost": {"gold": 90_000, "food": 35_000, "wood": 25_000, "stone": 40_000},
     "buff": {"happiness_points": 10, "power_pct": 10},
     "description": "A god watches over your nation: "
                    "+10 effective happiness, +10% power/defense."},
    {"id": "mausoleum", "name": "Mausoleum", "emoji": "🏛️",
     "cost": {"gold": 140_000, "food": 50_000, "wood": 40_000, "stone": 70_000},
     "buff": {"power_pct": 20},
     "description": "A tomb so grand armies think twice: "
                    "+20% civilization power/defense."},
    {"id": "orbital_spire", "name": "Orbital Spire", "emoji": "🛰️",
     "cost": {"gold": 300_000, "food": 100_000, "wood": 100_000,
              "stone": 100_000},
     "buff": {"gather_pct": 10, "tax_pct": 10, "quest_pct": 10,
              "power_pct": 10, "happiness_points": 5},
     "description": "A spire that touches orbit: +10% gather, tax, quest "
                    "rewards and power, +5 effective happiness."},
]

BY_ID = {w["id"]: w for w in WONDERS}


def owned_ids(civ):
    """Valid owned wonder ids from a civ dict ({}-safe, deduped, ordered
    as in WONDERS). Unknown ids from future/foreign data are ignored."""
    raw = (civ or {}).get("wonders") or []
    owned = {w for w in raw if w in BY_ID}
    return [w["id"] for w in WONDERS if w["id"] in owned]


def wonder_buffs(civ_or_ids):
    """Total stacked buffs for a civ dict or an iterable of wonder ids.

    Always returns every BUFF_KEYS key (0 when nothing owned) so hook
    sites never need .get() guards."""
    if isinstance(civ_or_ids, dict) or civ_or_ids is None:
        ids = owned_ids(civ_or_ids)
    else:
        ids = [i for i in civ_or_ids if i in BY_ID]
    totals = {key: 0 for key in BUFF_KEYS}
    for wonder_id in ids:
        for key, value in BY_ID[wonder_id]["buff"].items():
            totals[key] += value
    return totals


def scale(amount, pct):
    """Apply a +% buff to an amount (floored, never negative)."""
    if not pct:
        return int(amount)
    return max(0, int(amount * (1 + pct / 100)))


def scale_reward(reward, pct):
    """Scale a {resource: amount} reward dict by a +% buff."""
    if not pct:
        return dict(reward or {})
    return {r: scale(a, pct) for r, a in (reward or {}).items()}


def can_afford(civ, wonder):
    resources = (civ or {}).get("resources") or {}
    return all(resources.get(r, 0) >= amt
               for r, amt in wonder["cost"].items())


def afford_progress(civ, wonder):
    """Progress-to-afford for display.

    Returns {"pct": int 0-100 (limiting resource), "missing":
    {resource: shortfall}, "affordable": bool}. pct is the minimum
    have/need ratio across cost resources, so 100 means affordable."""
    resources = (civ or {}).get("resources") or {}
    missing, ratios = {}, []
    for resource, amount in wonder["cost"].items():
        have = resources.get(resource, 0) or 0
        ratios.append(min(1.0, have / amount) if amount else 1.0)
        if have < amount:
            missing[resource] = amount - have
    return {"pct": int(min(ratios) * 100) if ratios else 100,
            "missing": missing,
            "affordable": not missing}


def cost_text(wonder):
    return ", ".join(
        f"{RESOURCE_ICONS.get(r, '📦')} {amt:,} {r}"
        for r, amt in wonder["cost"].items())


def buff_text(buff):
    """'+20% gather yield, +10 effective happiness' for a buff dict."""
    parts = []
    for key in BUFF_KEYS:
        value = (buff or {}).get(key, 0)
        if value:
            parts.append(BUFF_LABELS[key][1].format(v=value))
    return ", ".join(parts)


def status_lines(civ):
    """Lines for .status (coordinator: add as a Wonders field).

    [] when the civ owns no wonders, so status stays unchanged for
    everyone else."""
    ids = owned_ids(civ)
    if not ids:
        return []
    names = " ".join(f"{BY_ID[i]['emoji']} {BY_ID[i]['name']}" for i in ids)
    lines = [f"🏛️ **Wonders ({len(ids)}/{len(WONDERS)}):** {names}"]
    summary = buff_text(wonder_buffs(ids))
    if summary:
        lines.append(f"✨ Wonder buffs: {summary}")
    return lines


# ---- wonders race (2026-12-28) ----------------------------------
# First nation worldwide to build each wonder claims the race:
# a gold refund (FIRST_BUILDER_REFUND_PCT of the gold cost) and
# the permanent "first built by" credit shown in .wonders.
# Registry doc: wonder_race/first_builders
#   {"first": {wonder_id: {"user_id", "name", "at"}}}
# Wiped by full_reset (own collection, not config) so each season
# re-races. Claiming is one transact_documents call in the cog,
# so two builders racing in the same second cannot both win.
RACE_COLLECTION = "wonder_race"
RACE_DOC = "first_builders"
FIRST_BUILDER_REFUND_PCT = 20


def first_builder_refund(wonder):
    """Gold refunded to the worldwide first builder."""
    return int((wonder or {}).get("cost", {}).get("gold", 0)
               * FIRST_BUILDER_REFUND_PCT / 100)


def race_firsts(race_doc):
    """{wonder_id: {user_id, name, at}} from a registry doc,
    {}-safe; unknown wonder ids dropped."""
    first = (race_doc or {}).get("first") or {}
    return {wid: entry for wid, entry in first.items()
            if wid in BY_ID and isinstance(entry, dict)}


def race_line(wonder, race_doc, viewer_id=None):
    """One display line for .wonders: race open (with the prize)
    or who claimed it. viewer_id marks 'that's you'."""
    entry = race_firsts(race_doc).get(wonder["id"])
    if not entry:
        return (f"🏁 **Race open** — first builder worldwide "
                f"gets {first_builder_refund(wonder):,} gold back!")
    name = entry.get("name") or "Unknown"
    you = (" (you!)" if viewer_id is not None
           and str(entry.get("user_id")) == str(viewer_id) else "")
    return f"👑 First built by **{name}**{you}"


def suggest_wonder(query):
    """Best wonder for a mistyped `.wonders <id>` (dot users type
    'pyramid', 'gardens', 'zeus'...), or None. Matches id, name
    and name words by prefix/substring, cheapest first."""
    needle = str(query or "").strip().lower().replace(" ", "_")
    if not needle:
        return None
    if needle in BY_ID:
        return BY_ID[needle]
    for wonder in WONDERS:
        words = wonder["name"].lower().replace(" ", "_")
        if needle in wonder["id"] or needle in words:
            return wonder
    return None
