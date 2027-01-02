"""Bot countries (NPC civilizations) with EASY/MEDIUM/HARD tiers.

Aahil's spec: bot countries labeled (HARD)/(MEDIUM)/(EASY), green
when you can easily conquer it.  Bots are ordinary civilization docs
with ``is_bot=True`` and a ``bot_tier``, so map/leaderboard/wars/
warpreview/coalition all work on them unchanged; they are labeled
🤖 everywhere a player might mistake them for a human.

Lag rules (the bot must stay fast): seeding is idempotent and only
into unclaimed provinces; the behaviour tick reads bulk-cached
collections and persists everything in ONE batched write.
"""
import logging
import random
import re
from datetime import timedelta

from bot import adjacency
from bot.regions import (ALL_PROVINCES, PROVINCE_TO_SUBREGION,
                         states_of, translate_province)
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

CONFIG_DOC = "bot_countries"
DEFAULT_COUNT = 36
MAX_BOT_COUNT = 48
TICK_SECONDS = 600  # balance baseline: income/recruit per 10 min
LOOP_SECONDS = 20   # cog wake-up; only due bots act (staggered)
# Per-bot action intervals (seconds, randomized each cycle) so bot
# wars/expansions spread out instead of firing in one 10-min burst.
# Faster bot wars (2027-01-02): intervals roughly halved.
ACTION_INTERVALS = {"easy": (120, 240), "medium": (60, 150),
                    "hard": (35, 90)}


def _next_action_delay(tier, rng):
    lo, hi = ACTION_INTERVALS.get(tier, (300, 600))
    return rng.uniform(lo, hi)
RESPAWN_DELAY_HOURS = 6

TIERS = {
    # 2026-12-31 buff round 3 (HARD esp.): recruit/caps/income/
    # starts/aggression up again; live bots gain via tick rates,
    # catch-up targets and tier home defence immediately.
    "easy": {
        "dot": "🟢", "label": "EASY", "color": 0x2ECC71,
        "provinces": 2, "soldiers": 50, "army_cap": 600,
        "gold": 1500, "income": 220, "recruit": 10,
        "expand_chance": 0.15, "aggression": 0.0,
        "loot_mult": 0.3, "ally_accept": 0.85, "tech": 1,
    },
    "medium": {
        "dot": "🟡", "label": "MEDIUM", "color": 0xF1C40F,
        "provinces": 4, "soldiers": 1000, "army_cap": 5000,
        "gold": 9000, "income": 850, "recruit": 70,
        "expand_chance": 0.38, "aggression": 0.12,
        "loot_mult": 0.5, "ally_accept": 0.5, "tech": 4,
    },
    "hard": {
        "dot": "🔴", "label": "HARD", "color": 0xE74C3C,
        "provinces": 7, "soldiers": 5000, "army_cap": 24000,
        "gold": 45000, "income": 3400, "recruit": 240,
        "expand_chance": 0.62, "aggression": 0.26,
        "loot_mult": 0.8, "ally_accept": 0.2, "tech": 7,
    },
}


# Bot ideologies: same 12 human ideologies / config modifiers, so
# combat/economy/diplomacy code that reads civ["ideology"] applies
# to bots unchanged. Weights vary by name flavour + tier; spawn
# also avoids piling onto the currently commonest ideology.
BOT_IDEOLOGIES = ("fascism", "democracy", "communism", "theocracy",
                  "anarchy", "destruction", "pacifist", "socialism",
                  "terrorism", "capitalism", "federalism", "monarchy")
_IDEOLOGY_NAME_HINTS = {
    "soviet": "communism", "communist": "communism",
    "people's republic": "communism", "emirate": "theocracy",
    "sultanate": "theocracy", "caliphate": "theocracy",
    "kingdom": "monarchy", "empire": "monarchy",
    "duchy": "monarchy", "electorate": "monarchy",
    "margraviate": "monarchy", "republic": "democracy",
    "free city": "capitalism", "commonwealth": "federalism",
    "confederation": "federalism", "napoleonic": "fascism",
    "german empire": "fascism",
}
_IDEOLOGY_TIER_WEIGHTS = {
    "easy": {"pacifist": 4, "democracy": 4, "capitalism": 3,
             "monarchy": 3, "theocracy": 2, "socialism": 2,
             "federalism": 2, "communism": 1},
    "medium": {"monarchy": 4, "democracy": 3, "capitalism": 3,
               "socialism": 3, "federalism": 3, "theocracy": 2,
               "communism": 2, "fascism": 1, "pacifist": 1},
    "hard": {"fascism": 4, "monarchy": 3, "communism": 3,
             "destruction": 2, "capitalism": 2, "theocracy": 1,
             "terrorism": 1, "anarchy": 1},
}
# Behaviour multipliers layered on tier stats in tick().
IDEOLOGY_BEHAVIOUR = {
    "fascism": {"aggression": 1.8, "expand": 1.4, "income": 0.95,
                "recruit": 1.25, "ally": 0.7},
    "democracy": {"aggression": 0.45, "expand": 0.8, "income": 1.15,
                  "recruit": 0.85, "ally": 1.4},
    "communism": {"aggression": 1.25, "expand": 1.2, "income": 1.05,
                  "recruit": 1.15, "ally": 0.9},
    "theocracy": {"aggression": 0.9, "expand": 1.0, "income": 1.0,
                  "recruit": 1.0, "ally": 1.1},
    "anarchy": {"aggression": 1.5, "expand": 1.3, "income": 0.8,
                "recruit": 0.9, "ally": 0.4},
    "destruction": {"aggression": 2.4, "expand": 1.5, "income": 0.75,
                    "recruit": 1.4, "ally": 0.3},
    "pacifist": {"aggression": 0.08, "expand": 0.55, "income": 1.2,
                 "recruit": 0.45, "ally": 1.6},
    "socialism": {"aggression": 0.7, "expand": 0.9, "income": 1.1,
                  "recruit": 1.0, "ally": 1.2},
    "terrorism": {"aggression": 1.9, "expand": 0.8, "income": 0.85,
                  "recruit": 1.1, "ally": 0.35},
    "capitalism": {"aggression": 0.6, "expand": 1.05, "income": 1.3,
                   "recruit": 0.95, "ally": 1.25},
    "federalism": {"aggression": 0.65, "expand": 0.95, "income": 1.08,
                   "recruit": 0.95, "ally": 1.45},
    "monarchy": {"aggression": 1.1, "expand": 1.15, "income": 1.0,
                 "recruit": 1.1, "ally": 0.95},
}


def pick_bot_ideology(name="", tier="medium", rng=None,
                      existing=()):
    """Weighted ideology for a spawning bot. Historic name hints
    dominate (Soviet->communism, Emirate->theocracy...); otherwise
    tier weights, damped for ideologies already common live."""
    rng = rng or random
    low = str(name or "").lower()
    for hint, ideology in _IDEOLOGY_NAME_HINTS.items():
        if hint in low and rng.random() < 0.85:
            return ideology
    weights = dict(_IDEOLOGY_TIER_WEIGHTS.get(tier)
                   or _IDEOLOGY_TIER_WEIGHTS["medium"])
    counts = {}
    for civ in existing or ():
        value = (civ or {}).get("ideology") if isinstance(civ, dict) \
            else civ
        if value in BOT_IDEOLOGIES:
            counts[value] = counts.get(value, 0) + 1
    for ideology in list(weights):
        weights[ideology] /= (1 + counts.get(ideology, 0))
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def ideology_behaviour(civ):
    return IDEOLOGY_BEHAVIOUR.get(
        str((civ or {}).get("ideology") or "").lower(),
        {"aggression": 1.0, "expand": 1.0, "income": 1.0,
         "recruit": 1.0, "ally": 1.0})


def ideology_label(civ):
    value = str((civ or {}).get("ideology") or "").strip()
    return value.capitalize() if value in BOT_IDEOLOGIES else "None"

# (name, tier, home province preference, map color) — colours are
# hand-picked for max perceptual distance (pairwise ΔE >= 20, tested)
# so no two bots read as the same nation on the map.
ROSTER = [
    ("Republic of Venice", "easy", "Italy", "#6B2A5E"),
    ("Republic of Genoa", "easy", "Croatia", "#D8D2C4"),
    ("Kingdom of Naples", "easy", "Greece", "#C9A227"),
    ("Emirate of Granada", "easy", "Morocco", "#3E7A4A"),
    ("Kingdom of Cyprus", "easy", "Cyprus", "#7A5230"),
    ("Duchy of Savoy", "easy", "Switzerland", "#5B84B8"),
    ("Kingdom of Prussia", "medium", "Poland", "#1C2531"),
    ("Austrian Empire", "medium", "Austria", "#7A7A3C"),
    ("Polish-Lithuanian Commonwealth", "medium", "Lithuania",
     "#9AA3AD"),
    ("Mamluk Sultanate", "medium", "Egypt", "#C47A24"),
    ("Kingdom of Castile", "medium", "Spain", "#A85B38"),
    ("German Empire", "hard", "Germany", "#565D66"),
    ("Napoleonic France", "hard", "France", "#1F3A66"),
    ("British Empire", "hard", "United Kingdom", "#8E2A3C"),
    ("Ottoman Empire", "hard", "Turkey", "#1F4A3A"),
    ("Soviet Union", "hard", "Russia", "#C23B2E"),
    ("Kingdom of Italy", "medium", "Italy", "#2E7A5E"),
    ("Qajar Persia", "medium", "Iran", "#35908A"),
    ("Kingdom of Egypt", "easy", "Egypt", "#D8C078"),
    ("Emirate of Nejd", "easy", "Saudi Arabia", "#5E7A3A"),
]

# Historic territory: empires seed owning their actual historic
# land when free (partial if taken — never steal player/bot land).
# Entries are parent countries (expanded to states) or single
# state provinces. Seed order is HARD -> MEDIUM -> EASY.
HISTORIC_LAND = {
    # Polish partitions split (no double-claim): Prussia gets
    # Brandenburg + East Prussia + Greater Poland; German Empire
    # gets the rest of Germany + Pomerania (West Prussia) +
    # Silesia (incl. Upper Silesia). Commonwealth gets Central /
    # Eastern / Lesser Poland.
    "German Empire": ["Bavaria (Germany)", "Saxony (Germany)",
                      "Baden-Württemberg (Germany)",
                      "Rhineland (Germany)",
                      "Central Germany (Germany)",
                      "Hanover (Germany)",
                      "Pomerania (Poland)",
                      "Silesia (Poland)"],
    "Napoleonic France": ["France",
                          "Luxembourg", "Piedmont (Italy)",
                          "Liguria (Italy)",
                          "Central Italy (Italy)",
                          "Catalonia (Spain)"],
    # Canada/India/UAE/Oman are British PUPPETS, not direct land
    # (Aahil 2026-12-28) — see BRITISH_PUPPETS below.
    "British Empire": ["United Kingdom", "Ireland",
                       "Australia", "New Zealand",
                       "Pakistan", "Bangladesh", "Sri Lanka",
                       "Myanmar", "Malaysia", "Singapore",
                       "South Africa", "Nigeria", "Kenya", "Ghana",
                       "Palestine", "Jordan",
                       # Trucial States / Aden / Oman: British
                       # priority over Ottoman (Yemen), Nejd and
                       # Egypt overlaps via HARD-first seeding.
                       "Yemen"],
    "Ottoman Empire": ["Turkey", "Iraq", "Syria", "Lebanon",
                       "Palestine", "Jordan", "Yemen"],
    # ALL Soviet republics are PUPPETS (Aahil 2026-12-28);
    # direct Soviet land is Russia only.
    "Soviet Union": ["Russia"],
    "Kingdom of Prussia": ["Brandenburg (Germany)",
                           "East Prussia (Poland)",
                           "Greater Poland (Poland)"],
    "Austrian Empire": ["Austria", "Hungary", "Czechia",
                        "Slovakia", "Croatia", "Slovenia",
                        "Bosnia and Herzegovina"],
    "Polish-Lithuanian Commonwealth": [
        "Central Poland (Poland)", "Eastern Poland (Poland)",
        "Lesser Poland (Poland)", "Lithuania", "Ukraine",
        "Belarus", "Latvia"],
    # Mamluks hold the Levant; Egypt proper belongs to the
    # Kingdom of Egypt core (below) so "Egypt" is actually in
    # Egypt on the map (Aahil, 2026-12-27).
    "Mamluk Sultanate": ["Syria", "Lebanon", "Palestine",
                         "Jordan", "Hejaz (Saudi Arabia)"],
    "Kingdom of Castile": ["Spain"],
    "Kingdom of Italy": ["Italy", "Libya"],
    "Qajar Persia": ["Iran"],
    "Republic of Venice": ["Veneto (Italy)", "Croatia",
                           "Montenegro", "Albania"],
    "Republic of Genoa": ["Liguria (Italy)", "Corsica (France)"],
    "Kingdom of Naples": ["Southern Italy (Italy)"],
    "Emirate of Granada": ["Andalusia (Spain)", "Morocco"],
    "Kingdom of Cyprus": ["Cyprus", "N. Cyprus"],
    "Duchy of Savoy": ["Piedmont (Italy)", "Sardinia (Italy)",
                       "Switzerland"],
    "Kingdom of Egypt": ["Egypt"],
    "Emirate of Nejd": ["Saudi Arabia", "Qatar"],
}


def historic_provinces(name):
    """Historic land expanded to region provinces.  Names are
    unique across eras, so both rosters are searched (live
    ancient bots keep their identity whatever the current era)."""
    out = []
    entries = HISTORIC_LAND.get(name) \
        or ANCIENT_HISTORIC_LAND.get(name) \
        or MEDIEVAL_HISTORIC_LAND.get(name) \
        or COLONIAL_HISTORIC_LAND.get(name) or []
    for entry in entries:
        out.extend(states_of(entry)
                   or [translate_province(entry)])
    return [p for p in dict.fromkeys(out) if p in ALL_PROVINCES]


# Core/home land: claimed FIRST for every roster bot (before the
# HARD->MEDIUM->EASY historic-expansion phase), so a nation's
# namesake homeland can never be swallowed by a higher-tier
# empire's historic list.  The bug this fixes: Mamluk (MEDIUM)
# seeded before Kingdom of Egypt (EASY) and took every Egypt
# state, leaving "Egypt" stranded in Sudan.  Cores are pairwise
# disjoint (tested); overlaps live in HISTORIC_LAND expansion.
CORE_LAND = {
    "Republic of Venice": ["Veneto (Italy)"],
    "Republic of Genoa": ["Liguria (Italy)", "Corsica (France)"],
    "Kingdom of Naples": ["Southern Italy (Italy)"],
    "Emirate of Granada": ["Andalusia (Spain)", "Morocco"],
    "Kingdom of Cyprus": ["Cyprus", "N. Cyprus"],
    "Duchy of Savoy": ["Piedmont (Italy)", "Sardinia (Italy)"],
    "Kingdom of Prussia": ["Brandenburg (Germany)",
                           "East Prussia (Poland)",
                           "Greater Poland (Poland)"],
    "Austrian Empire": ["Austria", "Hungary", "Czechia",
                        "Slovakia", "Croatia", "Slovenia",
                        "Bosnia and Herzegovina"],
    "Polish-Lithuanian Commonwealth": [
        "Central Poland (Poland)", "Eastern Poland (Poland)",
        "Lesser Poland (Poland)"],
    "Mamluk Sultanate": ["Syria", "Lebanon", "Palestine",
                         "Jordan"],
    "Kingdom of Castile": ["Northern Spain (Spain)",
                           "Castile (Spain)",
                           "Catalonia (Spain)",
                           "Valencia (Spain)",
                           "Canary Islands (Spain)"],
    "German Empire": ["Bavaria (Germany)", "Saxony (Germany)",
                      "Baden-Württemberg (Germany)",
                      "Rhineland (Germany)",
                      "Central Germany (Germany)",
                      "Hanover (Germany)"],
    "Napoleonic France": ["Paris (France)",
                          "Northern France (France)",
                          "Western France (France)",
                          "Eastern France (France)",
                          "Southern France (France)"],
    "British Empire": ["United Kingdom", "Ireland"],
    "Ottoman Empire": ["Turkey"],
    "Soviet Union": ["Russia"],
    "Kingdom of Italy": ["Lombardy (Italy)",
                         "Central Italy (Italy)"],
    "Qajar Persia": ["Iran"],
    "Kingdom of Egypt": ["Egypt"],
    "Emirate of Nejd": ["Nejd (Saudi Arabia)",
                        "Eastern Arabia (Saudi Arabia)",
                        "Asir (Saudi Arabia)"],
}


def core_provinces(name):
    """Core/home provinces expanded to state provinces (both
    eras searched; names are unique across rosters)."""
    out = []
    entries = CORE_LAND.get(name) or ANCIENT_CORE_LAND.get(name) \
        or MEDIEVAL_CORE_LAND.get(name) \
        or COLONIAL_CORE_LAND.get(name) or []
    for entry in entries:
        out.extend(states_of(entry)
                   or [translate_province(entry)])
    return [p for p in dict.fromkeys(out) if p in ALL_PROVINCES]

# Pre-rename names (silly + brief fictional rosters, 2026-12-27).
# Live bots rename in place on boot; old names stay resolution
# aliases so ".attack brickistan" keeps working.
OLD_NAME_ALIASES = {
    "pebble republic": "Republic of Venice",
    "republic of vessia": "Republic of Venice",
    "mossland": "Republic of Genoa",
    "kingdom of tamar": "Republic of Genoa",
    "tiny turtlestan": "Kingdom of Naples",
    "brindle coast": "Kingdom of Naples",
    "banana bay": "Emirate of Granada",
    "saffron republic": "Emirate of Granada",
    "sleepy hollow": "Kingdom of Cyprus",
    "kelmar": "Kingdom of Cyprus",
    "coconut kingdom": "Duchy of Savoy",
    "ondine kingdom": "Duchy of Savoy",
    "brickistan": "Kingdom of Prussia",
    "ferrum union": "Kingdom of Prussia",
    "copper coast": "Austrian Empire",
    "koperland": "Austrian Empire",
    "ironwood union": "Polish-Lithuanian Commonwealth",
    "ironwood pact": "Polish-Lithuanian Commonwealth",
    "sahara syndicate": "Mamluk Sultanate",
    "sahran confederation": "Mamluk Sultanate",
    "volcano isles": "Kingdom of Castile",
    "ashen isles": "Kingdom of Castile",
    "steel empire": "German Empire",
    "dragon throne": "British Empire",
    "dragon empire": "British Empire",
    "bear dominion": "Ottoman Empire",
    "ursan dominion": "Ottoman Empire",
}

# Simplified-but-recognizable historic flags, drawn in code:
# (pattern, [field, secondary, accent]). No initials, no tier stripe.
# Historic puppet nations (Aahil 2026-12-28): own bot civs,
# overlord empire, tribute via bot.war_goals.process_puppets.
# Map: overlord colour/flag tinted, own name label. Live
# migration carves ONLY overlord-owned provinces — player (or
# other bot) conquests there are never touched.
# overlord -> [(puppet name, tier, [land entries])]
HISTORIC_PUPPETS = {
    "British Empire": [
        ("Canada", "medium", ["Canada"]),
        ("India", "medium", ["India"]),
        ("United Arab Emirates", "easy", ["United Arab Emirates"]),
        ("Oman", "easy", ["Oman"]),
    ],
    "Soviet Union": [
        ("Ukraine", "medium", ["Ukraine"]),
        ("Belarus", "easy", ["Belarus"]),
        ("Kazakhstan", "medium", ["Kazakhstan"]),
        ("Lithuania", "easy", ["Lithuania"]),
        ("Latvia", "easy", ["Latvia"]),
        ("Estonia", "easy", ["Estonia"]),
        ("Georgia", "easy", ["Georgia"]),
        ("Armenia", "easy", ["Armenia"]),
        ("Azerbaijan", "easy", ["Azerbaijan"]),
        ("Uzbekistan", "easy", ["Uzbekistan"]),
        ("Turkmenistan", "easy", ["Turkmenistan"]),
        ("Kyrgyzstan", "easy", ["Kyrgyzstan"]),
        ("Tajikistan", "easy", ["Tajikistan"]),
        ("Moldova", "easy", ["Moldova"]),
    ],
    "Napoleonic France": [
        ("Netherlands", "easy", ["Netherlands"]),
        ("Belgium", "easy", ["Belgium"]),
        ("Algeria", "easy", ["Algeria"]),
    ],
    "Ottoman Empire": [
        ("Libya", "easy", ["Libya"]),
        # Khedivate: existing Kingdom of Egypt roster bot becomes
        # the puppet (ensure sets puppet_of, no duplicate civ).
        ("Kingdom of Egypt", "easy", ["Egypt"]),
        ("Hejaz", "easy", ["Hejaz (Saudi Arabia)"]),
        ("Romania", "easy", ["Romania"]),
        ("Serbia", "easy", ["Serbia"]),
        ("Bulgaria", "easy", ["Bulgaria"]),
    ],
    "Kingdom of Italy": [
        ("Italian East Africa", "easy", ["Eritrea", "Somalia"]),
        # Albanian protectorate 1939-43.
        ("Albania", "easy", ["Albania"]),
    ],
    # German colonial empire (1884-1918).
    "German Empire": [
        ("German East Africa", "easy", ["Tanzania"]),
        ("German South-West Africa", "easy", ["Namibia"]),
        ("Kamerun", "easy", ["Cameroon"]),
    ],
    # Venetian Dalmatia (colony, 1409-1797).
    "Republic of Venice": [
        ("Dalmatia", "easy", ["Croatia"]),
    ],
    # Genoese Corsica (1284-1768).
    "Republic of Genoa": [
        ("Corsica", "easy", ["Corsica (France)"]),
    ],
    # Duchy of Prussia: Polish fief 1525-1657.
    "Polish-Lithuanian Commonwealth": [
        ("Duchy of Prussia", "easy", ["East Prussia (Poland)"]),
    ],
    # Cyprus paid tribute to the Mamluks from 1426.
    "Mamluk Sultanate": [
        ("Cyprus", "easy", ["Cyprus"]),
    ],
    # Anglo-Egyptian Sudan: Egypt's condominium claim.
    "Kingdom of Egypt": [
        ("Sudan", "easy", ["Sudan"]),
    ],
    # Ancient client kingdoms / vassals (existing ancient roster
    # civs become the puppets when their overlord exists).
    "Roman Empire": [
        ("Kingdom of Judea", "easy", ["Israel"]),
        ("Kingdom of Mauretania", "easy", ["Morocco"]),
    ],
    "Seleucid Empire": [
        ("Kingdom of Armenia", "easy", ["Armenia"]),
    ],
    "Kingdom of Aksum": [
        ("Sabaean Kingdom", "easy", ["Yemen"]),
    ],
    # No puppets (none historically defensible as puppets/vassals):
    # Kingdom of Prussia, Austrian Empire (crown lands, not
    # puppets), Kingdom of Naples, Emirate of Granada, Kingdom of
    # Cyprus, Duchy of Savoy, Qajar Persia, Emirate of Nejd,
    # Macedonian/Persian/Maurya/Ptolemaic/Xiongnu/Kushan/Han/
    # Carthage (satrapies/provinces/allies, not puppets).
    "Kingdom of Castile": [
        ("Sicily", "easy", ["Sicily (Italy)"]),
        ("Sardinia", "easy", ["Sardinia (Italy)"]),
    ],
}
BRITISH_PUPPETS = HISTORIC_PUPPETS["British Empire"]
PUPPET_OVERLORD = "British Empire"


def puppet_provinces(name):
    for puppets in HISTORIC_PUPPETS.values():
        for pname, _tier, entries in puppets:
            if pname == name:
                out = []
                for entry in entries:
                    out.extend(states_of(entry)
                               or [translate_province(entry)])
                return [p for p in dict.fromkeys(out)
                        if p in ALL_PROVINCES]
    return []


FLAG_DESIGNS = {
    "Republic of Venice": ("venice",
                           ["#8E2434", "#C9A227", "#F2EDDC"]),
    "Republic of Genoa": ("cross", ["#F5F2EA", "#B03030", "#B03030"]),
    "Kingdom of Naples": ("hband_disc",
                          ["#F2EDDC", "#C9A227", "#8E2434"]),
    "Emirate of Granada": ("hband_disc",
                           ["#2F6B4F", "#A63A3A", "#F2EDDC"]),
    "Kingdom of Cyprus": ("disc", ["#F5F2EA", "#B87333", "#B87333"]),
    "Duchy of Savoy": ("cross", ["#A63A3A", "#F5F2EA", "#F5F2EA"]),
    "Kingdom of Prussia": ("hbands2",
                           ["#1C2531", "#F5F2EA", "#1C2531"]),
    "Austrian Empire": ("hbands2",
                        ["#232323", "#D9B84A", "#232323"]),
    "Polish-Lithuanian Commonwealth": ("hbands2",
                                       ["#F5F2EA", "#B03030",
                                        "#B03030"]),
    "Mamluk Sultanate": ("disc_band",
                         ["#D9A83C", "#8E2434", "#2F6B4F"]),
    "Kingdom of Castile": ("quarters",
                           ["#B03030", "#D9B84A", "#D9B84A"]),
    "German Empire": ("htricolore",
                      ["#232323", "#F5F2EA", "#B03030"]),
    "Napoleonic France": ("vtricolore",
                          ["#27436E", "#F5F2EA", "#A63A3A"]),
    "British Empire": ("union_jack",
                       ["#27436E", "#F5F2EA", "#B03030"]),
    # British puppets fly the overlord flag on the map.
    "Canada": ("union_jack", ["#27436E", "#F5F2EA", "#B03030"]),
    "India": ("union_jack", ["#27436E", "#F5F2EA", "#B03030"]),
    "United Arab Emirates": ("union_jack",
                             ["#27436E", "#F5F2EA", "#B03030"]),
    "Oman": ("union_jack", ["#27436E", "#F5F2EA", "#B03030"]),
    "Ukraine": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Belarus": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Kazakhstan": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Lithuania": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Latvia": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Estonia": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Georgia": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Armenia": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Uzbekistan": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Turkmenistan": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Kyrgyzstan": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Tajikistan": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Moldova": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Netherlands": ("vtricolore", ["#27436E", "#F5F2EA", "#A63A3A"]),
    "Belgium": ("vtricolore", ["#27436E", "#F5F2EA", "#A63A3A"]),
    "Algeria": ("vtricolore", ["#27436E", "#F5F2EA", "#A63A3A"]),
    "Libya": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Hejaz": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Romania": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Serbia": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Bulgaria": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Albania": ("vtricolore", ["#3E7A4A", "#F5F2EA", "#B03030"]),
    "German East Africa": ("htricolore", ["#2B2F36", "#F5F2EA", "#B03030"]),
    "German South-West Africa": ("htricolore", ["#2B2F36", "#F5F2EA", "#B03030"]),
    "Kamerun": ("htricolore", ["#2B2F36", "#F5F2EA", "#B03030"]),
    "Dalmatia": ("quarters", ["#8E2434", "#D9B84A", "#D9B84A"]),
    "Corsica": ("disc", ["#F5F2EA", "#2B2F36", "#2B2F36"]),
    "Duchy of Prussia": ("quarters", ["#F5F2EA", "#B03030", "#B03030"]),
    "Cyprus": ("crescent", ["#C9A227", "#F5F2EA", "#F5F2EA"]),
    "Sudan": ("hband_disc", ["#2F6B4F", "#F5F2EA", "#C9A227"]),
    "Italian East Africa": ("vtricolore",
                            ["#3E7A4A", "#F5F2EA", "#B03030"]),
    "Sicily": ("quarters", ["#B03030", "#D9B84A", "#D9B84A"]),
    "Sardinia": ("quarters", ["#B03030", "#D9B84A", "#D9B84A"]),
    "Azerbaijan": ("htricolore", ["#2E7A76", "#F5F2EA", "#B0523C"]),
    "Ottoman Empire": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Soviet Union": ("soviet", ["#B03030", "#E3B93C", "#E3B93C"]),
    "Kingdom of Italy": ("vtricolore",
                         ["#3E7A4A", "#F5F2EA", "#B03030"]),
    "Qajar Persia": ("htricolore",
                     ["#2E7A76", "#F5F2EA", "#B0523C"]),
    "Kingdom of Egypt": ("hband_disc",
                         ["#2F6B4F", "#F5F2EA", "#C9A227"]),
    "Emirate of Nejd": ("hband_disc",
                        ["#2F6B4F", "#F5F2EA", "#2F6B4F"]),
    # Successor states (capital fall, bot/capital_fall.py).
    # Free Russia: white-blue-red. German Reich: black-white-red
    # imperial tricolour variant — never a swastika flag.
    "Free Russia": ("htricolore", ["#F5F2EA", "#2B4A8C", "#B03030"]),
    "The German Reich": ("htricolore",
                         ["#232323", "#F5F2EA", "#B03030"]),
    "Quebec": ("cross", ["#2B4A8C", "#F5F2EA", "#F5F2EA"]),
    "Newfoundland": ("htricolore", ["#2E7A5E", "#F5F2EA", "#B03030"]),
    "Dominion of Canada": ("hband_disc",
                           ["#B03030", "#F5F2EA", "#B03030"]),
    "Pakistan": ("crescent", ["#2E6B3A", "#F5F2EA", "#F5F2EA"]),
    "Bangladesh": ("disc", ["#2E7A5E", "#B03030", "#B03030"]),
    "Republic of India": ("htricolore",
                          ["#C46A2B", "#F5F2EA", "#2E7A4A"]),
    "England": ("cross", ["#F5F2EA", "#B03030", "#B03030"]),
    "Scotland": ("diagonal", ["#2B4A8C", "#F5F2EA", "#F5F2EA"]),
    "Wales": ("hbands2", ["#F5F2EA", "#2E7A4A", "#B03030"]),
    "Ireland": ("vtricolore", ["#2E7A4A", "#F5F2EA", "#C46A2B"]),
    "Australia": ("canton_disc", ["#1F3A66", "#F5F2EA", "#B03030"]),
    "New Zealand": ("canton_disc", ["#2B2F36", "#F5F2EA", "#B03030"]),
    "Sri Lanka": ("disc_band", ["#8E5A2A", "#C9A227", "#2E7A4A"]),
    "Myanmar": ("htricolore", ["#C9A227", "#2E7A4A", "#B03030"]),
    "Malaysia": ("canton_disc", ["#27436E", "#C9A227", "#B03030"]),
    "South Africa": ("htricolore", ["#B03030", "#F5F2EA", "#2B4A8C"]),
    "Nigeria": ("vtricolore", ["#2E7A4A", "#F5F2EA", "#2E7A4A"]),
    "Kenya": ("htricolore", ["#232323", "#B03030", "#2E7A4A"]),
    "Ghana": ("htricolore", ["#B03030", "#C9A227", "#2E7A4A"]),
    "Jordan": ("htricolore", ["#232323", "#F5F2EA", "#2E7A4A"]),
    "Yemen": ("htricolore", ["#B03030", "#F5F2EA", "#232323"]),
    "Turkey": ("crescent", ["#A62B2B", "#F5F2EA", "#F5F2EA"]),
    "Iraq": ("htricolore", ["#B03030", "#F5F2EA", "#232323"]),
    "Syria": ("htricolore", ["#B03030", "#F5F2EA", "#232323"]),
    "Free France": ("vtricolore", ["#27436E", "#F5F2EA", "#A63A3A"]),
    "Italy": ("vtricolore", ["#2E7A5E", "#F5F2EA", "#B03030"]),
    "Spain": ("hbands2", ["#B03030", "#C9A227", "#B03030"]),
    "Austria": ("htricolore", ["#B03030", "#F5F2EA", "#B03030"]),
    "Hungary": ("htricolore", ["#B03030", "#F5F2EA", "#2E7A4A"]),
    "Czechoslovakia": ("htricolore",
                       ["#F5F2EA", "#B03030", "#2B4A8C"]),
    "Yugoslavia": ("htricolore", ["#2B4A8C", "#F5F2EA", "#B03030"]),
    "Poland": ("hbands2", ["#F5F2EA", "#B03030", "#B03030"]),
    "Republic of Italy": ("vtricolore",
                          ["#2E7A5E", "#F5F2EA", "#B03030"]),
    "Persia": ("htricolore", ["#2E7A4A", "#F5F2EA", "#B03030"]),
    "Byzantine Empire": ("disc_band",
                         ["#6B2A5E", "#C9A227", "#C9A227"]),
    "Western Roman Empire": ("disc_band",
                             ["#8E2434", "#C9A227", "#C9A227"]),
}
# ------------------------------------------------------------------ eras
# Era rosters (admin `.era`): which historic bot countries seed /
# respawn.  "modern" (default) is the roster above, unchanged.
# "ancient" is a second full 20-bot roster (8 easy / 7 medium /
# 5 hard, same tiers) with its own historic land, disjoint cores,
# flags and respawn names — every province a real ALL_PROVINCES
# entry (tested).  Setting the era does NOT replace live bots: it
# affects fresh seeding (e.g. after .fullreset), extra bots above
# the roster, and respawns of wiped bots.  Era is stored in the
# bot_countries config doc (kept across full_reset, like the
# enabled/target_count settings) and stamped on new bot docs as
# "bot_era".
ANCIENT_ROSTER = [
    # Hard order matters: historic expansion seeds in roster
    # order, so Macedon (Alexander) claims Anatolia/Levant before
    # Rome/Persia's overlapping historic lists swallow them.
    ("Macedonian Empire", "hard", "Greece", "#3E6B8C"),
    ("Roman Empire", "hard", "Central Italy (Italy)", "#8E2A3C"),
    ("Han Dynasty", "hard", "Central China (China)", "#B03A2E"),
    ("Persian Empire", "hard", "Tehran (Iran)", "#2E5E8C"),
    ("Maurya Empire", "hard", "North India (India)", "#D97B29"),
    ("Carthage", "medium", "Tunisia", "#6B2A5E"),
    ("Ptolemaic Egypt", "medium", "Cairo (Egypt)", "#C9A227"),
    ("Seleucid Empire", "medium", "Syria", "#7A5230"),
    ("Kingdom of Armenia", "medium", "Armenia", "#A85B38"),
    ("Xiongnu Confederation", "medium", "Mongolia", "#565D66"),
    ("Kushan Empire", "medium", "Afghanistan", "#35908A"),
    ("Kingdom of Aksum", "medium", "Ethiopia", "#3E7A4A"),
    ("Kingdom of Numidia", "easy", "Algeria", "#8C6B2F"),
    ("Kingdom of Mauretania", "easy", "Morocco", "#2F6B4F"),
    ("Kingdom of Colchis", "easy", "Georgia", "#5B84B8"),
    ("Nabataean Kingdom", "easy", "Jordan", "#C47A24"),
    ("Kingdom of Judea", "easy", "Israel", "#4A6B8A"),
    ("Sabaean Kingdom", "easy", "Yemen", "#7A3B2E"),
    ("Kingdom of the Iceni", "easy",
     "Southern England (United Kingdom)", "#4E7A3A"),
    ("Dacian Kingdom", "easy", "Romania", "#9AA3AD"),
]
ANCIENT_CORE_LAND = {
    "Roman Empire": ["Central Italy (Italy)",
                     "Southern Italy (Italy)", "Sicily (Italy)",
                     "Sardinia (Italy)"],
    "Han Dynasty": ["Central China (China)", "East China (China)",
                    "North China (China)"],
    "Persian Empire": ["Tehran (Iran)", "Northwest Iran (Iran)",
                       "Western Iran (Iran)"],
    "Macedonian Empire": ["Greece", "North Macedonia", "Albania"],
    "Maurya Empire": ["North India (India)",
                      "Central India (India)"],
    "Carthage": ["Tunisia"],
    "Ptolemaic Egypt": ["Cairo (Egypt)", "Middle Egypt (Egypt)"],
    "Seleucid Empire": ["Syria", "Lebanon"],
    "Kingdom of Armenia": ["Armenia"],
    "Xiongnu Confederation": ["Mongolia"],
    "Kushan Empire": ["Afghanistan"],
    "Kingdom of Aksum": ["Ethiopia"],
    "Kingdom of Numidia": ["Algeria"],
    "Kingdom of Mauretania": ["Morocco"],
    "Kingdom of Colchis": ["Georgia"],
    "Nabataean Kingdom": ["Jordan"],
    "Kingdom of Judea": ["Israel"],
    "Sabaean Kingdom": ["Yemen"],
    "Kingdom of the Iceni": ["Southern England (United Kingdom)"],
    "Dacian Kingdom": ["Romania"],
}
ANCIENT_HISTORIC_LAND = {
    "Roman Empire": ["Italy", "France", "Spain", "Portugal",
                     "Belgium", "Switzerland", "Austria", "Croatia",
                     "Bosnia and Herzegovina", "Serbia", "Albania",
                     "North Macedonia", "Greece", "Bulgaria",
                     "Romania", "Western Turkey (Turkey)", "Syria",
                     "Lebanon", "Palestine", "Israel", "Jordan",
                     "Egypt", "Libya", "Tunisia", "Algeria",
                     "Morocco", "Southern England (United Kingdom)",
                     "Wales (United Kingdom)",
                     "Northern England (United Kingdom)"],
    "Han Dynasty": ["China", "North Korea", "South Korea",
                    "Vietnam"],
    "Persian Empire": ["Iran", "Iraq", "Turkey", "Syria",
                       "Lebanon", "Palestine", "Israel", "Jordan",
                       "Egypt", "Afghanistan", "Pakistan",
                       "Uzbekistan", "Turkmenistan", "Armenia",
                       "Georgia", "Azerbaijan", "Cyprus"],
    "Macedonian Empire": ["Greece", "North Macedonia", "Albania",
                          "Bulgaria", "Western Turkey (Turkey)",
                          "Central Anatolia (Turkey)", "Syria",
                          "Lebanon", "Palestine", "Israel",
                          "Jordan", "Cyprus"],
    "Maurya Empire": ["India", "Pakistan", "Bangladesh", "Nepal"],
    "Carthage": ["Tunisia", "Libya", "Algeria", "Morocco",
                 "Andalusia (Spain)", "Sardinia (Italy)",
                 "Sicily (Italy)", "Malta"],
    "Ptolemaic Egypt": ["Egypt", "Cyprus", "Palestine", "Lebanon",
                        "Libya"],
    "Seleucid Empire": ["Syria", "Lebanon", "Palestine", "Israel",
                        "Jordan", "Iraq", "Western Iran (Iran)",
                        "Eastern Anatolia (Turkey)",
                        "Central Anatolia (Turkey)", "Afghanistan",
                        "Turkmenistan"],
    "Kingdom of Armenia": ["Armenia", "Georgia", "Azerbaijan",
                           "Eastern Anatolia (Turkey)"],
    "Xiongnu Confederation": ["Mongolia", "Manchuria (China)",
                              "Northwest China (China)"],
    "Kushan Empire": ["Afghanistan", "Northern Pakistan (Pakistan)",
                      "Punjab (Pakistan)", "Uzbekistan",
                      "Tajikistan", "North India (India)"],
    "Kingdom of Aksum": ["Ethiopia", "Eritrea", "Somalia", "Sudan",
                         "Yemen"],
    "Kingdom of Numidia": ["Algeria", "Tunisia", "Morocco"],
    "Kingdom of Mauretania": ["Morocco", "Algeria",
                              "Andalusia (Spain)"],
    "Kingdom of Colchis": ["Georgia", "Armenia"],
    "Nabataean Kingdom": ["Jordan", "Hejaz (Saudi Arabia)",
                          "Sinai (Egypt)", "Palestine"],
    "Kingdom of Judea": ["Israel", "Palestine", "Lebanon",
                         "Jordan"],
    "Sabaean Kingdom": ["Yemen", "Oman", "Asir (Saudi Arabia)",
                        "Hejaz (Saudi Arabia)"],
    "Kingdom of the Iceni": ["Southern England (United Kingdom)",
                             "Wales (United Kingdom)",
                             "Northern England (United Kingdom)"],
    "Dacian Kingdom": ["Romania", "Moldova", "Hungary", "Bulgaria"],
}
ANCIENT_RESPAWN_NAMES = [
    "Thracian Kingdom", "Kingdom of Pontus", "Galatian Tribes",
    "Etruscan League", "Kingdom of Illyria", "Bosporan Kingdom",
    "Kingdom of Cappadocia", "Kingdom of Kush",
    "Kingdom of Bithynia", "Samnite Tribes", "Kingdom of Lydia",
    "Garamantes",
]
ANCIENT_RESPAWN_HOMES = {
    "Thracian Kingdom": "Bulgaria",
    "Kingdom of Pontus": "Black Sea (Turkey)",
    "Galatian Tribes": "Central Anatolia (Turkey)",
    "Etruscan League": "Central Italy (Italy)",
    "Kingdom of Illyria": "Albania",
    "Bosporan Kingdom": "Southern Ukraine (Ukraine)",
    "Kingdom of Cappadocia": "Central Anatolia (Turkey)",
    "Kingdom of Kush": "Sudan",
    "Kingdom of Bithynia": "Western Turkey (Turkey)",
    "Samnite Tribes": "Southern Italy (Italy)",
    "Kingdom of Lydia": "Western Turkey (Turkey)",
    "Garamantes": "Libya",
}
FLAG_DESIGNS.update({
    "Roman Empire": ("disc", ["#8E2434", "#C9A227", "#C9A227"]),
    "Han Dynasty": ("disc", ["#232323", "#B03030", "#B03030"]),
    "Persian Empire": ("disc_band",
                       ["#2E5E8C", "#C9A227", "#8E2434"]),
    "Macedonian Empire": ("disc",
                          ["#27436E", "#E3B93C", "#E3B93C"]),
    "Maurya Empire": ("hband_disc",
                      ["#D97B29", "#F2EDDC", "#2F6B4F"]),
    "Carthage": ("disc", ["#6B2A5E", "#F2EDDC", "#F2EDDC"]),
    "Ptolemaic Egypt": ("hband_disc",
                        ["#C9A227", "#27436E", "#8E2434"]),
    "Seleucid Empire": ("disc_band",
                        ["#7A5230", "#F2EDDC", "#27436E"]),
    "Kingdom of Armenia": ("htricolore",
                           ["#B03030", "#27436E", "#D97B29"]),
    "Xiongnu Confederation": ("chevron_disc",
                              ["#565D66", "#232323", "#E3B93C"]),
    "Kushan Empire": ("disc", ["#35908A", "#F2EDDC", "#C9A227"]),
    "Kingdom of Aksum": ("htricolore",
                         ["#2F6B4F", "#E3B93C", "#B03030"]),
    "Kingdom of Numidia": ("diagonal",
                           ["#8C6B2F", "#F2EDDC", "#2B2F36"]),
    "Kingdom of Mauretania": ("disc_band",
                              ["#2F6B4F", "#E3B93C", "#8E2434"]),
    "Kingdom of Colchis": ("wave_disc",
                           ["#5B84B8", "#F2EDDC", "#C9A227"]),
    "Nabataean Kingdom": ("hband_disc",
                          ["#C47A24", "#8E2434", "#F2EDDC"]),
    "Kingdom of Judea": ("disc", ["#4A6B8A", "#F2EDDC", "#4A6B8A"]),
    "Sabaean Kingdom": ("hbands2",
                        ["#7A3B2E", "#E3B93C", "#7A3B2E"]),
    "Kingdom of the Iceni": ("diagonal",
                             ["#4E7A3A", "#F2EDDC", "#232323"]),
    "Dacian Kingdom": ("chevron",
                       ["#9AA3AD", "#2B2F36", "#B03030"]),
})

# Medieval era (2026-12-28): a c.1300-flavoured roster — Mongol
# Empire at its widest next to the HRE, Capetian France, Delhi
# Sultanate and Mali Empire; Kamakura Japan and Khmer keep it
# from being Europe-only. Same shape as ancient: 20 bots
# (5 hard / 7 medium / 8 easy), disjoint cores, historic
# expansion land, flags, capitals, respawn names. No medieval
# puppets/pacts are seeded — HISTORIC_PUPPETS / historic pacts
# stay modern+ancient only, nothing invented for this roster.
MEDIEVAL_ROSTER = [
    ("Mongol Empire", "hard", "Mongolia", "#7A4A21"),
    ("Holy Roman Empire", "hard", "Central Germany (Germany)",
     "#2B2F36"),
    ("Kingdom of France", "hard", "Paris (France)", "#27436E"),
    ("Delhi Sultanate", "hard", "North India (India)", "#1F6B4A"),
    ("Mali Empire", "hard", "Mali", "#C9A227"),
    ("Kingdom of England", "medium",
     "Southern England (United Kingdom)", "#8E2A3C"),
    ("Crown of Aragon", "medium", "Catalonia (Spain)", "#D97B29"),
    ("Grand Duchy of Lithuania", "medium", "Lithuania",
     "#6B2A5E"),
    ("Kingdom of Norway", "medium", "Norway", "#1971C2"),
    ("Kingdom of Serbia", "medium", "Serbia", "#5E7A3A"),
    ("Kamakura Shogunate", "medium", "Central Japan (Japan)",
     "#E8E3D5"),
    ("Khmer Empire", "medium", "Cambodia", "#35908A"),
    ("Kingdom of Scotland", "easy",
     "Scotland (United Kingdom)", "#74C0FC"),
    ("Principality of Wales", "easy",
     "Wales (United Kingdom)", "#74B816"),
    ("Kingdom of Portugal", "easy", "Portugal", "#1B4332"),
    ("Kingdom of Georgia", "easy", "Georgia", "#B03A2E"),
    ("Cilician Armenia", "easy", "Central Anatolia (Turkey)",
     "#D46A9E"),
    ("Teutonic Order", "easy", "East Prussia (Poland)",
     "#9AA3AD"),
    ("Kingdom of Denmark", "easy", "Denmark", "#FF6B6B"),
    ("County of Flanders", "easy", "Belgium", "#4A3721"),
]
MEDIEVAL_CORE_LAND = {
    "Mongol Empire": ["Mongolia"],
    "Holy Roman Empire": ["Central Germany (Germany)",
                          "Bavaria (Germany)",
                          "Hanover (Germany)"],
    "Kingdom of France": ["Paris (France)",
                          "Northern France (France)",
                          "Western France (France)"],
    "Delhi Sultanate": ["North India (India)"],
    "Mali Empire": ["Mali"],
    "Kingdom of England": ["Southern England (United Kingdom)",
                           "Northern England (United Kingdom)"],
    "Crown of Aragon": ["Catalonia (Spain)",
                        "Valencia (Spain)"],
    "Grand Duchy of Lithuania": ["Lithuania"],
    "Kingdom of Norway": ["Norway"],
    "Kingdom of Serbia": ["Serbia"],
    "Kamakura Shogunate": ["Central Japan (Japan)",
                           "Tohoku (Japan)"],
    "Khmer Empire": ["Cambodia"],
    "Kingdom of Scotland": ["Scotland (United Kingdom)"],
    "Principality of Wales": ["Wales (United Kingdom)"],
    "Kingdom of Portugal": ["Portugal"],
    "Kingdom of Georgia": ["Georgia"],
    "Cilician Armenia": ["Central Anatolia (Turkey)"],
    "Teutonic Order": ["East Prussia (Poland)"],
    "Kingdom of Denmark": ["Denmark"],
    "County of Flanders": ["Belgium"],
}
MEDIEVAL_HISTORIC_LAND = {
    # Widest Mongol extent: steppe + China + Persia/Iraq +
    # Rus' principalities + Korea (tributary). Core-first
    # seeding means Delhi/others keep their cores regardless.
    "Mongol Empire": ["Mongolia", "China", "Kazakhstan",
                      "Uzbekistan", "Turkmenistan", "Kyrgyzstan",
                      "Tajikistan", "Afghanistan", "Iran",
                      "Iraq", "Ukraine", "Russia",
                      "North Korea", "South Korea"],
    "Holy Roman Empire": ["Germany", "Austria", "Czechia",
                          "Switzerland", "Netherlands",
                          "Luxembourg", "Slovenia",
                          "Lombardy (Italy)",
                          "Silesia (Poland)",
                          "Pomerania (Poland)"],
    "Kingdom of France": ["France", "Luxembourg"],
    "Delhi Sultanate": ["North India (India)",
                        "Central India (India)",
                        "West India (India)",
                        "East India (India)",
                        "Punjab (Pakistan)"],
    "Mali Empire": ["Mali", "Senegal", "Mauritania", "Niger",
                    "Burkina Faso", "Guinea", "Gambia"],
    # Angevin/Gascon France: Aquitaine sat in Western France.
    "Kingdom of England": ["Southern England (United Kingdom)",
                           "Northern England (United Kingdom)",
                           "Wales (United Kingdom)", "Ireland",
                           "Western France (France)"],
    "Crown of Aragon": ["Catalonia (Spain)", "Valencia (Spain)",
                        "Sardinia (Italy)", "Sicily (Italy)"],
    "Grand Duchy of Lithuania": ["Lithuania", "Belarus",
                                 "Western Ukraine (Ukraine)",
                                 "Central Ukraine (Ukraine)"],
    "Kingdom of Norway": ["Norway", "Iceland"],
    "Kingdom of Serbia": ["Serbia", "Montenegro",
                          "North Macedonia",
                          "Bosnia and Herzegovina"],
    "Kamakura Shogunate": ["Central Japan (Japan)",
                           "Tohoku (Japan)",
                           "Western Japan (Japan)",
                           "Kyushu (Japan)"],
    "Khmer Empire": ["Cambodia", "Thailand", "Laos", "Vietnam"],
    "Kingdom of Scotland": ["Scotland (United Kingdom)"],
    "Principality of Wales": ["Wales (United Kingdom)"],
    "Kingdom of Portugal": ["Portugal"],
    "Kingdom of Georgia": ["Georgia", "Armenia"],
    "Cilician Armenia": ["Central Anatolia (Turkey)"],
    "Teutonic Order": ["East Prussia (Poland)", "Latvia",
                       "Estonia"],
    "Kingdom of Denmark": ["Denmark", "Sweden"],
    "County of Flanders": ["Belgium", "Netherlands"],
}
MEDIEVAL_RESPAWN_NAMES = [
    "Lordship of Ireland", "Kingdom of Sweden",
    "Kingdom of Poland", "Duchy of Burgundy",
    "Kingdom of Croatia", "Kingdom of Bulgaria",
    "Empire of Trebizond", "Sultanate of Rum",
    "Kingdom of Jerusalem", "County of Toulouse",
    "Duchy of Normandy", "Kingdom of Leon",
]
MEDIEVAL_RESPAWN_HOMES = {
    "Lordship of Ireland": "Ireland",
    "Kingdom of Sweden": "Sweden",
    "Kingdom of Poland": "Central Poland (Poland)",
    "Duchy of Burgundy": "Eastern France (France)",
    "Kingdom of Croatia": "Croatia",
    "Kingdom of Bulgaria": "Bulgaria",
    "Empire of Trebizond": "Black Sea (Turkey)",
    "Sultanate of Rum": "Central Anatolia (Turkey)",
    "Kingdom of Jerusalem": "Israel",
    "County of Toulouse": "Southern France (France)",
    "Duchy of Normandy": "Northern France (France)",
    "Kingdom of Leon": "Northern Spain (Spain)",
}
FLAG_DESIGNS.update({
    "Mongol Empire": ("disc", ["#7A4A21", "#E3B93C", "#E3B93C"]),
    "Holy Roman Empire": ("disc_band",
                          ["#2B2F36", "#E3B93C", "#8E2434"]),
    "Kingdom of France": ("disc", ["#27436E", "#E3B93C",
                                   "#E3B93C"]),
    "Delhi Sultanate": ("crescent", ["#1F6B4A", "#F2EDDC",
                                     "#F2EDDC"]),
    "Mali Empire": ("vtricolore", ["#2E7A4A", "#E3B93C",
                                   "#B03030"]),
    "Kingdom of England": ("cross", ["#F5F2EA", "#B03030",
                                     "#B03030"]),
    "Crown of Aragon": ("hbands2", ["#E3B93C", "#B03030",
                                    "#B03030"]),
    "Grand Duchy of Lithuania": ("diagonal",
                                 ["#6B2A5E", "#E3B93C",
                                  "#F2EDDC"]),
    "Kingdom of Norway": ("cross", ["#8E2434", "#F2EDDC",
                                    "#27436E"]),
    "Kingdom of Serbia": ("htricolore", ["#B03030", "#27436E",
                                         "#F2EDDC"]),
    "Kamakura Shogunate": ("disc", ["#E8E3D5", "#2B2F36",
                                    "#2B2F36"]),
    "Khmer Empire": ("hband_disc", ["#35908A", "#E3B93C",
                                    "#8E2434"]),
    "Kingdom of Scotland": ("union_jack", ["#4D7FB8", "#F2EDDC",
                                           "#F2EDDC"]),
    "Principality of Wales": ("hbands2", ["#F2EDDC", "#2E7A4A",
                                          "#B03030"]),
    "Kingdom of Portugal": ("vbands_disc", ["#F2EDDC", "#27436E",
                                            "#27436E"]),
    "Kingdom of Georgia": ("cross", ["#F5F2EA", "#B03030",
                                     "#B03030"]),
    "Cilician Armenia": ("htricolore", ["#B03030", "#27436E",
                                        "#D97B29"]),
    "Teutonic Order": ("cross", ["#F5F2EA", "#2B2F36",
                                 "#2B2F36"]),
    "Kingdom of Denmark": ("cross", ["#D94F4F", "#F2EDDC",
                                     "#F2EDDC"]),
    "County of Flanders": ("disc", ["#E3B93C", "#2B2F36",
                                    "#2B2F36"]),
})

# Colonial era (2026-12-28): a c.1750 roster — Spanish/British/
# Bourbon-French colonial empires beside Qing and Russia; Dutch
# Republic, Portuguese Empire and the Maratha/Durrani powers keep
# it global. Same shape as ancient/medieval: 20 bots (5 hard /
# 7 medium / 8 easy), disjoint cores, historic expansion land,
# flags, capitals, respawn names. Names are unique across eras
# (Bourbon Kingdom of France, not medieval's Kingdom of France).
# No colonial puppets/pacts are seeded — HISTORIC_PUPPETS /
# historic pacts stay as-is, nothing invented for this roster.
COLONIAL_ROSTER = [
    ("Spanish Empire", "hard", "Castile (Spain)", "#B03030"),
    ("Kingdom of Great Britain", "hard",
     "Southern England (United Kingdom)", "#27436E"),
    ("Bourbon Kingdom of France", "hard", "Paris (France)",
     "#5B84B8"),
    ("Qing Dynasty", "hard", "Central China (China)", "#E3B93C"),
    ("Russian Empire", "hard", "Moscow Region (Russia)",
     "#2E7A4A"),
    ("Portuguese Empire", "medium", "Portugal", "#1B4332"),
    ("Dutch Republic", "medium", "Netherlands", "#D97B29"),
    ("Habsburg Monarchy", "medium", "Vienna (Austria)",
     "#F2EDDC"),
    # Maratha before Mughal: by 1750 the Marathas held central
    # India and the Mughals had shrunk to the north/east, so
    # Maratha claims Central India first in seeding order.
    ("Maratha Confederacy", "medium", "West India (India)",
     "#FF6B6B"),
    ("Mughal Empire", "medium", "North India (India)", "#35908A"),
    ("Tokugawa Shogunate", "medium", "Central Japan (Japan)",
     "#8E2A3C"),
    ("Durrani Empire", "medium", "Afghanistan", "#7A5230"),
    ("Denmark-Norway", "easy", "Denmark", "#74C0FC"),
    ("Kingdom of Sardinia", "easy", "Piedmont (Italy)", "#6B2A5E"),
    ("Duchy of Württemberg", "easy",
     "Baden-Württemberg (Germany)", "#2B2F36"),
    ("Old Swiss Confederacy", "easy", "Switzerland", "#FF0000"),
    ("Alaouite Sultanate", "easy", "Morocco", "#9AA3AD"),
    ("Ashanti Empire", "easy", "Ghana", "#74B816"),
    ("Kingdom of Ayutthaya", "easy", "Thailand", "#845EF7"),
    ("Joseon Dynasty", "easy", "South Korea", "#12B886"),
]
COLONIAL_CORE_LAND = {
    "Spanish Empire": ["Castile (Spain)", "Northern Spain (Spain)",
                       "Catalonia (Spain)", "Valencia (Spain)",
                       "Andalusia (Spain)"],
    "Kingdom of Great Britain": [
        "Southern England (United Kingdom)",
        "Northern England (United Kingdom)",
        "Scotland (United Kingdom)",
        "Wales (United Kingdom)"],
    "Bourbon Kingdom of France": ["Paris (France)",
                                  "Northern France (France)",
                                  "Western France (France)",
                                  "Eastern France (France)",
                                  "Southern France (France)"],
    "Qing Dynasty": ["Central China (China)",
                     "North China (China)", "East China (China)"],
    "Russian Empire": ["Moscow Region (Russia)",
                       "Northwest Russia (Russia)",
                       "Volga (Russia)"],
    "Portuguese Empire": ["Portugal"],
    "Dutch Republic": ["Netherlands"],
    "Habsburg Monarchy": ["Vienna (Austria)",
                          "Upper Austria (Austria)",
                          "Southern Austria (Austria)",
                          "Tyrol (Austria)"],
    "Mughal Empire": ["North India (India)"],
    "Tokugawa Shogunate": ["Central Japan (Japan)",
                           "Western Japan (Japan)"],
    "Durrani Empire": ["Afghanistan"],
    "Maratha Confederacy": ["West India (India)"],
    "Denmark-Norway": ["Denmark", "Norway"],
    "Kingdom of Sardinia": ["Piedmont (Italy)",
                            "Sardinia (Italy)"],
    "Duchy of Württemberg": ["Baden-Württemberg (Germany)"],
    "Old Swiss Confederacy": ["Switzerland"],
    "Alaouite Sultanate": ["Morocco"],
    "Ashanti Empire": ["Ghana"],
    "Kingdom of Ayutthaya": ["Thailand"],
    "Joseon Dynasty": ["South Korea"],
}
COLONIAL_HISTORIC_LAND = {
    # Viceroyalties c.1750: New Spain, Peru, New Granada and the
    # Rio de la Plata (then still under Peru), plus Philippines.
    "Spanish Empire": ["Spain", "Mexico", "Guatemala", "Honduras",
                       "El Salvador", "Nicaragua", "Costa Rica",
                       "Panama", "Colombia", "Venezuela",
                       "Ecuador", "Peru", "Bolivia", "Chile",
                       "Argentina", "Uruguay", "Paraguay",
                       "Philippines", "Texas (United States)",
                       "Southeast (United States)",
                       "Pacific (United States)",
                       "Canary Islands (Spain)"],
    # Thirteen Colonies + Nova Scotia/Newfoundland; Quebec was
    # still French until 1763, so it sits in France's list.
    "Kingdom of Great Britain": [
        "Southern England (United Kingdom)",
        "Northern England (United Kingdom)",
        "Scotland (United Kingdom)",
        "Wales (United Kingdom)", "Ireland",
        "Northeast (United States)", "Southeast (United States)",
        "Atlantic Canada (Canada)"],
    # New France (Quebec/Great Lakes) + Louisiana, Senegal forts.
    "Bourbon Kingdom of France": ["France", "Quebec (Canada)",
                                  "Ontario (Canada)",
                                  "Midwest (United States)",
                                  "Great Plains (United States)",
                                  "Senegal"],
    "Qing Dynasty": ["China", "Mongolia", "Taiwan"],
    # Baltic provinces won 1721; Belarus/Finland not yet taken.
    "Russian Empire": ["Russia", "Estonia", "Latvia",
                       "Eastern Ukraine (Ukraine)",
                       "Northern Kazakhstan (Kazakhstan)"],
    "Portuguese Empire": ["Portugal", "Brazil", "Angola",
                          "Mozambique", "Guinea-Bissau",
                          "Cape Verde", "Timor-Leste"],
    # VOC/WIC c.1750: Cape Colony, Java/Maluku, Malacca,
    # Suriname, Ceylon coast.
    "Dutch Republic": ["Netherlands", "South Africa",
                       "Java (Indonesia)", "Maluku (Indonesia)",
                       "Malaysia", "Suriname", "Sri Lanka"],
    # Austrian Netherlands + Lombardy; Silesia lost to Prussia
    # in 1742, so it is deliberately absent.
    "Habsburg Monarchy": ["Austria", "Hungary", "Czechia",
                          "Slovakia", "Croatia", "Slovenia",
                          "Belgium", "Lombardy (Italy)"],
    "Mughal Empire": ["North India (India)",
                      "Central India (India)",
                      "East India (India)", "Bangladesh",
                      "Punjab (Pakistan)"],
    "Tokugawa Shogunate": ["Japan"],
    "Durrani Empire": ["Afghanistan",
                       "Northern Pakistan (Pakistan)",
                       "Balochistan (Pakistan)",
                       "Eastern Iran (Iran)"],
    "Maratha Confederacy": ["West India (India)",
                            "Central India (India)"],
    "Denmark-Norway": ["Denmark", "Norway", "Iceland",
                       "Greenland"],
    "Kingdom of Sardinia": ["Piedmont (Italy)",
                            "Sardinia (Italy)"],
    "Duchy of Württemberg": ["Baden-Württemberg (Germany)"],
    "Old Swiss Confederacy": ["Switzerland"],
    "Alaouite Sultanate": ["Morocco"],
    "Ashanti Empire": ["Ghana", "Ivory Coast"],
    "Kingdom of Ayutthaya": ["Thailand", "Cambodia", "Laos"],
    "Joseon Dynasty": ["South Korea", "North Korea"],
}
COLONIAL_RESPAWN_NAMES = [
    "Electorate of Hanover", "Kingdom of the Two Sicilies",
    "Papal States", "Grand Duchy of Tuscany",
    "Khanate of Crimea", "Sultanate of Mysore",
    "Kingdom of Kandy", "Oyo Empire", "Kingdom of Dahomey",
    "Sultanate of Oman", "Emirate of Diriyah",
    "Kingdom of Vientiane",
]
COLONIAL_RESPAWN_HOMES = {
    "Electorate of Hanover": "Hanover (Germany)",
    "Kingdom of the Two Sicilies": "Southern Italy (Italy)",
    "Papal States": "Central Italy (Italy)",
    "Grand Duchy of Tuscany": "Central Italy (Italy)",
    "Khanate of Crimea": "Southern Ukraine (Ukraine)",
    "Sultanate of Mysore": "South India (India)",
    "Kingdom of Kandy": "Sri Lanka",
    "Oyo Empire": "Nigeria",
    "Kingdom of Dahomey": "Benin",
    "Sultanate of Oman": "Oman",
    "Emirate of Diriyah": "Nejd (Saudi Arabia)",
    "Kingdom of Vientiane": "Laos",
}
FLAG_DESIGNS.update({
    "Spanish Empire": ("hbands2", ["#B03030", "#E3B93C",
                                   "#B03030"]),
    "Kingdom of Great Britain": ("union_jack",
                                 ["#27436E", "#F2EDDC",
                                  "#B03030"]),
    "Bourbon Kingdom of France": ("disc", ["#F5F2EA", "#27436E",
                                           "#E3B93C"]),
    "Qing Dynasty": ("disc", ["#E3B93C", "#27436E", "#27436E"]),
    "Russian Empire": ("htricolore", ["#232323", "#E3B93C",
                                      "#F2EDDC"]),
    "Portuguese Empire": ("vbands_disc", ["#1B4332", "#B03030",
                                          "#E3B93C"]),
    "Dutch Republic": ("htricolore", ["#D97B29", "#F2EDDC",
                                      "#27436E"]),
    "Habsburg Monarchy": ("hbands2", ["#F2EDDC", "#B03030",
                                      "#F2EDDC"]),
    "Mughal Empire": ("crescent", ["#1F6B4A", "#E3B93C",
                                   "#E3B93C"]),
    "Tokugawa Shogunate": ("disc", ["#2B2F36", "#F2EDDC",
                                    "#F2EDDC"]),
    "Durrani Empire": ("htricolore", ["#232323", "#F2EDDC",
                                      "#1F6B4A"]),
    "Maratha Confederacy": ("chevron", ["#D97B29", "#F2EDDC",
                                        "#B03030"]),
    "Denmark-Norway": ("cross", ["#D94F4F", "#F2EDDC",
                                 "#F2EDDC"]),
    "Kingdom of Sardinia": ("quarters", ["#F5F2EA", "#B03030",
                                         "#27436E"]),
    "Duchy of Württemberg": ("hbands2", ["#232323", "#E3B93C",
                                         "#232323"]),
    "Old Swiss Confederacy": ("canton_disc", ["#FF0000", "#8E2434",
                                              "#F2EDDC"]),
    "Alaouite Sultanate": ("disc", ["#B03030", "#1F6B4A",
                                    "#1F6B4A"]),
    "Ashanti Empire": ("htricolore", ["#E3B93C", "#1F6B4A",
                                      "#232323"]),
    "Kingdom of Ayutthaya": ("disc_band", ["#B03030", "#F2EDDC",
                                           "#27436E"]),
    "Joseon Dynasty": ("disc", ["#F5F2EA", "#B03030", "#27436E"]),
})


ERAS = {
    "modern": {
        "label": "Modern (historic empires, 1700s-1900s)",
        "roster": ROSTER, "historic": HISTORIC_LAND,
        "core": CORE_LAND, "respawn_names": None,  # _RESPAWN_NAMES
        "respawn_homes": None,                     # RESPAWN_HOMES
    },
    "ancient": {
        "label": "Ancient (Rome, Han, Persia, Macedon, Maurya...)",
        "roster": ANCIENT_ROSTER, "historic": ANCIENT_HISTORIC_LAND,
        "core": ANCIENT_CORE_LAND,
        "respawn_names": ANCIENT_RESPAWN_NAMES,
        "respawn_homes": ANCIENT_RESPAWN_HOMES,
    },
    "medieval": {
        "label": "Medieval c.1300 (Mongols, HRE, France, Delhi, "
                 "Mali, Kamakura...)",
        "roster": MEDIEVAL_ROSTER,
        "historic": MEDIEVAL_HISTORIC_LAND,
        "core": MEDIEVAL_CORE_LAND,
        "respawn_names": MEDIEVAL_RESPAWN_NAMES,
        "respawn_homes": MEDIEVAL_RESPAWN_HOMES,
    },
    "colonial": {
        "label": "Colonial c.1750 (Spanish, British, Bourbon "
                 "French, Qing, Russian empires...)",
        "roster": COLONIAL_ROSTER,
        "historic": COLONIAL_HISTORIC_LAND,
        "core": COLONIAL_CORE_LAND,
        "respawn_names": COLONIAL_RESPAWN_NAMES,
        "respawn_homes": COLONIAL_RESPAWN_HOMES,
    },
}
DEFAULT_ERA = "modern"


def normalize_era(value):
    era = str(value or "").strip().lower()
    return era if era in ERAS else DEFAULT_ERA


def era_roster(era):
    return ERAS[normalize_era(era)]["roster"]


def era_respawn_names(era):
    names = ERAS[normalize_era(era)]["respawn_names"]
    return list(names) if names is not None else list(_RESPAWN_NAMES)


def all_roster_colors():
    colors = {}
    for era in ERAS.values():
        for name, _tier, _home, color in era["roster"]:
            colors[name] = color
    return colors


# v6: British historic land += UAE/Yemen/Oman (live bots claim
# them on identity refresh if free).
# v7: historic capital_province for overextension supply.
# v8: core-first seeding; live bots repatriate core provinces
# held by other BOTS (never players) once on identity refresh,
# so Kingdom of Egypt actually gets Egypt from the Mamluks.
# v9: region merge (745 -> 292 provinces); identity refresh
# re-claims free historic regions + resets capital_province
# after bot/region_migration.py translates live ownership.
IDENTITY_VERSION = 10  # v10: British puppets carved out

_RESPAWN_NAMES = [
    "Free City of Hamburg", "Republic of Ragusa", "Kingdom of "
    "Sicily", "Duchy of Milan", "Kingdom of Bohemia", "Electorate "
    "of Saxony", "Republic of Florence", "Kingdom of Aragon",
    "Duchy of Brittany", "Kingdom of Navarre", "Margraviate of "
    "Brandenburg", "Kingdom of Hungary",
    # Extra countries for the 36-bot world (292 provinces).
    "Kingdom of Denmark", "Kingdom of Sweden", "Kingdom of Norway",
    "Republic of Finland", "Kingdom of Portugal",
    "Republic of Ireland", "Kingdom of Greece",
    "Republic of Serbia", "Kingdom of Romania",
    "Kingdom of Bulgaria", "Republic of Albania",
    "Kingdom of Montenegro", "Republic of Estonia",
    "Republic of Latvia", "Republic of Lithuania",
    "Kingdom of Belgium", "Grand Duchy of Luxembourg",
    "Republic of Iceland", "Kingdom of Morocco",
    "Republic of Tunisia", "Kingdom of Jordan",
    "Republic of Lebanon", "Kingdom of Nepal",
    "Republic of Mongolia", "Kingdom of Bhutan",
    "Republic of Paraguay", "Republic of Uruguay",
    "Republic of Ecuador", "Republic of Bolivia",
    "Kingdom of Papua", "Republic of Aotearoa",
]

# Historic home province for every respawn/extra name, so a new
# bot rises near the land its name belongs to instead of on a
# random continent (Sicily in Mexico, Hamburg in Madagascar...).
# Every value must be a real province in ALL_PROVINCES (tested).
RESPAWN_HOMES = {
    "Free City of Hamburg": "Hanover (Germany)",
    "Republic of Ragusa": "Croatia",
    "Kingdom of Sicily": "Sicily (Italy)",
    "Duchy of Milan": "Lombardy (Italy)",
    "Kingdom of Bohemia": "Czechia",
    "Electorate of Saxony": "Saxony (Germany)",
    "Republic of Florence": "Central Italy (Italy)",
    "Kingdom of Aragon": "Catalonia (Spain)",
    "Duchy of Brittany": "Western France (France)",
    "Kingdom of Navarre": "Northern Spain (Spain)",
    "Margraviate of Brandenburg": "Brandenburg (Germany)",
    "Kingdom of Hungary": "Hungary",
    "Kingdom of Denmark": "Denmark",
    "Kingdom of Sweden": "Sweden",
    "Kingdom of Norway": "Norway",
    "Republic of Finland": "Finland",
    "Kingdom of Portugal": "Portugal",
    "Republic of Ireland": "Ireland",
    "Kingdom of Greece": "Greece",
    "Republic of Serbia": "Serbia",
    "Kingdom of Romania": "Romania",
    "Kingdom of Bulgaria": "Bulgaria",
    "Republic of Albania": "Albania",
    "Kingdom of Montenegro": "Montenegro",
    "Republic of Estonia": "Estonia",
    "Republic of Latvia": "Latvia",
    "Republic of Lithuania": "Lithuania",
    "Kingdom of Belgium": "Belgium",
    "Grand Duchy of Luxembourg": "Luxembourg",
    "Republic of Iceland": "Iceland",
    "Kingdom of Morocco": "Morocco",
    "Republic of Tunisia": "Tunisia",
    "Kingdom of Jordan": "Jordan",
    "Republic of Lebanon": "Lebanon",
    "Kingdom of Nepal": "Nepal",
    "Republic of Mongolia": "Mongolia",
    "Kingdom of Bhutan": "Bhutan",
    "Republic of Paraguay": "Paraguay",
    "Republic of Uruguay": "Uruguay",
    "Republic of Ecuador": "Ecuador",
    "Republic of Bolivia": "Bolivia",
    "Kingdom of Papua": "Papua New Guinea",
    "Republic of Aotearoa": "New Zealand",
}


def is_bot(civ):
    return bool((civ or {}).get("is_bot"))


def tier_of(civ):
    tier = str((civ or {}).get("bot_tier") or "medium").lower()
    return tier if tier in TIERS else "medium"


MAX_BOT_NAME_LENGTH = 64  # same cap .start/.rename enforce
_REBORN_SUFFIX = re.compile(r"\s+reborn(?:\s+\d+)?$", re.IGNORECASE)


def clean_respawn_base(name):
    """Base nation name with every trailing 'Reborn [n]' stripped.

    The old respawn fallback appended ' Reborn' to the CURRENT
    name, so repeated wipes stacked 'X Reborn 2 Reborn Reborn…'
    without limit. Stripping the whole chain first means the
    next respawn starts from 'X' again, however bloated the
    stored name already is."""
    base = " ".join(str(name or "").split())
    while True:
        stripped = _REBORN_SUFFIX.sub("", base).strip()
        if stripped == base:
            return base
        base = stripped


def _cap_name(base, suffix):
    """base + suffix within MAX_BOT_NAME_LENGTH, word-boundary cut."""
    room = MAX_BOT_NAME_LENGTH - len(suffix)
    if len(base) > room:
        base = base[:room].rsplit(" ", 1)[0].strip() or base[:room]
    return f"{base}{suffix}"


def respawn_fallback_name(current_name, used_names):
    """'<clean base> Reborn', numbered at the END on collision.

    One 'Reborn' maximum, number last ('X Reborn 2', never
    'X Reborn 2 Reborn'), capped at MAX_BOT_NAME_LENGTH.
    used_names is a set of lowercased names already taken
    (including the wiped bot's own current name, so a bot
    already called 'X Reborn' rises as 'X Reborn 2')."""
    base = clean_respawn_base(current_name) or "New Nation"
    name = _cap_name(base, " Reborn")
    suffix = 2
    while name.lower() in used_names:
        name = _cap_name(base, f" Reborn {suffix}")
        suffix += 1
    return name


def is_bloated_bot_name(name):
    """Stored name needing normalization: over the cap, or more
    than one 'Reborn' in the trailing chain."""
    text = " ".join(str(name or "").split())
    if len(text) > MAX_BOT_NAME_LENGTH:
        return True
    return len(re.findall(r"\breborn\b", text, re.IGNORECASE)) > 1


def normalize_bot_name(name, used_names=()):
    """Collapse a bloated stored name to '<base> Reborn [n]'.

    Non-bloated names pass through unchanged (only capped).
    used_names: lowercased names taken by OTHER civs."""
    text = " ".join(str(name or "").split())
    if not is_bloated_bot_name(text):
        return text[:MAX_BOT_NAME_LENGTH].strip()
    return respawn_fallback_name(text, set(used_names))


def bot_label(civ):
    """'🤖 Napoleonic France 🔴 (HARD)' for a bot civ, else name."""
    name = (civ or {}).get("name") or "Unknown"
    if not is_bot(civ):
        return name
    t = TIERS[tier_of(civ)]
    return f"🤖 {name} {t['dot']} ({t['label']})"


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def bot_id(name):
    return f"bot:{slug(name)}"


# .attack resolution (bot/commands/military.py), mirrored
# EXACTLY via bot.battle_tactics shared helpers: strength =
# soldiers*10*ground_tech_mult (+spies*5, navy/air typed
# strength x branch tech), attacker scaled by level multiplier
# 0.5+(level-1)*1.5/9, frontal roll U(0.85,1.15) vs defender
# U(0.85,1.15), capped battle modifiers incl. bot home defence,
# morale, defender ideology, capped underdog bonus (no spirit
# proc). Odds assume the recommended level-5 frontal attack
# (multiplier ~1.167) into a non-capital province.
ATTACK_LEVEL = 5
_LEVEL_MULT = 0.5 + (ATTACK_LEVEL - 1) * (1.5 / 9)
_SHIP_STRENGTH = {"frigate": 10, "destroyer": 20,
                  "battleship": 40, "aircraft_carrier": 50,
                  "submarine": 15}
_PLANE_STRENGTH = {"fighter": 15, "attacker": 25, "bomber": 40}


def _win_probability(attacker_strength, defender_strength):
    """Exact P(attacker wins one frontal .attack) under the
    real rolls + capped underdog bonus (shared helper)."""
    from bot.battle_tactics import roll_probability, underdog_mult
    if attacker_strength <= 0:
        return 0.0
    if defender_strength <= 0:
        return 1.0
    ratio = defender_strength / attacker_strength
    return roll_probability(
        attacker_strength, defender_strength, tactic="frontal",
        defender_scale=underdog_mult(ratio))


def conquer_odds(player_soldiers, player_tech, bot_civ):
    """(win_pct, dot, text): can YOU take them in one level-5
    frontal attack? Prices in BOTH sides' ground tech, the
    bot's fleet/airforce, tier home defence, morale and
    defender ideology — the same numbers resolution uses.
    Display clamped 1-99: never a fake "~0%" or "~100%"."""
    from bot import battle_tactics as _bt
    bot_civ = bot_civ or {}
    military = bot_civ.get("military") or {}
    tech = bot_military_tech(bot_civ)
    bot_strength = (
        (military.get("soldiers", 0) or 0) * 10
        * _bt.ground_tech_mult(tech["ground_tech"])
        + (military.get("spies", 0) or 0) * 5
        + sum(count * _SHIP_STRENGTH.get(kind, 0)
              * tech["naval_tech"]
              for kind, count in bot_navy(bot_civ).items())
        + sum(count * _PLANE_STRENGTH.get(kind, 0)
              * tech["air_tech"]
              for kind, count in bot_airforce(bot_civ).items()))
    stance = _bt.normalize_tactic(
        bot_civ.get("defense_stance")) or "frontal"
    _atk_mod, def_mod, _lines = _bt.battle_modifiers(
        {}, bot_civ, "frontal", stance)
    bot_strength *= def_mod * _bt.morale_mult(bot_civ) \
        * _bt.ideology_roll_mults({}, bot_civ)[1]
    player_strength = ((player_soldiers or 0) * 10
                       * _bt.ground_tech_mult(player_tech)
                       * _LEVEL_MULT)
    pct = int(round(100 * _win_probability(player_strength,
                                           bot_strength)))
    pct = max(1, min(99, pct))
    if pct >= 70:
        return pct, "🟢", "easily conquerable"
    if pct >= 30:
        return pct, "🟡", "a real fight"
    return pct, "🔴", "they would crush you"


def recruit_needed(player_soldiers, player_tech, bot_civ,
                   target_pct=70):
    """Extra soldiers to reach target_pct odds (0 if already there)."""
    if conquer_odds(player_soldiers, player_tech, bot_civ)[0] \
            >= target_pct:
        return 0
    lo, hi = 1, 200000
    while lo < hi:
        mid = (lo + hi) // 2
        if conquer_odds((player_soldiers or 0) + mid, player_tech,
                        bot_civ)[0] >= target_pct:
            hi = mid
        else:
            lo = mid + 1
    return lo


def bots_display_lines(bots, player_soldiers=None, player_tech=1,
                       my_land=None, has_port=False):
    """Compact .bots lines grouped by tier, one line per bot.

    Plain emoji only (🟢🟡🔴🤖⚔️💰) — no glyphs that render as
    boxes on some clients.
    """
    lines = []
    for tier_key in ("easy", "medium", "hard"):
        group = [b for b in bots if tier_of(b) == tier_key]
        if not group:
            continue
        tier = TIERS[tier_key]
        lines.append(f"{tier['dot']} **{tier['label']}**")
        for bot in group:
            military = bot.get("military") or {}
            provinces = len(bot.get("owned_territories") or [])
            line = (f"{tier['dot']} 🤖 **{bot.get('name')}** · "
                    f"🏛️ {ideology_label(bot)} · "
                    f"{provinces} prov · "
                    f"⚔️ {military.get('soldiers', 0):,} · "
                    f"🔬 {military.get('tech_level', 1)} · "
                    f"🚢 {sum(bot_navy(bot).values())} · "
                    f"✈️ {sum(bot_airforce(bot).values())} · "
                    f"💰 {(bot.get('resources') or {}).get('gold', 0):,}")
            if player_soldiers is not None:
                pct, dot, _text = conquer_odds(
                    player_soldiers, player_tech, bot)
                land = adjacency.land_borders(
                    my_land or [], bot.get("owned_territories") or [])
                sea = adjacency.sea_borders(
                    my_land or [], bot.get("owned_territories") or [])
                line += (f" · you {dot} ~{pct}% · "
                         + ("borders you ✓" if land else
                            "⚓ port reach ✓" if has_port else
                            "sea — needs navy" if sea else
                            "no border"))
            lines.append(line)
    return lines


def loot_multiplier(bot_civ, recent_kills=0):
    """Tier loot scale with anti-farm diminishing on repeat easy kills."""
    mult = TIERS[tier_of(bot_civ)]["loot_mult"]
    if tier_of(bot_civ) == "easy" and recent_kills:
        mult *= max(0.2, 0.6 ** recent_kills)
    return mult


# ------------------------------------------------------------------ config
def get_config(db):
    try:
        doc = db.client.collection("config").document(CONFIG_DOC).get()
        data = (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        data = {}
    import os
    try:
        env_count = int(os.environ.get("BOT_COUNTRY_COUNT") or 0)
    except ValueError:
        env_count = 0
    # Stored counts from the old 20-bot world upgrade to the new
    # default; an explicit admin count below it via .bots count
    # is stored with target_count_set and respected.
    stored = int(data.get("target_count") or 0)
    if env_count:
        target = env_count
    elif stored and data.get("target_count_set"):
        target = stored
    else:
        target = max(stored, DEFAULT_COUNT)
    return {"enabled": data.get("enabled", True),
            "target_count": max(0, min(MAX_BOT_COUNT, target)),
            "era": normalize_era(data.get("era"))}


def set_config(db, **updates):
    cfg = get_config(db)
    cfg.update(updates)
    if "target_count" in updates:
        cfg["target_count"] = max(
            0, min(MAX_BOT_COUNT, int(cfg["target_count"])))
        cfg["target_count_set"] = True
    cfg["era"] = normalize_era(cfg.get("era"))
    db.client.collection("config").document(CONFIG_DOC).set(cfg)
    return cfg


# ------------------------------------------------------------------ seeding
def _adjacent_provinces(province, sea=False):
    """Land-bordering provinces; sea links only with a navy
    (overseas capture/expansion requires ships, same as players)."""
    return sorted(adjacency.neighbors(province, sea=sea))


def _bot_has_navy(bot):
    return (bot.get("navy_ships") or 0) > 0


def _claim_cluster(home, count, claimed, rng):
    """home + nearest unclaimed neighbours, up to count provinces."""
    if home in claimed:
        return []
    chosen = [home]
    home_sub = PROVINCE_TO_SUBREGION.get(home)
    while len(chosen) < count:
        # Prefer same-subregion land so bot empires look contiguous,
        # then neighbouring subregions.
        same, near = [], []
        for province in chosen:
            for adj in _adjacent_provinces(province):
                if adj in claimed or adj in chosen:
                    continue
                (same if PROVINCE_TO_SUBREGION.get(adj) == home_sub
                 else near).append(adj)
        pool = same or near
        if not pool:
            break
        chosen.append(rng.choice(pool))
    return chosen


# Respawn suffixes must never stack: a wiped "Kingdom of Bohemia
# Reborn 2" rises as "Kingdom of Bohemia Reborn" (or Reborn 3 if
# Reborn/Reborn 2 are held by OTHER civs), never "...Reborn 2
# Reborn Reborn...". The stacked form also broke home lookup
# (only one suffix was stripped), sending Bohemia to Turkmenistan.
_REBORN_SUFFIX = re.compile(r"(?:\s+Reborn(?:\s+\d+)?)+\s*$",
                            re.IGNORECASE)


def strip_reborn_suffix(name):
    """Base name with every trailing Reborn/Reborn N stripped."""
    base = _REBORN_SUFFIX.sub("", str(name or "")).strip()
    return base or str(name or "").strip()


def reborn_name(name, used_lower):
    """Canonical respawn name: "<base> Reborn", then Reborn 2/3...
    first one not in used_lower (other civs' names, lowercased)."""
    base = strip_reborn_suffix(name)
    candidate = f"{base} Reborn"
    suffix = 2
    while candidate.lower() in used_lower:
        candidate = f"{base} Reborn {suffix}"
        suffix += 1
    return candidate


def normalize_reborn_name(name, used_lower):
    """Canonical form of an existing (possibly absurd) Reborn name;
    names without a Reborn suffix pass through unchanged."""
    if not _REBORN_SUFFIX.search(str(name or "")):
        return name
    return reborn_name(name, used_lower)


def normalize_bot_names(db):
    """Boot migration: collapse stacked-Reborn bot names in place
    ("...Reborn 2 Reborn x40" -> "...Reborn"). Bot civs only —
    player names are theirs. Idempotent; returns [(old, new)]."""
    civs = db.get_all_civilizations() or []
    used = {str(c.get("name") or "").lower() for c in civs}
    renamed = []
    batch = db.client.batch()
    for civ in civs:
        if not is_bot(civ) or not civ.get("user_id"):
            continue
        old = str(civ.get("name") or "")
        if not _REBORN_SUFFIX.search(old):
            continue
        used.discard(old.lower())
        new = normalize_reborn_name(old, used)
        used.add(new.lower())
        if new != old:
            batch.update(
                db.client.collection("civilizations").document(
                    str(civ["user_id"])), {"name": new})
            renamed.append((old, new))
    if renamed:
        batch.commit()
        db.invalidate_bulk_cache("civilizations")
        logger.info("Normalized stacked-Reborn bot names: %s",
                    renamed)
    return renamed


def _home_province(name):
    """Historic home province for a respawn/extra/roster name.

    Respawn names use RESPAWN_HOMES; "<roster> Reborn",
    "Reborn 2" and even legacy stacked-Reborn names fall back
    to that roster bot's core/historic/roster home. None when
    the name has no known home."""
    for homes in (RESPAWN_HOMES, ANCIENT_RESPAWN_HOMES,
                  MEDIEVAL_RESPAWN_HOMES,
                  COLONIAL_RESPAWN_HOMES):
        if name in homes:
            return homes[name]
    base = clean_respawn_base(name)
    for homes in (RESPAWN_HOMES, ANCIENT_RESPAWN_HOMES,
                  MEDIEVAL_RESPAWN_HOMES,
                  COLONIAL_RESPAWN_HOMES):
        if base in homes:
            return homes[base]
    for provinces in (core_provinces(base),
                      historic_provinces(base)):
        if provinces:
            return provinces[0]
    for roster_name, _tier, home, _color in (
            ROSTER + ANCIENT_ROSTER + MEDIEVAL_ROSTER
            + COLONIAL_ROSTER):
        if roster_name == base:
            expanded = states_of(home) or [translate_province(home)]
            for province in expanded:
                if province in ALL_PROVINCES:
                    return province
    return None


def _nearest_free_province(home, claimed):
    """Free province nearest home (BFS over land+sea adjacency),
    home itself when free. None when no free land is reachable."""
    if home not in ALL_PROVINCES:
        return None
    if home not in claimed:
        return home
    seen = {home}
    frontier = [home]
    while frontier:
        nxt = []
        for province in frontier:
            for adj in _adjacent_provinces(province, sea=True):
                if adj in seen:
                    continue
                if adj not in claimed:
                    return adj
                seen.add(adj)
                nxt.append(adj)
        frontier = nxt
    return None


def _spawn_cluster(name, count, claimed, rng):
    """Provinces for a respawn/extra bot, anchored to its
    historic home: home when free, else the nearest free
    province to home, cluster claimed from there. Random free
    land only when the name has no home or no free land is
    reachable from it. [] when the whole map is claimed."""
    home = _home_province(name)
    start = _nearest_free_province(home, claimed) if home else None
    if start is None:
        free = [p for p in ALL_PROVINCES if p not in claimed]
        if not free:
            return []
        start = rng.choice(free)
    return _claim_cluster(start, count, claimed, rng)


FLAG_VERSION = 5


def make_flag_b64(color, tier, name=""):
    """Generated bot flag: clean real-flag geometry from FLAG_DESIGNS
    (stripes/cross/canton/disc/chevron/diagonal/wave), 2-3 muted
    colours. No initials, no tier stripe. Extras get a hashed
    pattern in their map colour + cream. Geometry lives in
    bot.customize.render_flag_design — the same renderer the player
    flag editor uses."""
    try:
        import base64
        import hashlib
        import io

        from bot.customize import render_flag_design
        design = FLAG_DESIGNS.get(name)
        if design is None:
            patterns = ["hband_disc", "hbands2", "diagonal",
                        "cross", "chevron", "canton_disc", "wave"]
            h = int(hashlib.md5(str(name).encode()).hexdigest(), 16)
            design = (patterns[h % len(patterns)],
                      [color, "#F2EDDC", "#2B2F36"])
        pattern, palette = design
        img = render_flag_design({
            "pattern": pattern, "primary": palette[0],
            "secondary": palette[1], "accent": palette[2]})
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        return base64.b64encode(buf.getvalue()).decode()
    except Exception:
        return None


_START_CAPS = {"easy": (220, 5000), "medium": (1800, 20000),
               "hard": (7000, 60000)}


def _scaled_start(tier, province_count):
    """(soldiers, gold) for a bot seeded with `province_count`
    provinces: empire scale, capped so HARD is scary, not an
    instant world-ender. Extra provinces add less per tier so
    EASY historic bots stay beatable."""
    t = TIERS[tier]
    baseline = {"easy": 3, "medium": 5, "hard": 7}[tier]
    per = {"easy": 15, "medium": 80, "hard": 180}[tier]
    extra = max(0, province_count - baseline)
    soldiers = min(t["soldiers"] + per * extra,
                   _START_CAPS[tier][0])
    gold = min(t["gold"] + 500 * extra, _START_CAPS[tier][1])
    return soldiers, gold


def _bot_doc(name, tier, color, provinces, now, era=DEFAULT_ERA,
             rng=None, existing=(), ideology=None):
    name = normalize_bot_name(name)
    t = TIERS[tier]
    soldiers, gold = _scaled_start(tier, len(provinces))
    return {
        "name": name, "is_bot": True, "bot_tier": tier,
        "bot_era": normalize_era(era),
        "ideology": ideology if ideology in BOT_IDEOLOGIES else
            pick_bot_ideology(name, tier, rng=rng,
                              existing=existing),
            "map_color": color,
        "resources": {"gold": gold, "food": gold // 2,
                      "stone": gold // 4, "wood": gold // 4},
        "population": {"citizens": 500 * len(provinces),
                       "happiness": 75, "hunger": 0,
                       "employed": 300 * len(provinces)},
        "military": {"soldiers": soldiers,
                     "spies": {"easy": 2, "medium": 5,
                               "hard": 10}[tier],
                     "tech_level": t["tech"]},
        "territory": {"land_size": 1000 * len(provinces)},
        "hyper_items": [], "bonuses": {}, "selected_cards": [],
        "region": PROVINCE_TO_SUBREGION.get(provinces[0]),
        "black_market_history": {}, "job": "🤖 Bot Country",
        "owned_territories": list(provinces),
        "capital_province": capital_for(name, provinces),
        "created_at": now, "last_active": now,
        "purchased_cards": [], "victory_achieved": False,
        "discord_username": None, "discord_display_name": None,
        "bot_kills_by": {},
        "flag_image_b64": make_flag_b64(color, tier, name),
        "flag_version": FLAG_VERSION,
        "balance_version": 2,
        "identity_version": IDENTITY_VERSION,
        "flag_format": "png",
        "war_morale": 100,
        "navy": {"frigate": {"easy": 0, "medium": 3,
                             "hard": 6}[tier],
                 "destroyer": {"easy": 0, "medium": 1,
                               "hard": 3}[tier],
                 "battleship": 0, "aircraft_carrier": 0,
                 "submarine": 0},
        "airforce": {"fighter": {"easy": 0, "medium": 2,
                                 "hard": 6}[tier],
                     "attacker": {"easy": 0, "medium": 0,
                                  "hard": 3}[tier],
                     "bomber": 0},
        "military_tech": {"ground_tech": t["tech"],
                          "naval_tech": t["tech"],
                          "air_tech": t["tech"]},
        "navy_ships": {"easy": 0, "medium": 4, "hard": 9}[tier],
        "planes": {"easy": 0, "medium": 2, "hard": 9}[tier],
        "last_action_at": now,
        "next_action_at": iso_utc(
            (parse_iso_utc(now) or utcnow())
            + timedelta(seconds=_next_action_delay(
                tier, random))),
    }


def seed_bots(db, rng=None, force_count=None):
    """Idempotently seed missing roster bots into unclaimed land.

    Never overwrites player (or existing bot) territory. Returns
    list of newly seeded bot names. One batched write.
    """
    rng = rng or random
    cfg = get_config(db)
    if not cfg["enabled"]:
        return []
    from bot.region_migration import migrate_regions
    migrate_regions(db)
    target = force_count if force_count is not None \
        else cfg["target_count"]
    civs = db.get_all_civilizations() or []
    existing_bots = [c for c in civs if is_bot(c)]
    if len(existing_bots) >= target:
        return []
    claimed = set()
    for civ in civs:
        claimed.update(civ.get("owned_territories") or [])
    territories = db.get_all_territories() or {}
    claimed.update(p for p, d in territories.items()
                   if (d or {}).get("owner_id"))
    existing_names = {c.get("name") for c in civs}
    existing_names.update(
        OLD_NAME_ALIASES[(c.get("name") or "").lower()]
        for c in civs
        if (c.get("name") or "").lower() in OLD_NAME_ALIASES)
    now = iso_utc()
    batch = db.client.batch()
    seeded = []
    tier_rank = {"hard": 0, "medium": 1, "easy": 2}
    era = cfg["era"]
    roster = sorted(era_roster(era), key=lambda r: tier_rank[r[1]])
    to_seed = [r for r in roster if r[0] not in existing_names]
    to_seed = to_seed[:max(0, target - len(existing_bots))]
    # Phase 1: every bot's core/home land first (disjoint), so
    # e.g. Kingdom of Egypt holds Egypt before Mamluk/British
    # historic expansion can swallow it.  Phase 2 below adds
    # historic expansion HARD -> MEDIUM -> EASY.
    # Reserve historic puppet provinces so overlord/other bots'
    # historic expansion can't swallow them; tick ensure creates
    # the puppet civs claiming this free land.
    for _overlord, _puppets in HISTORIC_PUPPETS.items():
        if _overlord in existing_names or any(
                r[0] == _overlord for r in to_seed):
            for _pname, _ptier, _e in _puppets:
                # Roster puppets (Kingdom of Egypt, Judea...) seed
                # themselves with core land; reserving would gut
                # them. ensure only stamps puppet_of on them.
                if _pname not in existing_names and _pname not in {
                        r[0] for r in to_seed}:
                    claimed.update(
                        p for p in puppet_provinces(_pname)
                        if p not in claimed)
    # Reserve extra-country homes (36-bot world) so roster
    # historic expansion / fallback clusters don't swallow e.g.
    # Denmark before Kingdom of Denmark seeds.
    _extra_needed = max(0, target - len(existing_bots)
                        - len(to_seed))
    _roster_land = set()
    for _rname, _rt, _rh, _rc in to_seed:
        _roster_land.update(core_provinces(_rname))
        _roster_land.update(historic_provinces(_rname))
    _reserved_homes = set()
    for _ename in [n for n in era_respawn_names(era)
                   if n not in existing_names][:_extra_needed]:
        _home = _home_province(_ename)
        if _home and _home not in claimed \
                and _home not in _roster_land:
            _reserved_homes.add(_home)
    claimed.update(_reserved_homes)
    allocation = {}
    for name, _tier, _home, _color in to_seed:
        core = [p for p in core_provinces(name)
                if p not in claimed]
        allocation[name] = core
        claimed.update(core)
    for name, tier, home, color in to_seed:
        # Historic expansion: every remaining free historic
        # province (core already allocated above).
        provinces = allocation[name] + [
            p for p in historic_provinces(name)
            if p not in claimed]
        claimed.update(provinces)
        if not provinces:
            provinces = _claim_cluster(
                home, TIERS[tier]["provinces"], claimed, rng)
        if not provinces:
            # Home taken: nearest unclaimed province to home
            # (BFS over land+sea adjacency) so the map still
            # makes geographic sense.
            free = [p for p in ALL_PROVINCES if p not in claimed]
            if not free:
                break
            dist = {home: 0}
            frontier = [home]
            while frontier:
                nxt = []
                for prov in frontier:
                    for adj in _adjacent_provinces(prov, sea=True):
                        if adj not in dist:
                            dist[adj] = dist[prov] + 1
                            nxt.append(adj)
                frontier = nxt
            free.sort(key=lambda p: dist.get(p, 999))
            provinces = _claim_cluster(
                free[0], TIERS[tier]["provinces"], claimed, rng)
        if not provinces:
            continue
        claimed.update(provinces)
        bid = bot_id(name)
        batch.set(db.client.collection("civilizations").document(bid),
                  _bot_doc(name, tier, color, provinces, now, era=era,
                           rng=rng, existing=civs))
        for province in provinces:
            batch.set(db.client.collection("territories")
                      .document(province),
                      {"owner_id": bid, "conquered_at": now,
                       "previous_owner": None})
        seeded.append(name)
    # Admin count above roster size: generated extra bots.
    extra_names = [n for n in era_respawn_names(era)
                   if n not in existing_names]
    _extra_alloc = []
    while len(existing_bots) + len(seeded) < target:
        if extra_names:
            name = extra_names.pop(0)
        else:
            # Era name pool exhausted (ancient/medieval/colonial
            # have 32): generate from a free province so the
            # 36-country world works in every era.
            free_names = [prov.split(" (")[0] for prov in ALL_PROVINCES
                          if prov not in claimed]
            name = next(
                (f"Republic of {base}" for base in free_names
                 if f"Republic of {base}" not in existing_names
                 and f"Republic of {base}" not in seeded), None)
            if name is None:
                break
        tier = rng.choice(["easy", "easy", "medium", "medium", "hard"])
        _home = _home_province(name)
        if _home and _home in _reserved_homes:
            claimed.discard(_home)  # its own reserved home
            _reserved_homes.discard(_home)
        free = [p for p in ALL_PROVINCES if p not in claimed]
        if not free:
            break
        provinces = _spawn_cluster(
            name, TIERS[tier]["provinces"], claimed, rng)
        if not provinces:
            break
        claimed.update(provinces)
        bid = bot_id(name)
        color = rng.choice(["#5B7A99", "#7E639E", "#3E7A6B",
                            "#B58A3C", "#A85B4A", "#4A6B8A"])
        _extra_alloc.append([name, tier, color, provinces, bid])
        seeded.append(name)
    # Second pass: homes reserved above left extras tiny; now
    # every home is claimed, expand each toward tier size.
    _owned = {prov for _a in _extra_alloc for prov in _a[3]}
    claimed -= (_reserved_homes - _owned)
    for _alloc in _extra_alloc:
        _name, _tier, _color, _provs, _bid = _alloc
        _want = TIERS[_tier]["provinces"]
        while len(_provs) < _want:
            _frontier = [adj for prov in _provs
                         for adj in _adjacent_provinces(prov)
                         if adj not in claimed]
            if not _frontier:
                break
            _gained = rng.choice(_frontier)
            _provs.append(_gained)
            claimed.add(_gained)
        batch.set(db.client.collection("civilizations").document(_bid),
                  _bot_doc(_name, _tier, _color, _provs, now,
                           era=era, rng=rng, existing=civs))
        for province in _provs:
            batch.set(db.client.collection("territories")
                      .document(province),
                      {"owner_id": _bid, "conquered_at": now,
                       "previous_owner": None})
    if seeded:
        batch.commit()
        db.invalidate_bulk_cache("civilizations", "territories")
        db._notify_civ_write(None)
        logger.info("Seeded bot countries: %s", ", ".join(seeded))
    return seeded




CAPITAL_KEYWORDS = {
    "Soviet Union": "Moscow Region",
    "British Empire": "Southern England",
    "German Empire": "Bavaria", "Napoleonic France": "Paris",
    "Ottoman Empire": "Western Turkey",
    "Kingdom of Prussia": "Brandenburg",
    "Austrian Empire": "Vienna",
    "Kingdom of Italy": "Central Italy",
    "Kingdom of Castile": "Castile", "Qajar Persia": "Tehran",
    "Mamluk Sultanate": "Syria", "Kingdom of Egypt": "Cairo",
    "Emirate of Nejd": "Nejd",
    "Polish-Lithuanian Commonwealth": "Central Poland",
    # Ancient era capitals.
    "Roman Empire": "Central Italy", "Han Dynasty": "Central China",
    "Persian Empire": "Tehran", "Macedonian Empire": "Greece",
    "Maurya Empire": "North India", "Carthage": "Tunisia",
    "Ptolemaic Egypt": "Cairo", "Seleucid Empire": "Syria",
    "Kingdom of Armenia": "Armenia",
    "Xiongnu Confederation": "Mongolia",
    "Kushan Empire": "Afghanistan", "Kingdom of Aksum": "Ethiopia",
    "Kingdom of Numidia": "Algeria",
    "Kingdom of Mauretania": "Morocco",
    "Kingdom of Colchis": "Georgia",
    "Nabataean Kingdom": "Jordan", "Kingdom of Judea": "Israel",
    "Sabaean Kingdom": "Yemen",
    "Kingdom of the Iceni": "Southern England",
    "Dacian Kingdom": "Romania",
    # Medieval era capitals.
    "Mongol Empire": "Mongolia",
    "Holy Roman Empire": "Central Germany",
    "Kingdom of France": "Paris",
    "Delhi Sultanate": "North India", "Mali Empire": "Mali",
    "Kingdom of England": "Southern England",
    "Crown of Aragon": "Catalonia",
    "Grand Duchy of Lithuania": "Lithuania",
    "Kingdom of Norway": "Norway",
    "Kingdom of Serbia": "Serbia",
    "Kamakura Shogunate": "Central Japan",
    "Khmer Empire": "Cambodia",
    "Kingdom of Scotland": "Scotland",
    "Principality of Wales": "Wales",
    "Kingdom of Portugal": "Portugal",
    "Kingdom of Georgia": "Georgia",
    "Cilician Armenia": "Central Anatolia",
    "Teutonic Order": "East Prussia",
    "Kingdom of Denmark": "Denmark",
    "County of Flanders": "Belgium",
    # Colonial era capitals.
    "Spanish Empire": "Castile",
    "Kingdom of Great Britain": "Southern England",
    "Bourbon Kingdom of France": "Paris",
    "Qing Dynasty": "North China",
    "Russian Empire": "Moscow Region",
    "Portuguese Empire": "Portugal",
    "Dutch Republic": "Netherlands",
    "Habsburg Monarchy": "Vienna",
    "Mughal Empire": "North India",
    "Tokugawa Shogunate": "Central Japan",
    "Durrani Empire": "Afghanistan",
    "Maratha Confederacy": "West India",
    "Denmark-Norway": "Denmark",
    "Kingdom of Sardinia": "Piedmont",
    "Duchy of Württemberg": "Baden-Württemberg",
    "Old Swiss Confederacy": "Switzerland",
    "Alaouite Sultanate": "Morocco",
    "Ashanti Empire": "Ghana",
    "Kingdom of Ayutthaya": "Thailand",
    "Joseon Dynasty": "South Korea",
    # Puppets + successor states (capital fall).
    "Canada": "Ontario", "India": "North India",
    "United Arab Emirates": "United Arab Emirates",
    "Oman": "Oman", "Ukraine": "Central Ukraine",
    "Kazakhstan": "Kazakhstan", "Netherlands": "Netherlands",
    "Belgium": "Belgium", "Algeria": "Algeria",
    "Free Russia": "Volga", "The German Reich": "Central Germany",
    "Quebec": "Quebec", "Newfoundland": "Atlantic Canada",
    "Dominion of Canada": "Ontario",
    "Pakistan": "West India", "Bangladesh": "East India",
    "Republic of India": "North India",
    "England": "Northern England", "Scotland": "Scotland",
    "Wales": "Wales", "Ireland": "Ireland",
    "Australia": "New South Wales", "Turkey": "Western Turkey",
    "Free France": "Northern France", "Italy": "Central Italy",
    "Spain": "Castile", "Austria": "Vienna",
    "Poland": "Central Poland", "Persia": "Tehran",
    "Byzantine Empire": "Greece",
    "Western Roman Empire": "Central Italy",
}


def capital_for(name, owned):
    """Historic capital province when owned, else first land."""
    owned = list(owned or [])
    keyword = CAPITAL_KEYWORDS.get(name)
    if keyword:
        for province in owned:
            if keyword.lower() in province.lower():
                return province
    return owned[0] if owned else None

# --- empire-spread balance ---------------------------------------
# Region merge (2026-12-27): Soviet 134 states -> 29 regions,
# British 94 -> ~41. Thresholds rescaled 40 -> 15 regions and
# per-region values raised (~4 old states per region) so income
# and army caps land near their pre-merge levels, while size
# still stops scaling linearly past MEGA_PROVINCES.
MEGA_PROVINCES = 15


def effective_provinces(n_prov):
    """Income-equivalent provinces: full to 4, 60% marginal to
    15, then 25% — a 29-region Soviet Union earns like ~14
    (at the raised tier income, ~pre-merge gold)."""
    if n_prov <= 4:
        return float(n_prov)
    if n_prov <= MEGA_PROVINCES:
        return 4 + (n_prov - 4) * 0.6
    return 4 + (MEGA_PROVINCES - 4) * 0.6 \
        + (n_prov - MEGA_PROVINCES) * 0.25


def army_cap(tier_cap, n_prov):
    """Army cap: +90/region to 15, then +25 (buffed 2026-12-31;
    was +60/+15)."""
    return tier_cap + 90 * min(n_prov, MEGA_PROVINCES) \
        + 25 * max(0, n_prov - MEGA_PROVINCES)



# --- difficulty / catch-up / military build ---------------------
# 2026-12-30: a 5k-soldier player was cooking every bot (old caps
# 140/900/5000, recruit 3/15/50 per 10m, gold hoarded unspent, no
# planes/tech progression). Bots now mobilize paid soldiers, buy
# tech/ships/planes, and rubber-band toward the strongest human.
MILITARY_BUILD = {
    # 2026-12-31 buff round 3: paid mobilization, spend share,
    # tech/fleet caps, build cadence, catch-up fraction/ceiling/
    # multiplier all up again (HARD most). HARD now targets 135%
    # of the strongest human (was 115%) up to 30,000.
    "easy": {"reserve": 300, "paid_cap": 60, "spend_frac": 0.20,
             "tech_target": 5, "ship_cap": 8, "plane_cap": 7,
             "build_rate": 0.40, "garrison_frac": 0.30,
             "catchup_ceiling": 2500, "catchup_max_mult": 3.0},
    "medium": {"reserve": 900, "paid_cap": 260,
               "spend_frac": 0.38, "tech_target": 7,
               "ship_cap": 22, "plane_cap": 20,
               "build_rate": 0.80, "garrison_frac": 0.80,
               "catchup_ceiling": 12000, "catchup_max_mult": 5.5},
    "hard": {"reserve": 2000, "paid_cap": 800,
             "spend_frac": 0.55, "tech_target": 10,
             "ship_cap": 55, "plane_cap": 48,
             "build_rate": 1.0, "garrison_frac": 1.35,
             "catchup_ceiling": 30000, "catchup_max_mult": 8.5},
}
SHIP_COSTS = {
    "frigate": {"gold": 1000, "wood": 200, "stone": 100},
    "destroyer": {"gold": 2000, "wood": 300, "stone": 150},
    "battleship": {"gold": 4000, "wood": 500, "stone": 300},
    "aircraft_carrier": {"gold": 6000, "wood": 800, "stone": 400},
    "submarine": {"gold": 1500, "wood": 100, "stone": 50},
}
PLANE_COSTS = {
    "fighter": {"gold": 3000, "wood": 200, "stone": 50},
    "attacker": {"gold": 5000, "wood": 300, "stone": 100},
    "bomber": {"gold": 8000, "wood": 500, "stone": 200},
}
SHIP_TYPES = tuple(SHIP_COSTS)
PLANE_TYPES = tuple(PLANE_COSTS)
SOLDIER_BUY_COST = 20
BRANCH_TECH_COST = 500
GENERAL_TECH_COST = 2000


def _clean_counts(raw, keys):
    raw = raw if isinstance(raw, dict) else {}
    return {k: max(0, int(raw.get(k) or 0)) for k in keys}


def bot_navy(bot):
    """Typed navy dict; legacy abstract navy_ships = frigates."""
    navy = _clean_counts((bot or {}).get("navy"), SHIP_TYPES)
    if not any(navy.values()) and (bot or {}).get("navy_ships"):
        navy["frigate"] = max(0, int(bot["navy_ships"]))
    return navy


def bot_airforce(bot):
    air = _clean_counts((bot or {}).get("airforce"), PLANE_TYPES)
    if not any(air.values()) and (bot or {}).get("planes"):
        air["fighter"] = max(0, int(bot["planes"]))
    return air


def bot_military_tech(bot):
    raw = (bot or {}).get("military_tech") or {}
    general = int(((bot or {}).get("military") or {})
                  .get("tech_level") or 1)
    return {k: max(1, min(10, int(raw.get(k) or general)))
            for k in ("ground_tech", "naval_tech", "air_tech")}


def sync_military_mirrors(bot):
    navy, air = bot_navy(bot), bot_airforce(bot)
    bot["navy"], bot["airforce"] = navy, air
    bot["navy_ships"] = sum(navy.values())
    bot["planes"] = sum(air.values())
    bot["military_tech"] = bot_military_tech(bot)
    return navy, air


def garrison_target(tier_key, n_prov, strongest_human=0,
                    at_war=False):
    """(target_soldiers, effective_cap): rubber-band toward the
    strongest human, tier-fractioned and hard-ceilinged so EASY
    stays easy and nothing scales infinitely."""
    cfg = MILITARY_BUILD[tier_key]
    base_cap = army_cap(TIERS[tier_key]["army_cap"], n_prov)
    frac = cfg["garrison_frac"] * (1.25 if at_war else 1.0)
    wanted = int((strongest_human or 0) * frac)
    target = max(int(TIERS[tier_key]["soldiers"] * 1.5), wanted)
    target = min(target, cfg["catchup_ceiling"])
    return target, max(base_cap, target)


def catchup_multiplier(tier_key, soldiers, target):
    if soldiers >= target or target <= 0:
        return 1.0
    ratio = target / max(1, soldiers)
    return min(MILITARY_BUILD[tier_key]["catchup_max_mult"],
               max(1.0, ratio ** 0.5))



def adaptation_profile(bot, rival):
    """Counter-build profile vs a rival's composition/strategy.

    Soldier spam -> recruit+defense; ships -> navy+fighters;
    planes -> fighters/AA tech; tech gap -> research+spies;
    repeated tactic -> counter stance. HARD adapts hardest,
    capped (weights/multipliers bounded, ceilings in build)."""
    tier_key = tier_of(bot)
    scale = {"easy": 1.0, "medium": 1.6, "hard": 2.6}[tier_key]
    rival = rival or {}
    r_mil = rival.get("military") or {}
    b_mil = (bot or {}).get("military") or {}
    r_soldiers = r_mil.get("soldiers", 0) or 0
    b_soldiers = b_mil.get("soldiers", 0) or 0
    r_ships = sum(bot_navy(rival).values())
    b_ships = sum(bot_navy(bot).values())
    r_planes = sum(bot_airforce(rival).values())
    b_planes = sum(bot_airforce(bot).values())
    r_tech = max(bot_military_tech(rival).values())
    b_tech = max(bot_military_tech(bot).values())
    weights = {"tech": 1.0, "ship": 1.0, "plane": 1.0}
    counters, recruit_mult, stance = [], 1.0, None
    tech_branch = None
    if r_soldiers > max(200, b_soldiers * 1.25):
        counters.append(
            f"soldier spam ({r_soldiers:,} vs {b_soldiers:,}) "
            "-> mass recruit + defense")
        recruit_mult = 1.0 + 0.7 * scale
        weights["tech"] += 0.5 * scale
        tech_branch = "ground_tech"
    if r_ships > b_ships + 2:
        counters.append(
            f"navy ({r_ships} vs {b_ships} ships) "
            "-> counter-navy + coastal air")
        weights["ship"] += 2.0 * scale
        weights["plane"] += 1.0 * scale
        tech_branch = tech_branch or "naval_tech"
        stance = "naval"
    if r_planes > b_planes + 2:
        counters.append(
            f"air force ({r_planes} vs {b_planes} planes) "
            "-> fighters + AA tech")
        weights["plane"] += 2.5 * scale
        weights["tech"] += 1.0 * scale
        tech_branch = "air_tech"
        stance = "air"
    if r_tech > b_tech:
        counters.append(
            f"tech gap ({r_tech} vs {b_tech}) "
            "-> research + spy steal")
        weights["tech"] += 2.0 * scale
    # Repeated tactic/formation: counter the most-faced one.
    counts = ((bot or {}).get("tactic_counts") or {}).get(
        str(rival.get("user_id") or "")) or {}
    if counts:
        tactic, n = max(counts.items(), key=lambda kv: kv[1])
        if n >= 2:
            try:
                from bot.battle_tactics import COUNTERS
                stance = min(COUNTERS.get(tactic, {}),
                             key=lambda st: COUNTERS[tactic][st],
                             default=stance)
            except Exception:
                pass
            counters.append(
                f"repeated {tactic} x{n} -> {stance} stance")
            recruit_mult = max(recruit_mult, 1.0 + 0.3 * scale)
    return {"rival": rival.get("name"), "counters": counters,
            "weights": weights, "recruit_mult": round(recruit_mult, 2),
            "stance": stance, "tech_branch": tech_branch,
            "spy_steal": r_tech > b_tech,
            "text": "; ".join(counters) or "balanced build"}


def ship_cap(tier_key, n_prov):
    return MILITARY_BUILD[tier_key]["ship_cap"] + n_prov // 2


def plane_cap(tier_key, n_prov):
    return MILITARY_BUILD[tier_key]["plane_cap"] + n_prov // 2


def _can_afford(resources, cost):
    return all((resources.get(k, 0) or 0) >= v
               for k, v in cost.items())


def _pay(resources, cost):
    for k, v in cost.items():
        resources[k] = (resources.get(k, 0) or 0) - v


def bot_military_build(bot, *, factor=1.0, strongest_human=0,
                       at_war=False, rng=None, rival=None,
                       soldier_market=None):
    """One tick of paid mobilization + tech/ship/plane building.

    Mutates bot dict; returns (events, extra_docs) where extra_docs
    mirror navy/airforce/military_tech collections so .tactics,
    .navalattack/.airattack and strength math see real fleets.
    Coastal bots build ships; landlocked bots never do (planes
    and tech still progress). All spending is resource-gated.
    """
    rng = rng or random
    tier_key = tier_of(bot)
    cfg = MILITARY_BUILD[tier_key]
    provinces = bot.get("owned_territories") or []
    resources = bot.setdefault("resources", {})
    military = bot.setdefault("military", {})
    navy, air = sync_military_mirrors(bot)
    tech = bot["military_tech"]
    events, extra = [], []
    soldiers = military.get("soldiers", 0) or 0
    target, cap = garrison_target(
        tier_key, len(provinces), strongest_human, at_war)
    bot["garrison_target"] = target
    adapt = adaptation_profile(bot, rival) if rival else None
    if adapt:
        bot["adaptation"] = adapt
        if adapt.get("stance"):
            bot["defense_stance"] = adapt["stance"]
        # Tech gap: train spies to steal blueprints (train cost).
        if adapt.get("spy_steal") and \
                (military.get("spies", 0) or 0) < 20:
            buy = min(5, (resources.get("gold", 0) or 0) // 100,
                      (resources.get("food", 0) or 0) // 5)
            if buy > 0:
                _pay(resources, {"gold": buy * 100,
                                 "food": buy * 5})
                military["spies"] = (military.get("spies", 0)
                                     or 0) + buy

    # Paid mobilization: spend hoarded gold above reserve.
    if soldiers < target:
        excess = max(0, (resources.get("gold", 0) or 0)
                     - cfg["reserve"])
        budget = int(excess * cfg["spend_frac"] * factor)
        # Paid mobilization buys from the SAME finite soldier
        # market as humans (supply + scarcity price); without a
        # market doc (unit calls) legacy flat price applies.
        _price = SOLDIER_BUY_COST
        _supply_cap = 10 ** 9
        if soldier_market is not None:
            from bot import soldier_market as _sm
            _price = _sm.price_for(soldier_market.get("supply"))
            _supply_cap = int(soldier_market.get("supply") or 0)
        paid = min(int(cfg["paid_cap"] * (adapt["recruit_mult"] if adapt else 1.0)), target - soldiers,
                   budget // max(1, _price), _supply_cap,
                   (resources.get("food", 0) or 0) // 2)
        if paid > 0:
            if soldier_market is not None:
                from bot import soldier_market as _sm
                paid, _cost, _price = _sm.reserve_in_memory(
                    soldier_market, paid)
            else:
                _cost = paid * _price
            _pay(resources, {"gold": _cost, "food": paid * 2})
            military["soldiers"] = soldiers = soldiers + paid

    # Build progress carry: deterministic cadence by tier.
    carry = min(1.0, (bot.get("build_carry") or 0)
                + cfg["build_rate"] * factor
                * ideology_behaviour(bot)["recruit"])
    bot["build_carry"] = carry
    if carry < 1.0:
        return events, extra
    coastal = any(adjacency.coastal(pr) for pr in provinces)
    ships, planes = sum(navy.values()), sum(air.values())
    # Priority: tech when behind, then whichever fleet is
    # furthest below cap (ships only if coastal).
    choices = []
    weakest = min(tech, key=lambda k: tech[k])
    if adapt and adapt.get("tech_branch") and \
            tech[adapt["tech_branch"]] < cfg["tech_target"] + 2:
        weakest = adapt["tech_branch"]
    if tech[weakest] < cfg["tech_target"]:
        choices.append("tech")
    if coastal and ships < ship_cap(tier_key, len(provinces)):
        choices.append("ship")
    if planes < plane_cap(tier_key, len(provinces)):
        choices.append("plane")
    if not choices:
        bot["build_carry"] = 0.0
        return events, extra
    turn = int(bot.get("build_turn") or 0)
    if adapt and adapt["counters"]:
        # Counter-build: heaviest adaptation weight wins.
        kind = max(choices,
                   key=lambda k: adapt["weights"].get(k, 1.0))
    else:
        # Rotate so one category can't starve the others.
        kind = choices[turn % len(choices)]
    bot["build_turn"] = turn + 1
    gold = resources.get("gold", 0) or 0
    if kind == "tech":
        branch = weakest
        if gold - cfg["reserve"] < BRANCH_TECH_COST:
            return events, extra
        _pay(resources, {"gold": BRANCH_TECH_COST})
        tech[branch] = min(10, tech[branch] + 1)
        # General tech follows the branch average (buytech parity).
        general = military.get("tech_level", 1) or 1
        if (sum(tech.values()) / 3 >= general + 1
                and gold - BRANCH_TECH_COST - cfg["reserve"]
                >= GENERAL_TECH_COST):
            _pay(resources, {"gold": GENERAL_TECH_COST})
            military["tech_level"] = min(10, general + 1)
        events.append(
            f"🔬 {bot_label(bot)} researched "
            f"{branch.replace('_tech', '')} tech "
            f"{tech[branch]}.")
        extra.append(("military_tech", str(bot["user_id"]),
                      dict(tech)))
    elif kind == "ship":
        naval = tech["naval_tech"]
        if adapt and any("navy" in c for c in adapt["counters"]) \
                and ships >= 1:
            ship = "destroyer" if naval >= 3 else "submarine"
        elif ships >= 8 and naval >= 5:
            ship = "aircraft_carrier"
        elif ships >= 5 and naval >= 4:
            ship = "battleship"
        elif ships >= 3 and naval >= 3:
            ship = "destroyer"
        elif ships >= 2:
            ship = "submarine"
        else:
            ship = "frigate"
        cost = SHIP_COSTS[ship]
        if gold - cfg["reserve"] < cost["gold"] or \
                not _can_afford(resources, cost):
            return events, extra
        _pay(resources, cost)
        navy[ship] += 1
        events.append(
            f"🚢 {bot_label(bot)} built a {ship.replace('_', ' ')} "
            f"({sum(navy.values())} ships).")
        extra.append(("navy", str(bot["user_id"]), dict(navy)))
    else:
        if adapt and any("air force" in c
                         for c in adapt["counters"]):
            plane = "fighter"  # AA / air superiority first
        elif planes >= 4 and tech["air_tech"] >= 5:
            plane = "bomber"
        elif planes >= 2 and tech["air_tech"] >= 3:
            plane = "attacker"
        else:
            plane = "fighter"
        cost = PLANE_COSTS[plane]
        if gold - cfg["reserve"] < cost["gold"] or \
                not _can_afford(resources, cost):
            return events, extra
        _pay(resources, cost)
        air[plane] += 1
        events.append(
            f"✈️ {bot_label(bot)} built a {plane} "
            f"({sum(air.values())} planes).")
        extra.append(("airforce", str(bot["user_id"]), dict(air)))
    bot["build_carry"] = 0.0
    sync_military_mirrors(bot)
    return events, extra


def recruit_factor(n_prov):
    if n_prov <= MEGA_PROVINCES:
        return 1.0
    return max(0.45, (MEGA_PROVINCES / n_prov) ** 0.5)


def expand_factor(n_prov):
    """Mega-empires expand slower: 29 regions -> ~0.52x chance,
    41 -> ~0.37x."""
    if n_prov <= MEGA_PROVINCES:
        return 1.0
    return max(0.35, MEGA_PROVINCES / n_prov)


def ensure_historic_puppets(civs, by_id, by_province, claimed, touch,
                            dirty_territories, events, now):
    """Historic puppet bot civs for every overlord in
    HISTORIC_PUPPETS. Fresh: claim free puppet provinces. Live:
    carve ONLY overlord-owned provinces — player/other-bot land
    never touched. Idempotent."""
    created = []
    for overlord_name, puppets in HISTORIC_PUPPETS.items():
        overlord = next((c for c in civs
                         if c.get("name") == overlord_name
                         and is_bot(c)), None)
        if overlord is None:
            continue
        for name, tier, _entries in puppets:
            existing = next((c for c in civs
                             if c.get("name") == name), None)
            if existing is not None:
                # Freed puppets (independence / overlord crumbled)
                # stay free; a landless overlord puppets nobody.
                if is_bot(existing) and not existing.get("puppet_of") \
                        and not existing.get("puppet_freed_at") \
                        and (overlord.get("owned_territories")):
                    existing["puppet_of"] = str(overlord["user_id"])
                    existing.setdefault("puppet_since", iso_utc(now))
                    existing.setdefault("last_tribute_at",
                                        iso_utc(now))
                    touch(existing)
                continue
            take = [p for p in puppet_provinces(name)
                    if p not in claimed
                    or by_province.get(p) is overlord]
            if not take:
                continue
            overlord["owned_territories"] = [
                p for p in overlord.get("owned_territories") or []
                if p not in take]
            touch(overlord)
            doc = _bot_doc(name, tier, overlord.get("map_color")
                           or "#95A5A6", take, iso_utc(now))
            doc["user_id"] = bot_id(name)
            doc["puppet_of"] = str(overlord["user_id"])
            doc["puppet_since"] = iso_utc(now)
            doc["last_tribute_at"] = iso_utc(now)
            doc["puppet_unrest"] = 0
            civs.append(doc)
            by_id[doc["user_id"]] = doc
            for prov in take:
                claimed.add(prov)
                by_province[prov] = doc
                dirty_territories[prov] = {
                    "owner_id": doc["user_id"],
                    "conquered_at": iso_utc(now),
                    "previous_owner": str(overlord["user_id"])}
            touch(doc)
            created.append(name)
            events.append(
                f"🎭 **{name}** is now a puppet of "
                f"**{overlord_name}** ({len(take)} provinces, "
                f"tribute up to 1,000 gold/15min, less as overlord gets richer).")
        mine = [str(c["user_id"]) for c in civs
                if str(c.get("puppet_of") or "")
                == str(overlord["user_id"])]
        if sorted(overlord.get("puppets") or []) != sorted(mine):
            overlord["puppets"] = mine
            touch(overlord)
    return created


def ensure_british_puppets(*args, **kwargs):
    return ensure_historic_puppets(*args, **kwargs)

# ------------------------------------------------------------------ tick
def _strength(civ):
    """Tick-battle strength: soldiers x shared ground-tech
    multiplier (+15%/level, same as .attack/.tactics; was a
    private +25%/level) + spies + fleet/airforce weights."""
    from bot.battle_tactics import ground_tech_mult
    military = (civ or {}).get("military") or {}
    tech = bot_military_tech(civ)
    ships = sum(bot_navy(civ).values())
    planes = sum(bot_airforce(civ).values())
    return max(1.0, (military.get("soldiers", 0) or 0)
               * ground_tech_mult(tech["ground_tech"])
               + (military.get("spies", 0) or 0) * 0.5
               + ships * 140 * (0.7 + 0.1 * tech["naval_tech"])
               + planes * 210 * (0.7 + 0.1 * tech["air_tech"]))


def _neighbours_of(civ, civs_by_province):
    """Civs owning provinces adjacent to this civ's land."""
    out = {}
    for province in civ.get("owned_territories") or []:
        for adj in _adjacent_provinces(
                province, sea=_bot_has_navy(civ)):
            owner = civs_by_province.get(adj)
            if owner and owner.get("user_id") != civ.get("user_id"):
                out[owner["user_id"]] = owner
    return out


def tick(db, rng=None, now=None, force=False):
    """One behaviour tick for every bot. ONE batched write total.

    Income/recruit/expand, bot-vs-bot wars (real war docs + battles),
    hard-bot warnings vs weak rich players, respawn of wiped bots.
    Returns {"events": [str], "writes": n} for announcements/tests.
    """
    rng = rng or random
    now = now or utcnow()
    cfg = get_config(db)
    if not cfg["enabled"]:
        return {"events": [], "writes": 0}
    civs = db.get_all_civilizations() or []  # fresh: tick writes invalidate bulk cache
    from bot.region_migration import migrate_regions
    _migration = migrate_regions(db, civs=civs)
    bots = [c for c in civs if is_bot(c)]
    if not bots:
        # Clean slate (e.g. right after .fullreset): reseed the
        # historic roster instead of waiting for a restart.
        seeded = seed_bots(db, rng=rng)
        return {"events": [f"🌱 Bot countries reseeded: "
                           f"{', '.join(seeded)}"] if seeded else [],
                "writes": len(seeded), "seeded": seeded}
    by_id = {str(c["user_id"]): c for c in civs if c.get("user_id")}
    by_province = {}
    claimed = set()
    for civ in civs:
        for province in civ.get("owned_territories") or []:
            by_province[province] = civ
            claimed.add(province)
    wars = []
    try:
        wars = [dict(d.to_dict() or {}, id=d.id)
                for d in db.client.collection("wars").stream()]
    except Exception:
        logger.exception("bot tick: wars read failed")
    ongoing = [w for w in wars if w.get("result") == "ongoing"]
    war_pairs = {frozenset((str(w.get("attacker_id")),
                            str(w.get("defender_id"))))
                 for w in ongoing}

    # Alliances + coalitions: bots never declare on allies, bot
    # coalition members fight, bot allies may answer a defensive
    # war unprompted (once per war).
    ally_map = {}
    _pact_docs = []
    try:
        for _coll in ("alliances", "pacts"):
            for doc in db.client.collection(_coll).stream():
                _data = doc.to_dict() or {}
                if _coll == "pacts":
                    _pact_docs.append(dict(
                        _data, id=doc.id,
                        members=[str(m) for m in
                                 _data.get("members") or []]))
                members = [str(m) for m in
                           _data.get("members") or []]
                for m in members:
                    ally_map.setdefault(m, set()).update(
                        x for x in members if x != m)
    except Exception:
        logger.exception("bot tick: alliances read failed")
    coalition_members = {}  # war_id -> {principal_id: [member_ids]}
    try:
        for doc in db.client.collection("coalitions").stream():
            data = doc.to_dict() or {}
            if data.get("status") != "active":
                continue
            coalition_members.setdefault(
                str(data.get("war_id")), {})[
                str(data.get("side_principal_id"))] = [
                str(m) for m in data.get("members") or []]
    except Exception:
        logger.exception("bot tick: coalitions read failed")
    # Pact wars: EVERY member is at war with EVERY enemy member.
    # Expand war_pairs + coalition sides from the alliance docs
    # (stored + current pact members) so bot battles, grudge/
    # declare guards and at-war checks see the whole enemy pact,
    # not just its leader.
    alliance_sides = {}  # war_id -> {principal_id: [all members]}
    try:
        from bot import alliance_wars as _aw
        _ongoing_ids = {str(w.get("id")) for w in ongoing}
        for doc in db.client.collection(
                _aw.COLLECTION).stream():
            data = doc.to_dict() or {}
            if data.get("status") != "ongoing" or \
                    str(data.get("war_id")) not in _ongoing_ids:
                continue
            data["id"] = doc.id
            s = _aw.sides(db, data)
            alliance_sides[str(data["war_id"])] = {
                str(data.get("attacker_leader_id")): s["attacker"],
                str(data.get("defender_leader_id")): s["defender"]}
            for a in s["attacker"]:
                for d in s["defender"]:
                    if a != d:
                        war_pairs.add(frozenset((a, d)))
            for principal, members in \
                    alliance_sides[str(data["war_id"])].items():
                side = coalition_members.setdefault(
                    str(data["war_id"]), {}).setdefault(
                        principal, [])
                for m in members:
                    if m != principal and m not in side:
                        side.append(m)
    except Exception:
        logger.exception("bot tick: alliance wars read failed")

    events = list(_migration.get("events") or [])
    dirty_civs = {}
    dirty_territories = {}
    dirty_wars = {}
    extra_docs = []
    # Snapshot for diff-writes: tick must never whole-doc
    # overwrite a civ/war from its stale start-of-tick copy —
    # player commands landing mid-tick would be reverted.
    # Only fields the tick actually changed are written.
    import copy as _copy
    _orig_civs = {str(c["user_id"]): _copy.deepcopy(c)
                  for c in civs if c.get("user_id")}
    _orig_wars = {str(w.get("id")): _copy.deepcopy(w)
                  for w in wars if w.get("id")}

    def touch(civ):
        dirty_civs[str(civ["user_id"])] = civ
        return civ

    # --- identity fix-up (idempotent, every wake-up) -------------
    roster_colors = all_roster_colors()
    taken_names = {c.get("name") for c in civs}
    for bot in bots:
        if bot.get("ideology") not in BOT_IDEOLOGIES:
            bot["ideology"] = pick_bot_ideology(
                bot.get("name"), tier_of(bot), rng=rng,
                existing=bots)
            touch(bot)
        # Rename pre-2026-12-27 silly roster names in place:
        # territory/army/wars untouched, old name kept as
        # former_name + resolution alias. Existing war names stay
        # historical (they record the war as declared).
        # Collapse bloated respawn names already stored live
        # ('X Reborn 2 Reborn Reborn…' from the old stacking
        # fallback) to '<base> Reborn [n]' in place.
        if is_bloated_bot_name(bot.get("name")):
            others = {str(n).lower() for n in taken_names
                      if n and n != bot.get("name")}
            cleaned = normalize_bot_name(bot.get("name"), others)
            if cleaned and cleaned != bot.get("name"):
                bot["former_name"] = bot.get("name")
                taken_names.discard(bot.get("name"))
                bot["name"] = cleaned
                taken_names.add(cleaned)
                bot["identity_version"] = None
                touch(bot)
        new_name = OLD_NAME_ALIASES.get(
            (bot.get("name") or "").lower())
        if new_name and new_name not in taken_names:
            bot["former_name"] = bot.get("name")
            taken_names.discard(bot.get("name"))
            bot["name"] = new_name
            taken_names.add(new_name)
            bot["identity_version"] = None  # force identity refresh
            touch(bot)
        if bot.get("identity_version") != IDENTITY_VERSION:
            color = roster_colors.get(bot.get("name"),
                                      bot.get("map_color")
                                      or "#95A5A6")
            bot["map_color"] = color
            bot["flag_image_b64"] = make_flag_b64(
                color, tier_of(bot), bot.get("name"))
            bot["flag_format"] = "png"
            bot["flag_version"] = FLAG_VERSION
            bot["identity_version"] = IDENTITY_VERSION
            # Core repatriation (v8, once): core provinces held
            # by another BOT whose own core they are not move
            # home (Egypt states Mamluk -> Kingdom of Egypt).
            # Player land is never touched; later conquests of
            # core land stand (this only runs on version bump).
            core = core_provinces(bot.get("name"))
            if core:
                owned_now = list(
                    bot.get("owned_territories") or [])
                for province in core:
                    holder = by_province.get(province)
                    if holder is None or holder is bot:
                        continue
                    if not is_bot(holder):
                        continue
                    if province in core_provinces(
                            holder.get("name")):
                        continue
                    holder["owned_territories"] = [
                        p for p in
                        holder.get("owned_territories") or []
                        if p != province]
                    touch(holder)
                    if province not in owned_now:
                        owned_now.append(province)
                    by_province[province] = bot
                    dirty_territories[province] = {
                        "owner_id": str(bot["user_id"]),
                        "conquered_at": iso_utc(now),
                        "previous_owner": str(
                            holder.get("user_id"))}
                bot["owned_territories"] = list(
                    dict.fromkeys(owned_now))
            # Claim free historic territory (never steal land).
            owned = list(bot.get("owned_territories") or [])
            for province in historic_provinces(bot.get("name")):
                if province not in claimed:
                    owned.append(province)
                    claimed.add(province)
                    by_province[province] = bot
                    dirty_territories[province] = {
                        "owner_id": str(bot["user_id"]),
                        "conquered_at": iso_utc(now),
                        "previous_owner": None}
            bot["owned_territories"] = list(dict.fromkeys(owned))
            bot["capital_province"] = capital_for(
                bot.get("name"), bot["owned_territories"])
            touch(bot)

    try:
        ensure_historic_puppets(civs, by_id, by_province, claimed,
                               touch, dirty_territories, events, now)
        bots = [c for c in civs if is_bot(c)]
        from bot import pacts as _pacts
        _pacts.ensure_historic_pacts(
            db, civs, events=events, touch=touch,
            war_pairs=war_pairs, now=now, existing=_pact_docs)
    except Exception:
        logger.exception("historic puppets ensure failed")

    # --- staggered schedules: only due bots act -------------------
    # Missing/very overdue next_action_at (fresh seed, restart):
    # spread over the next interval instead of all firing at once.
    due = {}  # user_id -> prorate factor (elapsed / 10 min)
    for bot in bots:
        if not (bot.get("owned_territories") or []):
            continue
        tier_key = tier_of(bot)
        nxt = parse_iso_utc(bot.get("next_action_at") or "")
        last = parse_iso_utc(bot.get("last_action_at") or "")
        if force:
            due[str(bot["user_id"])] = 1.0
            continue
        if nxt is None or (now - nxt).total_seconds() \
                > ACTION_INTERVALS[tier_key][1]:
            bot["next_action_at"] = iso_utc(now + timedelta(
                seconds=_next_action_delay(tier_key, rng)))
            if last is None:
                bot["last_action_at"] = iso_utc(now)
            touch(bot)
            continue
        if nxt <= now:
            if len(due) >= 6 and not force:
                # Burst cap: defer extras a little so actions
                # spread instead of firing in one synchronized lump.
                bot["next_action_at"] = iso_utc(now + timedelta(
                    seconds=rng.uniform(60, 180)))
                touch(bot)
                continue
            elapsed = ((now - last).total_seconds()
                       if last else TICK_SECONDS)
            due[str(bot["user_id"])] = min(
                max(elapsed, 60), 1800) / TICK_SECONDS
            bot["last_action_at"] = iso_utc(now)
            bot["next_action_at"] = iso_utc(now + timedelta(
                seconds=_next_action_delay(tier_key, rng)))
            touch(bot)

    # --- bot alliances: proactive ideology-aligned pacts --------
    try:
        from bot import pacts as _pacts2
        _pacts2.bot_alliance_pass(
            db, civs, existing=_pact_docs, events=events,
            war_pairs=war_pairs, now=now, rng=rng,
            due_ids=set(due) if not force else None)
        # Refresh ally_map so new pact-mates don't declare on
        # each other later this tick.
        for _pact in _pact_docs:
            _members = [str(m) for m in _pact.get("members") or []]
            for _m in _members:
                ally_map.setdefault(_m, set()).update(
                    x for x in _members if x != _m)
        _pacts2.bot_alliance_war_pass(
            db, civs, existing=_pact_docs, events=events,
            war_pairs=war_pairs, now=now, rng=rng,
            due_ids=set(due) if not force else None)
    except Exception:
        logger.exception("bot alliance pass failed")

    # --- economy / recruitment / expansion -------------------------
    _humans = [c for c in civs if not is_bot(c)
               and (c.get("owned_territories") or [])]
    _strongest_civ = max(
        _humans,
        key=lambda c: (c.get("military") or {}).get(
            "soldiers", 0) or 0, default=None)
    _strongest_human = ((_strongest_civ.get("military") or {})
                        .get("soldiers", 0) or 0) \
        if _strongest_civ else 0
    _war_ids = {uid for pair in war_pairs for uid in pair}
    _soldier_market = None
    try:
        from bot import soldier_market as _sm_tick
        _sdoc = db.client.collection(
            _sm_tick.COLLECTION).document(_sm_tick.DOC).get()
        _soldier_market, _sm_changed = _sm_tick.advance(
            _sdoc.to_dict() if _sdoc.exists else None, now)
        if _sm_changed:
            extra_docs.append((_sm_tick.COLLECTION,
                               _sm_tick.DOC, _soldier_market))
    except Exception:
        logger.exception("soldier market load failed")
    for bot in bots:
        if str(bot["user_id"]) not in due:
            continue
        factor = due[str(bot["user_id"])]
        tier = TIERS[tier_of(bot)]
        provinces = bot.get("owned_territories") or []
        if not provinces:
            continue  # wiped; respawn handled below
        resources = bot.setdefault("resources", {})
        # Diminishing income for huge empires: full rate to 4
        # regions, then 60%/25% marginal, so Britain/Soviets don't
        # print infinite gold.
        n_prov = len(provinces)
        eff_prov = effective_provinces(n_prov)
        try:
            from bot.era_crises import combined_income_mult as _cim
            _income_mult = _cim(bot, now)
        except Exception:
            _income_mult = 1.0
        resources["gold"] = (resources.get("gold", 0) or 0) + round(
            tier["income"] * eff_prov * factor * _income_mult
            * ideology_behaviour(bot)["income"])
        resources["food"] = (resources.get("food", 0) or 0) + round(
            tier["income"] // 2 * eff_prov * factor)
        resources["wood"] = (resources.get("wood", 0) or 0) + round(
            tier["income"] // 8 * eff_prov * factor)
        resources["stone"] = (resources.get("stone", 0) or 0) + round(
            tier["income"] // 10 * eff_prov * factor)
        military = bot.setdefault("military", {})
        soldiers = military.get("soldiers", 0) or 0
        _at_war = str(bot["user_id"]) in _war_ids
        _target, cap = garrison_target(
            tier_of(bot), len(provinces), _strongest_human, _at_war)
        if soldiers < cap:
            # Fractional recruit carry keeps the hourly rate exact.
            # Catch-up: outgunned bots recruit up to 7x (HARD).
            _adapt_mult = adaptation_profile(
                bot, _strongest_civ)["recruit_mult"] \
                if _strongest_civ else 1.0
            carry = (bot.get("recruit_carry") or 0) \
                + tier["recruit"] * factor \
                * ideology_behaviour(bot)["recruit"] \
                * recruit_factor(len(provinces)) \
                * catchup_multiplier(tier_of(bot), soldiers,
                                     _target) \
                * (1.75 if _at_war else 1.0) * _adapt_mult
            gained = int(carry)
            bot["recruit_carry"] = carry - gained
            military["soldiers"] = min(cap, soldiers + gained)
        # Paid mobilization + tech/ships/planes from hoarded gold.
        try:
            _bev, _bextra = bot_military_build(
                bot, factor=factor,
                strongest_human=_strongest_human,
                at_war=_at_war, rng=rng, rival=_strongest_civ,
                soldier_market=_soldier_market)
            events.extend(_bev)
            # Fleet/tech mirrors live on civ doc; collection
            # mirrors are written by AI-agent builds only, so
            # the tick stays one batched write (perf guard).
        except Exception:
            logger.exception("bot military build failed")
        population = bot.setdefault("population", {})
        population["happiness"] = 75  # bots never civil-war
        # --- roadmap loop round 1: tech branches / refugees /
        # era crises. Pure dict mutation (diff-write safe); only
        # the market-shock queue writes through db.
        try:
            from bot import era_crises as _ec
            from bot import refugees as _rf
            from bot import tech_branches as _tb
            _ev = _tb.bot_research_tick(bot, tier_key, rng=rng,
                                        now=now)
            if _ev:
                events.append(_ev)
            _ev = _rf.bot_decide_tick(bot, rng, now=now)
            if _ev:
                events.append(_ev)
            _ev = _ec.bot_crisis_tick(db, bot, cfg["era"], rng,
                                      now=now)
            if _ev:
                events.append(_ev)
            # War drives refugees to a neighbour (pure mutation;
            # host may be a player -- touch() diff-writes it).
            _at_war = any(str(bot["user_id"]) in pair
                          for pair in war_pairs)
            import hashlib as _hashlib
            _gate = int(_hashlib.md5(
                f"ref:{bot['user_id']}:{now:%Y%m%d%H}".encode()
            ).hexdigest(), 16) % 100 < 25
            if _at_war and _gate:
                _st = _rf.state_of(bot)
                _last = _rf._parse(_st.get("last_spawn_at"))
                from datetime import timedelta as _td
                if not _last or now - _last >= _td(
                        hours=_rf.SPAWN_COOLDOWN_HOURS):
                    _citizens = population.get("citizens") or 0
                    _count = max(10, min(int(_citizens * 0.05),
                                         _citizens - 50)) \
                        if _citizens >= 100 else 0
                    _hosts = [h for h in _rf.neighbours_of(bot, civs)
                              if len(_rf.state_of(h)["pending"])
                              < _rf.MAX_PENDING]
                    if _count > 0 and _hosts:
                        _host = _hosts[int(_hashlib.md5(
                            f"host:{bot['user_id']}:{now:%Y%m%d%H}"
                            .encode()).hexdigest(), 16)
                            % len(_hosts)]
                        population["citizens"] = max(
                            50, (population.get("citizens") or 0)
                            - _count)
                        _st["last_spawn_at"] = _rf._iso(now)
                        bot["refugees"] = _st
                        _h_st = _rf.state_of(_host)
                        import uuid as _uuid
                        _h_st["pending"].append({
                            "id": _uuid.uuid4().hex[:10],
                            "origin_id": str(bot["user_id"]),
                            "origin_name": bot.get("name"),
                            "count": _count, "reason": "war",
                            "created_at": _rf._iso(now),
                            "expires_at": _rf._iso(now + _td(
                                hours=_rf.PENDING_EXPIRY_HOURS))})
                        _host["refugees"] = _h_st
                        touch(_host)
                        events.append(
                            f"🚶 {_count:,} refugees fled "
                            f"{bot.get('name')} for "
                            f"{_host.get('name')}")
        except Exception:
            logger.exception("loop round1 bot tick failed")
        bot["last_active"] = iso_utc(now)
        if bot.get("balance_version") != 2:
            # Rebalance v2: live EASY bots seeded at 45 soldiers were
            # unbeatable for fresh players; clamp to the new start.
            if tier_of(bot) == "easy" and soldiers > tier["soldiers"]:
                military["soldiers"] = tier["soldiers"]
            bot["balance_version"] = 2
        if bot.get("flag_version") != FLAG_VERSION:
            # Self-heal live bots still carrying glitchy v1 flags.
            bot["flag_image_b64"] = make_flag_b64(
                bot.get("map_color") or "#95A5A6", tier_of(bot),
                bot.get("name"))
            bot["flag_format"] = "png"
            bot["flag_version"] = FLAG_VERSION
        touch(bot)
        # Expand into adjacent unclaimed land (sea only with navy).
        # Reserve: bots stop eating unclaimed land once only the
        # last 15% is free, so new players can always .start
        # (2026-12-28: bots took the whole map, friend stuck).
        from bot.starter_land import reserve_provinces
        _reserve_hit = (len(ALL_PROVINCES) - len(claimed)
                        <= reserve_provinces())
        if not _reserve_hit and rng.random() < 1 - (1 - tier["expand_chance"]
                               * ideology_behaviour(bot)["expand"]
                               * expand_factor(len(provinces))) ** factor:
            frontier = []
            for province in provinces:
                frontier.extend(
                    p for p in _adjacent_provinces(
                        province, sea=_bot_has_navy(bot))
                    if p not in claimed)
            if frontier:
                gained = rng.choice(frontier)
                claimed.add(gained)
                by_province[gained] = bot
                bot["owned_territories"] = provinces + [gained]
                bot.setdefault("territory", {})["land_size"] = \
                    (bot["territory"].get("land_size", 0) or 0) + 1000
                dirty_territories[gained] = {
                    "owner_id": str(bot["user_id"]),
                    "conquered_at": iso_utc(now),
                    "previous_owner": None}
                events.append(
                    f"{bot_label(bot)} expanded into **{gained}**.")


    # --- alliance aid: bot allies reinforce an outnumbered bot
    # defender with soldiers+gold from above their own garrison --
    for war in ongoing:
        if war.get("war_type") == "civil":
            continue
        defender = by_id.get(str(war.get("defender_id")))
        attacker = by_id.get(str(war.get("attacker_id")))
        if not defender or not attacker or not is_bot(defender):
            continue
        if _strength(attacker) <= _strength(defender):
            continue
        aided = list(war.get("ally_aid_given") or [])
        for ally_id in sorted(ally_map.get(
                str(defender["user_id"]), ())):
            if ally_id in aided or ally_id == str(
                    attacker["user_id"]):
                continue
            ally = by_id.get(ally_id)
            if not ally or not is_bot(ally):
                continue
            a_mil = ally.setdefault("military", {})
            a_soldiers = a_mil.get("soldiers", 0) or 0
            a_target, _ = garrison_target(
                tier_of(ally),
                len(ally.get("owned_territories") or []),
                _strongest_human)
            surplus = a_soldiers - int(a_target * 0.8)
            send = min(int(a_soldiers * 0.08), surplus, 900)
            if send < 20:
                continue
            gold_send = min(3500, max(0, ((ally.get("resources")
                                           or {}).get("gold", 0)
                                          or 0)
                                      - MILITARY_BUILD[
                                          tier_of(ally)]["reserve"]))
            a_mil["soldiers"] = a_soldiers - send
            d_mil = defender.setdefault("military", {})
            d_mil["soldiers"] = (d_mil.get("soldiers", 0) or 0) + send
            if gold_send:
                ally.setdefault("resources", {})["gold"] -= gold_send
                defender.setdefault("resources", {})["gold"] = \
                    (defender["resources"].get("gold", 0) or 0) \
                    + gold_send
            aided.append(ally_id)
            war["ally_aid_given"] = aided
            dirty_wars[war["id"]] = war
            touch(ally)
            touch(defender)
            events.append(
                f"🛡️ {bot_label(ally)} sends {send:,} soldiers"
                + (f" and {gold_send:,} gold" if gold_send else "")
                + f" to defend **{defender.get('name')}**.")

    # --- defensive auto-join: bot allies of a defender may pile
    # in unprompted, rolled once per (war, ally). Decisions are
    # collected first and applied in ONE batched transaction:
    # dozens of allies joining a few wars used to pay a separate
    # join transaction + war-name rescan per ally (the tick's
    # dominant DB cost). Tentative participants keep later allies'
    # combined-strength odds identical to sequential joins. -------
    _join_candidates = []  # (ally_id, war, defender_id, attacker_id)
    for war in ongoing:
        if war.get("war_type") == "civil":
            continue
        defender_id = str(war.get("defender_id"))
        attacker_id = str(war.get("attacker_id"))
        tried = list(war.get("ally_auto_join_tried") or [])
        participants = {attacker_id, defender_id}
        for side in coalition_members.get(str(war.get("id")),
                                          {}).values():
            participants.update(side)
        for ally_id in sorted(ally_map.get(defender_id, ())):
            if ally_id in participants or ally_id in tried:
                continue
            ally = by_id.get(ally_id)
            if not ally or not is_bot(ally):
                continue
            if attacker_id in ally_map.get(ally_id, ()):
                continue  # allied to both sides: stays out
            tried.append(ally_id)
            war["ally_auto_join_tried"] = tried
            dirty_wars[war["id"]] = war
            from bot import ally_calls as _ac
            war_ctx = dict(war, _caller_principal=defender_id)
            chance, _factors = _ac.call_accept_chance(
                db, defender_id, by_id.get(defender_id) or {},
                ally_id, ally, war_ctx, attacker_id,
                by_id.get(attacker_id),
                [by_id[u] for u in participants
                 if u in by_id and u != attacker_id],
                [by_id[attacker_id]] if attacker_id in by_id
                else [], ongoing_wars=ongoing)
            if rng.random() < chance:
                participants.add(ally_id)
                _join_candidates.append(
                    (ally_id, war, defender_id, attacker_id))
    if _join_candidates:
        from bot import coalition as _coal
        _join_results = _coal.join_coalition_many(db, [
            (ally_id, war.get("id"), defender_id)
            for ally_id, war, defender_id, _atk
            in _join_candidates])
        for (ally_id, war, defender_id, attacker_id), result in zip(
                _join_candidates, _join_results):
            if result.get("status") != "ok":
                continue
            coalition_members.setdefault(
                str(war.get("id")), {}).setdefault(
                defender_id, []).append(ally_id)
            ally = by_id.get(ally_id) or {}
            defender = by_id.get(defender_id) or {}
            events.append(
                f"📯 {bot_label(ally)} honours its "
                f"alliance and joins **"
                f"{defender.get('name', 'its ally')}** "
                f"against **"
                f"{(by_id.get(attacker_id) or {}).get('name', 'the attacker')}**"
                f" in {war.get('war_name') or 'the war'}!")

    if _soldier_market is not None and due and not any(
            c == "soldier_market" for c, _d, _v in extra_docs):
        extra_docs.append(("soldier_market", "global",
                           _soldier_market))

    # --- wars: declare + resolve bot battles -----------------------
    for bot in bots:
        if str(bot["user_id"]) not in due:
            continue
        if not (bot.get("owned_territories") or []):
            continue
        tier = TIERS[tier_of(bot)]
        neighbours = _neighbours_of(bot, by_province)
        at_war_with = {p for pair in war_pairs if str(bot["user_id"])
                       in pair for p in pair
                       if p != str(bot["user_id"])}
        _battles_this_tick = 0
        # Resolve one battle in each ongoing bot-involved war where
        # this bot is the attacker (bot-vs-bot and bot-vs-player).
        for war in ongoing:
            bot_uid = str(bot["user_id"])
            # Enemy candidates: pact war = every enemy pact member
            # (principal first, then the rest); plain war keeps the
            # old attacker-principal / coalition-vs-principal shape.
            enemy_ids = []
            _sides = alliance_sides.get(str(war.get("id")))
            if _sides:
                for principal, members in _sides.items():
                    if bot_uid in members:
                        enemy_principal = next(
                            p for p in _sides if p != principal)
                        enemy_ids = [enemy_principal] + [
                            m for m in _sides[enemy_principal]
                            if m != enemy_principal]
                        break
            elif str(war.get("attacker_id")) == bot_uid:
                enemy_ids = [str(war.get("defender_id"))]
            elif str(war.get("defender_id")) == bot_uid:
                # Defender bots counter-attack too (wars used to
                # only move on the attacker's tick).
                enemy_ids = [str(war.get("attacker_id"))]
            else:
                for principal, members in coalition_members.get(
                        str(war.get("id")), {}).items():
                    if bot_uid in members:
                        enemy_ids = [
                            str(war.get("defender_id"))
                            if principal == str(
                                war.get("attacker_id"))
                            else str(war.get("attacker_id"))]
                        break
            defender = None
            for enemy_id in enemy_ids:
                cand = by_id.get(enemy_id)
                if not cand or not (
                        cand.get("owned_territories") or []):
                    continue
                _land = adjacency.land_borders(
                    bot.get("owned_territories") or [],
                    cand.get("owned_territories") or [])
                _sea = adjacency.sea_borders(
                    bot.get("owned_territories") or [],
                    cand.get("owned_territories") or [])
                if _land or (_sea and _bot_has_navy(bot)):
                    defender = cand
                    break
            if defender is None:
                continue  # no bordering enemy member: no battle
            # Faster wars: two battle rounds in alliance wars
            # (plain wars already get attacker + defender
            # counter-attack rounds).
            for _round in range(2 if _sides else 1):
                if _battles_this_tick >= 3:
                    break
                _battles_this_tick += 1
                if not (defender.get("owned_territories") or []):
                    break
                if war.get("result") not in (None, "ongoing"):
                    break
                event = _resolve_bot_battle(
                    bot, defender, war, rng, now,
                    dirty_territories, by_province, civs=civs,
                    by_id=by_id, touch=touch, events=events,
                    alliance_sides=alliance_sides.get(
                        str(war.get("id"))))
                touch(bot)
                touch(defender)
                dirty_wars[war["id"]] = war
                if event:
                    events.append(event)
        # Declare new wars (easy bots never attack players first,
        # unless settling a grudge against a provoker).
        _grudge_ready = bool(bot.get("grudge_target")) and str(
            bot.get("grudge_target")) in neighbours
        if at_war_with or (not _grudge_ready and rng.random() >= 1 - (1 - min(0.9, (tier["aggression"] + 0.04)
                * ideology_behaviour(bot)["aggression"])) ** due[str(bot["user_id"])]):
            continue
        from bot import bot_diplomacy as _bd
        candidates = []
        for other in neighbours.values():
            if str(other["user_id"]) in ally_map.get(
                    str(bot["user_id"]), ()):
                continue  # never declare on an ally
            if _bd.truce_active(bot, other, now):
                continue  # post-peace truce: no redeclaring into it
            if str(other.get("puppet_of") or "") == str(bot["user_id"]) \
                    or str(bot.get("puppet_of") or "") == str(other["user_id"]):
                continue  # puppet/overlord: tribute, not war
            if is_bot(other):
                if _strength(bot) > _strength(other) * 0.8:
                    candidates.append(other)
            elif tier_of(bot) in ("medium", "hard"):
                # Bots hunt humans too (buffed): MEDIUM needs a
                # clear edge, HARD attacks near parity; rich or
                # land-heavy humans are worth it. EASY never
                # declares on a human first (grudge excepted).
                # Territory shield: last province bot-proof,
                # offline defence buffed (see _resolve_bot_battle).
                gold = (other.get("resources") or {}).get("gold", 0) or 0
                edge = 0.95 if tier_of(bot) == "hard" else 1.25
                if (gold >= 2500
                        or len(other.get("owned_territories")
                               or []) >= 4) \
                        and _strength(bot) \
                        > _strength(other) * edge:
                    candidates.append(other)
        _grudge = bot.get("grudge_target")
        _grudge_civ = by_id.get(str(_grudge)) if _grudge else None
        if _grudge_civ is not None and str(
                _grudge_civ["user_id"]) in neighbours and str(
                _grudge_civ["user_id"]) not in ally_map.get(
                str(bot["user_id"]), ()) and not _bd.truce_active(
                bot, _grudge_civ, now):
            candidates = [_grudge_civ]
        if not candidates:
            continue
        target = rng.choice(candidates)
        # Spy before declaring: intel event, clears the grudge.
        if rng.random() < 0.5:
            events.append(
                f"🕵️ {bot_label(bot)}'s spies were spotted "
                f"scouting **{target.get('name')}** before the "
                f"declaration.")
        if bot.get("grudge_target") == str(target["user_id"]):
            bot["grudge_target"] = None
            events.append(
                f"😤 {bot_label(bot)} settles its grudge against "
                f"**{target.get('name')}** with war!")
        pair = frozenset((str(bot["user_id"]), str(target["user_id"])))
        if pair in war_pairs:
            continue
        war_id = f"botwar-{slug(bot['name'])}-{slug(target['name'])}" \
                 f"-{int(now.timestamp())}"
        from bot import war_names
        try:
            fields = war_names.name_new_war(
                db, str(bot["user_id"]), str(target["user_id"]),
                prior_wars=wars,
                provinces_by_owner={
                    uid: list(c.get("owned_territories") or [])
                    for uid, c in by_id.items()},
                name_cache={uid: c.get("name") or "Unknown"
                            for uid, c in by_id.items()})
        except Exception:
            fields = {}
        from bot import force_peace as _fp
        war = {"attacker_id": str(bot["user_id"]),
               "defender_id": str(target["user_id"]),
               "war_type": "standard", "declared_at": iso_utc(now),
               "ended_at": None, "result": "ongoing",
               "war_goal": "conquest", **fields,
               **_fp.start_snapshot(str(bot["user_id"]), bot,
                                    str(target["user_id"]), target)}
        dirty_wars[war_id] = war
        ongoing.append(dict(war, id=war_id))
        war_pairs.add(pair)
        if is_bot(target):
            events.append(
                f"⚔️ {bot_label(bot)} declared war on "
                f"{bot_label(target)}! "
                f"Watch: `.warpreview {war.get('war_name', '')}`")
        else:
            # 1-tick warning: battle resolution starts next tick
            # because this war was created after the resolve pass.
            events.append(
                f"🚨 {bot_label(bot)} justified (conquest) and "
                f"declared war on **{target.get('name')}** "
                f"(<@{target['user_id']}>)! First battle next "
                f"tick — recruit or ally up!")
            target["bot_war_warning_at"] = iso_utc(now)
            touch(target)

    # --- bots use player systems: propaganda / black market ----
    _BM_POOL = [("Lucky Charm", 22), ("Propaganda Kit", 22),
                ("Mercenary Contract", 20), ("Spy Network", 18),
                ("Mirror", 10), ("Anti-Nuke Shield", 10),
                ("Missiles", 12), ("Dagger", 12)]
    for bot in bots:
        if str(bot["user_id"]) not in due:
            continue
        if not (bot.get("owned_territories") or []):
            continue
        tier_key = tier_of(bot)
        resources = bot.setdefault("resources", {})
        gold = resources.get("gold", 0) or 0
        # Black market: rich bots rarely buy a HyperItem (same
        # 20%-of-peak fee rule, min 1000). Mirror/Shield then
        # work via the existing _check_defenses path.
        _bm_chance = {"easy": 0.01, "medium": 0.03,
                      "hard": 0.05}[tier_key]
        if gold >= 5000 and rng.random() < _bm_chance * due[str(bot["user_id"])]:
            peak = max(gold, bot.get("black_market_peak_gold", 0) or 0)
            fee = max(1000, int(peak * 0.20))
            if gold >= fee:
                resources["gold"] = gold - fee
                bot["black_market_peak_gold"] = peak
                item = rng.choices(
                    [n for n, _w in _BM_POOL],
                    weights=[w for _n, w in _BM_POOL])[0]
                bot["hyper_items"] = list(
                    bot.get("hyper_items") or []) + [item]
                touch(bot)
                events.append(
                    f"🕴️ {bot_label(bot)} bought a **{item}** on "
                    f"the black market.")
                gold = resources["gold"]
        # Propaganda vs a rival neighbour: small defection steal.
        _prop_chance = {"easy": 0.02, "medium": 0.04,
                        "hard": 0.06}[tier_key]
        if rng.random() < _prop_chance * due[str(bot["user_id"])]:
            rivals = [o for o in _neighbours_of(bot, by_province).values()
                      if str(o["user_id"]) not in ally_map.get(
                          str(bot["user_id"]), ())
                      and ((o.get("military") or {}).get(
                          "soldiers", 0) or 0) >= 20]
            if rivals:
                rival = rng.choice(rivals)
                r_mil = rival.setdefault("military", {})
                stolen = max(1, int((r_mil.get("soldiers", 0) or 0)
                                    * rng.uniform(0.03, 0.08)))
                r_mil["soldiers"] = max(
                    0, (r_mil.get("soldiers", 0) or 0) - stolen)
                b_mil = bot.setdefault("military", {})
                b_mil["soldiers"] = (b_mil.get("soldiers", 0) or 0) + stolen
                touch(bot); touch(rival)
                events.append(
                    f"📢 {bot_label(bot)}'s propaganda swayed "
                    f"**{stolen}** soldiers from "
                    f"**{rival.get('name')}**.")

    # --- diplomacy: peace negotiation, bot-bot peace, trade ------
    # Offer/ceasefire docs ride the same batch as everything else.
    try:
        from bot import bot_diplomacy as _bd
        _bd.diplomacy_pass(
            db, bots=bots, by_id=by_id, ongoing=ongoing,
            war_pairs=war_pairs, ally_map=ally_map, due=due,
            by_province=by_province, rng=rng, now=now, touch=touch,
            dirty_wars=dirty_wars, events=events, sink=extra_docs)
    except Exception:
        logger.exception("bot diplomacy pass failed")

    # --- trade routes: payout/breaks + bot routes/embargoes ------
    # Rides this tick (civs already loaded, mirrors on civ docs):
    # hourly prorated payout, war/embargo breaks, bot proposals.
    try:
        from bot import trade_routes as _tr
        _tr.tick_pass(
            db, civs=civs, by_id=by_id, bots=bots, due=due,
            war_pairs=war_pairs, ally_map=ally_map, rng=rng,
            now=now, touch=touch, events=events)
    except Exception:
        logger.exception("trade route pass failed")

    # --- puppets: tribute / unrest / rebels / independence -------
    try:
        from bot import war_goals as _wg
        _before_land = {str(c["user_id"]): set(
            c.get("owned_territories") or []) for c in civs
            if c.get("user_id")}
        _new_wars = []
        _wg.process_puppets(civs, by_id, touch, events,
                            wars=ongoing, now=now,
                            new_wars=_new_wars)
        for _w in _new_wars:
            ongoing.append(_w)
            dirty_wars[_w["id"]] = _w
        for _c in civs:
            _lost = _before_land.get(str(_c.get("user_id")), set()) \
                - set(_c.get("owned_territories") or [])
            for _prov in _lost:  # rebel-seized: free the province
                dirty_territories[_prov] = {
                    "owner_id": None, "conquered_at": iso_utc(now),
                    "previous_owner": str(_c.get("user_id"))}
                claimed.discard(_prov)
    except Exception:
        logger.exception("puppet pass failed")

    # --- rebels: unrest grows, rebellions spawn (joinable) -------
    try:
        from bot import rebels as _rebels
        _rebels.tick_pass(civs, touch, events, rng=rng, now=now,
                          db=db)
    except Exception:
        logger.exception("rebel pass failed")

    # --- respawn wiped bots ----------------------------------------
    for bot in bots:
        if bot.get("owned_territories"):
            continue
        wiped_at = parse_iso_utc(bot.get("bot_wiped_at") or "")
        if wiped_at is None:
            bot["bot_wiped_at"] = iso_utc(now)
            touch(bot)
            continue
        if now - wiped_at < timedelta(hours=RESPAWN_DELAY_HOURS):
            continue
        free = [p for p in ALL_PROVINCES if p not in claimed]
        if not free:
            continue
        new_tier = rng.choice(["easy", "easy", "medium", "medium",
                               "hard"])
        # Other civs' names only: the wiped bot's OWN name must
        # not block itself, or every wipe appends another
        # "Reborn" ("...Reborn 2 Reborn Reborn...") and the
        # home lookup misses, spawning it on a random continent.
        used = {str(c.get("name") or "").lower() for c in civs
                if str(c.get("user_id")) != str(bot.get("user_id"))}
        # Respawn names follow the current era (`.era`): a wiped
        # modern bot rises as an ancient kingdom in ancient era.
        name = next((n for n in era_respawn_names(cfg["era"])
                     if n.lower() not in used), None)
        if name is None:
            # Strip any existing Reborn chain first: appending to
            # the current name stacked 'Reborn' on every wipe.
            name = respawn_fallback_name(bot.get("name"), used)
        # Rise near the name's historic home (nearest free land
        # when home is taken), never a random continent.
        provinces = _spawn_cluster(
            name, TIERS[new_tier]["provinces"], claimed, rng)
        if not provinces:
            continue
        claimed.update(provinces)
        fresh = _bot_doc(name, new_tier, bot.get("map_color")
                         or "#95A5A6", provinces, iso_utc(now),
                         era=cfg["era"])
        fresh["user_id"] = bot["user_id"]
        by_id[str(bot["user_id"])] = fresh
        touch(fresh)
        for province in provinces:
            dirty_territories[province] = {
                "owner_id": str(bot["user_id"]),
                "conquered_at": iso_utc(now), "previous_owner": None}
            by_province[province] = fresh
        events.append(
            f"🌱 A new bot country rises: {bot_label(fresh)} "
            f"in **{provinces[0]}**!")

    if not dirty_civs and not dirty_territories and not dirty_wars \
            and not extra_docs:
        try:
            from bot import dropship as _ds
            events.extend(_ds.bot_tick(db, civs, set(due),
                                       rng=rng, now=now))
        except Exception:
            logger.exception("bot commerce pass failed")
        return {"events": events, "writes": 0}
    batch = db.client.batch()
    writes = 0
    for uid, civ in dirty_civs.items():
        orig = _orig_civs.get(uid)
        ref = db.client.collection("civilizations").document(uid)
        if orig is None:  # respawned fresh doc
            batch.set(ref, {k: v for k, v in civ.items()
                            if k != "user_id"})
            writes += 1
            continue
        changed = {k: v for k, v in civ.items()
                   if k != "user_id" and orig.get(k) != v}
        if changed:
            batch.update(ref, changed)
            writes += 1
    for province, data in dirty_territories.items():
        batch.set(db.client.collection("territories").document(province),
                  data)
        writes += 1
    for war_id, war in dirty_wars.items():
        orig = _orig_wars.get(str(war_id))
        ref = db.client.collection("wars").document(war_id)
        if orig is None:
            batch.set(ref, {k: v for k, v in war.items()
                            if k != "id"})
            writes += 1
            continue
        changed = {k: v for k, v in war.items()
                   if k != "id" and orig.get(k) != v}
        if changed:
            batch.update(ref, changed)
            writes += 1
    for collection, doc_id, data in extra_docs:
        batch.set(db.client.collection(collection).document(doc_id),
                  data)
        writes += 1
    batch.commit()
    # Bot commerce AFTER batch: its transactions must not be
    # overwritten by the tick's in-memory civ snapshots.
    try:
        from bot import dropship as _ds
        events.extend(_ds.bot_tick(db, civs, set(due),
                                   rng=rng, now=now))
    except Exception:
        logger.exception("bot commerce pass failed")
    db.invalidate_bulk_cache("civilizations", "territories")
    db._notify_civ_write(None)
    return {"events": events, "writes": writes}


def _resolve_bot_battle(bot, defender, war, rng, now,
                        dirty_territories, by_province,
                        civs=None, by_id=None, touch=None,
                        events=None, alliance_sides=None):
    """One tick battle; mutates civs + war doc in memory.

    alliance_sides: {principal_id: [member_ids]} for a pact war.
    Member-vs-member battles are legitimate belligerents of the
    principal war — without this the guard below silently
    returned None for every non-leader defender, so alliance
    wars never captured land except leader-vs-leader."""
    from bot.war_score import battle_points
    from bot import battle_tactics as _bt
    _atk_id = str(bot.get("user_id"))
    _def_id = str(defender.get("user_id"))
    _principals = (str((war or {}).get("attacker_id")),
                   str((war or {}).get("defender_id")))
    _sides = []
    for _principal, _members in (alliance_sides or {}).items():
        _side = {str(m) for m in _members or []}
        _side.add(str(_principal))
        _sides.append(_side)
    _alliance = len(_sides) >= 2 and any(
        _atk_id in s for s in _sides) and any(
        _def_id in s for s in _sides)
    _opposite = any(
        _atk_id in _sides[i] and _def_id in _sides[1 - i]
        for i in (0, 1)) if _alliance else False
    # Legitimate-war guard: battles (and especially capital
    # fall) only inside an ongoing war naming this defender —
    # a principal, or opposite members of a pact war.
    if (war or {}).get("result") != "ongoing" or not (
            _def_id in _principals or _opposite):
        return None
    if _alliance and not _opposite:
        return None  # same pact side: no friendly fire
    _def_land = defender.get("owned_territories") or []
    _my_land = bot.get("owned_territories") or []
    _land_bordering = [pr for pr in _def_land
                       if adjacency.land_borders(_my_land, [pr])]
    _sea_bordering = [pr for pr in _def_land
                      if adjacency.sea_borders(_my_land, [pr])]
    _naval = not _land_bordering and bool(_sea_bordering) \
        and _bot_has_navy(bot)
    _stance = (_bt.choose_bot_stance(
        tier_of(defender),
        (defender.get("last_faced_tactic") or {}).get(
            str(bot["user_id"])), rng=rng)
        if is_bot(defender) else
        _bt.normalize_tactic(defender.get("defense_stance"))
        or "frontal")
    tactic = "naval" if _naval else (
        "air" if sum(bot_airforce(bot).values()) >= 3
        and rng.random() < 0.3 else _bt.choose_bot_tactic(
        tier_of(bot), defender_stance=_stance, rng=rng,
        strength_ratio=_strength(bot) / max(1, _strength(defender))))
    _capital = _bt.capital_of(defender)
    # Territory shield (bot/offline_shield.py): a PLAYER's
    # LAST province can never be captured by a bot (no wipe,
    # no capital fall off one province); multi-province
    # humans can lose land, but offline defence scales up
    # with absence. Bot-vs-bot unaffected.
    from bot import offline_shield as _shield
    _shield_state = _shield.shield_state(bot, defender, now)
    _capital_shielded = _shield_state["capture_blocked"]
    _province = _bt.pick_capture_province(
        _def_land, _sea_bordering if _naval else _land_bordering,
        rng=rng, capital=_capital)
    _atk_mult, _def_mult, _lines = _bt.battle_modifiers(
        bot, defender, tactic, _stance, province=_province,
        attacker_ships=sum(bot_navy(bot).values()),
        attacker_planes=sum(bot_airforce(bot).values()),
        strength_ratio=_strength(bot) / max(1, _strength(defender)))
    _faced = dict(defender.get("last_faced_tactic") or {})
    _faced[str(bot["user_id"])] = tactic
    defender["last_faced_tactic"] = _faced
    _tc = dict(defender.get("tactic_counts") or {})
    _mine = dict(_tc.get(str(bot["user_id"])) or {})
    _mine[tactic] = _mine.get(tactic, 0) + 1
    _tc[str(bot["user_id"])] = _mine
    defender["tactic_counts"] = _tc
    # Same resolution shape as .attack: tactic variance vs
    # DEFENDER_ROLL, capped battle modifiers (incl. tier bot
    # home defence when the defender is a bot; a human defender
    # keeps a flat 1.10 home edge instead of the old universal
    # 1.1 that double-counted with capital/trait stacking),
    # morale, ideology, capped underdog bonus. No spirit proc.
    _ideo_atk, _ideo_def = _bt.ideology_roll_mults(bot, defender)
    _home = 1.0 if is_bot(defender) else 1.10
    _a_eff = _strength(bot) * _atk_mult * _ideo_atk
    _d_eff = (_strength(defender) * _def_mult * _home
              * _bt.morale_mult(defender) * _ideo_def
              * _shield_state["defence_mult"])
    a_str = _a_eff * rng.uniform(
        *_bt.TACTICS[tactic]["variance"])
    d_str = _d_eff * rng.uniform(*_bt.DEFENDER_ROLL) \
        * _bt.underdog_mult(_d_eff / max(1.0, _a_eff))
    attacker_won = a_str > d_str
    a_mil = bot.setdefault("military", {})
    d_mil = defender.setdefault("military", {})
    a_losses = min(a_mil.get("soldiers", 0) or 0,
                   max(1, int((a_mil.get("soldiers", 0) or 0)
                              * rng.uniform(0.03, 0.10))))
    d_losses = min(d_mil.get("soldiers", 0) or 0,
                   max(1, int((d_mil.get("soldiers", 0) or 0)
                              * rng.uniform(0.03, 0.12)
                              / _shield_state["defence_mult"])))
    a_mil["soldiers"] = (a_mil.get("soldiers", 0) or 0) - a_losses
    d_mil["soldiers"] = (d_mil.get("soldiers", 0) or 0) - d_losses
    # Province-by-province: one per won battle (blitz may take
    # two; siege breaks fortifications first; air never captures).
    captured = None
    captured_list = []
    if attacker_won:
        _broken = dict(defender.get("fortification_broken") or {})
        _n = _bt.capture_count(
            tactic, True,
            fortification_broken=bool(
                _broken.get(str(bot["user_id"]))), rng=rng)
        if tactic == "siege" and _n == 0:
            _broken[str(bot["user_id"])] = True
            defender["fortification_broken"] = _broken
        for _ in range(_n):
            provinces = list(defender.get("owned_territories") or [])
            # Last-territory shield rechecked per capture: a
            # blitz double-capture must not wipe a 2-province
            # PLAYER (shield state was computed pre-loop).
            if not is_bot(defender) and len(provinces) <= 1:
                break
            _mine = list(bot.get("owned_territories") or [])
            bordering = [pr for pr in provinces
                         if (adjacency.borders(_mine, [pr])
                             if tactic == "naval" else
                             adjacency.land_borders(_mine, [pr]))]
            if _capital_shielded:
                bordering = []
            pick = _bt.pick_capture_province(
                provinces, bordering, rng=rng, capital=_capital)
            if not pick:
                break
            provinces.remove(pick)
            defender["owned_territories"] = provinces
            bot["owned_territories"] = _mine + [pick]
            dirty_territories[pick] = {
                "owner_id": str(bot["user_id"]),
                "conquered_at": iso_utc(now),
                "previous_owner": str(defender["user_id"])}
            by_province[pick] = bot
            captured_list.append(pick)
        captured = captured_list[0] if captured_list else None
    defender["war_morale"] = max(
        0, _bt.morale_of(defender) - (12 if attacker_won else -5))
    bot["war_morale"] = min(
        100, _bt.morale_of(bot) + (3 if attacker_won else -6))
    # Loot on a win.
    if attacker_won:
        d_res = defender.setdefault("resources", {})
        loot = min(1500, int((d_res.get("gold", 0) or 0) * 0.02
                   / _shield_state["defence_mult"]))
        d_res["gold"] = (d_res.get("gold", 0) or 0) - loot
        a_res = bot.setdefault("resources", {})
        a_res["gold"] = (a_res.get("gold", 0) or 0) + loot
    score = war.setdefault("war_score", {})
    points = score.setdefault("points", {})
    a_id, d_id = str(bot["user_id"]), str(defender["user_id"])
    points[a_id] = points.get(a_id, 0) + battle_points(
        attacker_won, d_losses, len(captured_list))
    points[d_id] = points.get(d_id, 0) + battle_points(
        not attacker_won, a_losses, 0)
    score["battles"] = (score.get("battles") or 0) + 1
    log = score.setdefault("battles_log", [])
    log.append({
        "at": iso_utc(now), "attacker_id": a_id, "defender_id": d_id,
        "attacker_name": bot.get("name"),
        "defender_name": defender.get("name"),
        "attacker_forces": a_mil.get("soldiers", 0) + a_losses,
        "defender_forces": d_mil.get("soldiers", 0) + d_losses,
        "attacker_losses": a_losses, "defender_losses": d_losses,
        "outcome": "attacker" if attacker_won else "defender",
        "territory": captured, "battle_kind": "Bot Offensive",
        "tactic": tactic, "stance": _stance,
        "province_captured": ", ".join(captured_list) or None,
        "level": None, "spoils": {},
        "offline_shield": _shield_state["active"],
        "last_territory_shield": _capital_shielded,
    })
    score["battles_log"] = log[-20:]
    score["last_battle"] = log[-1]
    score["updated_at"] = iso_utc(now)
    def _civil_war_freedom():
        # Bot (or any) puppet attacker beating its puppeteer in a
        # civil/independence war breaks free even when the war
        # ends by capital fall / wipe / blowout in the same battle,
        # before process_puppets' +30 check can run.
        if war.get("war_type") == "independence" and str(
                bot.get("puppet_of") or "") == str(
                defender.get("user_id")):
            from bot import war_goals as _wg
            _wg.free_puppet(bot, defender)
            war["result"] = "independence"
            return True
        return False
    # Capital fall: nation crumbles (winner takes all / big
    # empires split into successors / player remnant).
    if _capital and not _capital_shielded \
            and _capital in captured_list \
            and (defender.get("owned_territories") or []) \
            and civs is not None:
        from bot import capital_fall as _cf
        _events = events if events is not None else []
        summary = _cf.apply_crumble(
            civs, by_id or {}, by_province, dirty_territories,
            touch or (lambda c: None), _events, bot, defender,
            now=now)
        if _alliance and _def_id not in _principals:
            # A pact MEMBER's capital falling crumbles that
            # member; the alliance war itself fights on against
            # the rest of the enemy pact.
            return ((summary["message"] + " ") if summary else "") \
                + "⚔️ The alliance war continues."
        war["result"] = "capital_fall"
        _civil_war_freedom()
        war["ended_at"] = iso_utc(now)
        from bot import bot_diplomacy as _bd2
        _until, _hours = _bd2.stamp_truce(bot, defender, now)
        war["truce_until"] = _until
        return summary["message"] if summary else None
    # War end: defender wiped or score blowout. In a pact war a
    # wiped MEMBER does not end the alliance war — only a wiped
    # principal (or a shared-score blowout) does.
    if not (defender.get("owned_territories") or []):
        if is_bot(defender):
            defender["bot_wiped_at"] = iso_utc(now)
        if _alliance and _def_id not in _principals:
            return (f"🏆 {bot_label(bot)} conquered "
                    f"{bot_label(defender) if is_bot(defender) else defender.get('name')}! "
                    f"⚔️ The alliance war continues.")
        war["result"] = "attacker_won"
        _civil_war_freedom()
        war["ended_at"] = iso_utc(now)
        return (f"🏆 {bot_label(bot)} conquered "
                f"{bot_label(defender) if is_bot(defender) else defender.get('name')}!")
    if _alliance:
        # Shared score: every member's points count for their
        # side; blowout bar scales with pact size so a big pact
        # war isn't ended by one tick of member battles.
        _side_points = [sum(points.get(m, 0) for m in s)
                        for s in _sides[:2]]
        _pa, _pd = _side_points
        _blowout = 60 + 30 * max(
            0, (len(_sides[0]) + len(_sides[1])) // 2 - 1)
    else:
        _pa = points.get(str(war.get("attacker_id")), 0)
        _pd = points.get(str(war.get("defender_id")), 0)
        _blowout = 60
    if abs(_pa - _pd) >= _blowout:
        war["result"] = "peace"
        if _pa > _pd:
            _civil_war_freedom()
        elif war.get("war_type") == "independence" and str(
                bot.get("puppet_of") or "") == str(
                defender.get("user_id")):
            war["result"] = "independence_failed"
            bot["puppet_unrest"] = 0
        war["ended_at"] = iso_utc(now)
        # Post-peace truce on both civ docs (the tick batch persists
        # them; the hostile guard + bot declare check read them).
        from bot import bot_diplomacy as _bd
        _until, _hours = _bd.stamp_truce(bot, defender, now)
        war["truce_until"] = _until
        return (f"🕊️ Peace in {war.get('war_name') or 'the war'} "
                f"({_pa}–{_pd}). "
                f"{_hours}h truce.")
    if captured:
        return (f"⚔️ {bot_label(bot)} ({_bt.TACTICS[tactic]['label']}) "
                f"captured **{', '.join(captured_list)}** from "
                f"{bot_label(defender) if is_bot(defender) else defender.get('name')}.")
    return None


def list_bots(db):
    civs = db.get_all_civilizations() or []
    bots = [c for c in civs if is_bot(c)]
    order = {"easy": 0, "medium": 1, "hard": 2}
    bots.sort(key=lambda c: (order[tier_of(c)],
                             -len(c.get("owned_territories") or [])))
    return bots


# Words that describe a polity type, not WHICH nation it is.
# Matching on these alone caused "kingdom" -> Republic of Genoa
# (unique prefix of the old alias "kingdom of tamar"), so any
# command that only passed the first word silently picked Genoa
# for "Kingdom of Prussia" / "Kingdom of Italy".
NAME_STOPWORDS = frozenset({
    "kingdom", "of", "the", "republic", "empire", "emirate",
    "duchy", "sultanate", "commonwealth", "union", "federation",
    "confederation", "principality", "grand", "state", "states",
})


def _name_tokens(text):
    return re.findall(r"[a-z0-9]+", str(text or "").lower())


def _distinctive_tokens(text):
    return [t for t in _name_tokens(text)
            if t not in NAME_STOPWORDS]


def _normalized_name(text):
    return " ".join(_name_tokens(text))


def _duplicate_rank(civ, prefer_ids=()):
    """Deterministic pick among same-named civs.

    get_all_civilizations() sorts by last_active, so two civs
    sharing a name (a HARD bot "Soviet Union" plus a duplicate)
    flipped order between .declare and .attack — declare hit
    one id, attack resolved the other and said "not at war".
    Rank never uses list order: caller's war opponent first,
    then bots, then land-holding, then most land, then id."""
    uid = str(civ.get("user_id") or "")
    return (0 if uid in {str(x) for x in prefer_ids} else 1,
            0 if is_bot(civ) else 1,
            0 if (civ.get("owned_territories") or []) else 1,
            -len(civ.get("owned_territories") or []),
            uid)


def _pick_duplicate(civs_found, prefer_ids=()):
    seen = {}
    for civ in civs_found:
        seen[str(civ.get("user_id") or civ["name"])] = civ
    if not seen:
        return None
    return sorted(seen.values(),
                  key=lambda c: _duplicate_rank(c, prefer_ids))[0]


def find_bot_by_name(db, name, prefer_ids=()):
    """Resolve a bot (or any civ) by nation name.

    Order: exact full name (absolute) -> exact old-name alias ->
    distinctive-token match ("prussia", "kingdom of genoa" ->
    Republic of Genoa) -> unique distinctive prefix/substring.
    Polity stopwords (kingdom/of/republic/empire/...) never score,
    so "kingdom" alone is ambiguous and returns None instead of
    silently picking a nation. Ambiguous partials return None;
    callers show did_you_mean()."""
    needle = _normalized_name(name)
    if not needle:
        return None
    civs = [c for c in (db.get_all_civilizations() or [])
            if c.get("name")]
    by_exact = {}
    for civ in civs:
        by_exact.setdefault(_normalized_name(civ["name"]),
                            []).append(civ)
    # 1. Exact full name wins absolute, even over aliases.
    #    Duplicates resolve deterministically (see
    #    _duplicate_rank), never by last_active list order.
    if needle in by_exact:
        return _pick_duplicate(by_exact[needle], prefer_ids)
    # 2. Exact old-roster alias ("brickistan", "kingdom of tamar").
    alias = OLD_NAME_ALIASES.get(needle)
    if alias and _normalized_name(alias) in by_exact:
        return _pick_duplicate(
            by_exact[_normalized_name(alias)], prefer_ids)
    query = _distinctive_tokens(name)
    if not query:
        return None  # only stopwords: "kingdom", "of", "empire"
    # Candidates: live civ names + old aliases (mapped to live civ).
    candidates = [(civ, _distinctive_tokens(civ["name"]))
                  for civ in civs]
    for old, new_name in OLD_NAME_ALIASES.items():
        group = by_exact.get(_normalized_name(new_name))
        if group:
            candidates.append(
                (_pick_duplicate(group, prefer_ids),
                 _distinctive_tokens(old)))

    def unique(civs_found):
        names = {_normalized_name(c["name"]) for c in civs_found}
        if len(names) != 1:
            return None
        return _pick_duplicate(civs_found, prefer_ids)

    # 3. Distinctive tokens exactly equal ("prussia",
    #    "kingdom of genoa" -> [genoa], "polish lithuanian").
    hit = unique([c for c, toks in candidates if toks == query])
    if hit is not None:
        return hit
    # 4. Every query token is a distinctive token of the name
    #    ("france" in Napoleonic France, "soviet").
    hit = unique([c for c, toks in candidates
                  if set(query) <= set(toks)])
    if hit is not None:
        return hit
    # 5. Unique distinctive-token prefix ("prus", "brick").
    hit = unique([c for c, toks in candidates
                  if all(any(t.startswith(q) for t in toks)
                         for q in query)])
    if hit is not None:
        return hit
    # 6. Unique distinctive substring ("russi" in prussia).
    return unique([c for c, toks in candidates
                   if all(any(q in t for t in toks)
                          for q in query)])


def match_name_prefix(db, text, prefer_ids=()):
    """Longest leading word-run of `text` that resolves to a civ,
    for commands where a multi-word nation name is followed by
    other args (".ally Kingdom of Prussia Iron Pact",
    ".tactics Kingdom of Italy sea"). Returns (civ, rest_text)
    or (None, text). A prefix must consume the nation's whole
    distinctive name (or an exact alias), so "kingdom iron" and
    "kingdom of" never match."""
    words = str(text or "").split()
    for cut in range(len(words), 0, -1):
        cand = " ".join(words[:cut])
        civ = find_bot_by_name(db, cand, prefer_ids)
        if civ is None:
            continue
        if (_normalized_name(cand)
                == _normalized_name(civ.get("name"))
                or _distinctive_tokens(cand)
                == _distinctive_tokens(civ.get("name"))
                or _normalized_name(cand) in OLD_NAME_ALIASES):
            return civ, " ".join(words[cut:])
    return None, str(text or "")


def suggest_names(db, name, limit=5):
    """Did-you-mean nation names for a failed lookup, ranked by
    distinctive-token overlap (stopwords ignored). "kingdom"
    suggests the kingdoms, never one silent wrong pick."""
    import difflib
    needle = _normalized_name(name)
    if not needle:
        return []
    civs = [c for c in (db.get_all_civilizations() or [])
            if c.get("name")]
    names = [c["name"] for c in civs]
    by_exact = {_normalized_name(n): n for n in names}
    # Old aliases are candidates too (scored on the alias,
    # displayed as the live name): "Brikistan" -> Prussia.
    alias_of = {}
    for old, new_name in OLD_NAME_ALIASES.items():
        live = by_exact.get(_normalized_name(new_name))
        if live:
            alias_of.setdefault(live, []).append(old)
    query = _distinctive_tokens(name)
    stop_query = [t for t in _name_tokens(name)
                  if t in NAME_STOPWORDS]

    def score(candidate):
        toks = _name_tokens(candidate)
        distinctive = _distinctive_tokens(candidate)
        for old in alias_of.get(candidate, []):
            distinctive += _distinctive_tokens(old)
        s = 0
        if _normalized_name(candidate) == needle:
            s += 100
        for q in query:
            if q in distinctive:
                s += 10
            elif any(t.startswith(q) for t in distinctive):
                s += 6
            elif any(q in t for t in distinctive):
                s += 3
            else:
                s += int(4 * max(
                    (difflib.SequenceMatcher(None, q, t).ratio()
                     for t in distinctive), default=0))
        # Stopword-only query ("kingdom"): list nations whose
        # name carries that polity word.
        if not query and stop_query:
            s += 5 * sum(1 for t in stop_query if t in toks)
        return s

    ranked = sorted(dict.fromkeys(names),
                    key=lambda n: (-score(n), n.lower()))
    return [n for n in ranked if score(n) > 0][:limit]


def did_you_mean(db, name):
    suggestions = suggest_names(db, name)
    if not suggestions:
        return ""
    return (" Did you mean " + " / ".join(
        f"**{s}**" for s in suggestions) + "?")


def resolve_target(db, raw, prefer_ids=(), for_user_id=None):
    """Resolve a command target: Member-like object, <@id> mention,
    raw Discord id, or nation name (bots have no Discord user).
    Trailing/leading level or tactic tokens are stripped and
    retried, so '.attack Prussia 5' style strings resolve even
    if a caller forgets to parse them. Returns (target_id, civ)."""
    if raw is None:
        return None, None
    if hasattr(raw, "id"):
        return str(raw.id), None
    text = str(raw).strip()
    match = re.fullmatch(r"<@!?(\d+)>", text)
    if match:
        return match.group(1), None
    bot_match = re.fullmatch(r"<?@?(bot:[a-z0-9-]+)>?", text.lower())
    if bot_match:
        civ = db.get_civilization(bot_match.group(1))
        return (bot_match.group(1), civ) if civ else (None, None)
    if text.isdigit() and len(text) >= 15:
        return text, None
    if for_user_id is not None and not prefer_ids:
        # Attacking/declaring by name must land on the civ the
        # caller is actually at war with when names duplicate.
        try:
            wars = db.get_wars(str(for_user_id), "ongoing",
                               resolve_names=False) or []
            prefer_ids = tuple(
                str(w.get("defender_id"))
                if str(w.get("attacker_id")) == str(for_user_id)
                else str(w.get("attacker_id"))
                for w in wars)
        except Exception:
            prefer_ids = ()
    civ = find_bot_by_name(db, text, prefer_ids)
    if civ:
        return str(civ.get("user_id")), civ
    # Retry without level/tactic tokens in any position.
    from bot import battle_tactics as _bt
    tokens, _lvl, _tac = _bt.parse_attack_args(text.split())
    if tokens and " ".join(tokens) != text:
        civ = find_bot_by_name(db, " ".join(tokens), prefer_ids)
        if civ:
            return str(civ.get("user_id")), civ
    return None, None


class _BotMember:
    """Member-shaped stand-in so existing flows work for bot civs."""

    def __init__(self, civ):
        self.id = str(civ.get("user_id"))
        self.name = None
        self.display_name = civ.get("name")
        self.mention = bot_label(civ)
        self.bot = True

    async def send(self, *args, **kwargs):
        return None
