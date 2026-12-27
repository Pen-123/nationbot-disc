"""Province/subregion/continent data (no Discord imports).

Extracted from bot/commands/territory.py so pure modules
(war naming, previews) can use region data without discord.py.
"""
from typing import Dict, List

# =====================================================================
# PROVINCES (states) grouped by subregions
# =====================================================================
PROVINCES: Dict[str, List[str]] = {
    "Eastern Europe": [
        "Poland", "Czechia", "Slovakia", "Hungary", "Romania", "Bulgaria",
        "Ukraine", "Belarus", "Moldova", "Russia"
    ],
    "Western Europe": [
        "France", "United Kingdom", "Ireland", "Netherlands",
        "Belgium", "Luxembourg", "Monaco", "Andorra", "San Marino"
    ],
    "Central Europe": [
        "Germany", "Austria", "Switzerland", "Liechtenstein"
    ],
    "Balkans": [
        "Kosovo", "Serbia", "Bosnia and Herzegovina", "Montenegro",
        "Albania", "North Macedonia", "Slovenia", "Croatia"
    ],
    "Southern Europe": [
        "Portugal", "Spain", "Italy", "Greece", "Malta", "Cyprus",
        "N. Cyprus"
    ],
    "Northern Europe": [
        "Norway", "Sweden", "Finland", "Denmark", "Iceland",
        "Estonia", "Latvia", "Lithuania", "Greenland"
    ],
    "Central Asia": [
        "Kazakhstan", "Uzbekistan", "Turkmenistan", "Kyrgyzstan",
        "Tajikistan", "Afghanistan"
    ],
    "Northeast Asia": [
        "China", "Japan", "South Korea", "North Korea", "Mongolia", "Taiwan"
    ],
    "South Asia": [
        "India", "Pakistan", "Bangladesh", "Sri Lanka", "Nepal", "Bhutan"
    ],
    "Southeast Asia": [
        "Thailand", "Vietnam", "Indonesia", "Philippines", "Malaysia",
        "Singapore", "Cambodia", "Laos", "Timor-Leste", "Brunei", "Myanmar"
    ],
    "Middle East": [
        "Turkey", "Iran", "Iraq", "Syria", "Lebanon", "Israel",
        "Palestine", "Jordan", "Saudi Arabia", "Yemen", "Oman",
        "United Arab Emirates", "Qatar", "Kuwait",
        "Georgia", "Armenia", "Azerbaijan"
    ],
    "North Africa": [
        "Morocco", "Algeria", "Tunisia", "Libya", "Egypt", "Western Sahara"
    ],
    "West Africa": [
        "Mauritania", "Senegal", "Gambia", "Mali", "Burkina Faso",
        "Benin", "Togo", "Ghana", "Ivory Coast", "Liberia",
        "Sierra Leone", "Guinea", "Guinea-Bissau", "Cape Verde",
        "Nigeria", "Niger"
    ],
    "Central Africa": [
        "Chad", "Cameroon", "Central African Republic", "DR Congo",
        "Republic of the Congo", "Gabon", "Equatorial Guinea"
    ],
    "East Africa": [
        "Sudan", "South Sudan", "Eritrea", "Ethiopia", "Djibouti",
        "Somalia", "Kenya", "Uganda", "Rwanda", "Burundi",
        "Tanzania", "Mozambique", "Madagascar", "Comoros", "Seychelles",
        "Mauritius"
    ],
    "Southern Africa": [
        "Angola", "Zambia", "Malawi", "Zimbabwe", "Botswana",
        "Namibia", "South Africa", "Eswatini", "Lesotho"
    ],
    "Western North America": [
        "Canada", "United States"
    ],
    "Central North America": [
        "Mexico"
    ],
    "Eastern North America": [
        "United States"
    ],
    "Mexico": ["Mexico"],
    "Central America": [
        "Guatemala", "Belize", "Honduras", "El Salvador", "Nicaragua",
        "Costa Rica", "Panama"
    ],
    "Northern South America": [
        "Venezuela", "Colombia", "Guyana", "Suriname"
    ],
    "Western South America": [
        "Ecuador", "Peru", "Bolivia", "Chile"
    ],
    "Eastern South America": [
        "Brazil"
    ],
    "Brazil": ["Brazil"],
    "Southern Cone": [
        "Argentina", "Uruguay", "Paraguay"
    ],
    "Australia": ["Australia"],
    "New Zealand": ["New Zealand"],
    "Pacific Islands": [
        "Papua New Guinea"
    ],
    "Antarctic Peninsula": [],
    "East Antarctica": [],
    "West Antarctica": [],
}

# ---- Region-level provinces (data/provinces.json) ----
# Big countries are split into ~4-8 big regions, named
# "Bavaria (Germany)" (tools/generate_regions.py merged the old
# 599 state provinces into 146 regions, 2026-12-27 — Aahil:
# "simplify the provinces there's so many"). PARENT_STATES maps
# country -> [regions]. data/region_members.json carries the
# old-state -> region mapping for live migration + name lookup.
import json as _json
import os as _os

PARENT_STATES: Dict[str, List[str]] = {}
CAPITAL_STATE: Dict[str, str] = {}
try:
    with open(_os.path.join(_os.path.dirname(__file__), "..",
                            "data", "provinces.json")) as _fh:
        for _parent, _info in _json.load(_fh).items():
            PARENT_STATES[_parent] = list(_info.get("states") or [])
            if _info.get("capital"):
                CAPITAL_STATE[_parent] = _info["capital"]
except Exception:
    PARENT_STATES, CAPITAL_STATE = {}, {}

OLD_STATE_TO_REGION: Dict[str, str] = {}
REGION_MEMBERS: Dict[str, List[str]] = {}
try:
    with open(_os.path.join(_os.path.dirname(__file__), "..",
                            "data", "region_members.json")) as _fh:
        _members = _json.load(_fh)
        OLD_STATE_TO_REGION = dict(
            _members.get("old_to_region") or {})
        REGION_MEMBERS = {
            region: list(info.get("members") or [])
            for region, info
            in (_members.get("regions") or {}).items()}
except Exception:
    OLD_STATE_TO_REGION, REGION_MEMBERS = {}, {}


def translate_province(name):
    """Old state name -> its region; anything else unchanged."""
    return OLD_STATE_TO_REGION.get(name, name)

for _subregion, _province_list in PROVINCES.items():
    _expanded = []
    for _province in _province_list:
        _expanded.extend(PARENT_STATES.get(_province, [_province]))
    PROVINCES[_subregion] = _expanded

# ---- Reverse mapping: province -> subregion ----
PROVINCE_TO_SUBREGION: Dict[str, str] = {}
for subregion, province_list in PROVINCES.items():
    for province in province_list:
        PROVINCE_TO_SUBREGION[province] = subregion

ALL_PROVINCES: List[str] = list(PROVINCE_TO_SUBREGION.keys())


def states_of(parent):
    """State provinces of a subdivided country ([] if not split)."""
    return list(PARENT_STATES.get(parent) or [])


def parent_of(province):
    """Parent country of a state province, else None."""
    for parent, states in PARENT_STATES.items():
        if province in states:
            return parent
    return None


def expand_legacy_province(province):
    """Legacy ownership -> current provinces (migration).

    A subdivided country name expands to all its regions; an old
    state name maps to the region that absorbed it."""
    states = states_of(province)
    if states:
        return states
    return [translate_province(province)]


# Famous-name aliases that are not region/state names verbatim.
_PROVINCE_ALIASES = {
    "upper silesia": "Silesia (Poland)",
    "lower silesia": "Silesia (Poland)",
    "east prussia": "East Prussia (Poland)",
    "west prussia": "Pomerania (Poland)",
    "posen": "Greater Poland (Poland)",
    "berlin": "Brandenburg (Germany)",
    "london": "Southern England (United Kingdom)",
    "paris": "Paris (France)",
    "moscow": "Moscow Region (Russia)",
    "cairo": "Cairo (Egypt)",
    "riyadh": "Nejd (Saudi Arabia)",
    "tehran": "Tehran (Iran)",
    "baghdad": "Central Iraq (Iraq)",
    "kyiv": "Central Ukraine (Ukraine)",
    "madrid": "Castile (Spain)",
    "rome": "Central Italy (Italy)",
    "vienna": "Vienna (Austria)",
    "warsaw": "Central Poland (Poland)",
    "tokyo": "Central Japan (Japan)",
}


def resolve_province(name):
    """User text -> canonical province or None.

    Exact, then parent country -> its capital region, then alias,
    then old state name -> its region ("Berlin (Germany)" ->
    Brandenburg), then unique bare-name/prefix/substring match
    ("bavaria" -> "Bavaria (Germany)"). Ambiguous -> None."""
    needle = str(name or "").strip().lower()
    if not needle:
        return None
    for prov in ALL_PROVINCES:
        if prov.lower() == needle:
            return prov
    for parent, capital in CAPITAL_STATE.items():
        if parent.lower() == needle:
            return capital
    if needle in _PROVINCE_ALIASES:
        return _PROVINCE_ALIASES[needle]
    for old, region in OLD_STATE_TO_REGION.items():
        if old.lower() == needle:
            return region
    bare = [p for p in ALL_PROVINCES
            if p.lower().rsplit(" (", 1)[0] == needle]
    if len(bare) == 1:
        return bare[0]
    # Bare old-state name ("texas", "saxony-anhalt") -> region,
    # only when every match lands in the same region.
    old_bare = {region for old, region
                in OLD_STATE_TO_REGION.items()
                if old.lower().rsplit(" (", 1)[0] == needle}
    if len(old_bare) == 1:
        return old_bare.pop()
    prefix = [p for p in ALL_PROVINCES
              if p.lower().startswith(needle)]
    if len(prefix) == 1:
        return prefix[0]
    matches = [p for p in ALL_PROVINCES if needle in p.lower()]
    return matches[0] if len(matches) == 1 else None
ALL_SUBREGIONS: List[str] = list(PROVINCES.keys())

# =====================================================================
# SUBREGION NEIGHBOURS
# =====================================================================
SUBREGION_DATA: Dict[str, Dict[str, List[str]]] = {
    "Eastern Europe": {"neighbours": ["Central Europe", "Balkans", "Northern Europe", "Central Asia"]},
    "Western Europe": {"neighbours": ["Southern Europe", "Central Europe", "Northern Europe"]},
    "Central Europe": {"neighbours": ["Western Europe", "Eastern Europe", "Balkans", "Southern Europe"]},
    "Balkans": {"neighbours": ["Central Europe", "Eastern Europe", "Southern Europe", "Middle East"]},
    "Southern Europe": {"neighbours": ["Western Europe", "Central Europe", "Balkans", "Middle East", "North Africa"]},
    "Northern Europe": {"neighbours": ["Western Europe", "Central Europe", "Eastern Europe"]},
    "Central Asia": {"neighbours": ["Eastern Europe", "South Asia", "Northeast Asia", "Middle East"]},
    "Northeast Asia": {"neighbours": ["Central Asia", "South Asia", "Southeast Asia"]},
    "South Asia": {"neighbours": ["Central Asia", "Northeast Asia", "Southeast Asia", "Middle East"]},
    "Southeast Asia": {"neighbours": ["Northeast Asia", "South Asia", "Australia"]},
    "Middle East": {"neighbours": ["Southern Europe", "Balkans", "Central Asia", "South Asia", "North Africa"]},
    "North Africa": {"neighbours": ["Southern Europe", "Middle East", "West Africa", "Central Africa"]},
    "West Africa": {"neighbours": ["North Africa", "Central Africa", "Southern Africa"]},
    "Central Africa": {"neighbours": ["North Africa", "West Africa", "East Africa", "Southern Africa"]},
    "East Africa": {"neighbours": ["North Africa", "Central Africa", "Southern Africa"]},
    "Southern Africa": {"neighbours": ["West Africa", "Central Africa", "East Africa"]},
    "Western North America": {"neighbours": ["Central North America"]},
    "Central North America": {"neighbours": ["Western North America", "Eastern North America", "Mexico"]},
    "Eastern North America": {"neighbours": ["Central North America"]},
    "Mexico": {"neighbours": ["Western North America", "Central North America", "Central America"]},
    "Central America": {"neighbours": ["Mexico", "Northern South America"]},
    "Northern South America": {"neighbours": ["Central America", "Western South America", "Brazil"]},
    "Western South America": {"neighbours": ["Northern South America", "Brazil", "Southern Cone"]},
    "Eastern South America": {"neighbours": ["Northern South America", "Brazil", "Southern Cone"]},
    "Brazil": {"neighbours": ["Northern South America", "Western South America", "Eastern South America", "Southern Cone"]},
    "Southern Cone": {"neighbours": ["Western South America", "Eastern South America", "Brazil"]},
    "Australia": {"neighbours": ["Southeast Asia", "New Zealand"]},
    "New Zealand": {"neighbours": ["Australia"]},
    "Pacific Islands": {"neighbours": ["Australia", "New Zealand"]},
    "Antarctic Peninsula": {"neighbours": ["Southern Cone"]},
    "East Antarctica": {"neighbours": ["Antarctic Peninsula"]},
    "West Antarctica": {"neighbours": ["Antarctic Peninsula"]},
}

# =====================================================================
# SUBREGION -> CONTINENT
# =====================================================================
SUBREGION_TO_CONTINENT: Dict[str, str] = {
    "Eastern Europe": "Europe",
    "Western Europe": "Europe",
    "Central Europe": "Europe",
    "Balkans": "Europe",
    "Southern Europe": "Europe",
    "Northern Europe": "Europe",
    "Central Asia": "Asia",
    "Northeast Asia": "Asia",
    "South Asia": "Asia",
    "Southeast Asia": "Asia",
    "Middle East": "Asia",
    "North Africa": "Africa",
    "West Africa": "Africa",
    "Central Africa": "Africa",
    "East Africa": "Africa",
    "Southern Africa": "Africa",
    "Western North America": "North America",
    "Central North America": "North America",
    "Eastern North America": "North America",
    "Mexico": "North America",
    "Central America": "South America",
    "Northern South America": "South America",
    "Western South America": "South America",
    "Eastern South America": "South America",
    "Brazil": "South America",
    "Southern Cone": "South America",
    "Australia": "Oceania",
    "New Zealand": "Oceania",
    "Pacific Islands": "Oceania",
    "Antarctic Peninsula": "Antarctica",
    "East Antarctica": "Antarctica",
    "West Antarctica": "Antarctica",
}

# =====================================================================
# SUBREGION -> COUNTRYBALL UNLOCK
# =====================================================================


def expand_owned(provinces):
    """Owned list with legacy country names expanded to states."""
    out = []
    for province in provinces or []:
        out.extend(expand_legacy_province(province))
    return list(dict.fromkeys(out))
