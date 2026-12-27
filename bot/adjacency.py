"""Province adjacency: who actually borders whom.

Land adjacency is precomputed from data/map_polygons.json into
data/province_adjacency.json (shared/near-touching polygon vertices,
plus manual enclave/microstate fixes). SEA_LINKS adds narrow-sea
crossings so island starts (Cyprus, UK, Japan, Australia...) are
never trapped: land warfare/expansion may cross a sea link, but
cannot teleport across the map. Pure module, no Discord/DB imports.
"""
import json
import os
from collections import deque

from bot.regions import (ALL_PROVINCES, PROVINCE_TO_SUBREGION,
                         SUBREGION_DATA, expand_owned,
                         translate_province)

# Narrow-sea crossings (strait / short hop). Symmetric.
_SEA_PAIRS = [
    ("Cyprus", "Mediterranean (Turkey)"),
    ("Cyprus", "Aegean (Turkey)"), ("Cyprus", "Syria"),
    ("Cyprus", "Lebanon"), ("Cyprus", "Greece"),
    ("Cyprus", "Red Sea (Egypt)"),
    ("South East (United Kingdom)", "Hauts-de-France (France)"),
    ("South East (United Kingdom)", "Belgium"),
    ("East (United Kingdom)", "Netherlands"),
    ("Ireland", "Brittany (France)"),
    ("Iceland", "Scotland (United Kingdom)"),
    ("Iceland", "Greenland"), ("Iceland", "Norway"),
    ("Greenland", "Nunavut (Canada)"),
    ("Denmark", "Sweden"), ("Denmark", "Norway"),
    ("Estonia", "Finland"), ("Sweden", "Mecklenburg (Germany)"),
    ("Andalusia (Spain)", "Morocco"),
    ("Sicily (Italy)", "Tunisia"), ("Apulia (Italy)", "Greece"),
    ("Veneto (Italy)", "Croatia"), ("Greece", "Aegean (Turkey)"),
    ("Malta", "Sicily (Italy)"), ("Malta", "Libya"),
    ("Malta", "Tunisia"),
    ("Kyushu (Japan)", "South Korea"),
    ("Sakhalin (Russia)", "Hokkaido (Japan)"),
    ("South Korea", "Liaoning (China)"),
    ("Taiwan", "Fujian (China)"), ("Taiwan", "Philippines"),
    ("Sri Lanka", "Tamil Nadu (India)"),
    ("Philippines", "Malaysia"), ("Philippines", "Indonesia"),
    ("East Nusa Tenggara (Indonesia)",
     "Western Australia (Australia)"),
    ("Indonesia", "Singapore"), ("Indonesia", "Malaysia"),
    ("Queensland (Australia)", "Papua New Guinea"),
    ("New South Wales (Australia)", "New Zealand"),
    ("Madagascar", "Mozambique"), ("Comoros", "Mozambique"),
    ("Comoros", "Madagascar"), ("Seychelles", "Kenya"),
    ("Seychelles", "Somalia"), ("Mauritius", "Madagascar"),
    ("Cape Verde", "Senegal"),
    ("Yemen", "Djibouti"), ("Yemen", "Eritrea"),
    ("Yemen", "Somalia"),
    ("Tabuk (Saudi Arabia)", "Red Sea (Egypt)"),
    ("Oman", "Hormozgan (Iran)"),
    ("United Arab Emirates", "Hormozgan (Iran)"),
    ("Qatar", "Bushehr (Iran)"),
    ("Bahrain", "East (Saudi Arabia)"),
    ("Cuba", "Florida (United States)"),
    ("Papua New Guinea", "Indonesia"),
    ("Chile", "Argentina"),
    ("Alaska (United States)", "Chukotka Autonomous Okrug (Russia)"),
    ("Andaman and Nicobar Islands (India)", "Aceh (Indonesia)"),
    ("Hainan (China)", "Philippines"),
    ("Norway", "Scotland (United Kingdom)"),
    # Microstates / islands with no polygon-touching neighbour.
    ("Monaco", "Provence-Alpes-Côte-d'Azur (France)"),
    ("Andorra", "Catalonia (Spain)"),
    ("Andorra", "Occitanie (France)"),
    ("San Marino", "Emilia-Romagna (Italy)"),
    ("Liechtenstein", "Switzerland"),
    ("Liechtenstein", "Vorarlberg (Austria)"),
    ("Balearic Islands (Spain)", "Valenciana (Spain)"),
    ("Canary Islands (Spain)", "Morocco"),
    ("Melilla (Spain)", "Morocco"),
    ("Paracel Islands (China)", "Hainan (China)"),
    ("Okinawa (Japan)", "Kyushu (Japan)"),
    ("Lakshadweep (India)", "Kerala (India)"),
    ("Bali (Indonesia)", "East Java (Indonesia)"),
    ("Maluku (Indonesia)", "Papua New Guinea"),
    ("North Maluku (Indonesia)", "Maluku (Indonesia)"),
    ("West Nusa Tenggara (Indonesia)",
     "East Nusa Tenggara (Indonesia)"),
    ("Singapore", "Malaysia"),
    ("Hawaii (United States)", "California (United States)"),
    ("Lord Howe Island (Australia)",
     "New South Wales (Australia)"),
    ("Macquarie Island (Australia)", "Tasmania (Australia)"),
    ("Tasmania (Australia)", "Victoria (Australia)"),
    # Region-level links (post region merge): Sulawesi's member
    # states only bordered each other in the state data.
    ("Sulawesi (Indonesia)", "Kalimantan (Indonesia)"),
    ("Sulawesi (Indonesia)", "Lesser Sunda (Indonesia)"),
    ("Sulawesi (Indonesia)", "Maluku (Indonesia)"),
    ("Java (Indonesia)", "Sumatra (Indonesia)"),
    ("Java (Indonesia)", "Kalimantan (Indonesia)"),
    # Island chains inside one region (contiguity documentation;
    # these drop out of SEA_LINKS as same-region pairs).
    ("Bali (Indonesia)", "West Nusa Tenggara (Indonesia)"),
    ("Andaman and Nicobar Islands (India)",
     "Tamil Nadu (India)"),
    ("Newfoundland and Labrador (Canada)",
     "Nova Scotia (Canada)"),
    ("Melilla (Spain)", "Andalusia (Spain)"),
    ("Tierra del Fuego (Argentina)", "Santa Cruz (Argentina)"),
]
SEA_LINKS = {}
for _a, _b in _SEA_PAIRS:
    # Pairs were written against old state names; translate to
    # regions (pairs inside one region drop out).
    _a, _b = translate_province(_a), translate_province(_b)
    if _a in ALL_PROVINCES and _b in ALL_PROVINCES and _a != _b:
        SEA_LINKS.setdefault(_a, set()).add(_b)
        SEA_LINKS.setdefault(_b, set()).add(_a)

_LAND = None


def land_adjacency():
    """{province: set(land neighbours)} from committed JSON."""
    global _LAND
    if _LAND is None:
        path = os.path.join(os.path.dirname(__file__), "..", "data",
                            "province_adjacency.json")
        try:
            with open(path) as fh:
                raw = json.load(fh)
            _LAND = {p: set(raw.get(p) or []) for p in ALL_PROVINCES}
        except Exception:
            _LAND = {p: set() for p in ALL_PROVINCES}
    return _LAND


_PROVINCE_SET = set(ALL_PROVINCES)


def neighbors(province, sea=True):
    out = set(land_adjacency().get(province) or set())
    if sea:
        out |= SEA_LINKS.get(province, set())
    out.discard(province)
    # Adjacency data also carries non-province territories
    # (Somaliland, Cuba...); only real provinces are claimable.
    return out & _PROVINCE_SET


def is_sea_link(a, b):
    from bot.regions import expand_owned
    ea, eb = expand_owned([a]), expand_owned([b])
    if ea == [a] and eb == [b]:
        return (b in SEA_LINKS.get(a, set())
                and b not in (land_adjacency().get(a) or set()))
    return any(is_sea_link(x, y) for x in ea for y in eb)


def border_pairs(owned_a, owned_b, sea=True):
    """[(a_province, b_province, via_sea)] for every touching pair."""
    owned_a, owned_b = expand_owned(owned_a), expand_owned(owned_b)
    b_set = set(owned_b or [])
    pairs = []
    for a in owned_a or []:
        for nb in neighbors(a, sea=sea):
            if nb in b_set:
                pairs.append((a, nb, is_sea_link(a, nb)))
    return pairs


def borders(owned_a, owned_b, sea=True):
    return bool(border_pairs(owned_a, owned_b, sea=sea))


def land_borders(owned_a, owned_b):
    """Shared LAND border only (sea links do not count)."""
    return borders(owned_a, owned_b, sea=False)


def sea_borders(owned_a, owned_b):
    """Narrow-sea adjacency (needs a navy to cross/capture)."""
    return any(via_sea for _a, _b, via_sea
               in border_pairs(owned_a, owned_b, sea=True))


def coastal(province):
    return bool(SEA_LINKS.get(province))


def frontier(owned, sea=True):
    """Provinces adjacent to owned land (the only legal expansion)."""
    owned = set(expand_owned(owned))
    out = set()
    for province in owned:
        out |= neighbors(province, sea=sea)
    return out - owned


def hops(owned_a, owned_b, max_hops=6):
    """Graph distance (province steps) between two territories.
    0 = overlap, 1 = bordering, None = farther than max_hops."""
    owned_a, owned_b = expand_owned(owned_a), expand_owned(owned_b)
    targets = set(owned_b or [])
    if not owned_a or not targets:
        return None
    if set(owned_a) & targets:
        return 0
    seen = set(owned_a)
    queue = deque((p, 0) for p in owned_a)
    while queue:
        province, dist = queue.popleft()
        if dist >= max_hops:
            continue
        for nb in neighbors(province):
            if nb in targets:
                return dist + 1
            if nb not in seen:
                seen.add(nb)
                queue.append((nb, dist + 1))
    return None


def shortest_path(owned_a, owned_b):
    """Province path from owned_a to owned_b (inclusive), or None."""
    owned_a, owned_b = expand_owned(owned_a), expand_owned(owned_b)
    targets = set(owned_b or [])
    if not owned_a or not targets:
        return None
    prev = {}
    queue = deque()
    for p in owned_a:
        prev[p] = None
        queue.append(p)
        if p in targets:
            return [p]
    while queue:
        province = queue.popleft()
        for nb in neighbors(province):
            if nb in prev:
                continue
            prev[nb] = province
            if nb in targets:
                path = [nb]
                while prev[path[-1]] is not None:
                    path.append(prev[path[-1]])
                return list(reversed(path))
            queue.append(nb)
    return None


def nearest_approach(owned, target_provinces, ownership=None):
    """Human hint: first province to expand into toward the target.

    ownership: {province: owner_id} optional; prefers an unowned
    first step. Returns (province, path) or (None, path)."""
    path = shortest_path(owned, target_provinces)
    if not path or len(path) < 2:
        return None, path
    ownership = ownership or {}
    for step in path[1:]:
        if step in set(target_provinces or []):
            break
        if not ownership.get(step):
            return step, path
    return path[1], path


def same_or_neighbour_subregion(owned_a, owned_b):
    subs_a = {PROVINCE_TO_SUBREGION.get(p) for p in owned_a or []}
    subs_b = {PROVINCE_TO_SUBREGION.get(p) for p in owned_b or []}
    subs_a.discard(None)
    subs_b.discard(None)
    if subs_a & subs_b:
        return True
    for sub in subs_a:
        if subs_b & set((SUBREGION_DATA.get(sub) or {})
                        .get("neighbours") or []):
            return True
    return False


def port_landing_province(defender_provinces, capital=None):
    """Where a port expedition lands: a coastal province of the
    target if it has one, else any province — capital last (the
    nation only falls when its last province goes). Deterministic
    (sorted) so repeated attacks keep hitting the same beachhead
    and advance the same capture campaign."""
    provinces = sorted(defender_provinces or [])
    if not provinces:
        return None
    if capital is None:
        capital = (defender_provinces or [None])[0]
    non_capital = [p for p in provinces if p != capital]
    pool = non_capital or provinces
    coastal_pool = [p for p in pool if coastal(p)]
    return (coastal_pool or pool)[0]


def range_ok(kind, owned_a, owned_b, has_navy=False, has_port=False):
    """(ok, reason) for a hostile action kind. Aahil's rule:
    land capture = shared LAND border only; overseas/sea capture
    requires a navy (naval landing on a coastal, sea-adjacent
    province); air strikes damage only and capture nothing.
    naval/blockade fleet actions: sea-adjacent or within 5 region hops.
    air: within 5 region hops or neighbouring subregion.

    Port (one-time 5k build, bot/port.py): the expedition fleet
    reaches ANY country — land/declare/stealth/siege/naval/blockade
    range is unlimited, no border, ships or sea-adjacency needed.
    Air range is NOT extended (planes are not ships)."""
    if not owned_a or not owned_b:
        return True, "no territory data"
    if land_borders(owned_a, owned_b):
        return True, "land border"
    if has_port and kind in ("land", "stealth", "siege", "declare",
                             "naval", "blockade"):
        return True, "port expedition (attack anywhere)"
    if kind in ("land", "stealth", "siege", "declare"):
        if sea_borders(owned_a, owned_b):
            if has_navy:
                return True, "naval landing (sea-adjacent, navy)"
            return False, "sea crossing needs a navy"
        return False, "no land border"
    dist = hops(owned_a, owned_b, max_hops=6)
    if kind in ("naval", "blockade"):
        if sea_borders(owned_a, owned_b):
            return True, "sea-adjacent"
        if dist is not None and dist <= 5:
            return True, f"sea range ({dist} hops)"
        return False, "out of naval range"
    if kind == "air":
        if dist is not None and dist <= 5:
            return True, f"air range ({dist} hops)"
        if same_or_neighbour_subregion(owned_a, owned_b):
            return True, "neighbouring region"
        return False, "out of air range"
    return False, "no border"
