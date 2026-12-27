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

from bot.regions import ALL_PROVINCES, PROVINCE_TO_SUBREGION, SUBREGION_DATA

# Narrow-sea crossings (strait / short hop). Symmetric.
_SEA_PAIRS = [
    ("Cyprus", "Turkey"), ("Cyprus", "Syria"), ("Cyprus", "Lebanon"),
    ("Cyprus", "Greece"), ("Cyprus", "Egypt"),
    ("United Kingdom", "France"), ("United Kingdom", "Belgium"),
    ("United Kingdom", "Netherlands"),
    ("Ireland", "France"),
    ("Iceland", "United Kingdom"), ("Iceland", "Greenland"),
    ("Iceland", "Norway"),
    ("Greenland", "Canada"), ("Greenland", "Iceland"),
    ("Denmark", "Sweden"), ("Denmark", "Norway"),
    ("Estonia", "Finland"), ("Sweden", "Germany"),
    ("Spain", "Morocco"), ("Italy", "Tunisia"), ("Italy", "Greece"),
    ("Italy", "Croatia"), ("Greece", "Turkey"),
    ("Malta", "Italy"), ("Malta", "Libya"), ("Malta", "Tunisia"),
    ("Japan", "South Korea"), ("Japan", "Russia"),
    ("South Korea", "China"),
    ("Taiwan", "China"), ("Taiwan", "Philippines"),
    ("Sri Lanka", "India"),
    ("Philippines", "Malaysia"), ("Philippines", "Indonesia"),
    ("Indonesia", "Australia"), ("Indonesia", "Singapore"),
    ("Indonesia", "Malaysia"), ("Australia", "Papua New Guinea"),
    ("Australia", "New Zealand"),
    ("Madagascar", "Mozambique"), ("Comoros", "Mozambique"),
    ("Comoros", "Madagascar"), ("Seychelles", "Kenya"),
    ("Seychelles", "Somalia"), ("Mauritius", "Madagascar"),
    ("Cape Verde", "Senegal"),
    ("Yemen", "Djibouti"), ("Yemen", "Eritrea"), ("Yemen", "Somalia"),
    ("Saudi Arabia", "Egypt"), ("Oman", "Iran"),
    ("United Arab Emirates", "Iran"), ("Qatar", "Iran"),
    ("Bahrain", "Saudi Arabia"),
    ("Cuba", "United States"),
    ("Papua New Guinea", "Indonesia"),
    ("New Zealand", "Australia"),
    ("Chile", "Argentina"),  # safety if polygon gap
    ("United States", "Russia"),  # Bering strait
    ("Canada", "Denmark"),  # Hans Island / Greenland side
    ("Turkey", "Bulgaria"), ("Turkey", "Greece"),
    ("Finland", "Estonia"), ("Norway", "United Kingdom"),
    ("Algeria", "Spain"), ("Tunisia", "Italy"),
    ("Libya", "Malta"), ("Egypt", "Cyprus"),
    ("India", "Indonesia"),  # Andaman Sea hop, keeps SE Asia reachable
    ("Malaysia", "Indonesia"),
    ("Vietnam", "Philippines"),
    ("China", "Philippines"),
    ("South Korea", "Japan"),
    ("Russia", "Japan"), ("Russia", "United States"),
    ("Mozambique", "Madagascar"),
    ("Senegal", "Cape Verde"),
    ("Kenya", "Seychelles"),
    ("Somalia", "Yemen"),
    ("Djibouti", "Yemen"),
    ("Eritrea", "Yemen"),
    ("Iran", "Oman"),
    ("France", "United Kingdom"),
    ("Belgium", "United Kingdom"),
    ("Netherlands", "United Kingdom"),
    ("Sweden", "Denmark"),
    ("Norway", "Denmark"),
    ("Morocco", "Spain"),
    ("Greece", "Italy"),
    ("Croatia", "Italy"),
    ("Turkey", "Cyprus"), ("Syria", "Cyprus"),
    ("Lebanon", "Cyprus"), ("Greece", "Cyprus"),
    ("Korea", "Japan"),
]
SEA_LINKS = {}
for _a, _b in _SEA_PAIRS:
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


def neighbors(province, sea=True):
    out = set(land_adjacency().get(province) or set())
    if sea:
        out |= SEA_LINKS.get(province, set())
    out.discard(province)
    return out


def is_sea_link(a, b):
    return b in SEA_LINKS.get(a, set()) and \
        b not in (land_adjacency().get(a) or set())


def border_pairs(owned_a, owned_b, sea=True):
    """[(a_province, b_province, via_sea)] for every touching pair."""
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
    owned = set(owned or [])
    out = set()
    for province in owned:
        out |= neighbors(province, sea=sea)
    return out - owned


def hops(owned_a, owned_b, max_hops=6):
    """Graph distance (province steps) between two territories.
    0 = overlap, 1 = bordering, None = farther than max_hops."""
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


def range_ok(kind, owned_a, owned_b, has_navy=False):
    """(ok, reason) for a hostile action kind. Aahil's rule:
    land capture = shared LAND border only; overseas/sea capture
    requires a navy (naval landing on a coastal, sea-adjacent
    province); air strikes damage only and capture nothing.
    naval/blockade fleet actions: sea-adjacent or within 3 hops.
    air: within 3 hops or neighbouring subregion."""
    if not owned_a or not owned_b:
        return True, "no territory data"
    if land_borders(owned_a, owned_b):
        return True, "land border"
    if kind in ("land", "stealth", "siege", "declare"):
        if sea_borders(owned_a, owned_b):
            if has_navy:
                return True, "naval landing (sea-adjacent, navy)"
            return False, "sea crossing needs a navy"
        return False, "no land border"
    dist = hops(owned_a, owned_b, max_hops=4)
    if kind in ("naval", "blockade"):
        if sea_borders(owned_a, owned_b):
            return True, "sea-adjacent"
        if dist is not None and dist <= 3:
            return True, f"sea range ({dist} hops)"
        return False, "out of naval range"
    if kind == "air":
        if dist is not None and dist <= 3:
            return True, f"air range ({dist} hops)"
        if same_or_neighbour_subregion(owned_a, owned_b):
            return True, "neighbouring region"
        return False, "out of air range"
    return False, "no border"
