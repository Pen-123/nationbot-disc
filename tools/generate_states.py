#!/usr/bin/env python3
"""Subdivide big countries into state-level provinces (DEV-ONLY).

Input: Natural Earth 10m admin-1 GeoJSON (download once):
  curl -L -o /tmp/admin1.geojson https://raw.githubusercontent.com/\
nvkelso/natural-earth-vector/master/geojson/\
ne_10m_admin_1_states_provinces.geojson
  python tools/generate_states.py /tmp/admin1.geojson

Outputs (committed):
  data/map_polygons.json      subdivided countries replaced by states
  data/provinces.json         {parent: {subregion, capital, states}}
  data/province_adjacency.json recomputed for every province
  province_areas.json         state areas merged in

State canonical name: "Bavaria (Germany)". Countries with hundreds
of admin-1 units are grouped by their Natural Earth `region`
(France/UK/Spain/Italy/Japan) or manual geographic regions
(Turkey). Everything else uses admin-1 units as-is.
"""
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# game parent -> (NE admin name, mode)  mode: units|region|turkey
SUBDIVIDE = {
    "Germany": ("Germany", "units"),
    "United States": ("United States of America", "units"),
    "Russia": ("Russia", "units"),
    "China": ("China", "units"),
    "India": ("India", "units"),
    "Brazil": ("Brazil", "units"),
    "Canada": ("Canada", "units"),
    "Australia": ("Australia", "units"),
    "France": ("France", "region"),
    "United Kingdom": ("United Kingdom", "region"),
    "Spain": ("Spain", "region"),
    "Italy": ("Italy", "region"),
    "Turkey": ("Turkey", "turkey"),
    "Iran": ("Iran", "units"),
    "Iraq": ("Iraq", "units"),
    "Egypt": ("Egypt", "units"),
    "Saudi Arabia": ("Saudi Arabia", "units"),
    "Poland": ("Poland", "units"),
    "Ukraine": ("Ukraine", "units"),
    "Austria": ("Austria", "units"),
    "Japan": ("Japan", "region"),
    "Mexico": ("Mexico", "units"),
    "Argentina": ("Argentina", "units"),
    "Indonesia": ("Indonesia", "units"),
    "Pakistan": ("Pakistan", "units"),
    "Kazakhstan": ("Kazakhstan", "units"),
}
CAPITALS = {
    "Germany": "Berlin", "United States": "Maryland",
    "Russia": "Moscow", "China": "Beijing", "India": "Delhi",
    "Brazil": "Brasília", "Canada": "Ontario",
    "Australia": "Australian Capital Territory",
    "France": "Île-de-France", "United Kingdom": "Greater London",
    "Spain": "Madrid", "Italy": "Lazio", "Turkey": "Central Anatolia",
    "Iran": "Tehran", "Iraq": "Baghdad", "Egypt": "Cairo",
    "Saudi Arabia": "Riyadh", "Poland": "Mazovia",
    "Ukraine": "Kyiv", "Austria": "Vienna", "Japan": "Kanto",
    "Mexico": "Mexico City", "Argentina": "Buenos Aires",
    "Indonesia": "Jakarta", "Pakistan": "Punjab",
    "Kazakhstan": "Astana",
}
RENAME = {
    "Bayern": "Bavaria", "Sachsen": "Saxony",
    "Niedersachsen": "Lower Saxony",
    "Nordrhein-Westfalen": "North Rhine-Westphalia",
    "Rheinland-Pfalz": "Rhineland-Palatinate", "Hessen": "Hesse",
    "Thüringen": "Thuringia", "Sachsen-Anhalt": "Saxony-Anhalt",
    "Mecklenburg-Vorpommern": "Mecklenburg",
    "Andalucía": "Andalusia", "Cataluña": "Catalonia",
    "Castilla y León": "Castile and León",
    "Castilla-La Mancha": "Castile-La Mancha",
    "Comunidad Valenciana": "Valencia",
    "País Vasco": "Basque Country", "Galicia": "Galicia",
    "Piemonte": "Piedmont", "Lombardia": "Lombardy",
    "Toscana": "Tuscany", "Sicilia": "Sicily", "Sardegna": "Sardinia",
    "Puglia": "Apulia", "Lazio": "Lazio", "Campania": "Campania",
    "Veneto": "Veneto", "Emilia-Romagna": "Emilia-Romagna",
    "Calabria": "Calabria", "Abruzzo": "Abruzzo",
    "Basilicata": "Basilicata", "Molise": "Molise",
    "Umbria": "Umbria", "Marche": "Marche", "Liguria": "Liguria",
    "Friuli-Venezia Giulia": "Friuli", "Trentino-Alto Adige": "Trentino",
    "Valle d'Aosta": "Aosta Valley",
    "Mazovian Voivodeship": "Mazovia",
    "Lesser Poland Voivodeship": "Lesser Poland",
    "Greater Poland Voivodeship": "Greater Poland",
    "Silesian Voivodeship": "Silesia",
    "Lower Silesian Voivodeship": "Lower Silesia",
    "Opole Voivodeship": "Opole",
    "Pomeranian Voivodeship": "Pomerania",
    "West Pomeranian Voivodeship": "West Pomerania",
    "Kuyavian-Pomeranian Voivodeship": "Kuyavia-Pomerania",
    "Warmian-Masurian Voivodeship": "Warmia-Masuria",
    "Podlaskie Voivodeship": "Podlaskie",
    "Lublin Voivodeship": "Lublin",
    "Subcarpathian Voivodeship": "Subcarpathia",
    "Holy Cross Voivodeship": "Holy Cross",
    "Łódź Voivodeship": "Łódź", "Lubusz Voivodeship": "Lubusz",
    "Mazowieckie": "Mazovia", "Małopolskie": "Lesser Poland",
    "Wielkopolskie": "Greater Poland", "Śląskie": "Silesia",
    "Dolnośląskie": "Lower Silesia", "Opolskie": "Opole",
    "Pomorskie": "Pomerania",
    "Zachodniopomorskie": "West Pomerania",
    "Kujawsko-Pomorskie": "Kuyavia-Pomerania",
    "Warmińsko-Mazurskie": "Warmia-Masuria",
    "Podlaskie": "Podlaskie", "Lubelskie": "Lublin",
    "Podkarpackie": "Subcarpathia", "Świętokrzyskie": "Holy Cross",
    "Łódzkie": "Łódź", "Lubuskie": "Lubusz",
    "Wien": "Vienna", "Niederösterreich": "Lower Austria",
    "Oberösterreich": "Upper Austria", "Steiermark": "Styria",
    "Kärnten": "Carinthia", "Salzburg": "Salzburg",
    "Tirol": "Tyrol", "Vorarlberg": "Vorarlberg",
    "Burgenland": "Burgenland",
    "Kiev": "Kyiv", "Kiev City": "Kyiv",
    "Free Hanseatic Bremen": "Bremen",
    "Mecklenburg-Western Pomerania": "Mecklenburg",
    "Bretagne": "Brittany", "Normandie": "Normandy",
    "Corse": "Corsica", "Eastern": "East",
    "South Western": "South West", "North Eastern": "North East",
    "East Wales": "Wales", "West Wales and the Valleys": "Wales",
    "Highlands and Islands": "Scotland",
    "Islas Baleares": "Balearic Islands",
    "Canary Is.": "Canary Islands",
}
DROP = {  # overseas / duplicate admin-1 units
    ("France", "Guyane française"), ("France", "Guadeloupe"),
    ("France", "Martinique"), ("France", "Mayotte"),
    ("France", "La Réunion"),
}


def turkey_region(lon, lat):
    if lon < 30.5:
        return "Marmara" if lat > 39.8 else "Aegean"
    if lon > 36.5:
        return "Eastern Anatolia" if lat >= 38.2 \
            else "Southeastern Anatolia"
    if lat > 40.8:
        return "Black Sea"
    return "Mediterranean" if lat < 37.8 else "Central Anatolia"


def _perp_dist(pt, a, b):
    if a == b:
        return math.hypot(pt[0] - a[0], pt[1] - a[1])
    t = max(0.0, min(1.0, ((pt[0] - a[0]) * (b[0] - a[0])
                           + (pt[1] - a[1]) * (b[1] - a[1]))
                     / ((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2)))
    return math.hypot(pt[0] - (a[0] + t * (b[0] - a[0])),
                      pt[1] - (a[1] + t * (b[1] - a[1])))


def simplify(ring, tol=0.055):
    """Douglas-Peucker on a closed ring (lon/lat degrees)."""
    pts = [(round(x, 2), round(y, 2)) for x, y in ring]
    # Drop consecutive duplicates.
    pts = [p for i, p in enumerate(pts) if i == 0 or p != pts[i - 1]]
    if len(pts) < 4:
        return pts
    keep = [False] * len(pts)
    keep[0] = keep[-1] = True
    stack = [(0, len(pts) - 1)]
    while stack:
        lo, hi = stack.pop()
        if hi - lo < 2:
            continue
        dists = [(_perp_dist(pts[i], pts[lo], pts[hi]), i)
                 for i in range(lo + 1, hi)]
        dist, idx = max(dists)
        if dist > tol:
            keep[idx] = True
            stack += [(lo, idx), (idx, hi)]
    out = [p for p, k in zip(pts, keep) if k]
    return out if len(out) >= 3 else pts[:3]


def rings_of(geometry):
    if geometry["type"] == "Polygon":
        polys = [geometry["coordinates"]]
    elif geometry["type"] == "MultiPolygon":
        polys = geometry["coordinates"]
    else:
        return []
    rings = []
    for poly in polys:
        if not poly:
            continue
        ring = simplify(poly[0])  # exterior only; holes ignored
        if len(ring) >= 3:
            rings.append(ring)
    # Keep the 6 largest rings (islands beyond that are noise here).
    def area(r):
        return abs(sum(r[i][0] * r[i - 1][1] - r[i - 1][0] * r[i][1]
                       for i in range(len(r)))) / 2
    rings.sort(key=area, reverse=True)
    return rings[:6]


def main(admin1_path):
    feats = json.load(open(admin1_path))["features"]
    by_admin = defaultdict(list)
    for f in feats:
        by_admin[f["properties"].get("admin")].append(f)

    polygons = json.load(open(ROOT / "data" / "map_polygons.json"))
    if any("(" in (c.get("name") or "") for c in polygons) \
            and "--force" not in sys.argv:
        sys.exit("data/map_polygons.json is already subdivided; "
                 "restore the pre-subdivision base first (or pass "
                 "--force if you know what you're doing).")
    subregion_of = {c["name"]: c.get("subregion") for c in polygons}
    kept = [c for c in polygons if c["name"] not in SUBDIVIDE]
    provinces = {}
    areas = {}
    if (ROOT / "province_areas.json").exists():
        areas = json.load(open(ROOT / "province_areas.json"))

    for parent, (ne_name, mode) in SUBDIVIDE.items():
        groups = defaultdict(lambda: {"rings": [], "area": 0.0})
        for f in by_admin.get(ne_name, []):
            props = f["properties"]
            raw = props.get("name_en") or props.get("name")
            if (parent, raw) in DROP or (parent, props.get("name")) in DROP:
                continue
            if mode == "region":
                name = props.get("region") or raw
            elif mode == "turkey":
                name = turkey_region(props.get("longitude") or 32,
                                     props.get("latitude") or 39)
            else:
                name = raw
            name = RENAME.get(name, name)
            if not name:
                continue
            groups[name]["rings"].extend(rings_of(f["geometry"]))
            groups[name]["area"] += props.get("area_sqkm") or 0
        states = []
        for name, data in sorted(groups.items()):
            if not data["rings"]:
                continue
            canon = f"{name} ({parent})"
            states.append(canon)
            kept.append({"name": canon,
                         "subregion": subregion_of.get(parent),
                         "parent": parent,
                         "polygons": [[list(p) for p in ring]
                                      for ring in data["rings"]]})
            if not data["area"]:
                deg2 = 0.0
                for ring in data["rings"]:
                    deg2 += abs(sum(
                        ring[i][0] * ring[i - 1][1]
                        - ring[i - 1][0] * ring[i][1]
                        for i in range(len(ring)))) / 2
                data["area"] = deg2 * 12300  # ~km2 per sq degree
            areas[canon] = round(data["area"])
        capital = CAPITALS.get(parent)
        provinces[parent] = {
            "subregion": subregion_of.get(parent),
            "capital": (f"{capital} ({parent})"
                        if f"{capital} ({parent})" in states
                        else states[0] if states else None),
            "states": states,
        }
        print(parent, len(states), "states")

    # Sort by rough area desc so small polygons draw on top.
    def poly_area(c):
        total = 0.0
        for ring in c["polygons"]:
            total += abs(sum(ring[i][0] * ring[i - 1][1]
                             - ring[i - 1][0] * ring[i][1]
                             for i in range(len(ring)))) / 2
        return total
    kept.sort(key=poly_area, reverse=True)
    (ROOT / "data" / "map_polygons.json").write_text(
        json.dumps(kept, separators=(",", ":")))
    (ROOT / "data" / "provinces.json").write_text(
        json.dumps(provinces, indent=1, ensure_ascii=False))
    (ROOT / "province_areas.json").write_text(
        json.dumps(areas, indent=1, ensure_ascii=False))

    # Adjacency: provinces whose vertices come within 0.18 degrees.
    grid = defaultdict(list)
    cell = 0.2
    for c in kept:
        seen = set()
        for ring in c["polygons"]:
            for x, y in ring:
                key = (int(x // cell), int(y // cell))
                if key not in seen:
                    grid[key].append(c["name"])
                    seen.add(key)
    adj = defaultdict(set)
    for (gx, gy), names in grid.items():
        near = set()
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                near.update(grid.get((gx + dx, gy + dy), []))
        for name in names:
            adj[name].update(near - {name})
    # The grid pass over-approximates (bbox cell sharing); refine by
    # actual vertex proximity for candidate pairs.
    verts = {}
    for c in kept:
        pts = []
        for ring in c["polygons"]:
            pts.extend(ring)
        verts[c["name"]] = pts
    refined = {}
    for name, candidates in adj.items():
        good = []
        mine = verts[name]
        for other in candidates:
            theirs = verts[other]
            # Sample to bound cost on huge polygons.
            step_a = max(1, len(mine) // 400)
            step_b = max(1, len(theirs) // 400)
            found = False
            for x, y in mine[::step_a]:
                for ox, oy in theirs[::step_b]:
                    if abs(x - ox) < 0.18 and abs(y - oy) < 0.18:
                        found = True
                        break
                if found:
                    break
            if found:
                good.append(other)
        refined[name] = sorted(good)
    def centroid(pts):
        return (sum(p[0] for p in pts) / len(pts),
                sum(p[1] for p in pts) / len(pts))
    def inside(pt, ring):
        x, y = pt
        hit = False
        for i in range(len(ring)):
            x1, y1 = ring[i - 1]
            x2, y2 = ring[i]
            if (y1 > y) != (y2 > y) and \
                    x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
                hit = not hit
        return hit
    rings_by_name = {c["name"]: c["polygons"] for c in kept}
    for name, neighbours in refined.items():
        if neighbours:
            continue
        pt = centroid(verts[name])
        for other, rings in rings_by_name.items():
            if other != name and any(inside(pt, r) for r in rings):
                refined[name] = [other]
                if name not in refined.get(other, []):
                    refined.setdefault(other, []).append(name)
                    refined[other].sort()
                break
    (ROOT / "data" / "province_adjacency.json").write_text(
        json.dumps(refined, separators=(",", ":")))
    total_states = sum(len(v["states"]) for v in provinces.values())
    print(f"{len(kept)} map polygons, {total_states} states in "
          f"{len(provinces)} subdivided countries")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/admin1.geojson")
