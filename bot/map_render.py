"""Lightweight world-map renderer (Pillow only).

The heavy geo work (geopandas/shapely, Natural Earth download, polygon
simplification) happens offline in tools/generate_geojson.py. The bot host
only loads the committed data/map_polygons.json once and draws polygons
with Pillow — no geopandas/matplotlib/numpy at runtime.
"""
import bisect
import colorsys
import hashlib
import json
import logging
import math
import os
import threading
from collections import OrderedDict
from functools import lru_cache
from io import BytesIO
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

logger = logging.getLogger(__name__)

DATA_PATH = Path(
    os.getenv(
        "MAP_POLYGONS_PATH",
        Path(__file__).resolve().parent.parent / "data" / "map_polygons.json",
    )
)

# matplotlib tab20 palette, hardcoded so we don't need matplotlib.
PALETTE = [
    (31, 119, 180), (174, 199, 232), (255, 127, 14), (255, 187, 120),
    (44, 160, 44), (152, 223, 138), (214, 39, 40), (255, 152, 150),
    (148, 103, 189), (197, 176, 213), (140, 86, 75), (196, 156, 148),
    (227, 119, 194), (247, 182, 210), (127, 127, 127), (199, 199, 199),
    (188, 189, 34), (219, 219, 141), (23, 190, 207), (158, 218, 229),
]
# HOI4 palette (2026-12-28): deep slate-teal sea, parchment
# unowned land, dark state borders, brass-on-dark UI chrome.
OCEAN = (49, 74, 92)        # HOI4 sea tint
UNOWNED = (171, 166, 151)   # parchment grey
BORDER = (74, 70, 60)       # dark state border
HOI4_PANEL = (30, 34, 30)   # top bar / legend panel
HOI4_BRASS = (216, 183, 106)

WIDTH, HEIGHT = 1600, 1000
TITLE_H = 58
LON_MIN, LON_MAX = -180.0, 180.0
LAT_MIN, LAT_MAX = -60.0, 85.0

_polygons = None
_projected = None  # [(name, [(points, tiny_centroid_or_None), ...])]
_polygons_lock = threading.Lock()
# id(points) of every projected ring, plus its precomputed
# (bbox, area). Projected rings live for the process lifetime, so
# their ids are stable cache keys; rings built by other callers
# (war_preview theatre coords) are NOT in this set and are never
# cached by identity (a freed list's id could be reused).
_projected_ring_ids = set()
_ring_meta = {}  # id(points) -> (bbox, area)
_base_images = {}  # region key (None=world) -> ocean+graticule image
_region_projected_cache = {}  # region key -> [(name, [(points, centroid)])]


class _BoundedCache:
    """Thread-safe bounded LRU with hit/miss counters.

    Ownership changes on every attack, so a whole-render signature
    cache almost always misses; the expensive pieces (label
    geometry, landmass clusters, flag paint) are instead cached
    per nation, keyed by that nation's exact ring set — an attack
    only invalidates the two nations whose land changed."""

    def __init__(self, maxsize, max_weight=None, weight_fn=None):
        self.maxsize = maxsize
        self.max_weight = max_weight
        self._weight_fn = weight_fn or (lambda _v: 1)
        self._weights = {}
        self._total_weight = 0
        self._data = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key):
        with self._lock:
            try:
                value = self._data[key]
            except KeyError:
                self.misses += 1
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return value

    def put(self, key, value):
        with self._lock:
            if key in self._data:
                self._total_weight -= self._weights.pop(key, 0)
            self._data[key] = value
            self._data.move_to_end(key)
            weight = self._weight_fn(value)
            self._weights[key] = weight
            self._total_weight += weight
            while len(self._data) > self.maxsize or (
                    self.max_weight is not None
                    and self._total_weight > self.max_weight
                    and len(self._data) > 1):
                old_key, _old = self._data.popitem(last=False)
                self._total_weight -= self._weights.pop(old_key, 0)

    def clear(self):
        with self._lock:
            self._data.clear()
            self._weights.clear()
            self._total_weight = 0
            self.hits = self.misses = 0

    def stats(self):
        with self._lock:
            return {"hits": self.hits, "misses": self.misses,
                    "size": len(self._data)}


_cluster_cache = _BoundedCache(256)
_label_cache = _BoundedCache(256)
_flag_cache = _BoundedCache(128)
# Image caches also carry a pixel budget (~16-24MB of rasters).
_flag_paint_cache = _BoundedCache(
    96, max_weight=6_000_000,
    weight_fn=lambda v: v[0].width * v[0].height)
_expand_cache = _BoundedCache(512)
_label_layer_cache = _BoundedCache(
    128, max_weight=4_000_000,
    weight_fn=lambda v: 1 if v is False else v.width * v.height)
_auto_color_cache = _BoundedCache(512)

_CACHES = {
    "clusters": _cluster_cache,
    "labels": _label_cache,
    "flags": _flag_cache,
    "flag_paint": _flag_paint_cache,
    "expand": _expand_cache,
    "label_layers": _label_layer_cache,
    "auto_colors": _auto_color_cache,
}


def cache_stats():
    """Per-cache {hits, misses, size} (tests / perf debugging)."""
    return {name: cache.stats() for name, cache in _CACHES.items()}


def _clear_caches():
    for cache in _CACHES.values():
        cache.clear()


def _rings_key(rings):
    """Cache key for a ring list, or None if not cacheable.

    Only projected rings (process-lifetime, stable ids) qualify,
    and every ring must be one; the key is the ordered tuple of
    ids because cluster/label output can depend on ring order."""
    rings = [r for r in (rings or []) if r and len(r) >= 3]
    if not rings:
        return None
    key = tuple(id(r) for r in rings)
    if any(k not in _projected_ring_ids for k in key):
        return None
    return key


def _load_polygons():
    """Load data/map_polygons.json once; return [] if it's missing/broken."""
    global _polygons
    if _polygons is not None:
        return _polygons
    with _polygons_lock:
        if _polygons is None:
            try:
                with open(DATA_PATH) as f:
                    _polygons = json.load(f)
                logger.info("Loaded %d map countries from %s", len(_polygons), DATA_PATH)
            except Exception as e:
                logger.error("Map data unavailable (%s): %s", DATA_PATH, e)
                _polygons = []
    return _polygons


def map_data_available() -> bool:
    return bool(_load_polygons())


def _load_projected():
    """Polygons pre-projected to pixel points, computed once.

    render_map_png used to re-project all ~9k lon/lat points (and
    recompute each ring's bbox for the tiny-country dot) on every
    render. The projection is a pure function of the committed
    data file, so it is cached alongside it: each ring becomes
    (points, centroid) where centroid is set only for rings too
    small to see (<3px both ways), matching the old dot rule.
    """
    global _projected
    if _projected is not None:
        return _projected
    countries = _load_polygons()
    with _polygons_lock:
        if _projected is None:
            projected = []
            for country in countries:
                rings = []
                for ring in country["polygons"]:
                    points = [_project(lon, lat) for lon, lat in ring]
                    if len(points) < 3:
                        continue
                    xs = [pt[0] for pt in points]
                    ys = [pt[1] for pt in points]
                    centroid = None
                    if max(xs) - min(xs) < 3 and max(ys) - min(ys) < 3:
                        centroid = (sum(xs) / len(xs), sum(ys) / len(ys))
                    rings.append((points, centroid))
                    _projected_ring_ids.add(id(points))
                    _ring_meta[id(points)] = (
                        (min(xs), min(ys), max(xs), max(ys)),
                        _ring_area(points))
                projected.append((country["name"], rings))
            _projected = projected
    return _projected


@lru_cache(maxsize=64)
def _font(size):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:  # very old Pillow
        return ImageFont.load_default()


@lru_cache(maxsize=512)
def _darker(color):
    r, g, b = (channel / 255 for channel in color)
    h, s, v = colorsys.rgb_to_hsv(r, g, b)
    r, g, b = colorsys.hsv_to_rgb(h, min(1, s * 1.15), max(0.15, v * 0.62))
    return (int(r * 255), int(g * 255), int(b * 255))


def _normalize(name):
    return str(name or "").strip().casefold()


def _project(lon, lat):
    x = (lon - LON_MIN) / (LON_MAX - LON_MIN) * WIDTH
    y = TITLE_H + (LAT_MAX - lat) / (LAT_MAX - LAT_MIN) * (HEIGHT - TITLE_H)
    return (x, y)


def _base_layer(region=None):
    """Ocean + graticule, built once per region; draw on a copy.

    Provinces are still drawn in file order on top (small on top),
    so enclaves/unowned islands layer exactly as before — caching
    unowned land in the base would let a big owned neighbour paint
    over a small unowned enclave drawn after it."""
    if region not in _base_images:
        with _polygons_lock:
            if region not in _base_images:
                image = Image.new("RGB", (WIDTH, HEIGHT), OCEAN)
                draw = ImageDraw.Draw(image, "RGBA")
                if region is None:
                    lons = range(-180, 181, 30)
                    lats = range(-60, 86, 30)
                    project = _project
                else:
                    _disp, lon0, lon1, lat0, lat1 = MAP_REGIONS[region]
                    step = 10 if max(lon1 - lon0, lat1 - lat0) <= 90 else 20
                    lons = range(int(math.ceil(lon0 / step)) * step,
                                 int(lon1) + 1, step)
                    lats = range(int(math.ceil(lat0 / step)) * step,
                                 int(lat1) + 1, step)
                    project = _region_transform(region)
                for lon in lons:
                    x, _ = project(lon, 0)
                    if 0 <= x <= WIDTH:
                        draw.line([(x, 0), (x, HEIGHT)],
                                  fill=(255, 255, 255, 45), width=1)
                for lat in lats:
                    _, y = project(0, lat)
                    if 0 <= y <= HEIGHT:
                        draw.line([(0, y), (WIDTH, y)],
                                  fill=(255, 255, 255, 45), width=1)
                _base_images[region] = image
    return _base_images[region].copy()


def _ring_area(points):
    return abs(sum(
        points[i][0] * points[(i + 1) % len(points)][1]
        - points[(i + 1) % len(points)][0] * points[i][1]
        for i in range(len(points)))) / 2.0


def landmass_clusters(rings, gap=1.8):
    """Cached wrapper around _landmass_clusters (projected rings
    only; see _rings_key). Returns fresh lists so callers cannot
    mutate the cached entry."""
    key = _rings_key(rings)
    if key is not None:
        cached = _cluster_cache.get((key, gap))
        if cached is not None:
            return [(bbox, list(group), area)
                    for bbox, group, area in cached]
    result = _landmass_clusters(rings, gap)
    if key is not None:
        _cluster_cache.put((key, gap), result)
        return [(bbox, list(group), area)
                for bbox, group, area in result]
    return result


def _landmass_clusters(rings, gap=1.8):
    """Group rings into CONTIGUOUS landmasses, largest first.

    Two rings join only when their actual polygons touch or come
    within `gap` px (a narrow strait) — never merely because their
    bounding boxes overlap. That distinction is the whole point:
    Ottoman Libya and Anatolia have overlapping bboxes (Egypt sits
    between them), and bbox clustering stretched one flag / one
    label axis across Egypt. With true adjacency, Libya, Anatolia
    and the Hijaz are separate landmasses, Castile's Sardinia is
    separate from Spain, Britain separate from Ireland, and each
    British landmass (Canada/India/Australia/...) stands alone.
    Returns [(bbox, [rings], polygon_area), ...] sorted by area."""
    rings = [r for r in (rings or []) if r and len(r) >= 3]
    if not rings:
        return []
    parent = list(range(len(rings)))

    def find(a):
        while parent[a] != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    def union(a, b):
        a, b = find(a), find(b)
        if a != b:
            parent[a] = b

    # Vertex-proximity union via a spatial grid: adjacent provinces
    # share border vertices (or near-identical simplified ones).
    cell = max(float(gap), 1.0)
    grid = {}
    for i, ring in enumerate(rings):
        for x, y in ring:
            gx, gy = int(x // cell), int(y // cell)
            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    for j, qx, qy in grid.get((gx + dx, gy + dy), ()):
                        if j != i and (x - qx) ** 2 + (y - qy) ** 2 \
                                <= gap * gap:
                            union(i, j)
            grid.setdefault((gx, gy), []).append((i, x, y))
    groups = {}
    for i, ring in enumerate(rings):
        groups.setdefault(find(i), []).append(ring)
    out = []
    for group in groups.values():
        metas = [_ring_meta.get(id(r)) for r in group]
        if all(metas):  # projected rings: bbox/area precomputed
            out.append(((min(m[0][0] for m in metas),
                         min(m[0][1] for m in metas),
                         max(m[0][2] for m in metas),
                         max(m[0][3] for m in metas)),
                        group, sum(m[1] for m in metas)))
        else:
            xs = [p[0] for r in group for p in r]
            ys = [p[1] for r in group for p in r]
            out.append(((min(xs), min(ys), max(xs), max(ys)), group,
                        sum(_ring_area(r) for r in group)))
    out.sort(key=lambda t: -t[2])
    return out


def _flag_clusters(rings, gap=1.8):
    """Back-compat wrapper: [(bbox, rings)] per contiguous landmass."""
    return [(bbox, group)
            for bbox, group, _area in landmass_clusters(rings, gap)]


# Below this a stretched flag is mush; keep the solid colour instead
# (the legend chip still shows that nation's flag).
FLAG_MIN_W, FLAG_MIN_H = 30, 20


def _paint_flags(image, owned_rings, flags, colors):
    """Paint ONE flag per contiguous landmass, fitted to that
    landmass's bbox and masked by its polygons — never one flag
    spanning sea or another nation (Ottoman crescent over Libya
    AND Anatolia separately, not smeared across Egypt)."""
    painted = set()
    def _ring_area(rings):
        return sum(abs((max(x for x, _ in r) - min(x for x, _ in r))
                       * (max(y for _, y in r) - min(y for _, y in r)))
                   for r in rings if r)
    for map_id, rings in sorted(
            owned_rings.items(),
            key=lambda kv: -_ring_area(kv[1])):
        flag = flags.get(map_id)
        if flag is None or not rings:
            continue
        flag_digest = hashlib.sha1(
            flag.convert("RGB").tobytes()).digest()
        for (x0, y0, x1, y1), cluster, _area in landmass_clusters(rings):
            w, h = int(round(x1 - x0)), int(round(y1 - y0))
            if w < FLAG_MIN_W or h < FLAG_MIN_H:
                continue  # tiny chunk: solid colour fallback
            ix, iy = int(round(x0)), int(round(y0))
            # Cache the stretched flag + landmass mask: both are a
            # pure function of (cluster rings, flag pixels, size).
            key = _rings_key(cluster)
            cache_key = None
            if key is not None:
                cache_key = (key, w, h, flag.size, flag_digest)
                hit = _flag_paint_cache.get(cache_key)
                if hit is not None:
                    stretched, mask = hit
                    image.paste(stretched, (ix, iy), mask)
                    painted.add(map_id)
                    continue
            mask = Image.new("L", (w, h), 0)
            mdraw = ImageDraw.Draw(mask)
            for points in cluster:
                mdraw.polygon([(px - ix, py - iy) for px, py in points],
                              fill=255)
            stretched = flag.convert("RGB").resize((w, h), Image.LANCZOS)
            if cache_key is not None:
                _flag_paint_cache.put(cache_key, (stretched, mask))
            image.paste(stretched, (ix, iy), mask)
            painted.add(map_id)
    return painted


def _landmass_mask(bbox, rings):
    """Raster mask of one landmass (crop-local), for label runs."""
    x0, y0, x1, y1 = bbox
    w = max(1, int(math.ceil(x1 - x0)) + 2)
    h = max(1, int(math.ceil(y1 - y0)) + 2)
    mask = Image.new("L", (w, h), 0)
    draw = ImageDraw.Draw(mask)
    for points in rings:
        draw.polygon([(px - x0 + 1, py - y0 + 1) for px, py in points],
                     fill=255)
    return mask


def _label_run(bbox, rings, name_len):
    """Best verified-inside label segment for ONE landmass.

    Rasterises the landmass, then for a few candidate angles
    (principal axis, horizontal, PCA±20°) finds the longest run of
    inside pixels along a straight line, with the land thickness
    across that run. The returned centreline is sampled back
    against the mask and shrunk until every centreline sample is
    inside own land — the label path can never cross another
    nation or the sea. Returns geometry dict or None."""
    mask = _landmass_mask(bbox, rings)
    px = mask.load()
    mw, mh = mask.size
    step = max(2, round((mw * mh) ** 0.5 / 200))
    inside = [(x + bbox[0] - 1, y + bbox[1] - 1)
              for y in range(0, mh, step) for x in range(0, mw, step)
              if px[x, y]]
    if len(inside) < 12:
        return None
    # Principal axis over inside pixels (area-weighted, not vertices).
    cx = sum(p[0] for p in inside) / len(inside)
    cy = sum(p[1] for p in inside) / len(inside)
    sxx = sum((p[0] - cx) ** 2 for p in inside) / len(inside)
    syy = sum((p[1] - cy) ** 2 for p in inside) / len(inside)
    sxy = sum((p[0] - cx) * (p[1] - cy) for p in inside) / len(inside)
    pca = 0.5 * math.atan2(2 * sxy, sxx - syy)

    def variance(a):
        ca, sa = math.cos(a), math.sin(a)
        return sxx * ca * ca + 2 * sxy * ca * sa + syy * sa * sa
    if variance(pca + math.pi / 2) > variance(pca):
        pca += math.pi / 2
    candidates = []
    for ang in [pca, 0.0] + [math.radians(d)
                             for d in range(-75, 76, 15)]:
        while ang > math.pi / 2:
            ang -= math.pi
        while ang < -math.pi / 2:
            ang += math.pi
        if abs(ang) > math.radians(86):
            continue
        if all(abs(ang - c) > 0.06 for c in candidates):
            candidates.append(ang)

    def inside_at(x, y):
        ix, iy = int(round(x - bbox[0] + 1)), int(round(y - bbox[1] + 1))
        return 0 <= ix < mw and 0 <= iy < mh and bool(px[ix, iy])

    found = []
    bin_w = 4.0
    for angle in candidates:
        ca, sa = math.cos(angle), math.sin(angle)
        bins = {}
        for x, y in inside:
            along = (x - cx) * ca + (y - cy) * sa
            across = -(x - cx) * sa + (y - cy) * ca
            bins.setdefault(int(math.floor(across / bin_w)),
                            []).append(along)
        for b in bins:
            bins[b].sort()
        for b, alongs in bins.items():
            # Longest consecutive run (allow one sampled gap).
            run_start = prev = alongs[0]
            runs = []
            for a in alongs[1:]:
                if a - prev > step * 2.6:
                    runs.append((run_start, prev))
                    run_start = a
                prev = a
            runs.append((run_start, prev))
            for a0, a1 in runs:
                length = a1 - a0
                if length < 38:
                    continue
                # Land thickness across the run's central stretch.
                lo, hi = a0 + length * 0.2, a1 - length * 0.2
                need = max(2, int((hi - lo) / step * 0.55))
                thick = [b]
                for d in (1, -1):
                    bb = b + d
                    # bins[bb] is sorted: bisect count, not a linear
                    # scan (this was ~65% of the whole render).
                    while bb in bins and (
                            bisect.bisect_right(bins[bb], hi)
                            - bisect.bisect_left(bins[bb], lo)) >= need:
                        thick.append(bb)
                        bb += d
                width = (max(thick) - min(thick) + 1) * bin_w
                across_mid = (b + 0.5) * bin_w  # stay on the run line
                if width < 8:
                    continue
                # Long names can stack on two lines, so effective
                # length demand is roughly half the name.
                eff_len = min(name_len, name_len // 2 + 2)
                font_est = min(34.0, width * 0.62,
                               length / max(1.0, eff_len * 0.62))
                score = ((length * 1.6 + min(width, 48.0))
                         * (1 - 0.12 * abs(math.sin(angle))))
                if True:
                    mid = (a0 + a1) / 2
                    found.append((score, {
                        "cx": cx + mid * ca - across_mid * sa,
                        "cy": cy + mid * sa + across_mid * ca,
                        "angle_deg": math.degrees(angle),
                        "length": length * 0.94,
                        "width": width,
                        "_font": font_est,
                    }))
    if not found:
        return None
    found.sort(key=lambda t: -t[0])
    # Verify top candidates; keep the best whose centreline
    # actually stays inside (some diagonal runs cross notches).
    best = None
    seen = []
    for _score, cand in found:
        key = (round(cand["cx"] / 14), round(cand["cy"] / 14),
               round(cand["angle_deg"] / 14))
        if key in seen:
            continue
        seen.append(key)
        if len(seen) > 16:
            break
        geom = dict(cand)
        # Verify: label centreline sampled every 3px must ALL be
        # inside this landmass; shrink until true. (Glyph edges
        # may kiss a border on small land; the path itself — the
        # thing that crossed Egypt — never leaves own land.)
        angle = math.radians(geom["angle_deg"])
        ca, sa = math.cos(angle), math.sin(angle)
        verified = False
        for _ in range(10):
            ok = True
            n = max(2, int(geom["length"] / 3))
            for i in range(n + 1):
                t = -geom["length"] / 2 + geom["length"] * i / n
                if not inside_at(geom["cx"] + t * ca,
                                 geom["cy"] + t * sa):
                    ok = False
                    break
            if ok:
                verified = True
                break
            geom["length"] *= 0.85
        if not verified or geom["length"] < 34:
            continue
        score = (geom["length"] * 1.6 + min(geom["width"], 48.0)) * \
            (1 - 0.12 * abs(math.sin(angle)))
        if best is None or score > best[0]:
            best = (score, geom)
    return best[1] if best else None


def label_geometries(rings, name=None, max_labels=3):
    """Verified label geometry per contiguous landmass, largest
    landmass first. Extra landmasses only when substantial
    (>=22% of the largest) so empires get Canada/India/Australia
    labels but not a label on every island scrap.

    Cached per (ring set, name length, max_labels) for projected
    rings: geometry depends only on the rings and the name length
    (font estimate), so a nation whose land did not change reuses
    its verified label segments across renders. Copies are
    returned so callers cannot mutate the cached dicts."""
    name_len = max(4, len(str(name or "").strip()) or 10)
    key = _rings_key(rings)
    cache_key = (key, name_len, max_labels) if key is not None else None
    if cache_key is not None:
        cached = _label_cache.get(cache_key)
        if cached is not None:
            return [dict(g) for g in cached]
    result = _label_geometries(rings, name_len, max_labels)
    if cache_key is not None:
        _label_cache.put(cache_key, result)
        return [dict(g) for g in result]
    return result


def _label_geometries(rings, name_len, max_labels):
    landmasses = landmass_clusters(rings)
    landmasses = landmass_clusters(rings)
    if not landmasses:
        return []
    largest = landmasses[0][2] or 1.0
    out = []
    for bbox, group, area in landmasses:
        if out and area < 0.22 * largest:
            break
        if len(out) >= max_labels:
            break
        geom = _label_run(bbox, group, name_len)
        if geom is not None:
            geom["area"] = area
            out.append(geom)
    return out


def label_geometry(rings, name=None):
    """Primary (largest-landmass) verified label geometry or None.
    Angle in [-90, 90] so text never reads upside down."""
    geoms = label_geometries(rings, name=name, max_labels=1)
    return geoms[0] if geoms else None


def _draw_hoi4_label(image, name, geom):
    """Uppercase name along the verified inside-land segment.

    Single line stretched (letter-spacing) when it fits; long
    names on small land stack on two balanced lines instead of
    spilling over neighbours. Hidden when neither fits readably."""
    label = str(name or "").strip().upper()[:32]
    if not label or geom is None:
        return False
    length, width = geom["length"], geom["width"]
    if length < 36 or width < 10:
        return False
    # The fitted/rotated text layer is a pure function of
    # (label, length, width, angle); cache it (False = doesn't fit).
    layer_key = (label, length, width, geom["angle_deg"])
    rotated = _label_layer_cache.get(layer_key)
    if rotated is not None:
        if rotated is False:
            return False
        image.paste(rotated,
                    (int(geom["cx"] - rotated.width / 2),
                     int(geom["cy"] - rotated.height / 2)), rotated)
        return True
    probe = ImageDraw.Draw(image)

    def fit(lines, max_size):
        size = int(max_size)
        while size >= 9:
            font = _font(size)
            if max(probe.textlength(t, font=font) for t in lines) \
                    <= length * 0.98:
                return size, font
            size -= 1
        return None, None

    # Try 1/2/3 balanced lines; prefer fewer lines unless stacking
    # buys a much more readable size (KINGDOM / OF / CASTILE).
    words = label.replace("-", "- ").split()
    options = []
    for n_lines in (1, 2, 3):
        if n_lines > len(words):
            break
        if n_lines == 1:
            cand = [label]
        else:
            # Balanced contiguous word groups.
            cand, start = [], 0
            for li in range(n_lines):
                remaining = len(words) - start
                take = max(1, round(remaining / (n_lines - li)))
                cand.append(" ".join(words[start:start + take]))
                start += take
        cap = min(40, width * (0.62, 0.46, 0.34)[n_lines - 1])
        cand_size, cand_font = fit(cand, cap)
        if cand_size is not None:
            options.append((cand_size - (n_lines - 1) * 2.5,
                            cand, cand_size, cand_font))
    if not options:
        _label_layer_cache.put(layer_key, False)
        return False
    _score, lines, size, font = max(options, key=lambda t: t[0])
    naturals = [probe.textlength(t, font=font) for t in lines]
    target = min(length * 0.94, max(naturals) * 1.9)
    pad = size
    layer_w = int(target + pad * 2 + 4)
    line_h = size * 1.18
    layer_h = int(line_h * len(lines) + size * 0.9)
    layer = Image.new("RGBA", (layer_w, layer_h), (0, 0, 0, 0))
    ldraw = ImageDraw.Draw(layer)
    for li, text in enumerate(lines):
        natural = naturals[li]
        tracking = max(0.0, (target - natural)
                       / max(1, len(text) - 1)) if len(lines) == 1 \
            else max(0.0, min(3.0, (target - natural)
                              / max(1, len(text) - 1)))
        x = (layer_w - (natural + tracking * (len(text) - 1))) / 2
        y = layer_h / 2 + (li - (len(lines) - 1) / 2) * line_h
        for ch in text:
            for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1)):
                ldraw.text((x + dx, y + dy), ch,
                           fill=(18, 22, 28, 235), font=font, anchor="lm")
            ldraw.text((x, y), ch, fill=(255, 255, 255, 242),
                       font=font, anchor="lm")
            x += ldraw.textlength(ch, font=font) + tracking
    rotated = layer.rotate(-geom["angle_deg"], expand=True,
                           resample=Image.BICUBIC)
    _label_layer_cache.put(layer_key, rotated)
    image.paste(rotated,
                (int(geom["cx"] - rotated.width / 2),
                 int(geom["cy"] - rotated.height / 2)), rotated)
    return True

MAP_MODES = ("colors", "flags", "pact")


def normalize_map_mode(mode):
    """'flags'/'flag' -> 'flags'; 'colors'/'color'/'colour' -> 'colors';
    anything else (incl. None) -> None so callers can hint usage."""
    text = str(mode or "").strip().casefold()
    if text in ("flags", "flag"):
        return "flags"
    if text in ("colors", "color", "colour", "colours"):
        return "colors"
    if text in ("pact", "pacts", "faction", "factions"):
        return "pact"
    return None


# Zoomed regions for `.map europe` etc:
# key -> (display name, lon_min, lon_max, lat_min, lat_max).
# lon_max may exceed 180 (Oceania crosses the antimeridian; rings
# west of it are shifted +360 so Fiji/NZ stay in frame).
MAP_REGIONS = {
    "europe": ("Europe", -25.0, 50.0, 34.0, 72.0),
    "africa": ("Africa", -20.0, 52.0, -36.0, 38.0),
    "north_america": ("North America", -170.0, -28.0, 5.0, 85.0),
    "south_america": ("South America", -86.0, -30.0, -57.0, 14.0),
    "asia": ("Asia", 42.0, 180.0, -11.0, 78.0),
    "middle_east": ("Middle East", 24.0, 66.0, 11.0, 44.0),
    "oceania": ("Oceania", 108.0, 205.0, -50.0, 6.0),
}

_REGION_ALIASES = {
    "europe": "europe", "eu": "europe",
    "africa": "africa",
    "north america": "north_america", "n america": "north_america",
    "namerica": "north_america", "na": "north_america",
    "south america": "south_america", "s america": "south_america",
    "samerica": "south_america", "sa": "south_america",
    "asia": "asia",
    "middle east": "middle_east", "mideast": "middle_east",
    "me": "middle_east",
    "oceania": "oceania", "pacific": "oceania",
    "australia": "oceania",
    "world": None, "global": None, "all": None,
}


def normalize_map_region(region):
    """Canonical region key, or None for world/unknown/empty.

    Accepts 'north america', 'north-america', 'north_america',
    'NA', 'middle east', 'eu', ... Use is_map_region() to tell an
    explicit 'world' apart from junk input."""
    text = str(region or "").strip().casefold() \
        .replace("-", " ").replace("_", " ")
    text = " ".join(text.split())
    if not text:
        return None
    return _REGION_ALIASES.get(text)


def is_map_region(region):
    """True if the text names a region (or explicitly the world)."""
    text = str(region or "").strip().casefold() \
        .replace("-", " ").replace("_", " ")
    return " ".join(text.split()) in _REGION_ALIASES


def _region_transform(region):
    """lon/lat -> canvas px for a zoomed region.

    Fits the bbox into the plot area preserving shape (longitude
    degrees scaled by cos(mid-latitude), like a real map), centred
    with ocean filling the slack on the short axis."""
    _disp, lon0, lon1, lat0, lat1 = MAP_REGIONS[region]
    cos_lat = max(0.2, math.cos(math.radians((lat0 + lat1) / 2)))
    scale = min(WIDTH / ((lon1 - lon0) * cos_lat),
                (HEIGHT - TITLE_H) / (lat1 - lat0))
    cx, cy = (lon0 + lon1) / 2, (lat0 + lat1) / 2

    def project(lon, lat):
        return (WIDTH / 2 + (lon - cx) * cos_lat * scale,
                TITLE_H + (HEIGHT - TITLE_H) / 2 - (lat - cy) * scale)
    return project


def _clip_ring(points, x0, y0, x1, y1):
    """Sutherland-Hodgman clip of a polygon to the canvas plot rect,
    so a nation extending past the viewport (Russia in Europe view)
    gets its label/flag fitted to the VISIBLE part, not centred
    off-screen."""
    def clip(poly, inside, intersect):
        if not poly:
            return poly
        out = []
        prev = poly[-1]
        prev_in = inside(prev)
        for cur in poly:
            cur_in = inside(cur)
            if cur_in:
                if not prev_in:
                    out.append(intersect(prev, cur))
                out.append(cur)
            elif prev_in:
                out.append(intersect(prev, cur))
            prev, prev_in = cur, cur_in
        return out

    def ix(a, b, x):
        t = (x - a[0]) / (b[0] - a[0]) if b[0] != a[0] else 0.0
        return (x, a[1] + t * (b[1] - a[1]))

    def iy(a, b, y):
        t = (y - a[1]) / (b[1] - a[1]) if b[1] != a[1] else 0.0
        return (a[0] + t * (b[0] - a[0]), y)

    poly = clip(points, lambda p: p[0] >= x0, lambda a, b: ix(a, b, x0))
    poly = clip(poly, lambda p: p[0] <= x1, lambda a, b: ix(a, b, x1))
    poly = clip(poly, lambda p: p[1] >= y0, lambda a, b: iy(a, b, y0))
    poly = clip(poly, lambda p: p[1] <= y1, lambda a, b: iy(a, b, y1))
    return poly


def _load_region_projected(region):
    """Region-zoomed, viewport-clipped rings, built once per region
    and registered as projected rings (stable ids -> all the
    label/cluster/flag caches work for region renders too).
    Countries with no visible land are dropped entirely."""
    if region in _region_projected_cache:
        return _region_projected_cache[region]
    countries = _load_polygons()
    _disp, lon0, lon1, lat0, lat1 = MAP_REGIONS[region]
    project = _region_transform(region)
    # Clip to the region bbox rect (not the whole canvas): the
    # aspect-fit slack on the short axis stays ocean, so Africa
    # view doesn't show Brazil/India in the margins.
    clip_x0, clip_y0 = project(lon0, lat1)
    clip_x1, clip_y1 = project(lon1, lat0)
    clip_x0, clip_y0 = max(0, clip_x0), max(TITLE_H, clip_y0)
    clip_x1, clip_y1 = min(WIDTH, clip_x1), min(HEIGHT, clip_y1)
    with _polygons_lock:
        if region not in _region_projected_cache:
            projected = []
            for country in countries:
                rings = []
                for ring in country["polygons"]:
                    if len(ring) < 3:
                        continue
                    # Antimeridian: shift a whole ring +360 when
                    # that puts its centre inside the region
                    # (Oceania's Fiji/Samoa), never tear a ring.
                    mean_lon = sum(p[0] for p in ring) / len(ring)
                    shift = 0.0
                    if not lon0 <= mean_lon <= lon1 \
                            and lon0 <= mean_lon + 360 <= lon1:
                        shift = 360.0
                    points = [project(lon + shift, lat)
                              for lon, lat in ring]
                    points = _clip_ring(points, clip_x0, clip_y0,
                                        clip_x1, clip_y1)
                    if len(points) < 3:
                        continue
                    xs = [pt[0] for pt in points]
                    ys = [pt[1] for pt in points]
                    if max(xs) - min(xs) < 0.5 and max(ys) - min(ys) < 0.5:
                        continue  # sub-pixel sliver at the edge
                    centroid = None
                    if max(xs) - min(xs) < 3 and max(ys) - min(ys) < 3:
                        centroid = (sum(xs) / len(xs), sum(ys) / len(ys))
                    rings.append((points, centroid))
                    _projected_ring_ids.add(id(points))
                    _ring_meta[id(points)] = (
                        (min(xs), min(ys), max(xs), max(ys)),
                        _ring_area(points))
                if rings:
                    projected.append((country["name"], rings))
            _region_projected_cache[region] = projected
    return _region_projected_cache[region]


_outline_cache = _BoundedCache(
    64, max_weight=24_000_000,
    weight_fn=lambda v: v[1].width * v[1].height)
_CACHES["outlines"] = _outline_cache


def _draw_nation_outlines(image, outline_groups):
    """Province-lines OFF: one outline per nation/pact/unowned
    landmass group instead of every province border.

    Raster edge of the group's filled mask (mask minus eroded
    mask) in its bbox crop — internal province borders vanish,
    coastlines and nation borders stay. Edge masks are cached by
    ring set, so toggling lines on/off is a paste, not a redraw."""
    from PIL import ImageChops, ImageFilter
    for rings, color in outline_groups.values():
        if not rings:
            continue
        key = _rings_key(rings)
        hit = _outline_cache.get(key) if key is not None else None
        if hit is not None:
            (ix, iy), edge = hit
        else:
            metas = [_ring_meta.get(id(r)) for r in rings]
            if all(metas):
                x0 = min(m[0][0] for m in metas)
                y0 = min(m[0][1] for m in metas)
                x1 = max(m[0][2] for m in metas)
                y1 = max(m[0][3] for m in metas)
            else:
                xs = [p[0] for r in rings for p in r]
                ys = [p[1] for r in rings for p in r]
                x0, y0, x1, y1 = min(xs), min(ys), max(xs), max(ys)
            ix, iy = int(math.floor(x0)) - 2, int(math.floor(y0)) - 2
            w = int(math.ceil(x1)) - ix + 3
            h = int(math.ceil(y1)) - iy + 3
            if w <= 0 or h <= 0:
                continue
            mask = Image.new("L", (w, h), 0)
            mdraw = ImageDraw.Draw(mask)
            for points in rings:
                mdraw.polygon([(px - ix, py - iy) for px, py in points],
                              fill=255)
            edge = ImageChops.subtract(
                mask, mask.filter(ImageFilter.MinFilter(3)))
            if key is not None:
                _outline_cache.put(key, ((ix, iy), edge))
        image.paste(color, (ix, iy, ix + edge.width, iy + edge.height),
                    edge)


def _star_points(cx, cy, r):
    pts = []
    for i in range(10):
        ang = -math.pi / 2 + i * math.pi / 5
        rad = r if i % 2 == 0 else r * 0.45
        pts.append((cx + rad * math.cos(ang),
                    cy + rad * math.sin(ang)))
    return pts


def _draw_hoi4_layer(image, draw, ownership, countries, owners,
                     region):
    """Cities (dots + labels), capital stars, frontline arrows.

    World view: VP>=4 city dots, VP5 labels. Region zoom: every
    city dot, VP>=2 labels. Capital = gold star at the capital
    province's top city. Frontlines: red segments/arrows between
    neighbouring provinces of owners flagged at_war_with."""
    from bot.cities import CITIES, cities_in
    project = _region_transform(region) if region else _project
    # Province centroids (largest ring bbox centre) for frontlines.
    centroids = {}
    for (name, rings), owner in zip(countries, owners):
        best = None
        for points, _c in rings:
            xs = [p[0] for p in points]
            ys = [p[1] for p in points]
            area = (max(xs) - min(xs)) * (max(ys) - min(ys))
            if best is None or area > best[0]:
                best = (area, ((min(xs) + max(xs)) / 2,
                               (min(ys) + max(ys)) / 2))
        if best:
            centroids[_normalize(name)] = best[1]
    # Frontlines first (under city dots).
    try:
        from bot import adjacency as _adj
        drawn_pairs = set()
        segments = 0
        for map_id, info in ownership.items():
            for enemy_id in info.get("at_war_with") or []:
                enemy = ownership.get(str(enemy_id)) or {}
                key = frozenset((str(map_id), str(enemy_id)))
                if key in drawn_pairs or not enemy:
                    continue
                drawn_pairs.add(key)
                for prov_a, prov_b, _sea in _adj.border_pairs(
                        info.get("provinces") or [],
                        enemy.get("provinces") or [], sea=False):
                    a = centroids.get(_normalize(prov_a))
                    b = centroids.get(_normalize(prov_b))
                    if not a or not b or segments >= 140:
                        continue
                    segments += 1
                    mx, my = (a[0] + b[0]) / 2, (a[1] + b[1]) / 2
                    draw.line([a, b], fill=(198, 40, 40, 170),
                              width=3)
                    # Arrowhead at midpoint toward the enemy side.
                    ang = math.atan2(b[1] - a[1], b[0] - a[0])
                    tip = (mx + 9 * math.cos(ang),
                           my + 9 * math.sin(ang))
                    for off in (2.6, -2.6):
                        draw.line(
                            [tip, (mx + 9 * math.cos(ang + off),
                                   my + 9 * math.sin(ang + off))],
                            fill=(198, 40, 40, 220), width=3)
    except Exception:
        logger.exception("frontline draw failed")
    # City dots + labels.
    label_font = _font(15 if region else 13)
    placed = []
    for province, cities in CITIES.items():
        for name, lon, lat, vp in cities:
            if region is None and vp < 4:
                continue
            x, y = project(lon, lat)
            if not (4 <= x <= WIDTH - 4
                    and TITLE_H + 4 <= y <= HEIGHT - 4):
                continue
            r = 2 + vp if region else 1 + vp
            draw.ellipse([x - r, y - r, x + r, y + r],
                         fill=(245, 240, 220),
                         outline=(40, 36, 28), width=1)
            show_label = vp >= 2 if region else vp >= 5
            if not show_label:
                continue
            if any(abs(x - px) < 52 and abs(y - py) < 15
                   for px, py in placed):
                continue
            placed.append((x, y))
            for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1)):
                draw.text((x + r + 3 + dx, y + dy), name,
                          fill=(24, 26, 22, 220), font=label_font,
                          anchor="lm")
            draw.text((x + r + 3, y), name,
                      fill=(250, 246, 230), font=label_font,
                      anchor="lm")
    # Capital stars on top.
    for map_id, info in ownership.items():
        capital = info.get("capital_province")
        if not capital:
            continue
        cities = cities_in(capital)
        if not cities:
            continue
        _name, lon, lat, _vp = cities[0]
        x, y = project(lon, lat)
        if not (8 <= x <= WIDTH - 8
                and TITLE_H + 8 <= y <= HEIGHT - 8):
            continue
        draw.polygon(_star_points(x, y, 9),
                     fill=(255, 205, 60), outline=(60, 44, 8))


def render_map_png(ownership, highlight_id=None, mode="colors",
                   region=None, province_lines=True,
                   markers=None) -> bytes:
    """Render the world map as PNG bytes.

    ownership: {map_id: {"name": str, "provinces": [str, ...],
                          "rebel_provinces": [str, ...] (optional),
                          "color"/"map_color": "#rrggbb" (optional),
                          "flag_image_b64": str (optional)}}
    mode="colors" (default): SOLID unique colour fill (grand-strategy
    look), flags only as legend chips. mode="flags": ONE flag per
    nation stretched over its whole territory and clipped/masked by
    its polygons (classic flag-map look) — never tiled per province,
    no initials. Nations too small for a readable flag keep their
    solid colour (legend chip still shows the flag); rebel provinces
    keep the darkened solid fill in both modes. highlight_id (the
    viewing player) gets a gold outline. region (see MAP_REGIONS,
    e.g. "europe"/"north america") zooms to that bbox with labels
    fitted to the visible land; None/"world" is the whole map.
    province_lines=False drops internal province borders, keeping
    only nation/pact/coast outlines.
    """
    mode = normalize_map_mode(mode) or "colors"
    region = normalize_map_region(region)
    # Normalize at the boundary: int keys / None info / string
    # provinces used to crash or silently vanish.
    _raw_ownership = ownership if isinstance(ownership, dict) else {}
    ownership = {}
    for _mid, _info in _raw_ownership.items():
        _info = dict(_info) if isinstance(_info, dict) else {}
        for _k in ("provinces", "rebel_provinces"):
            if isinstance(_info.get(_k), str) or _info.get(_k) is None:
                _info[_k] = [_info[_k]] if _info.get(_k) else []
        ownership[str(_mid)] = _info
    countries = (_load_region_projected(region) if region
                 else _load_projected())

    if not countries:
        image = Image.new("RGB", (WIDTH, HEIGHT), OCEAN)
        draw = ImageDraw.Draw(image, "RGBA")
        draw.text(
            (WIDTH / 2, HEIGHT / 2),
            "Map data not available\nRun tools/generate_geojson.py locally and commit data/map_polygons.json",
            fill=(20, 40, 60), font=_font(30), anchor="mm", align="center",
        )
        buf = BytesIO()
        image.save(buf, format="PNG", compress_level=3)
        return buf.getvalue()

    image = _base_layer(region)
    draw = ImageDraw.Draw(image, "RGBA")

    from bot.customize import (assign_distinct_color, color_distance,
                               hex_to_rgb)
    colors = {}
    used_hex = []
    for map_id, info in ownership.items():
        custom = info.get("color") or info.get("map_color")
        rgb = hex_to_rgb(custom)
        if rgb:
            colors[map_id] = rgb
            used_hex.append(custom)
    # Puppets: overlord colour, tinted lighter so distinguishable;
    # label keeps puppet's own name, legend says puppet of X.
    for map_id, info in ownership.items():
        if info.get("puppet_of"):
            over = ownership.get(str(info["puppet_of"])) or {}
            oc = hex_to_rgb(info.get("overlord_color")
                            or over.get("color")
                            or over.get("map_color"))
            if oc:
                colors[map_id] = tuple(
                    int(c + (255 - c) * 0.38) for c in oc)
    for map_id, info in ownership.items():
        if map_id not in colors:
            # Auto colour: distinct from every colour already in
            # use. assign_distinct_color is a pure function of the
            # used-colour SET and costs ~2.5ms/nation uncached.
            cache_key = frozenset(used_hex)
            chosen = _auto_color_cache.get(cache_key)
            if chosen is None:
                chosen = assign_distinct_color(used_hex)
                _auto_color_cache.put(cache_key, chosen)
            colors[map_id] = hex_to_rgb(chosen)
            used_hex.append(chosen)

    # Flags only as legend chips (generated fallback, never blank).
    from bot.customize import flag_image
    legend_flags = {}
    for map_id, info in ownership.items():
        try:
            pact = info.get("pact") or {}
            flag_src = dict(info, map_color=info.get("color")
                            or info.get("map_color"))
            if info.get("puppet_of") and (
                    info.get("overlord_flag_image_b64")
                    or (ownership.get(str(info["puppet_of"])) or {})
                    .get("flag_image_b64")):
                # Puppet flies overlord flag.
                flag_src["flag_image_b64"] = (
                    info.get("overlord_flag_image_b64")
                    or ownership[str(info["puppet_of"])]
                    ["flag_image_b64"])
            if mode in ("flags", "pact") and pact.get("flag_image_b64"):
                # Faction flag flies for every member in flags mode.
                flag_src["flag_image_b64"] = pact["flag_image_b64"]
            # Decoding/normalising (or generating) the flag every
            # render is wasteful: it depends only on the stored
            # b64 (hashed) and the fallback colour.
            b64 = flag_src.get("flag_image_b64") \
                or flag_src.get("flag_b64")
            flag_key = (hashlib.sha1(b64.encode()).digest()
                        if isinstance(b64, str) and b64 else None,
                        flag_src.get("map_color"))
            cached_flag = _flag_cache.get(flag_key)
            if cached_flag is None:
                cached_flag = flag_image(
                    flag_src, fallback=True).convert("RGBA")
                _flag_cache.put(flag_key, cached_flag)
            legend_flags[map_id] = cached_flag.copy()
        except Exception:
            logger.warning("Flag fallback failed for %s", map_id)
    # province name -> (map_id, is_rebel)
    from bot.regions import expand_owned

    def expand_cached(provinces):
        try:
            key = tuple(provinces or ())
            hash(key)
        except TypeError:
            return expand_owned(provinces)
        cached = _expand_cache.get(key)
        if cached is None:
            cached = tuple(expand_owned(provinces))
            _expand_cache.put(key, cached)
        return cached

    province_owner = {}
    for map_id, info in ownership.items():
        rebels = {_normalize(p)
                  for p in expand_cached(info.get("rebel_provinces"))}
        for province in expand_cached(info.get("provinces")):
            key = _normalize(province)
            province_owner[key] = (map_id, key in rebels)

    # Game name -> map-data name variants (data is already canonicalised by
    # tools/generate_geojson.py; this covers older/alternate spellings).
    # Deliberately no substring matching: "Niger" must not claim "Nigeria",
    # "Guinea" must not claim "Guinea-Bissau", etc.
    aliases = {
        "côte d'ivoire": "ivory coast",
        "cabo verde": "cape verde",
        "united states of america": "united states",
        "bosnia and herz.": "bosnia and herzegovina",
        "dem. rep. congo": "dr congo",
        "congo": "republic of the congo",
        "eswatini": "eswatini",
    }

    def owner_for(country_name):
        key = _normalize(country_name)
        return province_owner.get(key) or province_owner.get(aliases.get(key, ""))

    # Owner per country, resolved once (the flags/pact/highlight
    # passes below reuse it instead of re-normalising every name).
    owners = [owner_for(name) for name, _rings in countries]
    visible_ids = {owner[0] for owner in owners if owner is not None}

    owned_rings = {}  # map_id -> [points, ...] loyalist rings (flag mask)
    # province_lines=False: rings grouped for one outline per
    # nation (rebels separate), pact, or unowned land.
    outline_groups = {}
    for (name, rings), owner in zip(countries, owners):
        # file is area-sorted: small on top
        if owner is None:
            fill = UNOWNED
        else:
            map_id, is_rebel = owner
            fill = _darker(colors[map_id]) if is_rebel else colors[map_id]
            if mode == "pact" and not is_rebel:
                pact = ownership[map_id].get("pact") or {}
                pact_rgb = hex_to_rgb(pact.get("color"))
                if pact_rgb:
                    fill = pact_rgb
                else:
                    # Non-members muted so factions pop.
                    fill = tuple(int(c * 0.35 + 150 * 0.65)
                                 for c in fill)
            if not is_rebel:
                owned_rings.setdefault(map_id, []).extend(
                    points for points, _c in rings)
        outline = BORDER if owner is None else _darker(fill)
        if not province_lines:
            if owner is None:
                group_key, group_color = ("unowned",), BORDER
            elif mode == "pact" and not is_rebel and \
                    (ownership[map_id].get("pact") or {}).get("name"):
                pact = ownership[map_id]["pact"]
                group_key = ("pact", pact["name"])
                group_color = _darker(
                    hex_to_rgb(pact.get("color")) or colors[map_id])
            else:
                group_key = ("nation", map_id, is_rebel)
                group_color = outline
            group = outline_groups.setdefault(
                group_key, ([], group_color))
            group[0].extend(points for points, _c in rings)
        for points, centroid in rings:
            if province_lines:
                draw.polygon(points, fill=fill, outline=outline, width=1)
            else:
                draw.polygon(points, fill=fill)
            if centroid is not None:
                cx, cy = centroid
                draw.ellipse([cx - 2, cy - 2, cx + 2, cy + 2],
                             fill=fill,
                             outline=outline if province_lines else fill)

    if mode == "flags":
        _painted = _paint_flags(image, owned_rings, legend_flags,
                                colors)
        draw = ImageDraw.Draw(image, "RGBA")
        # Enclaves (Lesotho in South Africa): big flag masks have
        # no holes, so repaint small/unpainted nations on top.
        for (name, rings), owner in zip(countries, owners):
            if owner is None:
                continue
            map_id, is_rebel = owner
            if map_id in _painted and not is_rebel:
                continue
            fill = _darker(colors[map_id]) if is_rebel \
                else colors[map_id]
            for points, _c in rings:
                draw.polygon(points, fill=fill)
        if province_lines:
            # Redraw province borders over the flags so state lines
            # and nation edges stay readable.
            for (name, rings), owner in zip(countries, owners):
                if owner is None:
                    continue
                map_id, is_rebel = owner
                base = _darker(colors[map_id]) if is_rebel \
                    else colors[map_id]
                for points, _centroid in rings:
                    draw.polygon(points, outline=_darker(base), width=1)

    if mode == "pact" and province_lines:
        # Member borders stay visible inside the unified faction
        # colour (province outlines darker than the pact fill).
        for (name, rings), owner in zip(countries, owners):
            if owner is None:
                continue
            map_id, is_rebel = owner
            pact = ownership[map_id].get("pact") or {}
            base = hex_to_rgb(pact.get("color")) or colors[map_id]
            for points, _centroid in rings:
                draw.polygon(points, outline=_darker(base), width=1)

    if not province_lines:
        _draw_nation_outlines(image, outline_groups)
        draw = ImageDraw.Draw(image, "RGBA")

    # Viewing player's territory: gold outline on top.
    if highlight_id is not None:
        for (name, rings), owner in zip(countries, owners):
            if owner is None:
                continue
            _oid = str(owner[0])
            if _oid != str(highlight_id) and not (
                    _oid.startswith("union:")
                    and str(highlight_id) in _oid.split(":")[1:]):
                continue
            for points, centroid in rings:
                draw.polygon(points, outline=(232, 197, 90), width=2)
                if centroid is not None:
                    cx, cy = centroid
                    draw.ellipse([cx - 4, cy - 4, cx + 4, cy + 4],
                                 outline=(232, 197, 90), width=2)

    # HOI4-style nation names: one per contiguous landmass,
    # stretched along a segment verified inside that landmass
    # (never over another nation/sea — Ottoman label no longer
    # crosses Egypt). Biggest nations first; labels that would
    # collide with an already-drawn bigger one are skipped.
    if mode == "pact":
        # One label per faction across its combined land; members
        # get no individual label, non-members keep theirs.
        pact_rings, pact_provinces = {}, {}
        label_items = []
        for map_id, rings in owned_rings.items():
            pact = ownership[map_id].get("pact") or {}
            if pact.get("name"):
                pact_rings.setdefault(pact["name"], []).extend(rings)
                pact_provinces[pact["name"]] = pact_provinces.get(
                    pact["name"], 0) + len(
                    ownership[map_id].get("provinces") or [])
            else:
                label_items.append((map_id, rings))
        for pact_name, rings in pact_rings.items():
            label_items.append((f"pact:{pact_name}", rings))
        label_order = sorted(
            label_items,
            key=lambda kv: -(
                pact_provinces.get(kv[0][5:], 0)
                if kv[0].startswith("pact:")
                else len(ownership[kv[0]].get("provinces") or [])))
    else:
        pact_provinces = {}
        label_order = sorted(
            owned_rings.items(),
            key=lambda kv: -len(ownership[kv[0]].get("provinces") or []))
    drawn_labels = []  # (cx, cy, half_len, half_h, angle_rad)

    def _seg_dist(p, a, b):
        vx, vy = b[0] - a[0], b[1] - a[1]
        t = max(0.0, min(1.0, ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy)
                         / max(1.0, vx * vx + vy * vy)))
        return math.hypot(p[0] - (a[0] + t * vx), p[1] - (a[1] + t * vy))

    def _collides(geom):
        ang = math.radians(geom["angle_deg"])
        ca, sa = math.cos(ang), math.sin(ang)
        hl = geom["length"] / 2
        a = (geom["cx"] - hl * ca, geom["cy"] - hl * sa)
        b = (geom["cx"] + hl * ca, geom["cy"] + hl * sa)
        for cx, cy, ohl, hh, oang in drawn_labels:
            oca, osa = math.cos(oang), math.sin(oang)
            oa = (cx - ohl * oca, cy - ohl * osa)
            ob = (cx + ohl * oca, cy + ohl * osa)
            dist = min(_seg_dist(a, oa, ob), _seg_dist(b, oa, ob),
                       _seg_dist(oa, a, b), _seg_dist(ob, a, b),
                       _seg_dist((geom["cx"], geom["cy"]), oa, ob))
            if dist < max(10.0, min(16.0,
                    (min(geom.get("_font", 12), 20) + min(hh, 20))
                    * 0.55)):
                return True
        return False

    for map_id, rings in label_order:
        name = (map_id[5:] if map_id.startswith("pact:")
                else ownership[map_id].get("name") or map_id)
        try:
            for geom in label_geometries(rings, name=name):
                if geom["cy"] < TITLE_H + geom.get("_font", 12):
                    continue  # would slide under the title bar
                if _collides(geom):
                    continue
                if _draw_hoi4_label(image, name, geom):
                    drawn_labels.append((
                        geom["cx"], geom["cy"], geom["length"] / 2,
                        geom.get("_font", 12),
                        math.radians(geom["angle_deg"])))
        except Exception:
            logger.warning("map label failed for %s", map_id)
    draw = ImageDraw.Draw(image, "RGBA")

    # --- HOI4 layer: cities, capital stars, frontlines ---
    try:
        _draw_hoi4_layer(image, draw, ownership, countries,
                         owners, region)
        draw = ImageDraw.Draw(image, "RGBA")
    except Exception:
        logger.exception("HOI4 map layer failed")

    # Task-force markers (fleets/squadrons in sea zones): brass
    # anchor/wing chips at zone centres, offset per owner so
    # stacked units stay readable. markers: bot.task_forces
    # .map_markers() dicts {kind, lon, lat, label, underway}.
    if markers:
        try:
            project = _region_transform(region) if region \
                else _project
            seen_at = {}
            for marker in markers:
                x, y = project(marker["lon"], marker["lat"])
                slot = seen_at.get(marker.get("zone"), 0)
                seen_at[marker.get("zone")] = slot + 1
                y += slot * 30
                if not (0 <= x <= WIDTH and TITLE_H <= y <= HEIGHT):
                    continue
                label = str(marker.get("label") or "")[:28]
                font = _font(17)
                tw = draw.textlength(label, font=font)
                draw.rounded_rectangle(
                    [x - tw / 2 - 10, y - 13, x + tw / 2 + 10,
                     y + 13], radius=6,
                    fill=(20, 40, 70, 225) if marker.get("kind")
                    == "fleet" else (70, 40, 20, 225),
                    outline=HOI4_BRASS, width=2)
                draw.text((x, y), label,
                          fill=(240, 236, 220), font=font,
                          anchor="mm")
                if marker.get("underway"):
                    draw.ellipse([x + tw / 2 - 2, y - 18,
                                  x + tw / 2 + 6, y - 10],
                                 fill=(255, 200, 60, 255))
        except Exception:
            logger.exception("task-force markers failed")
        draw = ImageDraw.Draw(image, "RGBA")

    # Title
    title_font = _font(34)
    draw.rectangle([0, 0, WIDTH, TITLE_H],
                   fill=HOI4_PANEL + (235,))
    draw.line([(0, TITLE_H - 2), (WIDTH, TITLE_H - 2)],
              fill=HOI4_BRASS, width=2)
    draw.text((22, TITLE_H / 2),
              ("NationBot Map - " + MAP_REGIONS[region][0]
               if region else "NationBot World Map") + (
                  " - Flags" if mode == "flags"
                  else " - Pacts" if mode == "pact" else ""),
              fill=HOI4_BRASS, font=title_font, anchor="lm")

    # Legend
    legend = []
    if mode == "pact":
        seen_pacts = {}
        for map_id, info in ownership.items():
            if region and map_id not in visible_ids:
                continue  # region view: legend only for visible land
            pact = info.get("pact") or {}
            if pact.get("name"):
                entry = seen_pacts.setdefault(pact["name"], {
                    "color": hex_to_rgb(pact.get("color"))
                    or colors[map_id], "count": 0,
                    "flag": legend_flags.get(map_id)})
                entry["count"] += len(info.get("provinces") or [])
        for pact_name, entry in sorted(
                seen_pacts.items(), key=lambda kv: -kv[1]["count"]):
            legend.append((entry["color"],
                           f"{pact_name} · {entry['count']}",
                           entry["flag"]))
    for map_id, info in sorted(
            ownership.items(),
            key=lambda kv: -len(kv[1].get("provinces") or [])):
        if region and map_id not in visible_ids:
            continue
        if mode == "pact" and (info.get("pact") or {}).get("name"):
            continue  # covered by the faction legend entry
        name = str(info.get("name") or map_id)[:30]
        count = len(info.get("provinces") or [])
        pact_tag = ((info.get("pact") or {}).get("name"))
        # "Loyalists" only makes sense opposite a Rebels entry.
        label = (f"{name} - Loyalists · {count}"
                 if info.get("rebel_provinces")
                 else f"{name} · {count}")
        if pact_tag and mode != "pact":
            label += f" [{pact_tag}]"
        if info.get("puppet_of"):
            over_name = info.get("overlord_name") or (
                ownership.get(str(info["puppet_of"])) or {}
            ).get("name") or "overlord"
            label = f"{name} (puppet of {over_name}) · {count}"
        legend.append((colors[map_id], label,
                       legend_flags.get(map_id)))
        if info.get("rebel_provinces"):
            legend.append((_darker(colors[map_id]),
                           f"{name} - Rebels · "
                           f"{len(info['rebel_provinces'])}", None))
    if legend:
        font = _font(20)
        row_h, pad = 27, 12
        shown = legend[:18]
        extra = len(legend) - len(shown)
        text_w = max(draw.textlength(label, font=font) for _, label, _f in shown)
        box_w = int(pad * 2 + 32 + text_w)
        box_h = pad * 2 + row_h * (len(shown) + (1 if extra else 0))
        x0, y0 = 16, HEIGHT - 16 - box_h
        draw.rounded_rectangle([x0, y0, x0 + box_w, y0 + box_h], radius=6,
                               fill=HOI4_PANEL + (228,),
                               outline=HOI4_BRASS)
        for i, (color, label, flag) in enumerate(shown):
            y = y0 + pad + i * row_h
            if flag is not None:
                thumb = flag.resize((24, 16), Image.LANCZOS)
                image.paste(thumb, (x0 + pad, y + 3))
                draw.rectangle([x0 + pad, y + 3, x0 + pad + 24, y + 19],
                               outline=(90, 90, 90))
            else:
                draw.rectangle([x0 + pad, y + 3, x0 + pad + 16, y + 19],
                               fill=color, outline=(90, 90, 90))
            draw.text((x0 + pad + 32, y + 11), label,
                      fill=(232, 228, 214), font=font, anchor="lm")
        if extra:
            draw.text((x0 + pad, y0 + pad + len(shown) * row_h + 11),
                      f"+{extra} more", fill=(180, 176, 160),
                      font=font, anchor="lm")

    buf = BytesIO()
    # No optimize=True (cost ~190ms, measured 2026-12-26) and
    # compress_level=3 instead of the default 6: ~27ms faster on a
    # full 20-nation map for ~11% larger file (274KB -> 304KB,
    # measured 2026-12-28). Still lossless, pixels identical.
    image.save(buf, format="PNG", compress_level=3)
    return buf.getvalue()
