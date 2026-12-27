"""Lightweight world-map renderer (Pillow only).

The heavy geo work (geopandas/shapely, Natural Earth download, polygon
simplification) happens offline in tools/generate_geojson.py. The bot host
only loads the committed data/map_polygons.json once and draws polygons
with Pillow — no geopandas/matplotlib/numpy at runtime.
"""
import colorsys
import json
import logging
import os
import threading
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
OCEAN = (94, 124, 152)      # muted slate blue
UNOWNED = (196, 198, 194)   # neutral warm grey
BORDER = (228, 232, 234)

WIDTH, HEIGHT = 1600, 1000
TITLE_H = 58
LON_MIN, LON_MAX = -180.0, 180.0
LAT_MIN, LAT_MAX = -60.0, 85.0

_polygons = None
_projected = None  # [(name, [(points, tiny_centroid_or_None), ...])]
_polygons_lock = threading.Lock()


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
                projected.append((country["name"], rings))
            _projected = projected
    return _projected


def _font(size):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:  # very old Pillow
        return ImageFont.load_default()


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


def _flag_clusters(rings, gap=30):
    """Group a nation's rings into contiguous-ish clusters.

    One flag is stretched over each cluster's bounding box and masked
    by its polygons. A contiguous nation gets exactly one flag; a
    scattered empire (Britain + Canada + India + Australia) gets one
    readable flag per landmass instead of meaningless slices of a
    planet-wide stretch. Rings within `gap` px merge into one cluster.
    Returns [(bbox, [rings]), ...]."""
    boxes = []
    for points in rings:
        xs = [pt[0] for pt in points]
        ys = [pt[1] for pt in points]
        boxes.append(((min(xs), min(ys), max(xs), max(ys)), points))
    clusters = []  # [bbox, [points]]
    for bbox, points in boxes:
        merged = None
        for cluster in clusters:
            cb = cluster[0]
            if not (bbox[2] < cb[0] - gap or bbox[0] > cb[2] + gap
                    or bbox[3] < cb[1] - gap or bbox[1] > cb[3] + gap):
                merged = cluster
                break
        if merged is None:
            clusters.append([list(bbox), [points]])
        else:
            merged[0] = [min(merged[0][0], bbox[0]),
                         min(merged[0][1], bbox[1]),
                         max(merged[0][2], bbox[2]),
                         max(merged[0][3], bbox[3])]
            merged[1].append(points)
    # A late ring can bridge two clusters; merge until stable.
    changed = True
    while changed:
        changed = False
        for i in range(len(clusters)):
            for j in range(i + 1, len(clusters)):
                a, b = clusters[i][0], clusters[j][0]
                if not (b[2] < a[0] - gap or b[0] > a[2] + gap
                        or b[3] < a[1] - gap or b[1] > a[3] + gap):
                    clusters[i][0] = [min(a[0], b[0]), min(a[1], b[1]),
                                      max(a[2], b[2]), max(a[3], b[3])]
                    clusters[i][1].extend(clusters[j][1])
                    del clusters[j]
                    changed = True
                    break
            if changed:
                break
    return [(tuple(c[0]), c[1]) for c in clusters]


# Below this a stretched flag is mush; keep the solid colour instead
# (the legend chip still shows that nation's flag).
FLAG_MIN_W, FLAG_MIN_H = 44, 26


def _paint_flags(image, owned_rings, flags, colors):
    """Paint each nation's flag clipped into its territory clusters."""
    for map_id, rings in owned_rings.items():
        flag = flags.get(map_id)
        if flag is None or not rings:
            continue
        for (x0, y0, x1, y1), cluster in _flag_clusters(rings):
            w, h = int(round(x1 - x0)), int(round(y1 - y0))
            if w < FLAG_MIN_W or h < FLAG_MIN_H:
                continue  # tiny nation: solid colour fallback
            ix, iy = int(round(x0)), int(round(y0))
            mask = Image.new("L", (w, h), 0)
            mdraw = ImageDraw.Draw(mask)
            for points in cluster:
                mdraw.polygon([(px - ix, py - iy) for px, py in points],
                              fill=255)
            stretched = flag.convert("RGB").resize((w, h), Image.LANCZOS)
            image.paste(stretched, (ix, iy), mask)


def label_geometry(rings):
    """HOI4-style label placement for a nation's rings.

    Principal-axis (PCA) fit over the largest landmass cluster:
    returns dict(cx, cy, angle_deg, length, width) where length is
    the extent along the axis and width across it, or None when the
    territory is too small to label. Angle is flipped into
    [-90, 90] so text never reads upside down. Recomputed from the
    current borders on every render, so labels follow conquests."""
    import math
    best = None
    for (x0, y0, x1, y1), cluster in _flag_clusters(rings):
        area = (x1 - x0) * (y1 - y0)
        if best is None or area > best[0]:
            best = (area, cluster)
    if best is None:
        return None
    points = [pt for ring in best[1] for pt in ring]
    if len(points) < 3:
        return None
    cx = sum(p[0] for p in points) / len(points)
    cy = sum(p[1] for p in points) / len(points)
    sxx = sum((p[0] - cx) ** 2 for p in points) / len(points)
    syy = sum((p[1] - cy) ** 2 for p in points) / len(points)
    sxy = sum((p[0] - cx) * (p[1] - cy) for p in points) / len(points)
    angle = 0.5 * math.atan2(2 * sxy, sxx - syy)
    # atan2 half-angle can pick the minor axis; choose the direction
    # with the larger variance along it.
    def variance(a):
        ca, sa = math.cos(a), math.sin(a)
        return sxx * ca * ca + 2 * sxy * ca * sa + syy * sa * sa
    if variance(angle + math.pi / 2) > variance(angle):
        angle += math.pi / 2
    while angle > math.pi / 2:
        angle -= math.pi
    while angle < -math.pi / 2:
        angle += math.pi
    ca, sa = math.cos(angle), math.sin(angle)
    along = [(p[0] - cx) * ca + (p[1] - cy) * sa for p in points]
    across = [-(p[0] - cx) * sa + (p[1] - cy) * ca for p in points]
    length = max(along) - min(along)
    width = max(across) - min(across)
    # Centre on the axis midpoint, not the vertex centroid (dense
    # coastlines drag the centroid off the landmass middle).
    mid_along = (max(along) + min(along)) / 2
    mid_across = (max(across) + min(across)) / 2
    return {
        "cx": cx + mid_along * ca - mid_across * sa,
        "cy": cy + mid_along * sa + mid_across * ca,
        "angle_deg": math.degrees(angle),
        "length": length,
        "width": width,
    }


def _draw_hoi4_label(image, name, geom):
    """Uppercase name stretched (letter-spacing) along the land axis,
    rotated to fit, only when it genuinely fits."""
    label = str(name or "").strip().upper()[:32]
    if not label or geom is None:
        return False
    length, width = geom["length"], geom["width"]
    if length < 64 or width < 15:
        return False
    # Font scales with territory: capped by width (must fit across
    # the land) and by length per character.
    size = int(max(11, min(46, width * 0.52,
                           length / max(4.2, len(label) * 0.66))))
    font = _font(size)
    probe = ImageDraw.Draw(image)
    natural = probe.textlength(label, font=font)
    target = min(length * 0.80, natural * 2.6)
    if natural > length * 0.94:
        # Try shrinking once before giving up (long names, small land).
        size = int(size * (length * 0.9) / natural)
        if size < 10:
            return False
        font = _font(size)
        natural = probe.textlength(label, font=font)
        target = min(length * 0.80, natural * 2.6)
    tracking = max(0.0, (target - natural) / max(1, len(label) - 1))
    pad = size
    layer_w = int(target + pad * 2 + 4)
    layer_h = int(size * 2.2)
    layer = Image.new("RGBA", (layer_w, layer_h), (0, 0, 0, 0))
    ldraw = ImageDraw.Draw(layer)
    x = pad
    for ch in label:
        for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1)):
            ldraw.text((x + dx, layer_h / 2 + dy), ch,
                       fill=(18, 22, 28, 235), font=font, anchor="lm")
        ldraw.text((x, layer_h / 2), ch, fill=(255, 255, 255, 242),
                   font=font, anchor="lm")
        x += ldraw.textlength(ch, font=font) + tracking
    rotated = layer.rotate(-geom["angle_deg"], expand=True,
                           resample=Image.BICUBIC)
    image.paste(rotated,
                (int(geom["cx"] - rotated.width / 2),
                 int(geom["cy"] - rotated.height / 2)), rotated)
    return True


MAP_MODES = ("colors", "flags")


def normalize_map_mode(mode):
    """'flags'/'flag' -> 'flags'; 'colors'/'color'/'colour' -> 'colors';
    anything else (incl. None) -> None so callers can hint usage."""
    text = str(mode or "").strip().casefold()
    if text in ("flags", "flag"):
        return "flags"
    if text in ("colors", "color", "colour", "colours"):
        return "colors"
    return None


def render_map_png(ownership, highlight_id=None, mode="colors") -> bytes:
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
    viewing player) gets a gold outline.
    """
    mode = normalize_map_mode(mode) or "colors"
    ownership = ownership or {}
    countries = _load_projected()

    image = Image.new("RGB", (WIDTH, HEIGHT), OCEAN)
    draw = ImageDraw.Draw(image, "RGBA")

    if not countries:
        draw.text(
            (WIDTH / 2, HEIGHT / 2),
            "Map data not available\nRun tools/generate_geojson.py locally and commit data/map_polygons.json",
            fill=(20, 40, 60), font=_font(30), anchor="mm", align="center",
        )
        buf = BytesIO()
        image.save(buf, format="PNG")
        return buf.getvalue()

    # Graticule
    for lon in range(-180, 181, 30):
        x, _ = _project(lon, 0)
        draw.line([(x, 0), (x, HEIGHT)], fill=(255, 255, 255, 45), width=1)
    for lat in range(-60, 86, 30):
        _, y = _project(0, lat)
        draw.line([(0, y), (WIDTH, y)], fill=(255, 255, 255, 45), width=1)

    from bot.customize import (assign_distinct_color, color_distance,
                               hex_to_rgb)
    colors = {}
    used_hex = []
    for map_id, info in ownership.items():
        custom = info.get("color") or info.get("map_color")
        if hex_to_rgb(custom):
            colors[map_id] = hex_to_rgb(custom)
            used_hex.append(custom)
    for map_id, info in ownership.items():
        if map_id not in colors:
            # Auto colour: distinct from every colour already in use.
            chosen = assign_distinct_color(used_hex)
            colors[map_id] = hex_to_rgb(chosen)
            used_hex.append(chosen)

    # Flags only as legend chips (generated fallback, never blank).
    from bot.customize import flag_image
    legend_flags = {}
    for map_id, info in ownership.items():
        try:
            legend_flags[map_id] = flag_image(
                dict(info, map_color=info.get("color")
                     or info.get("map_color")),
                fallback=True).convert("RGBA")
        except Exception:
            logger.warning("Flag fallback failed for %s", map_id)
    # province name -> (map_id, is_rebel)
    from bot.regions import expand_owned
    province_owner = {}
    for map_id, info in ownership.items():
        rebels = {_normalize(p)
                  for p in expand_owned(info.get("rebel_provinces"))}
        for province in expand_owned(info.get("provinces")):
            province_owner[_normalize(province)] = (map_id, _normalize(province) in rebels)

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

    owned_rings = {}  # map_id -> [points, ...] loyalist rings (flag mask)
    for name, rings in countries:  # file is area-sorted: small on top
        owner = owner_for(name)
        if owner is None:
            fill = UNOWNED
        else:
            map_id, is_rebel = owner
            fill = _darker(colors[map_id]) if is_rebel else colors[map_id]
            if not is_rebel:
                owned_rings.setdefault(map_id, []).extend(
                    points for points, _c in rings)
        outline = BORDER if owner is None else _darker(fill)
        for points, centroid in rings:
            draw.polygon(points, fill=fill, outline=outline, width=1)
            if centroid is not None:
                cx, cy = centroid
                draw.ellipse([cx - 2, cy - 2, cx + 2, cy + 2],
                             fill=fill, outline=outline)

    if mode == "flags":
        _paint_flags(image, owned_rings, legend_flags, colors)
        draw = ImageDraw.Draw(image, "RGBA")
        # Redraw province borders over the flags so state lines and
        # nation edges stay readable.
        for name, rings in countries:
            owner = owner_for(name)
            if owner is None:
                continue
            map_id, is_rebel = owner
            base = _darker(colors[map_id]) if is_rebel else colors[map_id]
            for points, _centroid in rings:
                draw.polygon(points, outline=_darker(base), width=1)

    # Viewing player's territory: gold outline on top.
    if highlight_id is not None:
        for name, rings in countries:
            owner = owner_for(name)
            if owner is None or str(owner[0]) != str(highlight_id):
                continue
            for points, centroid in rings:
                draw.polygon(points, outline=(232, 197, 90), width=2)
                if centroid is not None:
                    cx, cy = centroid
                    draw.ellipse([cx - 4, cy - 4, cx + 4, cy + 4],
                                 outline=(232, 197, 90), width=2)

    # HOI4-style nation names: stretched along each territory's
    # principal axis, sized to the land, only when they fit.
    # Biggest nations first so small labels never paint over them.
    label_order = sorted(
        owned_rings.items(),
        key=lambda kv: -len(ownership[kv[0]].get("provinces") or []))
    for map_id, rings in label_order:
        try:
            _draw_hoi4_label(
                image, ownership[map_id].get("name") or map_id,
                label_geometry(rings))
        except Exception:
            logger.warning("map label failed for %s", map_id)
    draw = ImageDraw.Draw(image, "RGBA")

    # Title
    title_font = _font(34)
    draw.rectangle([0, 0, WIDTH, TITLE_H], fill=(24, 34, 46, 215))
    draw.text((22, TITLE_H / 2),
              "NationBot World Map" + (" - Flags" if mode == "flags" else ""),
              fill=(255, 255, 255), font=title_font, anchor="lm")

    # Legend
    legend = []
    for map_id, info in sorted(
            ownership.items(),
            key=lambda kv: -len(kv[1].get("provinces") or [])):
        name = str(info.get("name") or map_id)[:30]
        count = len(info.get("provinces") or [])
        # "Loyalists" only makes sense opposite a Rebels entry.
        label = (f"{name} - Loyalists · {count}"
                 if info.get("rebel_provinces")
                 else f"{name} · {count}")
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
        draw.rounded_rectangle([x0, y0, x0 + box_w, y0 + box_h], radius=10,
                               fill=(255, 255, 255, 225), outline=(120, 140, 160))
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
            draw.text((x0 + pad + 32, y + 11), label, fill=(20, 30, 45),
                      font=font, anchor="lm")
        if extra:
            draw.text((x0 + pad, y0 + pad + len(shown) * row_h + 11),
                      f"+{extra} more", fill=(90, 100, 115), font=font, anchor="lm")

    buf = BytesIO()
    # No optimize=True: it cost ~190ms of the ~290ms render (measured
    # 2026-12-26) to save ~2% of file size. Pixels are identical.
    image.save(buf, format="PNG")
    return buf.getvalue()
