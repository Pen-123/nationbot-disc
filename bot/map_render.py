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


def render_map_png(ownership, highlight_id=None) -> bytes:
    """Render the world map as PNG bytes.

    ownership: {map_id: {"name": str, "provinces": [str, ...],
                          "rebel_provinces": [str, ...] (optional),
                          "color"/"map_color": "#rrggbb" (optional),
                          "flag_image_b64": str (optional)}}
    Territory is a SOLID unique colour fill (grand-strategy look):
    no flag tiling, no initials. Flags appear only as legend chips.
    Rebels get a darkened fill. highlight_id (the viewing player)
    gets a gold outline.
    """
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

    for name, rings in countries:  # file is area-sorted: small on top
        owner = owner_for(name)
        if owner is None:
            fill = UNOWNED
        else:
            map_id, is_rebel = owner
            fill = _darker(colors[map_id]) if is_rebel else colors[map_id]
        outline = BORDER if owner is None else _darker(fill)
        for points, centroid in rings:
            draw.polygon(points, fill=fill, outline=outline, width=1)
            if centroid is not None:
                cx, cy = centroid
                draw.ellipse([cx - 2, cy - 2, cx + 2, cy + 2],
                             fill=fill, outline=outline)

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

    # Nation name labels on larger territories (largest province
    # centroid per owner, only when it has room to read).
    label_fonts = {9000: _font(15), 30000: _font(19),
                   90000: _font(26)}
    best_label = {}
    for name, rings in countries:
        owner = owner_for(name)
        if owner is None or owner[1]:
            continue
        for points, centroid in rings:
            if len(points) < 3:
                continue
            xs = [pt[0] for pt in points]
            ys = [pt[1] for pt in points]
            area = (max(xs) - min(xs)) * (max(ys) - min(ys))
            if centroid is None:
                centroid = ((min(xs) + max(xs)) / 2,
                            (min(ys) + max(ys)) / 2)
            if area > best_label.get(owner[0], (0, None))[0]:
                best_label[owner[0]] = (area, centroid)
    for map_id, (area, centroid) in best_label.items():
        if area < 6000 or centroid is None:
            continue
        label = str(ownership[map_id].get("name") or map_id)[:30]
        font = label_fonts[90000 if area >= 90000 else
                           30000 if area >= 30000 else 9000]
        if draw.textlength(label, font=font) > area ** 0.5 * 3.0:
            continue  # would spill outside the territory
        cx, cy = centroid
        for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1),
                       (-1, -1), (1, 1), (-1, 1), (1, -1)):
            draw.text((cx + dx, cy + dy), label, fill=(24, 28, 32),
                      font=font, anchor="mm")
        draw.text((cx, cy), label, fill=(255, 255, 255),
                  font=font, anchor="mm")

    # Title
    title_font = _font(34)
    draw.rectangle([0, 0, WIDTH, TITLE_H], fill=(24, 34, 46, 215))
    draw.text((22, TITLE_H / 2), "NationBot World Map", fill=(255, 255, 255),
              font=title_font, anchor="lm")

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
