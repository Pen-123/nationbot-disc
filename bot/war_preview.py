"""Animated war preview GIF renderer (.warpreview).

Style: full-bleed region-cropped map animation in the spirit of
classic map-war timelapses — saturated territory tint with the
nation's solid tint, one fitted flag per landmass, faint, a frontline that follows the real
shared border between the two sides, dozens of small flag unit
markers scattered organically inside each side's territory along
that front and gliding as momentum shifts, huge outlined troop
numbers ticking down inside home territory, and a bold date
counter at the top. Recreated independently with NationBot's own
committed map polygons (data/map_polygons.json), each nation's
map_color and flag_image_b64; no external assets.

Pillow-only. Input is a plain dict from assemble_preview_data() so
the renderer is unit-testable without a database:

    {war_id, result, declared_at, ended_at, battles, estimated,
     battles_log: [war_score last_battle-shaped dicts],
     sides: [{points, losses_inflicted, principal, members}, {...}],
     participant = {id, name, color, flag_image_b64, soldiers,
                    provinces}}

Output: looping GIF, height 810, width fitted to the war region
(585-720), 30fps, 12s, palette-quantized, frames rendered in a
thread pool; static map supersampled 2x for antialiasing. Full war arc:
declaration at full strength -> recorded battles (front momentum
follows the real battles_log in both directions). Finished wars
then sweep across the loser's territory to the actual
victory/peace end card. Ongoing (live) wars have no winner and
no projected finish: the front, troop counts, score and both
sides' win chances (score + forces + provinces) evolve with the
recorded battles and the animation ends at the current live
state, either side still able to win.
"""
import base64
import colorsys
import hashlib
import logging
import math
import random
from datetime import datetime, timedelta, timezone
from io import BytesIO

from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont

logger = logging.getLogger(__name__)

HEIGHT = 810                     # max canvas height
MIN_HEIGHT = 640
MIN_WIDTH, MAX_WIDTH = 560, 720
# Theatre crop (world units, map is 1600x1000): wars whose whole
# territory fits this span show both nations fully; bigger /
# scattered empires crop to the contested theatre instead of the
# whole empire, so the front actually fills the frame.
THEATRE_FULL_SPAN = 300
THEATRE_MAX_W, THEATRE_MAX_H = 320, 280
FPS = 30
FRAMES = 360                     # 12s at 30fps, full war arc
FRAME_MS = round(1000 / FPS)
HEADER_H = 126
FOOTER_H = 54

TEXT = (245, 247, 250)
GOLD = (245, 197, 66)
SIDE_COLORS = [(214, 69, 65), (66, 120, 214)]


def _font(size):
    try:
        return ImageFont.load_default(size=int(size * 1.125))
    except TypeError:
        return ImageFont.load_default()


def _hex_rgb(value):
    try:
        from bot.customize import hex_to_rgb
        return hex_to_rgb(value)
    except Exception:
        return None


def _flag_image(participant):
    """Normalized 3:2 flag, generated fallback — never blank/glitched."""
    try:
        from bot.customize import flag_image
        civ = dict(participant or {})
        civ["map_color"] = civ.get("color") or civ.get("map_color")
        return flag_image(civ, fallback=True).convert("RGBA")
    except Exception:
        return None


def _saturate(color):
    r, g, b = (c / 255 for c in color)
    h, s, v = colorsys.rgb_to_hsv(r, g, b)
    s = min(1.0, s * 1.3 + 0.10)
    v = max(0.42, min(0.92, v * 1.08))
    r, g, b = colorsys.hsv_to_rgb(h, s, v)
    return (int(r * 255), int(g * 255), int(b * 255))


def _participant_color(participant, side_index, other=None):
    assigned = (participant or {}).get("_render_color")
    if assigned:
        return tuple(assigned)
    color = _saturate(_hex_rgb((participant or {}).get("color")) or
                      SIDE_COLORS[side_index % len(SIDE_COLORS)])
    if other is not None:
        # Participants must be tellable apart at a glance: two
        # greens (Italy vs live Egypt) read as one nation.  If
        # perceptual distance is under 34, rotate hue in steps
        # and keep the candidate farthest from the other side.
        try:
            from bot.customize import color_distance
            def _hex(rgb):
                return "#%02x%02x%02x" % rgb
            if color_distance(_hex(color), _hex(other)) < 34:
                h, sat, v = colorsys.rgb_to_hsv(
                    *[c / 255 for c in color])
                # Smallest rotation that clears the bar, so the
                # shifted side stays as close to its real colour
                # as readability allows.
                cands = []
                for step in range(1, 12):
                    for sign in (1, -1):
                        r, g, b = colorsys.hsv_to_rgb(
                            (h + sign * step / 12) % 1.0,
                            max(sat, 0.70), max(v, 0.78))
                        cand = (int(r * 255), int(g * 255),
                                int(b * 255))
                        cands.append(
                            (step, color_distance(
                                _hex(cand), _hex(other)), cand))
                clear = [c for c in cands if c[1] >= 65]
                color = (min(clear)[2] if clear
                         else max(cands, key=lambda c: c[1])[2])
        except Exception:
            pass
    return color


def assign_participant_colors(participants):
    """Give EVERY participant (principals + coalition members) a
    colour perceptually distinct from every other participant in
    the war — own side included. Principals keep their real colour
    first; anyone too close (ΔE < 50) rotates hue the smallest
    amount that clears the bar vs ALL already-assigned colours.
    Stored as participant["_render_color"]; side grouping is shown
    by header side + legend chips, not by sharing a tint."""
    try:
        from bot.customize import color_distance
    except Exception:
        return
    def _hex(rgb):
        return "#%02x%02x%02x" % rgb
    order = []
    for side_index in (0, 1):
        if participants[side_index]:
            order.append((side_index, participants[side_index][0]))
    depth = 1
    while any(depth < len(participants[i]) for i in (0, 1)):
        for side_index in (0, 1):
            if depth < len(participants[side_index]):
                order.append((side_index,
                              participants[side_index][depth]))
        depth += 1
    assigned = []
    for side_index, participant in order:
        base = _saturate(
            _hex_rgb(participant.get("color"))
            or SIDE_COLORS[side_index % len(SIDE_COLORS)])
        def min_dist(rgb):
            return min((color_distance(_hex(rgb), _hex(other))
                        for other in assigned), default=999)
        color = base
        if min_dist(base) < 70:
            h, sat, v = colorsys.rgb_to_hsv(
                *[c / 255 for c in base])
            cands = []
            for step in range(1, 25):
                for sign in (1, -1):
                    for s2, v2 in ((max(sat, 0.70), max(v, 0.78)),
                                   (0.55, 0.62), (0.85, 0.55)):
                        r, g, b = colorsys.hsv_to_rgb(
                            (h + sign * step / 24) % 1.0, s2, v2)
                        cand = (int(r * 255), int(g * 255),
                                int(b * 255))
                        cands.append((step, min_dist(cand), cand))
            clear = [c for c in cands if c[1] >= 70]
            color = (min(clear)[2] if clear
                     else max(cands, key=lambda c: c[1])[2])
        participant["_render_color"] = color
        assigned.append(color)


def _cover(img, width, height):
    scale = max(width / img.width, height / img.height)
    resized = img.resize(
        (max(1, round(img.width * scale)),
         max(1, round(img.height * scale))), Image.LANCZOS)
    left = (resized.width - width) // 2
    top = (resized.height - height) // 2
    return resized.crop((left, top, left + width, top + height))


def _ease(t):
    t = max(0.0, min(1.0, t))
    return t * t * (3 - 2 * t)


def _lerp(a, b, t):
    return a + (b - a) * t


def _outlined_text(draw, pos, text, font, fill=TEXT, anchor="mm",
                   stroke=3):
    draw.text(pos, text, fill=fill, font=font, anchor=anchor,
              stroke_width=stroke, stroke_fill=(8, 10, 16))


def _fit(draw, text, font, max_width):
    text = str(text or "")
    if draw.textlength(text, font=font) <= max_width:
        return text
    while text and draw.textlength(text + "…", font=font) > max_width:
        text = text[:-1]
    return text + "…"


def _flag_chip(participant, side_index, w=20, h=14):
    color = _participant_color(participant, side_index)
    chip = Image.new("RGBA", (w, h), color + (255,))
    flag = _flag_image(participant)
    if flag is not None:
        # Simplified dominant-colour version at marker size only;
        # header/end-card chips show the real flag.
        if w > 28:
            chip.alpha_composite(_cover(flag, w, h))
            draw = ImageDraw.Draw(chip)
            draw.rectangle([0, 0, w - 1, h - 1],
                           outline=(8, 10, 16, 255), width=1)
            return chip
        try:
            from bot.customize import simplified_flag_image
            civ = dict(participant or {})
            civ["map_color"] = civ.get("color") or civ.get("map_color")
            small = simplified_flag_image(civ).resize((w, h),
                                                      Image.LANCZOS)
            chip.alpha_composite(small.convert("RGBA"))
        except Exception:
            chip.alpha_composite(_cover(flag, w, h))
    else:
        draw = ImageDraw.Draw(chip)
        r = max(2, h // 4)
        draw.ellipse([w / 2 - r, h / 2 - r, w / 2 + r, h / 2 + r],
                     fill=(245, 242, 234, 255))
    draw = ImageDraw.Draw(chip)
    draw.rectangle([0, 0, w - 1, h - 1],
                   outline=color + (255,), width=2)
    draw.rectangle([0, 0, w - 1, h - 1], outline=(8, 10, 16, 255),
                   width=1)
    return chip


def _flag_landmass_layer(flag, rings, width, height, alpha=18):
    """Flag fill as ONE fitted flag per contiguous landmass.

    Never tiled, never one flag spanning sea/other nations:
    Ottoman Libya and Anatolia each get their own crescent fitted
    to that chunk. Caller masks by territory, so only the parts
    inside own land show; tiny chunks keep plain tint."""
    layer = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    if flag is None or not rings:
        return layer
    try:
        from bot.map_render import landmass_clusters
        # Rings are canvas px (theatre scale ~2-4x map units).
        clusters = landmass_clusters(rings, gap=6.0)
    except Exception:
        clusters = []
    for (x0, y0, x1, y1), _group, _area in clusters:
        w, h = int(round(x1 - x0)), int(round(y1 - y0))
        if w < 36 or h < 24:
            continue
        fitted = _cover(flag, w, h)
        fitted.putalpha(alpha)
        layer.alpha_composite(fitted, (int(round(x0)), int(round(y0))))
    return layer


# ---- geometry -----------------------------------------------------------

def _distance_field(mask_small):
    """Chamfer distance (in small-grid px) to the nearest set pixel."""
    w, h = mask_small.size
    px = mask_small.load()
    cap = 90.0
    dist = [[0.0 if px[x, y] else cap for x in range(w)]
            for y in range(h)]
    diag = 1.4142
    for y in range(h):
        row = dist[y]
        above = dist[y - 1] if y else None
        for x in range(w):
            d = row[x]
            if d == 0.0:
                continue
            if x and row[x - 1] + 1 < d:
                d = row[x - 1] + 1
            if above is not None:
                if above[x] + 1 < d:
                    d = above[x] + 1
                if x and above[x - 1] + diag < d:
                    d = above[x - 1] + diag
                if x + 1 < w and above[x + 1] + diag < d:
                    d = above[x + 1] + diag
            row[x] = d
    for y in range(h - 1, -1, -1):
        row = dist[y]
        below = dist[y + 1] if y + 1 < h else None
        for x in range(w - 1, -1, -1):
            d = row[x]
            if d == 0.0:
                continue
            if x + 1 < w and row[x + 1] + 1 < d:
                d = row[x + 1] + 1
            if below is not None:
                if below[x] + 1 < d:
                    d = below[x] + 1
                if x and below[x - 1] + diag < d:
                    d = below[x - 1] + diag
                if x + 1 < w and below[x + 1] + diag < d:
                    d = below[x + 1] + diag
            row[x] = d
    return dist


def _noise_overlay(w, h, seed, strength=26):
    rng = random.Random(seed)
    small = Image.new("L", (max(8, w // 5), max(8, h // 5)))
    small.putdata([rng.randrange(256)
                   for _ in range(small.width * small.height)])
    noise = small.resize((w, h), Image.BICUBIC) \
        .filter(ImageFilter.GaussianBlur(2))
    alpha = noise.point(
        lambda v: min(strength, abs(v - 128) * strength // 72))
    black = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    black.putalpha(alpha)
    white = Image.new("RGBA", (w, h), (255, 255, 255, 0))
    white.putalpha(noise.point(
        lambda v: min(strength // 2, max(0, v - 150) // 4)))
    black.alpha_composite(white)
    return black


def _bbox_of(entries):
    return (min(e["bbox"][0] for e in entries),
            min(e["bbox"][1] for e in entries),
            max(e["bbox"][2] for e in entries),
            max(e["bbox"][3] for e in entries))


def _bbox_gap(a, b):
    dx = max(b[0] - a[2], a[0] - b[2], 0)
    dy = max(b[1] - a[3], a[1] - b[3], 0)
    return math.hypot(dx, dy)


def _theatre_bbox(entries, battle_names=(), capital_names=()):
    """Crop box (world units) for a war.

    entries: [{name, side, bbox, centroid}] for every owned
    province (largest ring). Small wars show both nations fully.
    Big/scattered empires crop to the contested theatre: front
    provinces (touching/near the enemy), battle provinces, then
    nearby home territory greedily while the span stays capped —
    British vs Nejd frames Arabia, not Canada-to-Australia."""
    if not entries:
        return None
    full = _bbox_of(entries)
    if (full[2] - full[0] <= THEATRE_FULL_SPAN
            and full[3] - full[1] <= THEATRE_FULL_SPAN):
        return full
    by_side = [[e for e in entries if e["side"] == i] for i in (0, 1)]
    if not by_side[0] or not by_side[1]:
        return full
    # Front provinces: bbox nearly touches an enemy province
    # (land border or a narrow-sea hop).
    front = []
    for side_index in (0, 1):
        for entry in by_side[side_index]:
            if min(_bbox_gap(entry["bbox"], foe["bbox"])
                   for foe in by_side[1 - side_index]) <= 7:
                front.append(entry)
    if not front:
        # No shared border (naval expedition): frame BOTH
        # homelands — each side's largest contiguous cluster —
        # not just the closest-approach scrap (Italy vs Egypt
        # used to crop to Eritrea + Egypt's southern edge, with
        # Italy itself out of frame).
        try:
            from bot.adjacency import neighbors as _nb
        except Exception:
            _nb = lambda _n: []
        homeland = []
        for side_index in (0, 1):
            entries_side = by_side[side_index]
            by_name = {str(e["name"]).strip().casefold(): e
                       for e in entries_side}
            seen, clusters = set(), []
            for entry in entries_side:
                if id(entry) in seen:
                    continue
                cluster, stack = [], [entry]
                seen.add(id(entry))
                while stack:
                    cur = stack.pop()
                    cluster.append(cur)
                    for nb in _nb(cur["name"]):
                        other = by_name.get(
                            str(nb).strip().casefold())
                        if other is not None and \
                                id(other) not in seen:
                            seen.add(id(other))
                            stack.append(other)
                clusters.append(cluster)
            if clusters:
                homeland.extend(max(clusters, key=len))
        if homeland:
            return _bbox_of(homeland)
        pair = min(((math.hypot(a["centroid"][0] - b["centroid"][0],
                                 a["centroid"][1] - b["centroid"][1]),
                     a, b) for a in by_side[0] for b in by_side[1]),
                   key=lambda item: item[0])
        front = [pair[1], pair[2]]
    seed_box = _bbox_of(front)
    if (seed_box[2] - seed_box[0] > THEATRE_MAX_W
            or seed_box[3] - seed_box[1] > THEATRE_MAX_H):
        # Front sprawls (empire-vs-empire / civil war): frame the
        # densest stretch of front instead of all of it.
        def density(entry):
            cx, cy = entry["centroid"]
            return sum(1 for other in front
                       if math.hypot(other["centroid"][0] - cx,
                                     other["centroid"][1] - cy)
                       <= 165)
        seed = max(front, key=density)
        sx, sy = seed["centroid"]
        front = [e for e in front
                 if math.hypot(e["centroid"][0] - sx,
                               e["centroid"][1] - sy) <= 175]
        # Both sides must be in frame even if the cluster is not.
        for side_index in (0, 1):
            if not any(e["side"] == side_index for e in front):
                front.append(min(
                    by_side[side_index],
                    key=lambda e: math.hypot(
                        e["centroid"][0] - sx,
                        e["centroid"][1] - sy)))
    included = list(front)
    seen = {id(e) for e in included}
    box = _bbox_of(included)
    centre = ((box[0] + box[2]) / 2, (box[1] + box[3]) / 2)
    battle = {str(n).strip().casefold() for n in battle_names if n}
    capitals = {str(n).strip().casefold()
                for n in capital_names if n}

    def priority(entry):
        dist = math.hypot(entry["centroid"][0] - centre[0],
                          entry["centroid"][1] - centre[1])
        name = str(entry["name"]).strip().casefold()
        if name in battle:
            dist *= 0.35          # where fighting actually happened
        elif name in capitals:
            dist *= 0.55          # home capital if it fits the cap
        return dist

    # Expansion follows adjacency chains out from the front
    # (depth <= 3 through own provinces), so a scattered empire's
    # far-flung land across the sea (India for an Arabia war)
    # never gets greedily pulled into frame.
    pool = None
    try:
        from bot.adjacency import neighbors as _neighbors
        by_name = {}
        for entry in entries:
            by_name.setdefault(
                str(entry["name"]).strip().casefold(), entry)
        depth_of = {id(e): 0 for e in included}
        frontier = list(included)
        for depth in (1, 2, 3):
            nxt = []
            for entry in frontier:
                for nb in _neighbors(entry["name"]):
                    other = by_name.get(str(nb).strip().casefold())
                    if (other is not None
                            and other["side"] == entry["side"]
                            and id(other) not in depth_of):
                        depth_of[id(other)] = depth
                        nxt.append(other)
            frontier = nxt
        if len(depth_of) > len(included):
            pool = [e for e in entries if id(e) in depth_of]
    except Exception:
        pool = None
    if pool is None:
        pool = [e for e in entries
                if math.hypot(e["centroid"][0] - centre[0],
                              e["centroid"][1] - centre[1]) <= 165]
    # Battle/capital provinces may sit just off the chain.
    for entry in entries:
        name = str(entry["name"]).strip().casefold()
        if (name in battle or name in capitals) and entry not in pool:
            pool.append(entry)
    for entry in sorted(pool, key=priority):
        if id(entry) in seen:
            continue
        trial = (min(box[0], entry["bbox"][0]),
                 min(box[1], entry["bbox"][1]),
                 max(box[2], entry["bbox"][2]),
                 max(box[3], entry["bbox"][3]))
        if (trial[2] - trial[0] <= THEATRE_MAX_W
                and trial[3] - trial[1] <= THEATRE_MAX_H):
            box = trial
            included.append(entry)
            seen.add(id(entry))
    return box


def _canvas_size(bw, bh):
    """Canvas (w, h) whose aspect matches the theatre, so a wide
    small war fills the frame instead of sitting in a thin band
    of a fixed portrait canvas (and vice versa)."""
    aspect = bw / max(1.0, bh)
    if aspect >= MAX_WIDTH / HEIGHT:
        width = MAX_WIDTH
        height = int(round(width / aspect))
    else:
        height = HEIGHT
        width = int(round(height * aspect))
    width = max(MIN_WIDTH, min(MAX_WIDTH, width)) // 2 * 2
    height = max(MIN_HEIGHT, min(HEIGHT, height)) // 2 * 2
    return width, height


def _scene(data, sides, participants):
    """Static scene + geometry for one war.

    Returns dict: w, static (RGBA), side_masks, front_points,
    dist (half-res distance to each side), anchors (number label
    points), centers, creep_alpha (per winner side)."""
    try:
        from bot.map_render import _load_projected, _normalize
        countries = _load_projected()
    except Exception:
        countries = []
    owner = {}
    try:
        from bot.regions import expand_owned
    except Exception:
        expand_owned = lambda xs: list(xs or [])
    end_owner = {}
    for side_index in (0, 1):
        for participant in participants[side_index]:
            for province in expand_owned(
                    participant.get("end_provinces")
                    or participant.get("provinces") or []):
                end_owner[_normalize(province)] = \
                    (side_index, participant)
            for province in expand_owned(
                    participant.get("provinces") or []):
                owner[_normalize(province)] = (side_index, participant)
    aliases = {"united states of america": "united states",
               "dem. rep. congo": "dr congo",
               "congo": "republic of the congo",
               "côte d'ivoire": "ivory coast",
               "cabo verde": "cape verde"}

    def owner_for(name):
        # War-START owner (opening frame); end-only provinces
        # (captured from neutral/expansion) paint neutral first.
        key = _normalize(name)
        return owner.get(key) or owner.get(aliases.get(key, ""))

    def any_owner_for(name):
        key = _normalize(name)
        return (owner.get(key) or end_owner.get(key)
                or owner.get(aliases.get(key, ""))
                or end_owner.get(aliases.get(key, "")))

    # Theatre crop: front/contested provinces + nearby home
    # territory (largest ring each, so overseas scraps don't blow
    # the frame out to the world). See _theatre_bbox.
    entries = []
    for name, rings in countries:
        found = any_owner_for(name)
        if found is None or not rings:
            continue
        biggest = max(rings, key=lambda r: (
            (max(p[0] for p in r[0]) - min(p[0] for p in r[0]))
            * (max(p[1] for p in r[0]) - min(p[1] for p in r[0]))))
        xs = [p[0] for p in biggest[0]]
        ys = [p[1] for p in biggest[0]]
        entries.append({
            "name": name, "side": found[0],
            "bbox": (min(xs), min(ys), max(xs), max(ys)),
            "centroid": (sum(xs) / len(xs), sum(ys) / len(ys)),
        })
    battle_names = []
    for battle in data.get("battles_log") or []:
        captured = (battle or {}).get("province_captured")
        if captured:
            battle_names.extend(
                part.strip() for part in str(captured).split(","))
    capital_names = [p.get("capital")
                     for side in participants for p in side]
    theatre = _theatre_bbox(entries, battle_names, capital_names)
    if theatre:
        bw = max(8.0, theatre[2] - theatre[0])
        bh = max(8.0, theatre[3] - theatre[1])
        cx = (theatre[0] + theatre[2]) / 2
        cy = (theatre[1] + theatre[3]) / 2
        width, height = _canvas_size(bw, bh)
        # ~10% padding around the theatre, then fit canvas aspect.
        pad_w, pad_h = bw * 1.24, bh * 1.24
        view_w = max(pad_w, pad_h * width / height)
        view_h = view_w * height / width
        vx0 = cx - view_w / 2
        # Theatre centre a touch below frame centre so the header
        # band eats ocean/neutral land, not the war.
        vy0 = cy - view_h * 0.54
    else:
        width, height = 648, HEIGHT
        vx0, vy0, view_w = 0, 40, 1600
        view_h = view_w * height / width
    scale = width / view_w

    def tx(point):
        return ((point[0] - vx0) * scale, (point[1] - vy0) * scale)

    # Static map supersampled 2x, downscaled for antialiased
    # coastlines/borders (host has CPU/RAM to spare).
    SS = 2
    W2, H2 = width * SS, height * SS

    def tx2(point):
        x, y = tx(point)
        return (x * SS, y * SS)

    # Ocean: vertical gradient + texture.
    ocean = Image.new("RGB", (1, H2))
    for y in range(H2):
        f = y / H2
        ocean.putpixel((0, y), (int(_lerp(30, 14, f)),
                                int(_lerp(58, 30, f)),
                                int(_lerp(92, 52, f))))
    img = ocean.resize((W2, H2)).convert("RGBA")
    img.alpha_composite(_noise_overlay(W2, H2, 7, 10))

    land_mask = Image.new("L", (W2, H2), 0)
    land_draw = ImageDraw.Draw(land_mask)
    side_masks = [Image.new("L", (W2, H2), 0) for _ in (0, 1)]
    side_draws = [ImageDraw.Draw(m) for m in side_masks]
    participant_masks = {}
    participant_rings = {}
    province_units = []
    draw = ImageDraw.Draw(img, "RGBA")
    for name, rings in countries:
        found = owner_for(name)
        shade_seed = int(hashlib.md5(name.encode()).hexdigest()[:4], 16)
        shade = (shade_seed % 17) - 8
        land = (98 + shade, 106 + shade, 90 + shade)
        for points, _centroid in rings:
            pts = [tx(p) for p in points]
            if max(p[0] for p in pts) < -30 or \
                    min(p[0] for p in pts) > width + 30 or \
                    max(p[1] for p in pts) < -30 or \
                    min(p[1] for p in pts) > height + 30:
                continue
            pts2 = [(x * SS, y * SS) for x, y in pts]
            draw.polygon(pts2, fill=land + (255,))
            land_draw.polygon(pts2, fill=255)
            if found is not None:
                side_draws[found[0]].polygon(pts2, fill=255)
                key = str(found[1].get("id"))
                participant_rings.setdefault(key, []).append(pts)
                pmask = participant_masks.get(key)
                if pmask is None:
                    pmask = participant_masks[key] = Image.new(
                        "L", (W2, H2), 0)
                ImageDraw.Draw(pmask).polygon(pts2, fill=255)
    for name, rings in countries:
        found = any_owner_for(name)
        if found is None or not rings:
            continue
        ring_pts = [[tx(p) for p in points]
                    for points, _c in rings]
        biggest = max(ring_pts, key=len)
        province_units.append({
            "name": name, "side": found[0],
            "participant": found[1], "rings": ring_pts,
            "centroid": (sum(p[0] for p in biggest) / len(biggest),
                         sum(p[1] for p in biggest) / len(biggest)),
        })
    # Country borders at 2x (before downscale).
    draw = ImageDraw.Draw(img, "RGBA")
    for name, rings in countries:
        for points, _centroid in rings:
            pts = [tx2(p) for p in points]
            if max(p[0] for p in pts) < -60 or \
                    min(p[0] for p in pts) > W2 + 60 or \
                    max(p[1] for p in pts) < -60 or \
                    min(p[1] for p in pts) > H2 + 60:
                continue
            draw.line(pts + [pts[0]], fill=(20, 26, 22, 80),
                      width=3 if scale >= 5 else 2)
    img = img.resize((width, height), Image.LANCZOS)
    land_mask = land_mask.resize((width, height), Image.BICUBIC)
    side_masks = [m.resize((width, height), Image.BICUBIC)
                  for m in side_masks]
    participant_masks = {
        k: m.resize((width, height), Image.BICUBIC)
        for k, m in participant_masks.items()}
    # Land texture, masked to land.
    texture = _noise_overlay(width, height, 19, 12)
    texture.putalpha(ImageChops.multiply(
        texture.getchannel("A"), land_mask))
    img.alpha_composite(texture)

    # Territory: saturated colour, solid tint, one fitted flag per landmass, faint, borders.
    for side_index in (0, 1):
        for participant in participants[side_index]:
            rings = participant_rings.get(str(participant.get("id")))
            if not rings:
                continue
            mask = participant_masks.get(
                str(participant.get("id"))) or Image.new(
                    "L", (width, height), 0)
            _other = None
            if participants[1 - side_index]:
                _other = _participant_color(
                    participants[1 - side_index][0],
                    1 - side_index)
            color = _participant_color(participant, side_index,
                                       other=_other)
            tint = Image.new("RGBA", (width, height), color + (255,))
            tint.putalpha(mask.point(lambda v: int(v * 208 / 255)))
            img.alpha_composite(tint)
            flag = _flag_image(participant)
            if flag is not None:
                pattern = _flag_landmass_layer(
                    flag, rings, width, height, alpha=255)
                # Mask to own territory at faint texture strength.
                pa = pattern.getchannel("A")
                pattern.putalpha(ImageChops.multiply(
                    pa, mask.point(lambda v: int(v * 52 / 255))))
                img.alpha_composite(pattern)
            edge = ImageChops.subtract(
                mask, mask.filter(ImageFilter.MinFilter(3)))
            edge_img = Image.new("RGBA", (width, height),
                                 (255, 255, 255, 0))
            edge_img.putalpha(edge.point(lambda v: int(v * 110 / 255)))
            img.alpha_composite(edge_img)
    # Coastline.
    coast = ImageChops.subtract(
        land_mask.filter(ImageFilter.MaxFilter(3)), land_mask)
    coast_img = Image.new("RGBA", (width, height), (8, 16, 28, 0))
    coast_img.putalpha(coast.point(lambda v: int(v * 150 / 255)))
    img.alpha_composite(coast_img)

    # Frontline: where the two sides' (slightly dilated) territories
    # meet — the real shared border, gaps bridged.
    dil_a = side_masks[0].filter(ImageFilter.MaxFilter(7))
    dil_b = side_masks[1].filter(ImageFilter.MaxFilter(7))
    front_band = ImageChops.multiply(dil_a, dil_b)
    front_band = ImageChops.multiply(front_band, land_mask)
    front_core = ImageChops.multiply(
        side_masks[0].filter(ImageFilter.MaxFilter(5)),
        side_masks[1].filter(ImageFilter.MaxFilter(5)))
    front_core = ImageChops.multiply(front_core, land_mask)
    glow = Image.new("RGBA", (width, height), (255, 96, 48, 0))
    glow.putalpha(front_band.point(lambda v: 155 if v else 0))
    glow = glow.filter(ImageFilter.GaussianBlur(7))
    core = Image.new("RGBA", (width, height), (255, 214, 150, 0))
    core.putalpha(front_core.point(lambda v: 170 if v else 0))
    front_points = [(x, y) for y in range(0, height, 3)
                    for x in range(0, width, 3)
                    if front_core.getpixel((x, y))]

    # Half-res distance fields for markers / creep / anchors.
    small = (width // 2, height // 2)
    dist = []
    for side_index in (0, 1):
        mask_small = side_masks[side_index].resize(
            small, Image.NEAREST)
        dist.append(_distance_field(mask_small))

    # Creep alpha per winner: how deep into the loser's land the
    # winner's tint washes as momentum builds (distance falloff).
    creep_alpha = []
    for winner in (0, 1):
        loser_mask = side_masks[1 - winner].resize(small, Image.NEAREST)
        lp = loser_mask.load()
        alpha_small = Image.new("L", small, 0)
        ap = alpha_small.load()
        band = 34.0                      # half-res px (~68 full px)
        for y in range(small[1]):
            for x in range(small[0]):
                if lp[x, y]:
                    d = dist[winner][y][x]
                    if d < band:
                        f = 1 - d / band
                        ap[x, y] = int(175 * f * f)
        creep_alpha.append(alpha_small.resize(
            (width, height), Image.BICUBIC)
            .filter(ImageFilter.GaussianBlur(3)))

    # Centers + number anchors: INSIDE the principal's own
    # land (verified against its mask), preferring deep interior
    # of its largest in-frame landmass.  Bounds are relaxed for
    # small homelands (Italy sits under the header) — a number
    # over own land near the header beats one over Libya.
    centers, anchors = {}, {}
    for side_index in (0, 1):
        mask_small = side_masks[side_index].resize(small, Image.NEAREST)
        mp = mask_small.load()
        pts = [(x * 2, y * 2) for y in range(small[1])
               for x in range(small[0]) if mp[x, y]]
        if pts:
            centers[side_index] = (
                sum(p[0] for p in pts) / len(pts),
                sum(p[1] for p in pts) / len(pts))
        else:
            centers[side_index] = (width * (0.3 if side_index == 0
                                            else 0.7), height * 0.46)
        principal = participants[side_index][0] \
            if participants[side_index] else {}
        rings = participant_rings.get(str(principal.get("id"))) or []
        pmask = Image.new("L", (width, height), 0)
        pdraw = ImageDraw.Draw(pmask)
        for ring in rings:
            pdraw.polygon(ring, fill=255)
        pmask_small = pmask.resize(small, Image.NEAREST)
        pp = pmask_small.load()
        # Interior depth: distance to nearest non-own pixel,
        # approximated by sampling the enemy-distance field plus
        # local own-pixel density in a 9x9 half-res window.
        candidates = []
        for y in range(small[1]):
            for x in range(small[0]):
                if not pp[x, y]:
                    continue
                fx, fy = x * 2, y * 2
                if fy < HEADER_H - 34 or fy > height - FOOTER_H - 30:
                    continue
                if fx < 64 or fx > width - 64:
                    continue
                density = sum(
                    1 for dy in range(-4, 5) for dx in range(-4, 5)
                    if 0 <= x + dx < small[0]
                    and 0 <= y + dy < small[1]
                    and pp[x + dx, y + dy])
                score = density * 6.0
                score += min(dist[1 - side_index][y][x], 40) * 2.0
                score -= abs(fy - height * 0.52) * 0.02
                score -= math.hypot(
                    fx - centers[side_index][0],
                    fy - centers[side_index][1]) * 0.10
                candidates.append((score, fx, fy))
        candidates.sort(reverse=True)
        chosen = None
        for _score, fx, fy in candidates:
            # Keep numbers apart by choosing another own-land
            # point, never by shoving off territory.
            if side_index == 1 and 0 in anchors and \
                    math.hypot(fx - anchors[0][0],
                               fy - anchors[0][1]) < 190:
                continue
            chosen = (fx, fy)
            break
        if chosen is None and candidates:
            chosen = (candidates[0][1], candidates[0][2])
        anchors[side_index] = chosen or centers[side_index]

    # Shared border?  Front points exist only where dilated
    # territories meet.  Otherwise this is a naval expedition:
    # record the closest approach for a dashed route + label so
    # viewers are not left wondering how Italy fights "Egypt"
    # across the sea/desert.
    shared_border = bool(front_points)
    route = None
    if not shared_border:
        sampled = []
        for side_index in (0, 1):
            m = side_masks[side_index].resize(small, Image.NEAREST)
            mp = m.load()
            pts = [(x * 2, y * 2) for y in range(small[1])
                   for x in range(small[0]) if mp[x, y]]
            sampled.append(pts[::max(1, len(pts) // 400)] or pts)
        if sampled[0] and sampled[1]:
            route = min(
                ((a, b) for a in sampled[0] for b in sampled[1]),
                key=lambda ab: math.hypot(ab[0][0] - ab[1][0],
                                          ab[0][1] - ab[1][1]))

    return {
        "shared_border": shared_border, "route": route,
        "w": width, "h": height, "zoom": scale,
        "theatre": theatre, "static": img, "side_masks": side_masks,
        "front_glow": glow, "front_core": core,
        "front_points": front_points, "dist": dist,
        "creep_alpha": creep_alpha, "centers": centers,
        "anchors": anchors, "province_units": province_units,
        "participant_rings": participant_rings,
        "land_mask": land_mask,
    }


def _gradient(dist, side_index, fx, fy):
    """Unit vector pointing deeper into side_index's territory."""
    small_h = len(dist[0])
    small_w = len(dist[0][0])
    x = max(1, min(small_w - 2, int(fx // 2)))
    y = max(1, min(small_h - 2, int(fy // 2)))
    # Signed field: positive deep in side 0, negative deep in side 1.
    def s(xx, yy):
        return dist[1][yy][xx] - dist[0][yy][xx]
    gx = s(x + 1, y) - s(x - 1, y)
    gy = s(x, y + 1) - s(x, y - 1)
    if side_index == 1:
        gx, gy = -gx, -gy
    length = math.hypot(gx, gy)
    if length < 1e-6:
        return (1.0 if side_index == 0 else -1.0, 0.0)
    return (gx / length, gy / length)


def _markers(scene, participants, soldiers_now, seed):
    """Flag unit markers scattered inside own territory near the
    front (distance-band rejection sampling, min separation)."""
    rng = random.Random(seed)
    width, height = scene["w"], scene["h"]
    dist = scene["dist"]
    small_w, small_h = width // 2, height // 2
    total_soldiers = max(1, sum(soldiers_now))
    zoom = scene.get("zoom") or 3.0
    chip_w = int(max(22, min(34, 18 + 5 * math.log2(
        max(1.0, zoom / 3.0)))))
    chip_h = round(chip_w * 2 / 3)
    min_sep = chip_w * 1.9
    markers = []
    for side_index in (0, 1):
        share = math.sqrt(soldiers_now[side_index] / total_soldiers)
        count = int(round(max(3, min(6, 8 * share))))  # cap: frontline only, no flag spam
        own_mask = scene["side_masks"][side_index]
        candidates = []
        for y in range(small_h):
            for x in range(small_w):
                d = dist[1 - side_index][y][x]
                if 2.5 <= d <= 17:
                    # Densest a little behind the border itself.
                    weight = 1.0 - abs(d - 7.5) / 14.0
                    candidates.append((rng.random() ** (1 / max(
                        0.15, weight)), x * 2, y * 2))
        candidates.sort(reverse=True)
        placed = []
        grid = {}
        cell = max(19, int(min_sep) + 2)
        for _key, fx, fy in candidates:
            if len(placed) >= count:
                break
            jx = fx + rng.uniform(-5, 5)
            jy = fy + rng.uniform(-5, 5)
            if jy < HEADER_H + 16 or jy > height - FOOTER_H - 14:
                continue
            if not (8 <= jx < width - 8):
                continue
            if not own_mask.getpixel((int(jx), int(jy))):
                continue
            gx, gy = int(jx // cell), int(jy // cell)
            clash = False
            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    for px, py in grid.get((gx + dx, gy + dy), []):
                        if math.hypot(px - jx, py - jy) < min_sep:
                            clash = True
            if clash:
                continue
            grid.setdefault((gx, gy), []).append((jx, jy))
            placed.append((jx, jy))
        if not placed:
            # Non-border war: markers stay INSIDE own territory
            # (facing the enemy), never clustered over neutral land.
            own_pts = [(x * 2, y * 2) for y in range(small_h)
                       for x in range(small_w)
                       if own_mask.getpixel((x * 2, y * 2))
                       and HEADER_H + 16 <= y * 2
                       <= height - FOOTER_H - 14]
            rng.shuffle(own_pts)
            for fx, fy in own_pts:
                if len(placed) >= count:
                    break
                if all(math.hypot(px - fx, py - fy) >= min_sep
                       for px, py in placed):
                    placed.append((fx, fy))
            if not placed:
                cx, cy = scene["centers"][side_index]
                placed = [(cx, cy)]
        # Participant mix weighted by soldiers, shuffled organically.
        pool = []
        for participant in participants[side_index]:
            weight = max(1, int(participant.get("soldiers") or 0))
            pool.extend([participant] * max(
                1, round(24 * weight /
                         max(1, soldiers_now[side_index]))))
        rng.shuffle(pool)
        for i, (jx, jy) in enumerate(placed):
            participant = pool[i % len(pool)] if pool else {}
            grad = _gradient(dist, side_index, jx, jy)
            depth = rng.uniform(20, 52)
            own = scene["side_masks"][side_index]
            while depth > 4:
                sx = jx + grad[0] * depth
                sy = jy + grad[1] * depth
                if 0 <= sx < width and 0 <= sy < height and \
                        own.getpixel((int(sx), int(sy))):
                    break
                depth *= 0.55
            markers.append({
                "side": side_index,
                "chip": _flag_chip(participant, side_index,
                                   w=chip_w, h=chip_h),
                "anchor": (jx, jy), "grad": grad,
                "start": (jx + grad[0] * depth + rng.uniform(-14, 14),
                          jy + grad[1] * depth + rng.uniform(-14, 14)),
                "phase": rng.uniform(0, math.pi * 2),
                "lag": rng.uniform(0, 0.3),
                "wander": rng.uniform(1.0, 2.6),
            })
    return markers


def _parse_date(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _side_member_ids(sides):
    return [[str((s.get("principal") or {}).get("id"))] +
            [str(m.get("id")) for m in s.get("members") or []]
            for s in sides]


def _battle_winner_side(battle, member_ids):
    """Side index that won one battles_log entry, or None.

    Both ids are checked: an attacker who belongs to neither side
    (stale/foreign log entry) must not default to side 1."""
    battle = battle or {}
    atk, dfn = (str(battle.get("attacker_id") or ""),
                str(battle.get("defender_id") or ""))
    atk_side = (0 if atk in member_ids[0]
                else 1 if atk in member_ids[1] else None)
    dfn_side = (0 if dfn in member_ids[0]
                else 1 if dfn in member_ids[1] else None)
    outcome = str(battle.get("outcome") or "").lower()
    if outcome == "attacker":
        return atk_side if atk_side is not None else (
            1 - dfn_side if dfn_side is not None else None)
    if outcome == "defender":
        return dfn_side if dfn_side is not None else (
            1 - atk_side if atk_side is not None else None)
    return None


def _momentum_series(data, sides):
    """Front momentum over time in [-1, 1] (positive = side 0
    advancing, negative = side 1). From the real battle sequence:
    each win pushes the front toward the winner, captures push
    harder, and momentum decays between battles so a run by one
    side can be reversed by the other instead of saturating at
    +-1 for the rest of the video. With no log, the current score
    is the only evidence. The final value is nudged toward the
    score share so the front ends where the war actually stands."""
    log = list(data.get("battles_log") or [])
    points = [int(s.get("points") or 0) for s in sides]
    score_momentum = ((points[0] - points[1])
                      / max(1, points[0] + points[1])
                      if sum(points) else 0.0)
    if not log:
        return [0.0, score_momentum * 0.6, score_momentum]
    member_ids = _side_member_ids(sides)
    values = [0.0]
    momentum = 0.0
    for battle in log:
        winner_side = _battle_winner_side(battle, member_ids)
        momentum *= 0.78  # decay: old wins fade, comebacks bite
        if winner_side is not None:
            step = 0.42
            if (battle or {}).get("province_captured"):
                step += 0.16
            losses = (int((battle or {}).get("attacker_losses")
                          or 0)
                      + int((battle or {}).get("defender_losses")
                            or 0))
            if losses:
                step += min(0.10, losses / 2000.0)
            momentum += step if winner_side == 0 else -step
        values.append(max(-1.0, min(1.0, momentum)))
    values[-1] = max(-1.0, min(1.0, values[-1] * 0.75
                               + score_momentum * 0.45))
    return values


def _sample_series(values, t):
    if len(values) == 1:
        return values[0]
    pos = t * (len(values) - 1)
    index = min(len(values) - 2, int(pos))
    return _lerp(values[index], values[index + 1],
                 _ease(pos - index))


def _glow_sprite(size=72):
    sprite = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    draw = ImageDraw.Draw(sprite)
    steps = 24
    for i in range(steps, 0, -1):
        r = size / 2 * i / steps
        alpha = int(150 * (1 - i / steps) ** 1.6)
        draw.ellipse([size / 2 - r, size / 2 - r,
                      size / 2 + r, size / 2 + r],
                     fill=(255, 176, 84, alpha))
    return sprite.filter(ImageFilter.GaussianBlur(3))


def _side_forces(participants, soldiers_now):
    """Effective forces per side: soldiers + ships/planes weight."""
    forces = []
    for i in (0, 1):
        extra = 0
        for part in participants[i]:
            extra += int(part.get("navy_ships") or 0) * 250
            planes = part.get("planes") or part.get("airforce") or 0
            if isinstance(planes, dict):
                planes = planes.get("planes") or 0
            extra += int(planes or 0) * 150
        forces.append(max(0, int(soldiers_now[i] or 0)) + extra)
    return forces


def _side_provinces(participants):
    counts = []
    for i in (0, 1):
        seen = set()
        for part in participants[i]:
            provs = (part.get("end_provinces")
                     or part.get("provinces") or [])
            if isinstance(provs, (int, float)):
                seen.update(range(int(provs)))
            else:
                seen.update(str(x) for x in provs)
            count = part.get("province_count")
            if count is not None and not provs:
                seen.update(f"{part.get('id')}:{k}"
                            for k in range(int(count or 0)))
        counts.append(len(seen))
    return counts


def win_chances_from(points, forces, provinces):
    """[side0 %, side1 %] summing to 100, both sides always live.

    Logistic over three normalised edges: war score (smoothed so
    one early battle is not destiny), effective forces and
    province count (log-ratio, so 2x matters, 10x is not 10x the
    certainty). Clamped to 2-98: an ongoing war is never decided."""
    def _edge(a, b, smooth):
        return (a - b) / (a + b + smooth)
    z = (2.4 * _edge(points[0], points[1], 12.0)
         + 1.5 * math.tanh(math.log((forces[0] + 60.0)
                                    / (forces[1] + 60.0)) / 1.6)
         + 1.0 * math.tanh(math.log((provinces[0] + 1.5)
                                    / (provinces[1] + 1.5)) / 1.6))
    chance0 = 100.0 / (1.0 + math.exp(-z))
    chance0 = max(2.0, min(98.0, chance0))
    chance0 = round(chance0, 1)
    return [chance0, round(100.0 - chance0, 1)]


def war_win_chances(data, sides, participants, soldiers_now):
    """Win chance % per side from score + forces + provinces."""
    points = [int(s.get("points") or 0) for s in sides]
    return win_chances_from(
        points, _side_forces(participants, soldiers_now),
        _side_provinces(participants))


def _win_chance_series(data, sides, participants, soldiers_now):
    """Side-0 win chance over the recorded battles, ending at the
    current chance. Cumulative score is rebuilt from each battle's
    war_score_delta (falling back to splitting each side's points
    over its logged wins); forces/provinces are current values, so
    the swing shown is the score/momentum story of the log."""
    points = [int(s.get("points") or 0) for s in sides]
    forces = _side_forces(participants, soldiers_now)
    provinces = _side_provinces(participants)
    final = win_chances_from(points, forces, provinces)[0]
    log = list(data.get("battles_log") or [])
    if not log:
        start = win_chances_from([0, 0], forces, provinces)[0]
        return [start, final]
    member_ids = _side_member_ids(sides)
    deltas = []
    wins = [0, 0]
    for battle in log:
        winner_side = _battle_winner_side(battle, member_ids)
        if winner_side is not None:
            wins[winner_side] += 1
        raw = (battle or {}).get("war_score_delta") or {}
        atk_side = (0 if str((battle or {}).get("attacker_id"))
                    in member_ids[0] else 1)
        delta = [0.0, 0.0]
        if isinstance(raw, dict) and raw:
            delta[atk_side] = float(raw.get("attacker") or 0)
            delta[1 - atk_side] = float(raw.get("defender") or 0)
        deltas.append((winner_side, delta))
    if not any(d[0] or d[1] for _w, d in deltas):
        deltas = [(w, [points[0] / wins[0] if w == 0 and wins[0]
                        else 0.0,
                        points[1] / wins[1] if w == 1 and wins[1]
                        else 0.0]) for w, _d in deltas]
    running = [max(0.0, points[i] - sum(d[i] for _w, d in deltas))
               for i in (0, 1)]
    series = [win_chances_from(running, forces, provinces)[0]]
    for _w, delta in deltas:
        running = [running[i] + delta[i] for i in (0, 1)]
        series.append(win_chances_from(running, forces,
                                       provinces)[0])
    series[-1] = final
    return series


def war_outcome(data, sides, participants, soldiers_now):
    """Resolve how the war stands for the animation.

    Returns {kind: victory|peace|live, winner: side index|None,
    projected: False, live: bool, leader: side|None,
    win_chances: [%, %]}. Finished wars use the stored result.
    Ongoing wars have NO winner and no projection: winner is None,
    both sides keep a win chance, and the animation ends at the
    current live state — either side can still win."""
    result = str(data.get("result") or "ongoing").strip().lower()
    points = [int(s.get("points") or 0) for s in sides]
    chances = war_win_chances(data, sides, participants,
                              soldiers_now)
    leader = (0 if chances[0] > 50 else
              1 if chances[1] > 50 else None)

    def score_leader():
        if points[0] != points[1]:
            return 0 if points[0] > points[1] else 1
        if soldiers_now[0] != soldiers_now[1]:
            return 0 if soldiers_now[0] > soldiers_now[1] else 1
        return 0

    if result in ("", "ongoing", "active"):
        return {"kind": "live", "winner": None, "projected": False,
                "live": True, "leader": leader,
                "win_chances": chances}
    if any(token in result for token in
           ("peace", "draw", "stalemate", "white", "ceasefire",
            "armistice", "truce")):
        return {"kind": "peace", "winner": None, "projected": False,
                "live": False, "leader": leader,
                "win_chances": [50.0, 50.0]}
    winner = None
    winner_id = str(data.get("winner_id") or "")
    for i in (0, 1):
        ids = [str(p.get("id")) for p in participants[i]]
        names = [str(p.get("name") or "").lower()
                 for p in participants[i]]
        if ((winner_id and winner_id in ids)
                or (i == 0 and result in (
                    "attacker", "attacker_wins", "attacker_victory",
                    "attacker_won"))
                or (i == 1 and result in (
                    "defender", "defender_wins", "defender_victory",
                    "defender_won"))
                or any(name and name in result for name in names)):
            winner = i
            break
    if winner is None:
        winner = score_leader()
    return {"kind": "victory", "winner": winner,
            "projected": False, "live": False, "leader": winner,
            "win_chances": [100.0, 0.0] if winner == 0
            else [0.0, 100.0]}


def war_preview_text(data, sides, participants, soldiers_now):
    """Headline/subline/footer verdict text for the end card.

    Split out so tests can assert an ongoing war never gets a
    'WINS' verdict without OCR-ing the GIF."""
    outcome = war_outcome(data, sides, participants, soldiers_now)
    names = [str((s.get("principal") or {}).get("name") or "Unknown")
             for s in sides]
    points = [int(s.get("points") or 0) for s in sides]
    winner = outcome["winner"]
    chances = outcome["win_chances"]
    if outcome["live"]:
        if data.get("civil"):
            headline = "CIVIL WAR ONGOING"
        else:
            headline = "WAR ONGOING"
        subline = (f"{names[0]} {chances[0]:.0f}% · "
                   f"{names[1]} {chances[1]:.0f}% win chance")
        verdict = (f"Live: {names[0]} {chances[0]:.0f}% · "
                   f"{names[1]} {chances[1]:.0f}%")
    elif data.get("civil") and winner is not None:
        nation = data.get("nation_name") or names[0]
        if winner == 0:
            headline = "REUNIFIED"
            subline = f"{nation} is whole again"
        else:
            headline = f"{names[1]} WIN"
            subline = f"{names[1]} is born"
        verdict = f"{names[winner]} wins"
    elif outcome["kind"] == "peace":
        headline = "PEACE"
        subline = f"{data.get('war_name') or 'The War'} ends in peace"
        verdict = "Peace"
    else:
        headline = f"{names[winner]} WINS"
        subline = data.get("war_name") or "The War"
        verdict = f"{names[winner]} wins"
    return {"outcome": outcome, "headline": headline,
            "subline": subline, "verdict": verdict,
            "footer": f"{points[0]} - {points[1]}   ·   {verdict}"}


def _pacing(t):
    """War pacing: slow grind -> breakthrough -> pause -> collapse.

    Maps linear phase time to front-advance fraction. The collapse
    segment covers most of the ground (and the date) fast."""
    points = [(0.0, 0.0), (0.30, 0.10), (0.48, 0.34), (0.58, 0.42),
              (0.72, 0.78), (0.88, 0.97), (1.0, 1.0)]
    for (x0, y0), (x1, y1) in zip(points, points[1:]):
        if t <= x1:
            return _lerp(y0, y1, _ease((t - x0) / max(1e-9, x1 - x0)))
    return 1.0


def _sweep_steps(scene, participants, winner, seed, steps=44):
    """Precomputed fluid-front overlays for the decisive sweep.

    Signed-distance style morph: every pixel of loser land has an
    effective distance to winner territory, perturbed by smoothed
    noise and spearhead bonuses so the advance is organic — bulges
    punch through, pockets get encircled and shrink — instead of
    province-shaped chunks. Returns (overlays, edges, eff_max,
    eff_at) where overlays[k] is the winner tint (partitioned
    among coalition members by nearest member territory) at step
    k/steps, edges[k] the glowing morphing border, and eff_at(x,y)
    the normalised effective distance at a full-res point."""
    width, height = scene["w"], scene["h"]
    loser = 1 - winner
    small = (width // 2, height // 2)
    dist = scene["dist"]
    loser_small = scene["side_masks"][loser].resize(
        small, Image.NEAREST)
    lp = loser_small.load()
    rng = random.Random(seed + 11)
    noise_img = Image.new("L", (28, 30))
    noise_img.putdata([rng.randrange(256) for _ in range(28 * 30)])
    noise_img = noise_img.resize(small, Image.BICUBIC) \
        .filter(ImageFilter.GaussianBlur(4))
    noise_px = noise_img.load()
    # Spearheads: a few front points where advance is faster.
    front = scene["front_points"]
    spears = []
    if front:
        for _ in range(4):
            fx, fy = front[rng.randrange(len(front))]
            spears.append((fx / 2, fy / 2, rng.uniform(9, 17)))
    eff = [[None] * small[0] for _ in range(small[1])]
    eff_max = 1.0
    for y in range(small[1]):
        for x in range(small[0]):
            if not lp[x, y]:
                continue
            d = dist[winner][y][x]
            d += (noise_px[x, y] - 128) / 128.0 * 7.0
            for sx, sy, bonus in spears:
                dd = math.hypot(x - sx, y - sy)
                d -= bonus * math.exp(-dd / 34.0)
            eff[y][x] = d
            eff_max = max(eff_max, d)
    # Coalition partition: nearest winner participant territory.
    part_fields = []
    for participant in participants[winner]:
        rings = scene["participant_rings"].get(
            str(participant.get("id"))) or []
        mask = Image.new("L", (width, height), 0)
        mdraw = ImageDraw.Draw(mask)
        for ring in rings:
            mdraw.polygon(ring, fill=255)
        part_fields.append(_distance_field(
            mask.resize(small, Image.NEAREST)))
    assign = [[0] * small[0] for _ in range(small[1])]
    if len(part_fields) > 1:
        for y in range(small[1]):
            for x in range(small[0]):
                if eff[y][x] is not None:
                    assign[y][x] = min(
                        range(len(part_fields)),
                        key=lambda i: part_fields[i][y][x]
                        - (20.0 if i == 0 else 0.0))
    # Per-participant tint+flag layers (full res), masked per step.
    layers = []
    for participant in participants[winner]:
        color = _participant_color(participant, winner)
        layer = Image.new("RGBA", (width, height), color + (255,))
        flag = _flag_image(participant)
        if flag is not None:
            rings = scene["participant_rings"].get(
                str(participant.get("id"))) or []
            layer.alpha_composite(_flag_landmass_layer(
                flag, rings, width, height, alpha=18))
        layers.append(layer)
    # One partitioned tint layer (nearest-member regions), one
    # alpha field per step — no holes at partition boundaries.
    partitioned = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    for idx, layer in enumerate(layers):
        region = Image.new("L", small, 0)
        rp = region.load()
        for y in range(small[1]):
            for x in range(small[0]):
                if eff[y][x] is not None and assign[y][x] == idx:
                    rp[x, y] = 255
        piece = layer.copy()
        piece.putalpha(region.resize((width, height), Image.NEAREST))
        partitioned.alpha_composite(piece)
    overlays, edges = [], []
    band = max(4.0, eff_max * 0.055)
    for step in range(steps + 1):
        radius = -band + (eff_max + 2 * band) * step / steps
        alpha_small = Image.new("L", small, 0)
        ap = alpha_small.load()
        edge_small = Image.new("L", small, 0)
        edge_px = edge_small.load()
        for y in range(small[1]):
            for x in range(small[0]):
                d = eff[y][x]
                if d is None:
                    continue
                f = (radius - d) / band + 0.5
                if f > 0:
                    ap[x, y] = int(248 * max(0.0, min(1.0, f)))
                if abs(d - radius) < 2.6 and step < steps:
                    edge_px[x, y] = 200
        overlay = partitioned.copy()
        overlay.putalpha(alpha_small.resize((width, height),
                                            Image.BICUBIC)
                         .filter(ImageFilter.GaussianBlur(2)))
        overlays.append(overlay)
        edge = Image.new("RGBA", (width, height), (255, 150, 70, 0))
        edge.putalpha(edge_small.resize((width, height),
                                        Image.BICUBIC)
                      .filter(ImageFilter.GaussianBlur(3)))
        edges.append(edge)

    def eff_at(fx, fy):
        x = max(0, min(small[0] - 1, int(fx // 2)))
        y = max(0, min(small[1] - 1, int(fy // 2)))
        d = eff[y][x]
        return 1.0 if d is None else max(0.0, d / eff_max)

    return overlays, edges, eff_at


def _sea_path(land_mask, start, end):
    """A* over water cells (half-res) from near start to near end.

    Boats only ever sail on water: land cells are blocked, cells
    hugging the coast cost extra so fleets stay offshore until the
    landing. Returns smoothed full-res points or None."""
    import heapq
    width, height = land_mask.size
    small = (max(2, width // 2), max(2, height // 2))
    mask = land_mask.resize(small, Image.NEAREST)
    near = mask.filter(ImageFilter.MaxFilter(5))
    mp, np_ = mask.load(), near.load()

    def nearest_water(point):
        cx = max(0, min(small[0] - 1, int(point[0] // 2)))
        cy = max(0, min(small[1] - 1, int(point[1] // 2)))
        if not mp[cx, cy]:
            return (cx, cy)
        best = None
        for r in range(1, 60):
            for dy in range(-r, r + 1):
                for dx in range(-r, r + 1):
                    x, y = cx + dx, cy + dy
                    if 0 <= x < small[0] and 0 <= y < small[1] \
                            and not mp[x, y]:
                        d = dx * dx + dy * dy
                        if best is None or d < best[0]:
                            best = (d, (x, y))
            if best:
                return best[1]
        return None

    src, dst = nearest_water(start), nearest_water(end)
    if not src or not dst or src == dst:
        return None
    open_heap = [(0.0, src)]
    came, cost = {src: None}, {src: 0.0}
    while open_heap:
        _f, cur = heapq.heappop(open_heap)
        if cur == dst:
            break
        for dx, dy in ((1, 0), (-1, 0), (0, 1), (0, -1),
                       (1, 1), (1, -1), (-1, 1), (-1, -1)):
            nxt = (cur[0] + dx, cur[1] + dy)
            if not (0 <= nxt[0] < small[0]
                    and 0 <= nxt[1] < small[1]):
                continue
            if mp[nxt] and nxt != dst:
                continue
            step = math.hypot(dx, dy) * (2.2 if np_[nxt] else 1.0)
            new_cost = cost[cur] + step
            if nxt not in cost or new_cost < cost[nxt]:
                cost[nxt] = new_cost
                came[nxt] = cur
                h = math.hypot(nxt[0] - dst[0], nxt[1] - dst[1])
                heapq.heappush(open_heap, (new_cost + h, nxt))
    if dst not in came:
        return None
    path, cur = [], dst
    while cur is not None:
        path.append((cur[0] * 2.0, cur[1] * 2.0))
        cur = came[cur]
    path.reverse()
    # Chaikin smoothing (keeps endpoints), twice.
    for _ in range(2):
        smoothed = [path[0]]
        for a, b in zip(path, path[1:]):
            smoothed.append((a[0] * 0.75 + b[0] * 0.25,
                             a[1] * 0.75 + b[1] * 0.25))
            smoothed.append((a[0] * 0.25 + b[0] * 0.75,
                             a[1] * 0.25 + b[1] * 0.75))
        smoothed.append(path[-1])
        path = smoothed
    return path


def _path_point(path, frac):
    """Point + heading at arc-length fraction of a polyline."""
    if not path:
        return (0, 0), (1, 0)
    lengths = [math.hypot(b[0] - a[0], b[1] - a[1])
               for a, b in zip(path, path[1:])]
    total = sum(lengths) or 1.0
    target = max(0.0, min(1.0, frac)) * total
    acc = 0.0
    for (a, b), seg in zip(zip(path, path[1:]), lengths):
        if acc + seg >= target:
            f = (target - acc) / seg if seg else 0
            point = (_lerp(a[0], b[0], f), _lerp(a[1], b[1], f))
            heading = ((b[0] - a[0]) / seg if seg else 1.0,
                       (b[1] - a[1]) / seg if seg else 0.0)
            return point, heading
        acc += seg
    return path[-1], (1.0, 0.0)


def _boat_sprite(participant, side_index, size=34):
    """Drawn boat: hull, mast, sail, side flag at the stern.
    Drawn facing right; flip for leftward headings."""
    w, h = size * 2, size
    img = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img, "RGBA")
    color = _participant_color(participant, side_index)
    # Sail + mast.
    draw.polygon([(w * 0.52, h * 0.08), (w * 0.52, h * 0.62),
                  (w * 0.78, h * 0.62)],
                 fill=(245, 242, 230, 255),
                 outline=(30, 34, 40, 255))
    draw.polygon([(w * 0.48, h * 0.16), (w * 0.48, h * 0.62),
                  (w * 0.30, h * 0.62)],
                 fill=color + (255,), outline=(30, 34, 40, 255))
    draw.line([(w * 0.50, h * 0.04), (w * 0.50, h * 0.68)],
              fill=(60, 44, 30, 255), width=max(2, size // 12))
    # Hull.
    draw.polygon([(w * 0.14, h * 0.64), (w * 0.88, h * 0.64),
                  (w * 0.76, h * 0.88), (w * 0.28, h * 0.88)],
                 fill=(84, 58, 38, 255), outline=(24, 18, 12, 255))
    draw.line([(w * 0.14, h * 0.64), (w * 0.88, h * 0.64)],
              fill=color + (255,), width=max(2, size // 10))
    chip = _flag_chip(participant, side_index,
                      w=max(12, size // 2), h=max(8, size // 3))
    img.alpha_composite(chip, (int(w * 0.06), int(h * 0.30)))
    return img


def _plane_sprite(participant, side_index, size=30):
    img = Image.new("RGBA", (size * 2, size), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img, "RGBA")
    color = _participant_color(participant, side_index)
    draw.polygon([(size * 1.9, size * 0.5), (size * 0.7, size * 0.38),
                  (size * 0.25, size * 0.5), (size * 0.7, size * 0.62)],
                 fill=(225, 230, 238, 255), outline=(30, 34, 40, 255))
    draw.polygon([(size * 1.0, size * 0.46), (size * 0.55, size * 0.05),
                  (size * 0.38, size * 0.05), (size * 0.72, size * 0.46)],
                 fill=color + (255,), outline=(30, 34, 40, 255))
    draw.polygon([(size * 1.0, size * 0.54), (size * 0.55, size * 0.95),
                  (size * 0.38, size * 0.95), (size * 0.72, size * 0.54)],
                 fill=color + (255,), outline=(30, 34, 40, 255))
    return img


def _sides_participants(data):
    sides = list(data.get("sides") or [])
    while len(sides) < 2:
        sides.append({"points": 0, "principal": {"name": "Unknown",
                                                 "soldiers": 0,
                                                 "provinces": []},
                      "members": []})
    participants = []
    for side in sides:
        participants.append(
            [side.get("principal") or {}] +
            list(side.get("members") or []))
    assign_participant_colors(participants)
    return sides, participants


def render_war_preview_poster(data, max_width=720):
    """Static map JPEG (opening frame geography) for the web player.

    The full GIF takes tens of seconds to render and megabytes to
    ship through the tunnel; serving it as the <img> src left the
    livestream stage black until (unless) it arrived. The poster
    is just the scene's static map, so the page shows the actual
    war map immediately while the GIF loads behind it."""
    sides, participants = _sides_participants(data)
    scene = _scene(data, sides, participants)
    img = scene["static"].convert("RGB")
    if max_width and img.width > max_width:
        img = img.resize(
            (max_width, max(1, round(img.height * max_width
                                     / img.width))),
            Image.LANCZOS)
    buf = BytesIO()
    img.save(buf, format="JPEG", quality=82)
    return buf.getvalue()


def render_war_preview_gif(data, progress=None, frames=None,
                           max_width=None):
    """Animated GIF bytes: the full war arc (see module docstring).

    frames/max_width downscale for the web livestream: the default
    360-frame 30fps Discord GIF is ~12MB and ~30s to render, which
    through the dashboard tunnel reads as a black screen. The web
    player asks for fewer, smaller frames over the same 12s arc."""
    total_frames = max(2, int(frames)) if frames else FRAMES
    sides, participants = _sides_participants(data)
    scene = _scene(data, sides, participants)
    width, height = scene["w"], scene["h"]
    names = [str((s.get("principal") or {}).get("name") or "Unknown")
             for s in sides]
    points = [int(s.get("points") or 0) for s in sides]
    soldiers_now = [sum(int(p.get("soldiers") or 0)
                        for p in participants[i]) for i in (0, 1)]
    casualties = [int(sides[1 - i].get("losses_inflicted") or 0)
                  for i in (0, 1)]
    soldiers_start = []
    for i in (0, 1):
        if casualties[i] > 0:
            soldiers_start.append(soldiers_now[i] + casualties[i])
        else:
            soldiers_start.append(
                int(soldiers_now[i] * 1.18) + (40 if soldiers_now[i]
                                               else 0))
    outcome = war_outcome(data, sides, participants, soldiers_now)
    winner = outcome["winner"]
    loser = None if winner is None else 1 - winner
    live = outcome["live"]
    # End strength is the actual current army for every war. An
    # ongoing war must not animate a projected collapse of the
    # trailing side (winner 82% / loser 10%): both armies are
    # still in the field and either side can still win.
    soldiers_end = list(soldiers_now)
    momentum_values = _momentum_series(data, sides)
    chance_values = _win_chance_series(data, sides, participants,
                                        soldiers_now)
    declared = _parse_date(data.get("declared_at"))
    finished = not live
    ended = _parse_date(data.get("ended_at")) if finished else None
    now = datetime.now(timezone.utc)
    if finished:
        ended = ended or now
        if declared and ended < declared:
            ended = declared
    total_days = max(1, (ended - declared).days) \
        if declared and finished else \
        max(7, (now - declared).days) if declared else \
        max(7, int(data.get("battles") or 0) * 3)
    # Ongoing: the date counter runs declaration -> today only.
    # No projected finish date is invented for a live war.

    capture_font = int(max(15, min(
        20, 13 + 2.2 * math.log2(max(1.0, scene["zoom"] / 3.0)))))
    seed = int(hashlib.md5(
        str(data.get("war_id") or "war").encode()).hexdigest()[:8], 16)
    markers = _markers(scene, participants, soldiers_now, seed)
    rng = random.Random(seed + 5)
    front_points = scene["front_points"]
    flash_points = []
    if front_points:
        for _ in range(5):
            flash_points.append(front_points[
                rng.randrange(len(front_points))])
    glow_sprite = _glow_sprite()
    if winner is not None and finished:
        sweep_overlays, sweep_edges, eff_at = _sweep_steps(
            scene, participants, winner, seed)
        sweep_steps = len(sweep_overlays) - 1
    else:
        sweep_overlays, sweep_edges, eff_at, sweep_steps = [], [], \
            (lambda fx, fy: 1.0), 0
    # Province capture flashes: loser provinces in the order the
    # fluid front reaches them (eff_at of centroid).
    capture_units = []
    if winner is not None and finished:
        for unit in scene.get("province_units") or []:
            if unit["side"] != loser:
                continue
            cx, cy = unit["centroid"]
            if not (0 <= cx < width and HEADER_H + 34 <= cy < height - FOOTER_H):
                continue
            capture_units.append({
                "name": unit["name"].split(" (")[0],
                "rings": unit["rings"], "centroid": (cx, cy),
                "at": eff_at(cx, cy)})
        capture_units.sort(key=lambda u: u["at"])
    # Timeline flips: provinces captured during the war change
    # colour in battles_log order across the battles phase, so the
    # opening frame is war-start ownership (Norway-only), not the
    # ending map. Static scene paints start owners.
    timeline_units = []
    try:
        from bot.map_render import _normalize as _norm
        from bot.regions import expand_owned as _expand
    except Exception:
        _norm = lambda x: str(x).strip().lower()
        _expand = lambda xs: list(xs or [])
    _by_id = {str(part.get("id")): (si, part)
              for si in (0, 1) for part in participants[si]}
    _unit_by_name = {}
    for unit in scene.get("province_units") or []:
        _unit_by_name[_norm(unit["name"])] = unit
        _unit_by_name[_norm(unit["name"].split(" (")[0])] = unit
    for cap in data.get("captures") or []:
        dest = _by_id.get(str(cap.get("to_id")))
        if dest is None:
            continue
        for prov in _expand([cap.get("province")]):
            unit = _unit_by_name.get(_norm(prov)) or \
                _unit_by_name.get(_norm(str(prov).split(" (")[0]))
            if unit is None:
                continue
            timeline_units.append({
                "rings": unit["rings"],
                "color": _participant_color(dest[1], dest[0])})
    front_centroid = None
    if front_points:
        front_centroid = (
            sum(p[0] for p in front_points) / len(front_points),
            sum(p[1] for p in front_points) / len(front_points))

    # ---- navy fleets + air flybys --------------------------------
    # Boats sail a real sea path (A* on water cells) for expedition
    # wars, naval-tactic battles, or sides fielding a navy.
    fleets = []
    try:
        _naval_battle = any(
            (b or {}).get("tactic") == "naval"
            for b in data.get("battles_log") or [])
        _has_navy = [any((p.get("navy_ships") or 0) > 0
                         for p in participants[i]) for i in (0, 1)]
        _expedition = not scene.get("shared_border")
        if scene.get("land_mask") is not None and (
                _expedition or _naval_battle or any(_has_navy)):
            def _closest_pair():
                sampled = []
                small = (width // 2, height // 2)
                for i in (0, 1):
                    m = scene["side_masks"][i].resize(
                        small, Image.NEAREST)
                    mp = m.load()
                    pts = [(x * 2, y * 2) for y in range(small[1])
                           for x in range(small[0]) if mp[x, y]]
                    sampled.append(
                        pts[::max(1, len(pts) // 300)] or pts)
                if not sampled[0] or not sampled[1]:
                    return None
                return min(
                    ((a, b) for a in sampled[0] for b in sampled[1]),
                    key=lambda ab: math.hypot(ab[0][0] - ab[1][0],
                                              ab[0][1] - ab[1][1]))
            pair = scene.get("route") or _closest_pair()
            if pair:
                sail_sides = []
                if _expedition:
                    sail_sides = [winner] if winner is not None else [0, 1]
                else:
                    sail_sides = [i for i in (0, 1)
                                  if _has_navy[i] or _naval_battle]
                boat_size = int(max(26, min(44, 20 + 6 * math.log2(
                    max(1.0, scene["zoom"] / 3.0)))))
                for side_index in sail_sides:
                    start, shore = (pair if side_index == 0
                                    else (pair[1], pair[0]))
                    path = _sea_path(scene["land_mask"], start, shore)
                    if not path or len(path) < 2:
                        continue
                    fleets.append({
                        "side": side_index, "path": path,
                        "shore": shore,
                        "sprite": _boat_sprite(
                            participants[side_index][0], side_index,
                            size=boat_size),
                        "chip": _flag_chip(
                            participants[side_index][0], side_index,
                            w=20, h=14),
                        "boats": 5,
                    })
    except Exception:
        logger.exception("fleet setup failed")
        fleets = []
    planes = []
    for i in (0, 1):
        if any((p.get("planes") or p.get("airforce") or 0) > 0
               for p in participants[i]):
            planes.append({"side": i, "sprite": _plane_sprite(
                participants[i][0], i)})

    # Civil-war outbreak: rebel tint spreads from the rebel heartland
    # outward over the opening frames (government colour covers rebel
    # land, retreating from the deepest rebel provinces first).
    outbreak_covers = []
    if data.get("civil"):
        small = (width // 2, height // 2)
        rebel_small = scene["side_masks"][1].resize(
            small, Image.NEAREST)
        rp = rebel_small.load()
        depth = scene["dist"][0]  # distance to government land
        max_depth = 1.0
        for y in range(small[1]):
            for x in range(small[0]):
                if rp[x, y]:
                    max_depth = max(max_depth, depth[y][x])
        gov_color = _participant_color(participants[0][0], 0)
        for step in range(9):
            frac = step / 8
            alpha_small = Image.new("L", small, 0)
            ap = alpha_small.load()
            threshold = (1.0 - frac) * max_depth
            for y in range(small[1]):
                for x in range(small[0]):
                    if rp[x, y] and depth[y][x] < threshold:
                        ap[x, y] = 235
            cover = Image.new("RGBA", (width, height),
                              gov_color + (255,))
            cover.putalpha(alpha_small.resize(
                (width, height), Image.BICUBIC).filter(
                ImageFilter.GaussianBlur(2)))
            outbreak_covers.append(cover)

    # Marker flow targets: winner pours into loser land, loser
    # retreats deep and thins as the fluid front passes it.
    for marker in markers:
        ax, ay = marker["anchor"]
        gx, gy = marker["grad"]
        if winner is not None and marker["side"] == winner:
            depth = rng.uniform(46, 128)
            marker["flow"] = (ax - gx * depth + rng.uniform(-26, 26),
                              ay - gy * depth + rng.uniform(-26, 26))
            marker["fade_at"] = 2.0
        elif winner is not None:
            marker["flow"] = marker["start"]
            marker["fade_at"] = eff_at(ax, ay)
        else:
            marker["flow"] = (ax, ay)
            marker["fade_at"] = 2.0

    # Static header/footer bands + names/flags, baked once.
    static = scene["static"]
    band = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    bdraw = ImageDraw.Draw(band)
    for y in range(HEADER_H + 26):
        alpha = int(190 * max(0.0, 1 - y / (HEADER_H + 26)))
        bdraw.line([(0, y), (width, y)], fill=(8, 12, 22, alpha))
    for y in range(FOOTER_H + 18):
        alpha = int(200 * (y / (FOOTER_H + 18)))
        bdraw.line([(0, height - FOOTER_H - 18 + y),
                    (width, height - FOOTER_H - 18 + y)],
                   fill=(8, 12, 22, alpha))
    static.alpha_composite(band)
    for side_index in (0, 1):
        chip = _flag_chip(participants[side_index][0], side_index,
                          w=66, h=44)
        x = 16 if side_index == 0 else width - 16 - chip.width
        shadow = Image.new("RGBA", (chip.width + 6, chip.height + 6),
                           (0, 0, 0, 120))
        static.alpha_composite(shadow, (x - 3, 11))
        static.alpha_composite(chip, (x, 14))
        # Legend: side colour bar under the flag = territory tint.
        _ld = ImageDraw.Draw(static, "RGBA")
        _ld.rectangle([x, 14 + chip.height + 3,
                       x + chip.width, 14 + chip.height + 9],
                      fill=_participant_color(
                          participants[side_index][0],
                          side_index) + (255,))
        mx = x + chip.width + 6 if side_index == 0 else x - 30
        for member in participants[side_index][1:4]:
            mchip = _flag_chip(member, side_index, w=24, h=16)
            static.alpha_composite(mchip, (mx, 14))
            mx += 28 if side_index == 0 else -28
    # Dashed expedition route for no-shared-border wars, baked
    # into the static map under the header.
    if not scene.get("shared_border") and scene.get("route"):
        (rx0, ry0), (rx1, ry1) = scene["route"]
        rdraw = ImageDraw.Draw(static, "RGBA")
        mx, my = (rx0 + rx1) / 2, min(ry0, ry1) - 46
        steps = 42
        for i in range(steps):
            if i % 2:
                continue
            t0, t1 = i / steps, (i + 1) / steps
            def _bez(t):
                return ((1 - t) ** 2 * rx0 + 2 * (1 - t) * t * mx
                        + t * t * rx1,
                        (1 - t) ** 2 * ry0 + 2 * (1 - t) * t * my
                        + t * t * ry1)
            rdraw.line([_bez(t0), _bez(t1)],
                       fill=(245, 197, 66, 220), width=3)
        for ex, ey in ((rx0, ry0), (rx1, ry1)):
            rdraw.ellipse([ex - 5, ey - 5, ex + 5, ey + 5],
                          fill=(245, 197, 66, 255),
                          outline=(8, 10, 16, 255), width=2)
    draw = ImageDraw.Draw(static, "RGBA")
    # Side names on their own row (left/right, up to 40% each);
    # war title on the row BELOW, full width — the two can
    # never collide/truncate into each other.
    for side_index in (0, 1):
        name = _fit(draw, names[side_index], _font(20),
                    int(width * 0.40))
        _outlined_text(
            draw,
            (16 if side_index == 0 else width - 16, 72), name,
            _font(20), anchor="lm" if side_index == 0 else "rm",
            stroke=3)
        members = participants[side_index][1:]
        if members:
            # Each member name in ITS map colour (legend), so the
            # header grouping reads side -> nations -> colours.
            segments = [("+ ", GOLD)]
            for i, m in enumerate(members):
                if i:
                    segments.append((", ", GOLD))
                segments.append((
                    str(m.get("name") or "Unknown"),
                    _participant_color(m, side_index)))
            font = _font(14)
            total = sum(draw.textlength(t, font=font)
                        for t, _c in segments)
            max_w = int(width * 0.38)
            while total > max_w and len(segments) > 1:
                segments.pop()
                total = sum(draw.textlength(t, font=font)
                            for t, _c in segments)
            x = 16 if side_index == 0 else width - 16 - total
            for text, colour in segments:
                _outlined_text(draw, (x, 92), text, font,
                               fill=colour, anchor="lm", stroke=2)
                x += draw.textlength(text, font=font)
    war_title = _fit(draw, data.get("war_name") or "", _font(20),
                     int(width * 0.94))
    if war_title:
        _outlined_text(draw, (width / 2, 112), war_title,
                       _font(20), fill=GOLD, stroke=3)
    vignette = Image.new("L", (width, height), 0)
    vdraw = ImageDraw.Draw(vignette)
    vdraw.ellipse([-width * 0.35, -height * 0.30,
                   width * 1.35, height * 1.30], fill=255)
    vignette = vignette.filter(ImageFilter.GaussianBlur(90))
    vignette_img = Image.new("RGBA", (width, height), (4, 6, 12, 0))
    vignette_img.putalpha(vignette.point(lambda v: 255 - v)
                          .point(lambda v: int(v * 0.58)))

    # ---- end card (precomputed overlay) ----
    side_labels = [" + ".join(str(p.get("name") or "Unknown")
                              for p in participants[i])
                   for i in (0, 1)]
    _text = war_preview_text(data, sides, participants,
                             soldiers_now)
    headline, subline = _text["headline"], _text["subline"]
    duration_days = total_days
    # Live status card is translucent: the war map stays visible
    # behind it (a near-black card read as "video ended/broken").
    card = Image.new("RGBA", (width, height),
                     (5, 8, 16, 105 if live else 168))
    cdraw = ImageDraw.Draw(card, "RGBA")
    panel = [width * 0.08, height * 0.30, width * 0.92, height * 0.72]
    cdraw.rounded_rectangle(panel, radius=22,
                            fill=(10, 16, 28, 195 if live else 225),
                            outline=GOLD + (255,), width=3)
    if winner is not None:
        big_flag = _flag_chip(participants[winner][0], winner,
                              w=168, h=112)
        card.alpha_composite(big_flag,
                             (int(width / 2 - 84),
                              int(height * 0.335)))
        mx = int(width / 2 + 92)
        for member in participants[winner][1:3]:
            mchip = _flag_chip(member, winner, w=56, h=38)
            card.alpha_composite(mchip, (mx, int(height * 0.36)))
            mx += 62
    else:
        for i in (0, 1):
            chip = _flag_chip(participants[i][0], i, w=120, h=80)
            card.alpha_composite(
                chip, (int(width / 2 - 132 + i * 144),
                       int(height * 0.35)))
    _outlined_text(cdraw, (width / 2, height * 0.525),
                   _fit(cdraw, headline, _font(38), width * 0.78),
                   _font(38), fill=GOLD, stroke=5)
    _outlined_text(cdraw, (width / 2, height * 0.575),
                   _fit(cdraw, subline, _font(20), width * 0.78),
                   _font(20), stroke=3)
    stats = (f"Score {points[0]} - {points[1]}   ·   "
             f"{duration_days} days   ·   "
             f"{int(data.get('battles') or 0)} battles")
    _outlined_text(cdraw, (width / 2, height * 0.625), stats,
                   _font(19), stroke=3)
    casualty_line = (f"Casualties {casualties[0]:,} - "
                     f"{casualties[1]:,}")
    _outlined_text(cdraw, (width / 2, height * 0.668),
                   casualty_line, _font(18),
                   fill=(255, 170, 150), stroke=3)
    card_steps = []
    for k in range(7):
        step = card.copy()
        if k < 6:
            step.putalpha(step.getchannel("A").point(
                lambda v, f=k / 6: int(v * f)))
        card_steps.append(step)

    verdict = _text["verdict"]
    footer_label = _text["footer"]
    no_border_suffix = ""
    try:
        from bot import adjacency as _adj
        _land = [[p for part in participants[i]
                  for p in part.get("provinces") or []]
                 for i in (0, 1)]
        if _land[0] and _land[1] and not _adj.borders(
                _land[0], _land[1]):
            no_border_suffix = "   ·   naval expedition"
            footer_label += no_border_suffix
    except Exception:
        pass

    def soldiers_value(i, battle_t, sweep_t):
        """Ticking strength: grind to the current army. Live wars
        stop there for BOTH sides (no collapse cliff); finished
        wars keep the loser's cliff in the decisive sweep."""
        start, end = soldiers_start[i], soldiers_end[i]
        if live:
            return _lerp(start, end, _pacing(battle_t))
        if winner is not None and i == loser:
            mid = _lerp(start, end, 0.32)
            if sweep_t <= 0:
                return _lerp(start, mid, _pacing(battle_t))
            return _lerp(mid, end, _pacing(sweep_t))
        if winner is not None and i == winner:
            mid = _lerp(start, end, 0.55)
            if sweep_t <= 0:
                return _lerp(start, mid, _pacing(battle_t))
            return _lerp(mid, end, _ease(sweep_t))
        return _lerp(start, end, _pacing(max(battle_t, sweep_t)))

    # Palette from the opening state: every side's tint/flag and
    # the gold text are present there (final state hides the loser).
    palette_src = static.convert("RGB")
    pdraw = ImageDraw.Draw(palette_src)
    for i, swatch in enumerate([GOLD, TEXT, (10, 16, 28),
                                (255, 170, 150), (255, 150, 70)]):
        pdraw.rectangle([i * 60, height - 44, i * 60 + 60, height],
                        fill=swatch)
    palette_img = palette_src.quantize(
        colors=96, method=Image.Quantize.MEDIANCUT)
    marker_shadow = None  # sized per chip in frame render
    header_strip = static.crop((0, 0, width, HEADER_H)).copy()
    footer_strip = static.crop(
        (0, height - FOOTER_H, width, height)).copy()

    def _render_frame(frame_no):
        """One quantized frame; pure (reads shared precomputed
        layers, writes only its own image) so frames render in
        parallel without starving the bot event loop — the whole
        render already runs in an executor thread."""
        t = frame_no / (total_frames - 1)
        if live:
            # Live phases: opening .00-.06, recorded battles/front
            # .06-.86 (momentum + win chance follow the real log
            # in BOTH directions), live status card .86-1. There
            # is no decisive sweep and no capitulation: the war
            # has not been decided.
            battle_t = min(1.0, max(0.0, (t - 0.06) / 0.80))
            sweep_t = 0.0
        else:
            # Finished phases: opening .00-.06, battles .06-.44,
            # decisive .44-.80, final map .80-.86, end card .86-1.
            battle_t = min(1.0, max(0.0, (t - 0.06) / 0.38))
            sweep_t = min(1.0, max(0.0, (t - 0.44) / 0.36))
        advance = _pacing(sweep_t) if winner is not None else 0.0
        momentum = _sample_series(momentum_values,
                                  _ease(battle_t))
        chance0 = _sample_series(chance_values, _ease(battle_t))
        if winner is not None and sweep_t > 0:
            target = 1.0 if winner == 0 else -1.0
            momentum = _lerp(momentum, target, _ease(sweep_t))
        elif outcome["kind"] == "peace" and sweep_t > 0:
            momentum = _lerp(momentum, 0.0, _ease(sweep_t))
        img = static.copy()
        if outbreak_covers and t < 0.16:
            pos = (t / 0.16) * 8
            k = min(7, int(pos))
            frac = pos - k
            if frac > 0.02:
                img.alpha_composite(Image.blend(
                    outbreak_covers[k], outbreak_covers[k + 1],
                    frac))
            else:
                img.alpha_composite(outbreak_covers[k])

        # Fluid sweep: crossfade precomputed SDF steps.
        if sweep_overlays and advance > 0:
            # Crossfade adjacent SDF steps: the front morphs every
            # frame instead of jumping step-to-step.
            pos = advance * sweep_steps
            k = min(sweep_steps - 1, int(pos))
            frac = pos - k
            img.alpha_composite(sweep_overlays[k])
            if frac > 0.02 and k + 1 <= sweep_steps:
                nxt = sweep_overlays[k + 1].copy()
                nxt.putalpha(nxt.getchannel("A").point(
                    lambda v, f=frac: int(v * f)))
                img.alpha_composite(nxt)
            edge = sweep_edges[k]
            if frac > 0.02 and k + 1 <= sweep_steps:
                edge = Image.blend(
                    sweep_edges[k].convert("RGBA"),
                    sweep_edges[k + 1].convert("RGBA"), frac)
            img.alpha_composite(edge)
        elif abs(momentum) > 0.04 and sweep_t == 0 and \
                (live or not timeline_units):
            creep_winner = 0 if momentum > 0 else 1
            level = min(1.0, abs(momentum) * 1.25) * \
                (0.3 + 0.7 * battle_t)
            overlay = Image.new(
                "RGBA", (width, height),
                _participant_color(
                    participants[creep_winner][0], creep_winner)
                + (255,))
            overlay.putalpha(scene["creep_alpha"][creep_winner]
                             .point(lambda v, lv=level:
                                    int(v * lv)))
            img.alpha_composite(overlay)

        # Original border glow, fading as the fluid front takes over.
        pulse = 0.72 + 0.28 * math.sin(frame_no * 0.21)
        glow_alpha = pulse * (1.0 - 0.85 * advance)
        if glow_alpha > 0.03:
            glow = scene["front_glow"].copy()
            glow.putalpha(glow.getchannel("A").point(
                lambda v, p=glow_alpha: int(v * p)))
            img.alpha_composite(glow)
            core = scene["front_core"].copy()
            core.putalpha(core.getchannel("A").point(
                lambda v, p=1.0 - advance: int(v * p)))
            img.alpha_composite(core)

        # Battle glows: front early, deeper into loser land later.
        if flash_points and 0.03 < t < (0.86 if live else 0.72):
            for k, (fx, fy) in enumerate(flash_points):
                phase = (t * 7 + k / len(flash_points)) % 1
                if phase < 0.4:
                    strength = math.sin(math.pi * phase / 0.4)
                    size = int(44 + 42 * strength)
                    sprite = glow_sprite.resize((size, size),
                                                Image.BICUBIC)
                    sprite.putalpha(sprite.getchannel("A").point(
                        lambda v, s=strength: int(v * s)))
                    img.alpha_composite(
                        sprite, (int(fx - size / 2),
                                 int(fy - size / 2)))

        # Battle particles: deterministic sparks at flash points.
        if flash_points and 0.03 < t < (0.86 if live else 0.80):
            pdraw = ImageDraw.Draw(img, "RGBA")
            for k, (fx, fy) in enumerate(flash_points):
                for j in range(16):
                    life = ((frame_no * 0.045) + j / 16
                            + k * 0.37) % 1.0
                    ang = (j * 2.399 + k * 1.7
                           + frame_no * 0.01)
                    rad = 6 + 46 * life
                    px = fx + math.cos(ang) * rad
                    py = fy + math.sin(ang) * rad * 0.72 \
                        - 14 * life
                    a = int(220 * (1 - life))
                    r = 2.6 * (1 - life) + 0.8
                    pdraw.ellipse([px - r, py - r, px + r, py + r],
                                  fill=(255, 190, 90, a))

        # Province capture flash + name pop as the front passes.
        if capture_units and sweep_t > 0 and t < 0.855:
            for unit in capture_units:
                dt = advance - unit["at"]
                if -0.01 < dt < 0.055:
                    f = 1 - abs(dt - 0.02) / 0.04
                    if f <= 0:
                        continue
                    flash = Image.new("RGBA", (width, height),
                                      (255, 240, 200, 0))
                    fdraw = ImageDraw.Draw(flash)
                    for ring in unit["rings"]:
                        fdraw.polygon(
                            ring,
                            fill=(255, 240, 200, int(150 * f)),
                            outline=(255, 210, 90, int(230 * f)),
                            width=2)
                    img.alpha_composite(flash)
                    cx, cy = unit["centroid"]
                    pop = 1 + 0.35 * math.sin(
                        math.pi * min(1.0, max(0.0, dt / 0.055)))
                    _outlined_text(
                        ImageDraw.Draw(img, "RGBA"),
                        (cx, cy - 14 * pop), unit["name"],
                        _font(int(capture_font * pop)), fill=GOLD, stroke=3)

        # Captured provinces flip in order during battles phase.
        if timeline_units and battle_t > 0:
            flip = Image.new("RGBA", (width, height), (0, 0, 0, 0))
            fdraw2 = ImageDraw.Draw(flip)
            n = len(timeline_units)
            for i, unit in enumerate(timeline_units):
                at = (i + 1) / (n + 1)
                if battle_t < at:
                    continue
                fade = min(1.0, (battle_t - at) * (n + 1) * 3)
                for ring in unit["rings"]:
                    fdraw2.polygon(
                        ring,
                        fill=unit["color"] + (int(208 * fade),))
            img.alpha_composite(flip)

        # Navy: boats sail the sea path, land, troops pour ashore.
        for fleet in fleets:
            sail = _ease(min(1.0, max(0.0, (t - 0.05) / 0.39)))
            for bi in range(fleet["boats"]):
                prog = min(1.0, max(0.0, sail * 1.38 - bi * 0.095))
                if prog <= 0:
                    continue
                (bx, by), (hx, hy) = _path_point(fleet["path"], prog)
                # Formation offset perpendicular to heading.
                off = (bi - (fleet["boats"] - 1) / 2) * 23
                bx += -hy * off
                by += hx * off
                bob = math.sin(frame_no * 0.11 + bi * 1.7) * 1.6
                sprite = fleet["sprite"]
                if hx < 0:
                    sprite = sprite.transpose(
                        Image.Transpose.FLIP_LEFT_RIGHT)
                fade = 1.0
                if t > 0.62 and not live:
                    fade = max(0.25, 1.0 - (t - 0.62) / 0.18)
                if fade < 1.0:
                    sprite = sprite.copy()
                    sprite.putalpha(sprite.getchannel("A").point(
                        lambda v, f=fade: int(v * f)))
                # Wake: fading V behind the hull.
                wdraw = ImageDraw.Draw(img, "RGBA")
                for wk in range(3):
                    back = 10 + wk * 7
                    spread = 4 + wk * 5
                    alpha = int(80 * fade * (1 - wk / 3))
                    wdraw.line(
                        [(bx - hx * back - hy * spread,
                          by - hy * back + hx * spread + bob),
                         (bx - hx * 6, by - hy * 6 + bob)],
                        fill=(220, 240, 255, alpha), width=2)
                    wdraw.line(
                        [(bx - hx * back + hy * spread,
                          by - hy * back - hx * spread + bob),
                         (bx - hx * 6, by - hy * 6 + bob)],
                        fill=(220, 240, 255, alpha), width=2)
                img.alpha_composite(
                    sprite,
                    (int(bx - sprite.width / 2),
                     int(by - sprite.height / 2 + bob)))
            # Landing flash + troops pouring inland.
            if 0.40 < t < 0.66:
                sx, sy = fleet["shore"]
                land_t = min(1.0, max(0.0, (t - 0.42) / 0.08))
                if land_t < 1.0:
                    ring_r = 8 + 34 * land_t
                    fdraw = ImageDraw.Draw(img, "RGBA")
                    fdraw.ellipse(
                        [sx - ring_r, sy - ring_r * 0.6,
                         sx + ring_r, sy + ring_r * 0.6],
                        outline=(255, 214, 120,
                                 int(230 * (1 - land_t))), width=3)
                enemy_anchor = scene["anchors"][1 - fleet["side"]]
                dx = enemy_anchor[0] - sx
                dy = enemy_anchor[1] - sy
                norm = math.hypot(dx, dy) or 1.0
                for ti in range(8):
                    tp = _ease(min(1.0, max(
                        0.0, (t - 0.44) / 0.18 - ti * 0.07)))
                    if tp <= 0:
                        continue
                    spread = (ti - 3.5) * 13
                    tx_ = sx + dx / norm * 74 * tp - dy / norm * spread * tp
                    ty_ = sy + dy / norm * 74 * tp + dx / norm * spread * tp
                    chip = fleet["chip"]
                    img.alpha_composite(
                        chip, (int(tx_ - chip.width / 2),
                               int(ty_ - chip.height / 2)))
        # Air strikes: plane flybys with contrails.
        for plane in planes:
            for k in range(2):
                fly = ((t * 2.2 + k * 0.5
                        + plane["side"] * 0.27) % 1.0)
                if not (0.06 < t < (0.86 if live else 0.80)):
                    continue
                start = scene["anchors"][plane["side"]]
                end = scene["anchors"][1 - plane["side"]]
                px = _lerp(start[0], end[0], fly)
                py = _lerp(start[1], end[1], fly) \
                    - math.sin(math.pi * fly) * 46
                sprite = plane["sprite"]
                if end[0] < start[0]:
                    sprite = sprite.transpose(
                        Image.Transpose.FLIP_LEFT_RIGHT)
                cdraw2 = ImageDraw.Draw(img, "RGBA")
                for wk in range(4):
                    back = fly - 0.012 * (wk + 1)
                    if back < 0:
                        continue
                    cx_ = _lerp(start[0], end[0], back)
                    cy_ = _lerp(start[1], end[1], back) \
                        - math.sin(math.pi * back) * 46
                    cdraw2.ellipse(
                        [cx_ - 3, cy_ - 3, cx_ + 3, cy_ + 3],
                        fill=(240, 246, 255, int(110 * (1 - wk / 4))))
                img.alpha_composite(
                    sprite, (int(px - sprite.width / 2),
                             int(py - sprite.height / 2)))

        # Markers flow: deploy to front, then pour/retreat/thin.
        for marker in markers:
            side_index = marker["side"]
            deploy = _ease(min(1, max(
                0, battle_t * 1.3 - marker["lag"])))
            ax, ay = marker["anchor"]
            gx, gy = marker["grad"]
            adv = momentum if side_index == 0 else -momentum
            front_pos = (ax - gx * adv * 13, ay - gy * adv * 13)
            x = _lerp(marker["start"][0], front_pos[0], deploy)
            y = _lerp(marker["start"][1], front_pos[1], deploy)
            if sweep_t > 0:
                flow = _ease(min(1, max(
                    0, advance * 1.25 - marker["lag"] * 0.5)))
                x = _lerp(x, marker["flow"][0], flow)
                y = _lerp(y, marker["flow"][1], flow)
            x += math.sin(frame_no * 0.07 + marker["phase"]) * \
                marker["wander"]
            y += math.cos(frame_no * 0.06 + marker["phase"]) * \
                marker["wander"] * 0.7
            alpha = 1.0
            if data.get("civil") and side_index == 1 and t < 0.16:
                alpha = min(1.0, t / 0.16 + 0.15)
            if winner is not None and side_index == loser:
                # Pocket collapse: markers vanish as front passes.
                alpha = max(0.0, min(
                    1.0, (marker["fade_at"] + 0.06 - advance) / 0.12))
                if alpha <= 0.02:
                    continue
            chip = marker["chip"]
            if alpha < 1.0:
                chip = chip.copy()
                chip.putalpha(chip.getchannel("A").point(
                    lambda v, a=alpha: int(v * a)))
            shadow = Image.new(
                "RGBA", (chip.width, chip.height),
                (0, 0, 0, int(110 * min(1.0, alpha))))
            img.alpha_composite(
                shadow, (int(x - chip.width / 2) + 2,
                         int(y - chip.height / 2) + 3))
            img.alpha_composite(
                chip, (int(x - chip.width / 2),
                       int(y - chip.height / 2)))
        # Camera: slow push toward the front, easing back for the
        # end card. Map layer only (text drawn after stays put).
        if front_centroid is not None and t < 0.90:
            zoom = 1.0 + 0.04 * math.sin(
                math.pi * min(1.0, t / 0.90)) ** 1.5
            if zoom > 1.004:
                cw, ch = width / zoom, height / zoom
                ccx = _lerp(width / 2, front_centroid[0], 0.30)
                ccy = _lerp(height / 2, front_centroid[1], 0.30)
                x0 = max(0.0, min(width - cw, ccx - cw / 2))
                y0 = max(0.0, min(height - ch, ccy - ch / 2))
                # Crop/resize push-in. (Affine sub-pixel resampling
                # every frame tripled GIF size; zoom curve is
                # eased so crop steps are sub-pixel most frames.)
                img = img.crop((int(x0), int(y0),
                                int(x0 + cw), int(y0 + ch))) \
                    .resize((width, height), Image.BICUBIC)
                # Header/footer (names, flags) stay locked.
                img.alpha_composite(header_strip, (0, 0))
                img.alpha_composite(
                    footer_strip, (0, height - FOOTER_H))
        draw = ImageDraw.Draw(img, "RGBA")

        # Date counter: finished wars tick faster in the collapse;
        # live wars run declaration -> today with the battles.
        date_t = (_ease(battle_t) if live
                  else _pacing(min(1.0, t / 0.82)))
        if declared:
            current = declared + timedelta(days=total_days * date_t)
            date_text = current.strftime("%Y/%m/%d")
        else:
            date_text = f"DAY {1 + int(total_days * date_t)}"
        _outlined_text(draw, (width / 2, 38), date_text, _font(40),
                       stroke=5)
        if live:
            _outlined_text(draw, (width / 2, 60), "LIVE",
                           _font(15), fill=(255, 110, 110), stroke=2)

        # Troop counts live in HUD corners under each flag/name,
        # upright — never giant rotated numbers over territory.
        for side_index in (0, 1):
            if winner is not None and side_index == loser \
                    and t >= 0.845:
                continue
            value = soldiers_value(side_index, battle_t, sweep_t)
            text = f"{max(0, int(round(value))):,} soldiers"
            font_size = 26
            while font_size > 16 and \
                    draw.textlength(text, font=_font(font_size)) > 230:
                font_size -= 2
            cx = 16 if side_index == 0 else width - 16
            _outlined_text(
                draw, (cx, HEADER_H + 22), text, _font(font_size),
                fill=TEXT,
                anchor="lm" if side_index == 0 else "rm", stroke=4)
        draw = ImageDraw.Draw(img, "RGBA")

        # Phase label + footer score/win-chance bar.
        if live:
            if t < 0.06:
                phase_label = "Declaration"
            elif t < 0.86:
                phase_label = ("Battles - front follows the log"
                               if momentum >= 0 else
                               "Battles - the other side pushes")
            else:
                phase_label = ""
        elif data.get("civil"):
            if t < 0.16:
                phase_label = "Outbreak - the nation splits"
            elif t < 0.44:
                phase_label = "Battles"
            elif t < 0.80:
                phase_label = "Decisive offensive"
            elif t < 0.86:
                phase_label = ("Reunification" if winner == 0
                               else "The old order falls")
            else:
                phase_label = ""
        elif t < 0.06:
            phase_label = "Declaration"
        elif t < 0.44:
            phase_label = "Battles"
        elif t < 0.80:
            phase_label = "Decisive offensive" \
                if winner is not None else "Negotiations"
        elif t < 0.86:
            phase_label = "Capitulation" if winner is not None \
                else "Peace"
        else:
            phase_label = ""
        if phase_label and not scene.get("shared_border"):
            phase_label += " - naval expedition, no shared border"
        if phase_label:
            _tb = int(data.get("battles") or 0)
            if _tb:
                _done = int(round(_tb * (battle_t if live else min(
                    1.0, battle_t * 0.7 + sweep_t * 0.3))))
                phase_label += f"  ·  battle {_done}/{_tb}"
            _outlined_text(draw, (width / 2, height - FOOTER_H - 24),
                           phase_label, _font(17), fill=GOLD,
                           stroke=3)
        strip_y = height - FOOTER_H
        # Score ticks up with the recorded battles instead of
        # showing the current score from frame one.
        score_t = _ease(battle_t) if live else _pacing(
            min(1.0, t / 0.82))
        live_points = [int(round(points[i] * score_t))
                       for i in (0, 1)]
        total_points = max(1, points[0] + points[1])
        if live:
            # Bar = win chance, swinging with the battle log.
            share = chance0 / 100.0
        else:
            share = 0.5 + ((points[0] / total_points
                            if sum(points) else 0.5) - 0.5) * score_t
        share = max(0.08, min(0.92, share))
        bar_w = int(width * share)
        draw.rectangle([0, strip_y, bar_w, strip_y + 6],
                       fill=_participant_color(
                           participants[0][0], 0) + (255,))
        draw.rectangle([bar_w, strip_y, width, strip_y + 6],
                       fill=_participant_color(
                           participants[1][0], 1,
                           other=_participant_color(
                               participants[0][0], 0)) + (255,))
        if live:
            # Both chances, changing as battles land: either side
            # can still win, so neither is written off.
            live_label = (
                f"{live_points[0]} - {live_points[1]}   ·   "
                f"{names[0]} {chance0:.0f}% · "
                f"{names[1]} {100.0 - chance0:.0f}% win chance"
                + no_border_suffix)
        elif winner is not None and t < 0.86:
            live_label = (f"{live_points[0]} - {live_points[1]}   ·   "
                          f"{names[winner]} advancing"
                          if sweep_t > 0 else
                          f"{live_points[0]} - {live_points[1]}   ·   "
                          f"{names[winner]} leads") + no_border_suffix
        else:
            live_label = footer_label.replace(
                f"{points[0]} - {points[1]}",
                f"{live_points[0]} - {live_points[1]}") \
                + no_border_suffix
        if no_border_suffix and draw.textlength(
                live_label, font=_font(19)) > width - 32:
            live_label = live_label.replace(no_border_suffix, "")
        label = _fit(draw, live_label, _font(19), width - 32)
        _outlined_text(draw, (width / 2, strip_y + 27), label,
                       _font(19), stroke=3)

        img.alpha_composite(vignette_img)
        if t >= 0.86:
            card_t = _ease(min(1.0, (t - 0.86) / 0.035))
            if card_t >= 1.0:
                img.alpha_composite(card_steps[6])
            else:
                faded = card.copy()
                faded.putalpha(faded.getchannel("A").point(
                    lambda v, f=card_t: int(v * f)))
                img.alpha_composite(faded)
        # No fade to black: first/last frames hold the map/end
        # card (black bookends read as a broken GIF).
        frame = img.convert("RGB")
        if max_width and frame.width > max_width:
            frame = frame.resize(
                (max_width, max(1, round(
                    frame.height * max_width / frame.width))),
                Image.LANCZOS)
        return frame.quantize(
            palette=palette_img, dither=Image.Dither.NONE)

    # Parallel frame rendering, capped workers.
    import os
    from concurrent.futures import ThreadPoolExecutor, as_completed
    workers = max(1, min(8, (os.cpu_count() or 2)))
    frames = [None] * total_frames
    done = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_render_frame, i): i
                   for i in range(total_frames)}
        for fut in as_completed(futures):
            frames[futures[fut]] = fut.result()
            done += 1
            if progress is not None and done % 12 == 0:
                try:
                    progress(done, total_frames)
                except Exception:
                    pass

    if progress is not None:
        try:
            progress(total_frames, total_frames)
        except Exception:
            pass
    buf = BytesIO()
    frames[0].save(buf, format="GIF", save_all=True,
                   append_images=frames[1:],
                   duration=max(20, round(12000 / total_frames)),
                   loop=0, optimize=True)  # uniform 30ms delays; optimize only compresses
    return buf.getvalue()


# ---- data assembly (sync; call via asyncio.to_thread) -----------------

def _rebel_flag_b64(gov_flag_b64):
    """Rebel flag variant: the government flag drowned in crimson
    with a black diagonal, or crimson/black bands if none."""
    img = None
    if gov_flag_b64:
        try:
            img = Image.open(BytesIO(base64.b64decode(
                gov_flag_b64))).convert("RGB").resize((180, 120))
            img = Image.blend(
                img, Image.new("RGB", (180, 120), (160, 30, 35)),
                0.55)
        except Exception:
            img = None
    if img is None:
        img = Image.new("RGB", (180, 120), (160, 30, 35))
        draw = ImageDraw.Draw(img)
        draw.rectangle([0, 80, 180, 120], fill=(25, 25, 30))
        draw.ellipse([65, 25, 115, 75], fill=(245, 197, 66),
                     outline=(255, 255, 255), width=4)
    draw = ImageDraw.Draw(img)
    draw.line([(0, 120), (180, 0)], fill=(15, 15, 20), width=16)
    buf = BytesIO()
    img.save(buf, "PNG")
    return base64.b64encode(buf.getvalue()).decode()


def _assemble_civil_preview_data(db, war):
    """Renderer input for a civil war: government (attacker) vs
    rebel faction (defender), provinces = the initial split so the
    full arc animates even after reunification/secession."""
    from bot import civil_war as cw_mod
    civil = war.get("civil") or {}
    uid = str(war.get("attacker_id"))
    civ = db.get_civilization(uid) or {}
    nation = civil.get("nation_name") or civ.get("name") or "Unknown"
    rebel = civil.get("rebel_name") or cw_mod.rebel_name(nation)
    gov_provinces = (civil.get("initial_loyalist_territories")
                     or civil.get("loyalist_territories") or [])
    rebel_provinces = (civil.get("initial_rebel_territories")
                       or civil.get("rebel_territories") or [])
    log = list(war.get("battles_log") or [])
    gov_wins = int(civil.get("player_wins") or 0) or sum(
        1 for b in log if b.get("outcome") == "attacker")
    rebel_wins = int(civil.get("rebel_wins") or 0) or sum(
        1 for b in log if b.get("outcome") == "defender")
    try:
        from bot import war_names
        war_name = war_names.war_display_name(db, war)
    except Exception:
        war_name = war.get("war_name")
    return {
        "war_id": str(war.get("id")),
        "war_name": war_name,
        "result": war.get("result"),
        "declared_at": war.get("declared_at"),
        "ended_at": war.get("ended_at"),
        "battles": len(log) or gov_wins + rebel_wins,
        "battles_log": log,
        "civil": True,
        "nation_name": nation,
        "sides": [
            {"points": gov_wins, "losses_inflicted": 0,
             "principal": {
                 "id": uid, "name": nation,
                 "username": civ.get("discord_username"),
                 "color": civ.get("map_color"),
                 "flag_image_b64": civ.get("flag_image_b64"),
                 "soldiers": int((civ.get("military") or {})
                                 .get("soldiers") or 0),
                 "provinces": list(gov_provinces)},
             "members": []},
            {"points": rebel_wins, "losses_inflicted": 0,
             "principal": {
                 "id": cw_mod.rebel_id(uid), "name": rebel,
                 "color": civil.get("rebel_color")
                 or cw_mod.rebel_color(civ.get("map_color")),
                 "flag_image_b64": _rebel_flag_b64(
                     civ.get("flag_image_b64")),
                 "soldiers": int(civil.get("rebel_strength") or 0),
                 "provinces": list(rebel_provinces)},
             "members": []}],
    }


def ownership_timeline(war, current_by_uid, battles_log):
    """(start_by_uid, captures) for a war preview.

    Opening frame must be WAR-START ownership, not current: user
    bug 2026-12-28 — attacker started Norway-only, took Finland/
    Sweden/Denmark/Germany, preview opened already owning them.
    Prefer the declare-time ``start_provinces`` snapshot; when it
    is missing (pre-snapshot wars, coalition members), reconstruct
    by reversing battles_log captures from current ownership.
    captures = ordered [{province, from_id, to_id}] flipping start
    -> current (log order first, then any snapshot/current diff
    the capped log missed)."""
    war = war or {}
    current = {str(uid): [str(x) for x in (provs or [])]
               for uid, provs in (current_by_uid or {}).items()}
    owner_now = {}
    for uid, provs in current.items():
        for prov in provs:
            owner_now[prov] = uid
    log_captures = []
    for battle in battles_log or []:
        battle = battle or {}
        captured = battle.get("province_captured")
        if not captured:
            continue
        outcome = battle.get("outcome")
        if outcome == "attacker":
            winner, loser = (str(battle.get("attacker_id") or ""),
                             str(battle.get("defender_id") or ""))
        elif outcome == "defender":
            winner, loser = (str(battle.get("defender_id") or ""),
                             str(battle.get("attacker_id") or ""))
        else:
            continue
        for prov in (x.strip() for x in str(captured).split(",")):
            if prov and winner:
                log_captures.append({"province": prov,
                                     "from_id": loser or None,
                                     "to_id": winner})
    snapshot = war.get("start_provinces") or {}
    start_owner = {}
    have_snapshot = False
    if isinstance(snapshot, dict):
        for uid, provs in snapshot.items():
            if isinstance(provs, list) and provs:
                have_snapshot = True
                for prov in provs:
                    start_owner[str(prov)] = str(uid)
    if not have_snapshot:
        # Reverse captures from current ownership.
        start_owner = dict(owner_now)
        for cap in reversed(log_captures):
            if cap["from_id"]:
                start_owner[cap["province"]] = cap["from_id"]
            else:
                start_owner.pop(cap["province"], None)
    else:
        # Snapshot covers principals; fill coalition members /
        # provinces the snapshot doesn't mention by reversing log
        # captures for them, else assume owned since the start.
        for prov, uid in owner_now.items():
            start_owner.setdefault(prov, uid)
        for cap in reversed(log_captures):
            prov = cap["province"]
            if prov not in (snapshot.get(cap["to_id"]) or []) and \
                    cap["from_id"]:
                # Captured during war: at start it was the loser's,
                # unless snapshot says winner already had it.
                if start_owner.get(prov) == cap["to_id"]:
                    start_owner[prov] = cap["from_id"]
    # Ordered captures: log order (deduped to net flips), then diff.
    captures, seen = [], set()
    for cap in log_captures:
        prov = cap["province"]
        if prov in seen:
            continue
        if start_owner.get(prov) != owner_now.get(prov):
            captures.append({"province": prov,
                             "from_id": start_owner.get(prov),
                             "to_id": owner_now.get(prov)})
            seen.add(prov)
    for prov in sorted(set(start_owner) | set(owner_now)):
        if prov not in seen and \
                start_owner.get(prov) != owner_now.get(prov):
            captures.append({"province": prov,
                             "from_id": start_owner.get(prov),
                             "to_id": owner_now.get(prov)})
    start_by_uid = {uid: [] for uid in current}
    for prov, uid in start_owner.items():
        start_by_uid.setdefault(uid, []).append(prov)
    for uid in start_by_uid:
        start_by_uid[uid] = sorted(start_by_uid[uid])
    return start_by_uid, captures



def assemble_preview_data(db, war):
    """Build renderer input for one war doc (with id)."""
    from bot import civil_war as _cw_mod
    if _cw_mod.is_civil_war(war):
        return _assemble_civil_preview_data(db, war)
    from bot import coalition as coal
    from bot import war_score
    coalitions = coal.active_coalitions(db, war.get("id")) \
        if war.get("result") == "ongoing" else \
        [c for c in coal._all_coalitions(db)
         if str(c.get("war_id")) == str(war.get("id"))]
    sides_map = coal.war_sides(war, coalitions)
    territories = {}
    try:
        territories = db.get_all_territories() or {}
    except Exception:
        logger.exception("territory read for war preview failed")
    provinces_by_owner = {}
    for province, info in territories.items():
        owner = str((info or {}).get("owner_id") or "")
        if owner:
            provinces_by_owner.setdefault(owner, []).append(province)
    score = war_score.war_score_for(db, war) or {}
    points = score.get("points") or {}
    inflicted = score.get("losses_inflicted") or {}

    try:
        from bot import pacts as _pacts
        _pact_by_member = _pacts.pact_info_by_member(db)
    except Exception:
        _pact_by_member = {}

    def participant(uid):
        civ = db.get_civilization(uid) or {}
        pact = _pact_by_member.get(str(uid)) or {}
        color = pact.get("color") or civ.get("map_color")
        flag_b64 = civ.get("flag_image_b64")
        puppet_of_name = None
        if civ.get("puppet_of"):
            # Puppet: overlord colour (tinted) + overlord flag,
            # own name — same as .map / interactive map.
            over = db.get_civilization(
                str(civ["puppet_of"])) or {}
            puppet_of_name = over.get("name")
            oc = _hex_rgb(over.get("map_color"))
            if oc:
                color = "#%02x%02x%02x" % tuple(
                    int(c + (255 - c) * 0.38) for c in oc)
            flag_b64 = over.get("flag_image_b64") or flag_b64
        return {
            "id": str(uid),
            "name": civ.get("name") or "Unknown",
            "username": civ.get("discord_username"),
            # Pact-mates render in the faction colour family.
            "color": color,
            "pact": pact.get("name"),
            "puppet_of": puppet_of_name,
            "flag_image_b64": flag_b64,
            "soldiers": int((civ.get("military") or {})
                            .get("soldiers") or 0),
            "provinces": provinces_by_owner.get(str(uid), []),
            "navy_ships": int(civ.get("navy_ships") or 0),
            "planes": int(civ.get("planes")
                          or (civ.get("airforce") or {}).get(
                              "planes") or 0)
            if isinstance(civ.get("airforce"), dict)
            else int(civ.get("planes") or 0),
        }

    battles_log = score.get("battles_log") or \
        ([score["last_battle"]] if score.get("last_battle") else [])
    all_uids = [str(uid) for principal in
                (str(war.get("attacker_id")),
                 str(war.get("defender_id")))
                for uid in sides_map.get(principal, [principal])]
    start_by_uid, captures = ownership_timeline(
        war, {uid: provinces_by_owner.get(uid, [])
              for uid in all_uids}, battles_log)

    def participant_start(uid):
        part = participant(uid)
        part["end_provinces"] = list(part["provinces"])
        part["provinces"] = start_by_uid.get(str(uid), [])
        return part

    sides = []
    for principal in (str(war.get("attacker_id")),
                      str(war.get("defender_id"))):
        participants = sides_map.get(principal, [principal])
        sides.append({
            "principal": participant_start(principal),
            "members": [participant_start(uid)
                        for uid in participants[1:]],
            "points": sum(int(points.get(uid) or 0)
                          for uid in participants),
            "losses_inflicted": sum(int(inflicted.get(uid) or 0)
                                    for uid in participants),
        })
    try:
        from bot import war_names
        war_name = war_names.war_display_name(db, war)
    except Exception:
        war_name = war.get("war_name")
    return {
        "war_id": str(war.get("id")),
        "war_name": war_name,
        "result": war.get("result"),
        "declared_at": war.get("declared_at"),
        "ended_at": war.get("ended_at"),
        "battles": score.get("battles") or 0,
        "estimated": bool(score.get("estimated")),
        "battles_log": battles_log,
        "captures": captures,
        "sides": sides,
    }


def list_wars(db, limit=25):
    """All wars for the picker: ongoing first, then recent finished.
    Civil wars included (mirrored into wars; active ones started
    before mirroring are backfilled here)."""
    try:
        from bot import civil_war as _cw_mod
        _cw_mod.ensure_civil_mirrors(db)
    except Exception:
        logger.exception("civil mirror backfill in list_wars failed")
    wars = []
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            wars.append(data)
    except Exception:
        logger.exception("war list scan failed")
    wars.sort(key=lambda w: (w.get("result") != "ongoing",
                             _neg_iso(w.get("declared_at"))))
    try:
        from bot import war_names
        war_names.ensure_war_names(db, wars)
    except Exception:
        logger.exception("war name backfill in list_wars failed")
    return wars[:limit]


def _neg_iso(value):
    return tuple(-ord(ch) for ch in str(value or ""))


def _demo_flag(colors, circle=None):
    img = Image.new("RGB", (180, 120))
    draw = ImageDraw.Draw(img)
    band_h = 120 // len(colors)
    for i, color in enumerate(colors):
        draw.rectangle([0, i * band_h, 180, (i + 1) * band_h],
                       fill=color)
    if circle:
        draw.ellipse([65, 35, 115, 85], fill=circle,
                     outline=(255, 255, 255), width=4)
    buf = BytesIO()
    img.save(buf, "PNG")
    return base64.b64encode(buf.getvalue()).decode()


def _historic_flag(name, color):
    try:
        from bot.bot_countries import make_flag_b64
        return make_flag_b64(color, "hard", name)
    except Exception:
        return None


def demo_war_data():
    """Seeded demo war for the picker (never written to the DB):
    Concrete Republic + Kingdom of Prussia coalition vs Napoleonic
    France, finished, full arc to victory."""
    return {
        "war_id": "demo", "result": "attacker",
        "war_name": "The First European War",
        "declared_at": "2026-12-01T00:00:00+00:00",
        "ended_at": "2026-12-26T00:00:00+00:00", "battles": 6,
        "battles_log": [
            {"attacker_id": "demo1", "defender_id": "demo3",
             "outcome": "attacker"},
            {"attacker_id": "demo3", "defender_id": "demo1",
             "outcome": "attacker"},
            {"attacker_id": "demo2", "defender_id": "demo3",
             "outcome": "defender"},
            {"attacker_id": "demo1", "defender_id": "demo3",
             "outcome": "attacker"},
            {"attacker_id": "demo2", "defender_id": "demo3",
             "outcome": "attacker"},
            {"attacker_id": "demo1", "defender_id": "demo3",
             "outcome": "attacker"}],
        "sides": [
            {"points": 41, "losses_inflicted": 88400,
             "principal": {
                 "id": "demo1", "name": "Concrete Republic",
                 "color": "#6E7278",
                 "flag_image_b64": _demo_flag(
                     [(90, 90, 95), (150, 150, 155), (60, 60, 65)],
                     (245, 197, 66)),
                 "soldiers": 104200,
                 "provinces": ["Germany", "Belgium", "Netherlands"]},
             "members": [{
                 "id": "demo2", "name": "Kingdom of Prussia",
                 "color": "#1C2531",
                 "flag_image_b64": _historic_flag(
                     "Kingdom of Prussia", "#1C2531"),
                 "soldiers": 31800,
                 "provinces": ["Italy", "Switzerland"]}]},
            {"points": 13, "losses_inflicted": 33600,
             "principal": {
                 "id": "demo3", "name": "Napoleonic France",
                 "color": "#1F3A66",
                 "flag_image_b64": _historic_flag(
                     "Napoleonic France", "#1F3A66"),
                 "soldiers": 8300,
                 "provinces": ["France", "Spain", "Portugal"]},
             "members": []}],
    }


def demo_civil_war_data():
    """Seeded demo civil war for the picker (never written to the
    DB): Concrete Republic splits, government reunifies it."""
    gov_flag = _demo_flag(
        [(90, 90, 95), (150, 150, 155), (60, 60, 65)],
        (245, 197, 66))
    return {
        "war_id": "demo-civil", "result": "attacker",
        "war_name": "The Concrete Civil War",
        "declared_at": "2026-12-05T00:00:00+00:00",
        "ended_at": "2026-12-24T00:00:00+00:00", "battles": 7,
        "civil": True, "nation_name": "Concrete Republic",
        "battles_log": [
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "defender"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "defender"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "attacker"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "attacker"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "defender"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "attacker"},
            {"attacker_id": "demo-gov",
             "defender_id": "rebels:demo-gov",
             "outcome": "attacker"}],
        "sides": [
            {"points": 34, "losses_inflicted": 41200,
             "principal": {
                 "id": "demo-gov", "name": "Concrete Republic",
                 "color": "#6E7278",
                 "flag_image_b64": gov_flag,
                 "soldiers": 68500,
                 "provinces": ["Germany", "Belgium", "Denmark"]},
             "members": []},
            {"points": 21, "losses_inflicted": 28700,
             "principal": {
                 "id": "rebels:demo-gov",
                 "name": "Free Concrete Rebels",
                 "color": "#c0392b",
                 "flag_image_b64": _rebel_flag_b64(gov_flag),
                 "soldiers": 6400,
                 "provinces": ["Poland", "Czechia",
                               "Netherlands"]},
             "members": []}],
    }
