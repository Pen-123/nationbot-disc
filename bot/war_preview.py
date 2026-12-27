"""Animated war preview GIF renderer (.warpreview).

Style: full-bleed region-cropped map animation in the spirit of
classic map-war timelapses — saturated territory tint with the
nation's flag tiled through it, a frontline that follows the real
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

Output: looping GIF, height 720, width fitted to the war region
(540-684), 18fps, ~6s, palette-quantized. When the war has a
recorded battles_log the front momentum follows the real battle
sequence; otherwise it is a stylised live-state preview and the
caption (command layer) says so.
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

HEIGHT = 720
MIN_WIDTH, MAX_WIDTH = 540, 684
FPS = 18
FRAMES = 108                     # 6s at 18fps
FRAME_MS = round(1000 / FPS)
HEADER_H = 112
FOOTER_H = 48

TEXT = (245, 247, 250)
GOLD = (245, 197, 66)
SIDE_COLORS = [(214, 69, 65), (66, 120, 214)]


def _font(size):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def _hex_rgb(value):
    try:
        from bot.customize import hex_to_rgb
        return hex_to_rgb(value)
    except Exception:
        return None


def _flag_image(participant):
    b64 = (participant or {}).get("flag_image_b64")
    if not b64:
        return None
    try:
        img = Image.open(BytesIO(base64.b64decode(b64))).convert("RGBA")
        img.load()
        return img
    except Exception:
        return None


def _saturate(color):
    r, g, b = (c / 255 for c in color)
    h, s, v = colorsys.rgb_to_hsv(r, g, b)
    s = min(1.0, s * 1.3 + 0.10)
    v = max(0.42, min(0.92, v * 1.08))
    r, g, b = colorsys.hsv_to_rgb(h, s, v)
    return (int(r * 255), int(g * 255), int(b * 255))


def _participant_color(participant, side_index):
    return _saturate(_hex_rgb((participant or {}).get("color")) or
                     SIDE_COLORS[side_index % len(SIDE_COLORS)])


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


def _flag_chip(participant, side_index, w=19, h=13):
    color = _participant_color(participant, side_index)
    chip = Image.new("RGBA", (w, h), color + (255,))
    flag = _flag_image(participant)
    if flag is not None:
        chip.alpha_composite(_cover(flag, w, h))
    else:
        draw = ImageDraw.Draw(chip)
        initial = (str(participant.get("name") or "?").strip()[:1]
                   or "?").upper()
        draw.text((w / 2, h / 2), initial, fill=(255, 255, 255),
                  font=_font(max(8, h - 4)), anchor="mm")
    draw = ImageDraw.Draw(chip)
    draw.rectangle([0, 0, w - 1, h - 1], outline=(8, 10, 16, 255),
                   width=1)
    return chip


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
    for side_index in (0, 1):
        for participant in participants[side_index]:
            for province in participant.get("provinces") or []:
                owner[_normalize(province)] = (side_index, participant)
    aliases = {"united states of america": "united states",
               "dem. rep. congo": "dr congo",
               "congo": "republic of the congo",
               "côte d'ivoire": "ivory coast",
               "cabo verde": "cape verde"}

    def owner_for(name):
        key = _normalize(name)
        return owner.get(key) or owner.get(aliases.get(key, ""))

    # Tight crop around involved provinces (largest ring each, so
    # overseas scraps don't blow the frame out to the world).
    involved = []
    for name, rings in countries:
        if owner_for(name) is None or not rings:
            continue
        biggest = max(rings, key=lambda r: (
            (max(p[0] for p in r[0]) - min(p[0] for p in r[0]))
            * (max(p[1] for p in r[0]) - min(p[1] for p in r[0]))))
        involved.extend(biggest[0])
    if involved:
        xs = [p[0] for p in involved]
        ys = [p[1] for p in involved]
        bw, bh = max(xs) - min(xs), max(ys) - min(ys)
        cx, cy = (min(xs) + max(xs)) / 2, (min(ys) + max(ys)) / 2
        aspect = max(0.74, min(0.95, (bw * 1.10) / max(1, bh * 1.10)))
        width = int(round(HEIGHT * aspect)) // 2 * 2
        width = max(MIN_WIDTH, min(MAX_WIDTH, width))
        view_h = max(bh * 1.12, bw * 1.12 / (width / HEIGHT))
        view_w = view_h * width / HEIGHT
        vx0, vy0 = cx - view_w / 2, cy - view_h / 2
        # Bias the crop so header/footer bands eat ocean/neutral
        # land rather than the war itself where possible.
        vy0 -= view_h * 0.03
    else:
        width = 576
        vx0, vy0, view_w = 0, 40, 1600
        view_h = view_w * HEIGHT / width
    scale = width / view_w

    def tx(point):
        return ((point[0] - vx0) * scale, (point[1] - vy0) * scale)

    # Ocean: vertical gradient + texture.
    ocean = Image.new("RGB", (1, HEIGHT))
    for y in range(HEIGHT):
        f = y / HEIGHT
        ocean.putpixel((0, y), (int(_lerp(30, 14, f)),
                                int(_lerp(58, 30, f)),
                                int(_lerp(92, 52, f))))
    img = ocean.resize((width, HEIGHT)).convert("RGBA")
    img.alpha_composite(_noise_overlay(width, HEIGHT, 7, 18))

    land_mask = Image.new("L", (width, HEIGHT), 0)
    land_draw = ImageDraw.Draw(land_mask)
    side_masks = [Image.new("L", (width, HEIGHT), 0) for _ in (0, 1)]
    side_draws = [ImageDraw.Draw(m) for m in side_masks]
    participant_rings = {}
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
                    min(p[1] for p in pts) > HEIGHT + 30:
                continue
            draw.polygon(pts, fill=land + (255,))
            land_draw.polygon(pts, fill=255)
            if found is not None:
                side_draws[found[0]].polygon(pts, fill=255)
                key = str(found[1].get("id"))
                participant_rings.setdefault(key, []).append(pts)
    # Land texture, masked to land.
    texture = _noise_overlay(width, HEIGHT, 19, 20)
    texture.putalpha(ImageChops.multiply(
        texture.getchannel("A"), land_mask))
    img.alpha_composite(texture)

    # Territory: saturated colour, flag tiled through it, borders.
    for side_index in (0, 1):
        for participant in participants[side_index]:
            rings = participant_rings.get(str(participant.get("id")))
            if not rings:
                continue
            mask = Image.new("L", (width, HEIGHT), 0)
            mask_draw = ImageDraw.Draw(mask)
            for ring in rings:
                mask_draw.polygon(ring, fill=255)
            color = _participant_color(participant, side_index)
            tint = Image.new("RGBA", (width, HEIGHT), color + (255,))
            tint.putalpha(mask.point(lambda v: 208 if v else 0))
            img.alpha_composite(tint)
            flag = _flag_image(participant)
            if flag is not None:
                tile_w, tile_h = 132, 88
                tile = _cover(flag, tile_w, tile_h)
                pattern = Image.new("RGBA", (width, HEIGHT),
                                    (0, 0, 0, 0))
                for ty in range(-tile_h, HEIGHT, tile_h):
                    offset = tile_w // 2 if (ty // tile_h) % 2 else 0
                    for txx in range(-tile_w + offset, width, tile_w):
                        pattern.alpha_composite(tile, (txx, ty))
                pattern.putalpha(ImageChops.multiply(
                    mask, Image.new("L", (width, HEIGHT), 46)))
                img.alpha_composite(pattern)
            edge = ImageChops.subtract(
                mask, mask.filter(ImageFilter.MinFilter(3)))
            edge_img = Image.new("RGBA", (width, HEIGHT),
                                 (255, 255, 255, 0))
            edge_img.putalpha(edge.point(lambda v: 110 if v else 0))
            img.alpha_composite(edge_img)
    # Country borders + coastline.
    draw = ImageDraw.Draw(img, "RGBA")
    for name, rings in countries:
        for points, _centroid in rings:
            pts = [tx(p) for p in points]
            if max(p[0] for p in pts) < -30 or \
                    min(p[0] for p in pts) > width + 30 or \
                    max(p[1] for p in pts) < -30 or \
                    min(p[1] for p in pts) > HEIGHT + 30:
                continue
            draw.line(pts + [pts[0]], fill=(20, 26, 22, 70), width=1)
    coast = ImageChops.subtract(
        land_mask.filter(ImageFilter.MaxFilter(3)), land_mask)
    coast_img = Image.new("RGBA", (width, HEIGHT), (8, 16, 28, 0))
    coast_img.putalpha(coast.point(lambda v: 150 if v else 0))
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
    glow = Image.new("RGBA", (width, HEIGHT), (255, 96, 48, 0))
    glow.putalpha(front_band.point(lambda v: 155 if v else 0))
    glow = glow.filter(ImageFilter.GaussianBlur(7))
    core = Image.new("RGBA", (width, HEIGHT), (255, 214, 150, 0))
    core.putalpha(front_core.point(lambda v: 170 if v else 0))
    front_points = [(x, y) for y in range(0, HEIGHT, 3)
                    for x in range(0, width, 3)
                    if front_core.getpixel((x, y))]

    # Half-res distance fields for markers / creep / anchors.
    small = (width // 2, HEIGHT // 2)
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
            (width, HEIGHT), Image.BICUBIC)
            .filter(ImageFilter.GaussianBlur(3)))

    # Centers + number anchors (inside principal's land, clear of
    # the front and of header/footer).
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
                                            else 0.7), HEIGHT * 0.46)
        principal = participants[side_index][0] \
            if participants[side_index] else {}
        rings = participant_rings.get(str(principal.get("id"))) or []
        pmask = Image.new("L", (width, HEIGHT), 0)
        pdraw = ImageDraw.Draw(pmask)
        for ring in rings:
            pdraw.polygon(ring, fill=255)
        pmask_small = pmask.resize(small, Image.NEAREST)
        pp = pmask_small.load()
        best, best_score = None, -1e18
        for y in range(small[1]):
            for x in range(small[0]):
                if not pp[x, y]:
                    continue
                fx, fy = x * 2, y * 2
                if fy < HEADER_H + 66 or fy > HEIGHT - FOOTER_H - 58:
                    continue
                if fx < 118 or fx > width - 118:
                    continue
                score = min(dist[1 - side_index][y][x], 52) * 5.0
                score -= abs(fx - centers[side_index][0]) * 0.06
                score -= abs(fy - HEIGHT * 0.52) * 0.015
                if score > best_score:
                    best, best_score = (fx, fy), score
        anchors[side_index] = best or centers[side_index]
    # Keep the two numbers from colliding.
    ax, ay = anchors[0]
    bx, by = anchors[1]
    if math.hypot(ax - bx, ay - by) < 215:
        anchors[0] = (max(118, ax - 70), max(HEADER_H + 70, ay - 56))
        anchors[1] = (min(width - 118, bx + 70),
                      min(HEIGHT - FOOTER_H - 58, by + 56))

    return {
        "w": width, "static": img, "side_masks": side_masks,
        "front_glow": glow, "front_core": core,
        "front_points": front_points, "dist": dist,
        "creep_alpha": creep_alpha, "centers": centers,
        "anchors": anchors,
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
    width = scene["w"]
    dist = scene["dist"]
    small_w, small_h = width // 2, HEIGHT // 2
    total_soldiers = max(1, sum(soldiers_now))
    markers = []
    for side_index in (0, 1):
        share = math.sqrt(soldiers_now[side_index] / total_soldiers)
        count = int(round(max(13, min(30, 40 * share))))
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
        cell = 19
        for _key, fx, fy in candidates:
            if len(placed) >= count:
                break
            jx = fx + rng.uniform(-5, 5)
            jy = fy + rng.uniform(-5, 5)
            if jy < HEADER_H + 16 or jy > HEIGHT - FOOTER_H - 14:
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
                        if math.hypot(px - jx, py - jy) < 17:
                            clash = True
            if clash:
                continue
            grid.setdefault((gx, gy), []).append((jx, jy))
            placed.append((jx, jy))
        if not placed:      # no territory / not adjacent: cluster
            cx, cy = scene["centers"][side_index]
            for _ in range(count):
                placed.append((cx + rng.uniform(-70, 70),
                               cy + rng.uniform(-70, 70)))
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
                if 0 <= sx < width and 0 <= sy < HEIGHT and \
                        own.getpixel((int(sx), int(sy))):
                    break
                depth *= 0.55
            markers.append({
                "side": side_index,
                "chip": _flag_chip(participant, side_index),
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


def _momentum_series(data, sides):
    """Front momentum over time in [-1, 1] (positive = side 0
    advancing). From the real battle sequence when recorded, else a
    smooth stylised swing toward the current score leader."""
    log = list(data.get("battles_log") or [])
    principal_ids = [str((s.get("principal") or {}).get("id"))
                     for s in sides]
    member_ids = [[principal_ids[i]] +
                  [str(m.get("id")) for m in sides[i].get("members")
                   or []] for i in (0, 1)]
    if log:
        values = [0.0]
        momentum = 0.0
        for battle in log:
            winner = battle.get("outcome")
            atk = str(battle.get("attacker_id"))
            atk_side = 0 if atk in member_ids[0] else 1
            if winner == "attacker":
                momentum += 0.34 if atk_side == 0 else -0.34
            elif winner == "defender":
                momentum += -0.34 if atk_side == 0 else 0.34
            values.append(max(-1.0, min(1.0, momentum)))
        return values
    points = [int(s.get("points") or 0) for s in sides]
    total = max(1, points[0] + points[1])
    final = (points[0] - points[1]) / total if sum(points) else 0.0
    return [0.0, final * 0.6, final]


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


def render_war_preview_gif(data):
    """Animated GIF bytes for one war (see module docstring)."""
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
    scene = _scene(data, sides, participants)
    width = scene["w"]
    names = [str((s.get("principal") or {}).get("name") or "Unknown")
             for s in sides]
    points = [int(s.get("points") or 0) for s in sides]
    soldiers_now = [sum(int(p.get("soldiers") or 0)
                        for p in participants[i]) for i in (0, 1)]
    soldiers_start = []
    for i in (0, 1):
        inflicted_on_me = int(sides[1 - i].get("losses_inflicted")
                              or 0)
        if inflicted_on_me > 0:
            soldiers_start.append(soldiers_now[i] + inflicted_on_me)
        else:
            soldiers_start.append(
                int(soldiers_now[i] * 1.18) + (40 if soldiers_now[i]
                                               else 0))
    momentum_values = _momentum_series(data, sides)
    declared = _parse_date(data.get("declared_at"))
    ended = _parse_date(data.get("ended_at")) or \
        datetime.now(timezone.utc)
    if declared and ended < declared:
        ended = declared
    total_days = max(1, (ended - declared).days) if declared else \
        max(7, int(data.get("battles") or 0) * 3)

    seed = int(hashlib.md5(
        str(data.get("war_id") or "war").encode()).hexdigest()[:8], 16)
    markers = _markers(scene, participants, soldiers_now, seed)
    rng = random.Random(seed + 5)
    front_points = scene["front_points"]
    flash_points = []
    if front_points:
        for _ in range(4):
            flash_points.append(front_points[
                rng.randrange(len(front_points))])
    glow_sprite = _glow_sprite()

    # Static header/footer bands + names/flags, baked once.
    static = scene["static"]
    band = Image.new("RGBA", (width, HEIGHT), (0, 0, 0, 0))
    bdraw = ImageDraw.Draw(band)
    for y in range(HEADER_H + 26):
        alpha = int(190 * max(0.0, 1 - y / (HEADER_H + 26)))
        bdraw.line([(0, y), (width, y)], fill=(8, 12, 22, alpha))
    for y in range(FOOTER_H + 18):
        alpha = int(200 * (y / (FOOTER_H + 18)))
        bdraw.line([(0, HEIGHT - FOOTER_H - 18 + y),
                    (width, HEIGHT - FOOTER_H - 18 + y)],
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
        # Coalition member flags, small, beside the principal's.
        mx = x + chip.width + 6 if side_index == 0 else x - 30
        for member in participants[side_index][1:4]:
            mchip = _flag_chip(member, side_index, w=24, h=16)
            static.alpha_composite(mchip, (mx, 14))
            mx += 28 if side_index == 0 else -28
    draw = ImageDraw.Draw(static, "RGBA")
    for side_index in (0, 1):
        name = _fit(draw, names[side_index], _font(20), 185)
        _outlined_text(
            draw,
            (16 if side_index == 0 else width - 16, 74), name,
            _font(20), anchor="lm" if side_index == 0 else "rm",
            stroke=3)
        members = participants[side_index][1:]
        if members:
            member_line = "+ " + ", ".join(
                str(m.get("name") or "Unknown") for m in members)
            _outlined_text(
                draw,
                (16 if side_index == 0 else width - 16, 96),
                _fit(draw, member_line, _font(14), 200), _font(14),
                fill=GOLD,
                anchor="lm" if side_index == 0 else "rm", stroke=2)
    war_title = _fit(draw, data.get("war_name") or "", _font(21),
                     int(width * 0.56))
    if war_title:
        _outlined_text(draw, (width / 2, 76), war_title, _font(21),
                       fill=GOLD, stroke=3)
    # Vignette, baked into a per-frame overlay.
    vignette = Image.new("L", (width, HEIGHT), 0)
    vdraw = ImageDraw.Draw(vignette)
    vdraw.ellipse([-width * 0.35, -HEIGHT * 0.30,
                   width * 1.35, HEIGHT * 1.30], fill=255)
    vignette = vignette.filter(ImageFilter.GaussianBlur(90))
    vignette_img = Image.new("RGBA", (width, HEIGHT), (4, 6, 12, 0))
    vignette_img.putalpha(vignette.point(lambda v: 255 - v)
                          .point(lambda v: int(v * 0.42)))

    if points[0] > points[1]:
        verdict = f"{names[0]} leads"
    elif points[1] > points[0]:
        verdict = f"{names[1]} leads"
    else:
        verdict = "Dead even"
    if data.get("result") not in (None, "ongoing"):
        verdict = "War over"
    footer_label = f"{points[0]} - {points[1]}   ·   {verdict}"

    frames = []
    for frame_no in range(FRAMES):
        t = frame_no / (FRAMES - 1)
        sweep = _ease(min(1, max(0, (t - 0.03) / 0.88)))
        momentum = _sample_series(momentum_values, sweep)
        img = static.copy()

        # Winner's tint washing into loser land near the front.
        if abs(momentum) > 0.04:
            winner = 0 if momentum > 0 else 1
            level = min(1.0, abs(momentum) * 1.25) * \
                (0.35 + 0.65 * sweep)
            overlay = Image.new(
                "RGBA", (width, HEIGHT),
                _participant_color(participants[winner][0], winner)
                + (255,))
            overlay.putalpha(scene["creep_alpha"][winner].point(
                lambda v, lv=level: int(v * lv)))
            img.alpha_composite(overlay)

        # Frontline glow (pulsing) + crisp core.
        pulse = 0.72 + 0.28 * math.sin(frame_no * 0.35)
        glow = scene["front_glow"].copy()
        glow.putalpha(glow.getchannel("A").point(
            lambda v, p=pulse: int(v * p)))
        img.alpha_composite(glow)
        img.alpha_composite(scene["front_core"])

        # Soft battle glows at points on the real front.
        if flash_points and 0.06 < sweep < 0.97:
            for k, (fx, fy) in enumerate(flash_points):
                phase = (sweep * 5 + k / len(flash_points)) % 1
                if phase < 0.4:
                    strength = math.sin(math.pi * phase / 0.4)
                    size = int(44 + 40 * strength)
                    sprite = glow_sprite.resize((size, size),
                                                Image.BICUBIC)
                    sprite.putalpha(sprite.getchannel("A").point(
                        lambda v, s=strength: int(v * s)))
                    img.alpha_composite(
                        sprite, (int(fx - size / 2),
                                 int(fy - size / 2)))

        # Flag unit markers: glide from home depth to the front,
        # pushed/retreated by momentum, gentle wander.
        for marker in markers:
            side_index = marker["side"]
            local = _ease(min(1, max(
                0, sweep * 1.25 - marker["lag"])))
            advance = (momentum if side_index == 0 else -momentum)
            ax, ay = marker["anchor"]
            gx, gy = marker["grad"]
            tx_ = ax - gx * advance * 13
            ty_ = ay - gy * advance * 13
            x = _lerp(marker["start"][0], tx_, local) + \
                math.sin(frame_no * 0.32 + marker["phase"]) * \
                marker["wander"]
            y = _lerp(marker["start"][1], ty_, local) + \
                math.cos(frame_no * 0.27 + marker["phase"]) * \
                marker["wander"] * 0.7
            chip = marker["chip"]
            shadow = Image.new("RGBA", (chip.width, chip.height),
                               (0, 0, 0, 110))
            img.alpha_composite(
                shadow, (int(x - chip.width / 2) + 2,
                         int(y - chip.height / 2) + 3))
            img.alpha_composite(
                chip, (int(x - chip.width / 2),
                       int(y - chip.height / 2)))
        draw = ImageDraw.Draw(img, "RGBA")

        # Date counter, top center.
        if declared:
            current = declared + timedelta(days=total_days * sweep)
            date_text = current.strftime("%Y/%m/%d")
        else:
            date_text = f"DAY {1 + int(total_days * sweep)}"
        _outlined_text(draw, (width / 2, 38), date_text, _font(40),
                       stroke=5)

        # Ticking troop numbers inside home territory.
        for side_index in (0, 1):
            value = int(round(_lerp(soldiers_start[side_index],
                                    soldiers_now[side_index],
                                    sweep)))
            value += int(3 * math.sin(frame_no * 1.7 + side_index * 2))
            text = f"{max(0, value):,}"
            font_size = 40
            while font_size > 24 and \
                    draw.textlength(text, font=_font(font_size)) > 225:
                font_size -= 2
            layer = Image.new("RGBA", (260, 76), (0, 0, 0, 0))
            ldraw = ImageDraw.Draw(layer)
            _outlined_text(ldraw, (130, 30), text, _font(font_size),
                           stroke=5)
            side_label = " + ".join(
                str(p.get("name") or "Unknown")
                for p in participants[side_index])
            label = _fit(ldraw, side_label, _font(14), 240)
            _outlined_text(ldraw, (130, 62), label, _font(15),
                           fill=GOLD, stroke=3)
            rotated = layer.rotate(
                3 if side_index == 0 else -3, resample=Image.BICUBIC,
                center=(130, 38))
            cx, cy = scene["anchors"][side_index]
            img.alpha_composite(rotated, (int(cx - 130),
                                          int(cy - 38)))
        draw = ImageDraw.Draw(img, "RGBA")

        # Footer score bar + fitted label.
        strip_y = HEIGHT - FOOTER_H
        total_points = max(1, points[0] + points[1])
        share = 0.5 + ((points[0] / total_points if sum(points)
                        else 0.5) - 0.5) * sweep
        bar_w = int(width * share)
        draw.rectangle([0, strip_y, bar_w, strip_y + 6],
                       fill=_participant_color(
                           participants[0][0], 0) + (255,))
        draw.rectangle([bar_w, strip_y, width, strip_y + 6],
                       fill=_participant_color(
                           participants[1][0], 1) + (255,))
        label = _fit(draw, footer_label, _font(19), width - 32)
        _outlined_text(draw, (width / 2, strip_y + 27), label,
                       _font(19), stroke=3)

        img.alpha_composite(vignette_img)
        fade = 1.0
        if frame_no < 7:
            fade = frame_no / 7
        elif frame_no >= FRAMES - 7:
            fade = (FRAMES - 1 - frame_no) / 7
        frame = img.convert("RGB")
        if fade < 1.0:
            frame = Image.blend(
                Image.new("RGB", (width, HEIGHT), (0, 0, 0)),
                frame, max(0.0, fade))
        frames.append(frame.quantize(
            colors=96, method=Image.Quantize.MEDIANCUT))

    buf = BytesIO()
    frames[0].save(buf, format="GIF", save_all=True,
                   append_images=frames[1:], duration=FRAME_MS,
                   loop=0, optimize=True)
    return buf.getvalue()


# ---- data assembly (sync; call via asyncio.to_thread) -----------------

def assemble_preview_data(db, war):
    """Build renderer input for one war doc (with id)."""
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

    def participant(uid):
        civ = db.get_civilization(uid) or {}
        return {
            "id": str(uid),
            "name": civ.get("name") or "Unknown",
            "username": civ.get("discord_username"),
            "color": civ.get("map_color"),
            "flag_image_b64": civ.get("flag_image_b64"),
            "soldiers": int((civ.get("military") or {})
                            .get("soldiers") or 0),
            "provinces": provinces_by_owner.get(str(uid), []),
        }

    sides = []
    for principal in (str(war.get("attacker_id")),
                      str(war.get("defender_id"))):
        participants = sides_map.get(principal, [principal])
        sides.append({
            "principal": participant(principal),
            "members": [participant(uid) for uid in participants[1:]],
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
        "battles_log": score.get("battles_log") or
        ([score["last_battle"]] if score.get("last_battle") else []),
        "sides": sides,
    }


def list_wars(db, limit=25):
    """All wars for the picker: ongoing first, then recent finished."""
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
