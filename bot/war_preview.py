"""Animated war preview GIF renderer (.warpreview).

Style: full-bleed region-cropped map animation in the spirit of
classic map-war timelapses — translucent territory tint creeping
smoothly across the front, dozens of small flag unit markers gliding
along the frontline, huge outlined troop numbers ticking down, and a
bold date counter at the top. Recreated independently with
NationBot's own committed map polygons (data/map_polygons.json),
each nation's map_color tint and flag_image_b64 markers; no external
assets.

Pillow-only. Input is a plain dict from assemble_preview_data() so
the renderer is unit-testable without a database:

    {war_id, result, declared_at, ended_at, battles, estimated,
     battles_log: [war_score last_battle-shaped dicts],
     sides: [{points, losses_inflicted, principal, members}, {...}],
     participant = {id, name, color, flag_image_b64, soldiers,
                    provinces}}

Output: looping GIF, 576x720, 16fps, ~7.5s, palette-quantized.
Smoothness comes from easing/tweening every element between war
states: territory tint alpha cross-fades province-by-province in
distance order (creep, not popping), markers glide on eased paths,
troop numbers and the date counter tick continuously. When the war
has a recorded battles_log the front momentum follows the real
battle sequence; otherwise it is a stylised live-state preview and
the caption (command layer) says so.
"""
import base64
import hashlib
import logging
import math
import random
from datetime import datetime, timedelta, timezone
from io import BytesIO

from PIL import Image, ImageDraw, ImageFilter, ImageFont

logger = logging.getLogger(__name__)

WIDTH, HEIGHT = 576, 720
FPS = 16
FRAMES = 120                     # 7.5s at 16fps
FRAME_MS = round(1000 / FPS)

BG = (16, 22, 34)
OCEAN = (38, 66, 98)
LAND = (104, 112, 104)           # muted neutral land
BORDER = (150, 160, 150)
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


def _participant_color(participant, side_index):
    return _hex_rgb((participant or {}).get("color")) or \
        SIDE_COLORS[side_index % len(SIDE_COLORS)]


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
    return t * t * (3 - 2 * t)          # smoothstep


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


# ---- map layers ---------------------------------------------------------

def _map_layers(data):
    """(neutral_base, provinces, centers)

    provinces: [{side, participant, rings, centroid, dist}] in canvas
    pixels, cropped to the involved region. centers[side] is the mean
    province centroid of that side."""
    try:
        from bot.map_render import _load_projected, _normalize
        countries = _load_projected()
    except Exception:
        countries = []
    owner = {}
    for side_index, side in enumerate(data.get("sides") or []):
        for participant in [side.get("principal")] + \
                list(side.get("members") or []):
            if not participant:
                continue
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

    involved_pts = []
    for name, rings in countries:
        if owner_for(name) is not None and rings:
            # Largest ring only: overseas territories must not blow
            # the crop out to the whole world.
            biggest = max(rings, key=lambda r: (
                (max(p[0] for p in r[0]) - min(p[0] for p in r[0]))
                * (max(p[1] for p in r[0]) - min(p[1] for p in r[0]))))
            involved_pts.extend(biggest[0])
    if involved_pts:
        xs = [p[0] for p in involved_pts]
        ys = [p[1] for p in involved_pts]
        pad_x = max(50, (max(xs) - min(xs)) * 0.30)
        pad_y = max(50, (max(ys) - min(ys)) * 0.30)
        vx0, vx1 = max(0, min(xs) - pad_x), min(1600, max(xs) + pad_x)
        vy0, vy1 = max(0, min(ys) - pad_y), min(1000, max(ys) + pad_y)
    else:
        vx0, vy0, vx1, vy1 = 0, 0, 1600, 1000
    aspect = WIDTH / HEIGHT
    if (vx1 - vx0) / max(1, vy1 - vy0) < aspect:
        need = (vy1 - vy0) * aspect - (vx1 - vx0)
        vx0 -= need / 2
        vx1 += need / 2
    else:
        need = (vx1 - vx0) / aspect - (vy1 - vy0)
        vy0 -= need / 2
        vy1 += need / 2
    scale = WIDTH / max(1, vx1 - vx0)

    def tx(point):
        return ((point[0] - vx0) * scale, (point[1] - vy0) * scale)

    base = Image.new("RGB", (WIDTH, HEIGHT), OCEAN)
    draw = ImageDraw.Draw(base, "RGBA")
    # Subtle texture: soft darker/lighter blotches (deterministic).
    rng = random.Random(1940)
    for _ in range(90):
        cx, cy = rng.uniform(0, WIDTH), rng.uniform(0, HEIGHT)
        r = rng.uniform(24, 90)
        shade = rng.choice([(255, 255, 255, 7), (0, 0, 0, 10)])
        draw.ellipse([cx - r, cy - r, cx + r, cy + r], fill=shade)
    base = base.filter(ImageFilter.GaussianBlur(6))
    draw = ImageDraw.Draw(base, "RGBA")

    provinces = []
    for name, rings in countries:
        found = owner_for(name)
        drawn_rings = []
        for points, centroid in rings:
            pts = [tx(p) for p in points]
            if max(p[0] for p in pts) < -20 or \
                    min(p[0] for p in pts) > WIDTH + 20 or \
                    max(p[1] for p in pts) < -20 or \
                    min(p[1] for p in pts) > HEIGHT + 20:
                continue
            draw.polygon(pts, fill=LAND, outline=BORDER, width=1)
            drawn_rings.append(pts)
        if found is not None and drawn_rings:
            all_pts = [pt for ring in drawn_rings for pt in ring]
            centroid = (sum(p[0] for p in all_pts) / len(all_pts),
                        sum(p[1] for p in all_pts) / len(all_pts))
            provinces.append({
                "side": found[0], "participant": found[1],
                "rings": drawn_rings, "centroid": centroid})
    centers = {}
    for side_index in (0, 1):
        pts = [p["centroid"] for p in provinces
               if p["side"] == side_index]
        if pts:
            centers[side_index] = (
                sum(p[0] for p in pts) / len(pts),
                sum(p[1] for p in pts) / len(pts))
    if 0 not in centers:
        centers[0] = (WIDTH * 0.30, HEIGHT * 0.46)
    if 1 not in centers:
        centers[1] = (WIDTH * 0.70, HEIGHT * 0.46)
    # Distance of each province from the front midpoint, for the
    # creep ordering (near-front provinces change first).
    mid = ((centers[0][0] + centers[1][0]) / 2,
           (centers[0][1] + centers[1][1]) / 2)
    for province in provinces:
        cx, cy = province["centroid"]
        province["dist"] = math.hypot(cx - mid[0], cy - mid[1])
    return base, provinces, centers


def _tint_layer(provinces, side_index, participants):
    """RGBA layer: side's territory in translucent colour with flag
    fill clipped in where a flag exists."""
    layer = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
    draw = ImageDraw.Draw(layer, "RGBA")
    for province in provinces:
        if province["side"] != side_index:
            continue
        color = _participant_color(province["participant"], side_index)
        for ring in province["rings"]:
            draw.polygon(ring, fill=color + (150,),
                         outline=(255, 255, 255, 90), width=1)
    # Flag fill over each participant's provinces (masked).
    for participant in participants:
        flag = _flag_image(participant)
        if flag is None:
            continue
        rings = [ring for p in provinces
                 if p["side"] == side_index
                 and str(p["participant"].get("id"))
                 == str(participant.get("id"))
                 for ring in p["rings"]]
        if not rings:
            continue
        pts = [pt for ring in rings for pt in ring]
        x0 = max(0, int(min(p[0] for p in pts)))
        y0 = max(0, int(min(p[1] for p in pts)))
        x1 = min(WIDTH, int(max(p[0] for p in pts)) + 1)
        y1 = min(HEIGHT, int(max(p[1] for p in pts)) + 1)
        if x1 <= x0 or y1 <= y0:
            continue
        mask = Image.new("L", (x1 - x0, y1 - y0), 0)
        mask_draw = ImageDraw.Draw(mask)
        for ring in rings:
            mask_draw.polygon([(x - x0, y - y0) for x, y in ring],
                              fill=150)
        tile = _cover(flag, x1 - x0, y1 - y0)
        tile.putalpha(mask)
        layer.alpha_composite(tile, (x0, y0))
    return layer


def _province_alpha_mask(provinces, side_index, progress, advancing):
    """Per-province alpha mask for the creep: provinces nearest the
    front fade in first as `progress` goes 0->1 (smooth alpha, no
    popping). advancing=True: tint appears; False: tint recedes."""
    mask = Image.new("L", (WIDTH, HEIGHT), 0)
    draw = ImageDraw.Draw(mask)
    own = [p for p in provinces if p["side"] == side_index]
    if not own:
        return mask.point(lambda _v: 255)
    dists = sorted(p["dist"] for p in own)
    lo, hi = dists[0], dists[-1] or 1
    for province in own:
        rank = 0.0 if hi == lo else \
            (province["dist"] - lo) / max(1, hi - lo)
        # Near-front (rank 0) changes first.
        local = _ease((progress * 1.35 - rank * 0.35))
        alpha = int(255 * (local if advancing else 1 - local * 0.55))
        for ring in province["rings"]:
            draw.polygon(ring, fill=max(0, min(255, alpha)))
    return mask.filter(ImageFilter.GaussianBlur(3))


def _flag_chip(participant, side_index, w=30, h=20):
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
                  font=_font(13), anchor="mm")
    draw = ImageDraw.Draw(chip)
    draw.rectangle([0, 0, w - 1, h - 1], outline=(10, 12, 18, 255),
                   width=1)
    return chip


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


def render_war_preview_gif(data):
    """Animated GIF bytes for one war (see module docstring)."""
    sides = list(data.get("sides") or [])
    while len(sides) < 2:
        sides.append({"points": 0, "principal": {"name": "Unknown",
                                                 "soldiers": 0,
                                                 "provinces": []},
                      "members": []})
    base, provinces, centers = _map_layers(data)
    participants = []
    for side in sides:
        participants.append(
            [side.get("principal") or {}] +
            list(side.get("members") or []))
    tint_layers = [_tint_layer(provinces, i, participants[i])
                   for i in (0, 1)]
    names = [str((s.get("principal") or {}).get("name") or "Unknown")
             for s in sides]
    points = [int(s.get("points") or 0) for s in sides]
    soldiers_now = [sum(int(p.get("soldiers") or 0)
                        for p in participants[i]) for i in (0, 1)]
    # Start-of-war strength: current + casualties inflicted on them
    # (real, from war score) when recorded; else a modest stylised
    # build-up so numbers still tick (caption labels the preview).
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

    # Unit markers: deterministic cluster per side along the front.
    seed = int(hashlib.md5(
        str(data.get("war_id") or "war").encode()).hexdigest()[:8], 16)
    rng = random.Random(seed)
    mid = ((centers[0][0] + centers[1][0]) / 2,
           (centers[0][1] + centers[1][1]) / 2)
    axis = (centers[1][0] - centers[0][0],
            centers[1][1] - centers[0][1])
    axis_len = max(1.0, math.hypot(*axis))
    axis = (axis[0] / axis_len, axis[1] / axis_len)
    perp = (-axis[1], axis[0])
    markers = []
    for side_index in (0, 1):
        pool = participants[side_index]
        for i in range(16):
            participant = pool[i % len(pool)]
            along = rng.uniform(-135, 135)
            depth = rng.uniform(6, 46)
            markers.append({
                "side": side_index,
                "chip": _flag_chip(participant, side_index),
                "along": along, "depth": depth,
                "phase": rng.uniform(0, math.pi * 2),
                "lag": rng.uniform(0, 0.25),
            })

    mask_cache = {}
    frames = []
    for frame_no in range(FRAMES):
        t = frame_no / (FRAMES - 1)
        # Timeline: fade-in, main sweep, hold, fade-out.
        sweep = _ease(min(1, max(0, (t - 0.04) / 0.86)))
        momentum = _sample_series(momentum_values, sweep)
        img = base.convert("RGBA")
        # Territory tint creep: leading side's tint strengthens and
        # creeps over near-front enemy provinces; trailing side
        # recedes slightly. Alpha morph, never popping.
        for side_index in (0, 1):
            lead = momentum if side_index == 0 else -momentum
            progress = 0.45 + 0.55 * sweep
            mask_key = (side_index, round(progress, 2),
                        lead >= -0.05)
            mask = mask_cache.get(mask_key)
            if mask is None:
                mask = _province_alpha_mask(
                    provinces, side_index, progress,
                    advancing=lead >= -0.05)
                mask_cache[mask_key] = mask
            layer = tint_layers[side_index].copy()
            alpha = layer.getchannel("A")
            # Combine layer alpha with creep mask.
            combined = Image.composite(
                alpha, Image.new("L", (WIDTH, HEIGHT), 0), mask)
            if lead < -0.05:
                combined = combined.point(
                    lambda v: int(v * (1 + lead * 0.45)))
            layer.putalpha(combined)
            img.alpha_composite(layer)
        # Advance overlay: winner tint creeping onto near-front
        # enemy provinces as momentum builds.
        if abs(momentum) > 0.08:
            winner = 0 if momentum > 0 else 1
            loser = 1 - winner
            overlay = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
            odraw = ImageDraw.Draw(overlay, "RGBA")
            color = _participant_color(
                sides[winner].get("principal"), winner)
            enemy_provinces = sorted(
                (p for p in provinces if p["side"] == loser),
                key=lambda p: p["dist"])
            for rank, province in enumerate(enemy_provinces):
                frac = rank / max(1, len(enemy_provinces))
                local = _ease(abs(momentum) * 1.2 - frac * 0.7)
                if local <= 0:
                    continue
                for ring in province["rings"]:
                    odraw.polygon(
                        ring, fill=color + (int(120 * local),))
            img.alpha_composite(
                overlay.filter(ImageFilter.GaussianBlur(2)))
        draw = ImageDraw.Draw(img, "RGBA")

        # Frontline glow shifting with momentum.
        front_offset = momentum * axis_len * 0.16
        front_mid = (mid[0] + axis[0] * front_offset,
                     mid[1] + axis[1] * front_offset)
        front_a = (front_mid[0] + perp[0] * 175,
                   front_mid[1] + perp[1] * 175)
        front_b = (front_mid[0] - perp[0] * 175,
                   front_mid[1] - perp[1] * 175)
        for seg in range(24):
            f0, f1 = seg / 24, (seg + 1) / 24
            fade = math.sin(math.pi * (f0 + f1) / 2)
            p0 = (front_a[0] + (front_b[0] - front_a[0]) * f0,
                  front_a[1] + (front_b[1] - front_a[1]) * f0)
            p1 = (front_a[0] + (front_b[0] - front_a[0]) * f1,
                  front_a[1] + (front_b[1] - front_a[1]) * f1)
            draw.line([p0, p1],
                      fill=(255, 90, 60, int(70 * fade)), width=9)
            draw.line([p0, p1],
                      fill=(255, 170, 90, int(170 * fade)), width=2)

        # Flag unit markers gliding to/ along the front.
        for marker in markers:
            side_index = marker["side"]
            sign = 1 if side_index == 0 else -1
            local = _ease(min(1, max(0, sweep * 1.2 - marker["lag"])))
            # Start clustered near own center, end along the front
            # (pushed by momentum: winners advance, losers retreat).
            start = (centers[side_index][0]
                     + perp[0] * marker["along"] * 0.35
                     + axis[0] * sign * -30,
                     centers[side_index][1]
                     + perp[1] * marker["along"] * 0.35
                     + axis[1] * sign * -30)
            push = (momentum if side_index == 0 else -momentum) * 46
            end = (front_mid[0] + perp[0] * marker["along"]
                   - axis[0] * sign * marker["depth"]
                   + axis[0] * sign * push,
                   front_mid[1] + perp[1] * marker["along"]
                   - axis[1] * sign * marker["depth"]
                   + axis[1] * sign * push)
            bob = math.sin(frame_no * 0.55 + marker["phase"]) * 2.2
            x = _lerp(start[0], end[0], local)
            y = _lerp(start[1], end[1], local) + bob
            chip = marker["chip"]
            img.alpha_composite(
                chip, (int(x - chip.width / 2),
                       int(y - chip.height / 2)))
        draw = ImageDraw.Draw(img, "RGBA")

        # Battle flashes at the front during the sweep.
        if 0.08 < sweep < 0.96:
            for k in range(3):
                phase = (sweep * 6 + k / 3) % 1
                if phase < 0.35:
                    along = -150 + 150 * k + \
                        40 * math.sin(frame_no * 0.3 + k)
                    fx = front_mid[0] + perp[0] * along
                    fy = front_mid[1] + perp[1] * along
                    radius = 8 + 26 * (phase / 0.35)
                    alpha = int(220 * (1 - phase / 0.35))
                    for i in range(8):
                        angle = i * math.pi / 4 + frame_no * 0.05
                        r = radius * (1 if i % 2 == 0 else 0.55)
                        draw.line(
                            [(fx, fy),
                             (fx + r * math.cos(angle),
                              fy + r * math.sin(angle))],
                            fill=(255, 170, 40, alpha), width=3)
                    draw.ellipse(
                        [fx - 5, fy - 5, fx + 5, fy + 5],
                        fill=(255, 225, 140, alpha))

        # Date counter (bold, outlined, top center).
        if declared:
            current = declared + timedelta(
                days=total_days * sweep)
            date_text = current.strftime("%Y/%m/%d")
        else:
            date_text = f"DAY {1 + int(total_days * sweep)}"
        _outlined_text(draw, (WIDTH / 2, 44), date_text, _font(44),
                       stroke=5)
        # Nation names + flags top corners.
        for side_index in (0, 1):
            chip = _flag_chip(sides[side_index].get("principal") or {},
                              side_index, w=54, h=36)
            x = 14 if side_index == 0 else WIDTH - 14 - chip.width
            img.alpha_composite(chip, (x, 14))
            draw = ImageDraw.Draw(img, "RGBA")
            name = _fit(draw, names[side_index], _font(19), 190)
            _outlined_text(
                draw,
                (14 if side_index == 0 else WIDTH - 14, 66), name,
                _font(19), anchor="lm" if side_index == 0 else "rm",
                stroke=3)
            members = sides[side_index].get("members") or []
            if members:
                _outlined_text(
                    draw,
                    (14 if side_index == 0 else WIDTH - 14, 88),
                    f"+{len(members)} coalition", _font(13),
                    fill=GOLD,
                    anchor="lm" if side_index == 0 else "rm",
                    stroke=2)

        # Huge ticking troop numbers near each side, slight rotation.
        for side_index in (0, 1):
            value = int(round(_lerp(soldiers_start[side_index],
                                    soldiers_now[side_index],
                                    sweep)))
            # Deterministic small jitter so digits feel alive.
            value += int(3 * math.sin(frame_no * 1.7 + side_index * 2))
            text = f"{max(0, value):,}"
            layer = Image.new("RGBA", (300, 84), (0, 0, 0, 0))
            ldraw = ImageDraw.Draw(layer)
            _outlined_text(ldraw, (150, 42), text, _font(46), stroke=5)
            rotated = layer.rotate(
                5 if side_index == 0 else -5, resample=Image.BICUBIC,
                center=(150, 42))
            cx = centers[side_index][0]
            cy = max(120, min(HEIGHT - 150,
                              centers[side_index][1] - 96))
            img.alpha_composite(rotated,
                                (int(cx - 150), int(cy - 42)))
        draw = ImageDraw.Draw(img, "RGBA")

        # Bottom score strip.
        strip_y = HEIGHT - 46
        draw.rectangle([0, strip_y, WIDTH, HEIGHT],
                       fill=(10, 14, 24, 215))
        total_points = max(1, points[0] + points[1])
        share = 0.5 + ((points[0] / total_points if sum(points)
                        else 0.5) - 0.5) * sweep
        bar_w = int(WIDTH * share)
        draw.rectangle([0, strip_y, bar_w, strip_y + 7],
                       fill=_participant_color(
                           sides[0].get("principal"), 0) + (255,))
        draw.rectangle([bar_w, strip_y, WIDTH, strip_y + 7],
                       fill=_participant_color(
                           sides[1].get("principal"), 1) + (255,))
        if points[0] > points[1]:
            verdict = f"{names[0]} winning"
        elif points[1] > points[0]:
            verdict = f"{names[1]} winning"
        else:
            verdict = "Dead even"
        if data.get("result") not in (None, "ongoing"):
            verdict = f"War over ({data.get('result')})"
        label = _fit(draw,
                     f"{names[0]} {points[0]} - {points[1]} "
                     f"{names[1]}  ·  {verdict}",
                     _font(17), WIDTH - 24)
        draw.text((WIDTH / 2, strip_y + 26), label, fill=TEXT,
                  font=_font(17), anchor="mm")

        # Fade in/out.
        fade = 1.0
        if frame_no < 8:
            fade = frame_no / 8
        elif frame_no >= FRAMES - 8:
            fade = (FRAMES - 1 - frame_no) / 8
        frame = img.convert("RGB")
        if fade < 1.0:
            frame = Image.blend(
                Image.new("RGB", (WIDTH, HEIGHT), (0, 0, 0)),
                frame, max(0.0, fade))
        frames.append(frame.quantize(
            colors=128, method=Image.Quantize.MEDIANCUT))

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
    return {
        "war_id": str(war.get("id")),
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
    return wars[:limit]


def _neg_iso(value):
    return tuple(-ord(ch) for ch in str(value or ""))
