"""Render flag + map proof sheets to eyeball the visual design.

  python tools/flags_proof.py [flags_out.png] [map_out.png]

Defaults: ~/workspace/your_files/flags-proof2.png (15 historic bot
flags, dark bg, names under) and map-proof2.png (world map, solid
territory fills, historic bots in plausible homes, viewer gold
outline). No flag tiling, no initials anywhere.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from PIL import Image, ImageDraw, ImageFont

from bot import bot_countries as bc
from bot.customize import flag_image, simplified_flag_image


def _font(size, bold=False):
    names = ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
             "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf")
    for path in (names if bold else names[::-1]):
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def bot_civs():
    return [{"name": name, "map_color": color, "is_bot": True,
             "bot_tier": tier,
             "flag_image_b64": bc.make_flag_b64(color, tier, name),
             "flag_format": "png"}
            for name, tier, _home, color in bc.ROSTER]


def render(out_path):
    """Historic flags grid, dark bg, name + tier under."""
    civs = bot_civs()
    cols, cell_w, cell_h = 5, 300, 262
    rows = (len(civs) + cols - 1) // cols
    sheet = Image.new("RGB", (cols * cell_w, rows * cell_h + 64),
                      (22, 25, 31))
    draw = ImageDraw.Draw(sheet)
    draw.text((20, 18), "NationBot historic flags",
              fill=(240, 242, 246), font=_font(30, bold=True))
    for i, civ in enumerate(civs):
        x = (i % cols) * cell_w + 20
        y = 64 + (i // cols) * cell_h + 14
        flag = flag_image(civ, fallback=True).resize(
            (260, 173), Image.LANCZOS)
        sheet.paste(flag, (x, y))
        draw.rectangle([x, y, x + 260, y + 173],
                       outline=(90, 97, 112), width=1)
        # Marker-size inset (warpreview chip), bottom-right.
        marker = simplified_flag_image(civ, size=(38, 26)).resize(
            (57, 39), Image.NEAREST)
        sheet.paste(marker, (x + 260 - 65, y + 173 - 47))
        draw.rectangle([x + 260 - 65, y + 173 - 47,
                        x + 260 - 8, y + 173 - 8],
                       outline=(90, 97, 112))
        size = 20
        name_font = _font(size, bold=True)
        while draw.textlength(civ["name"], font=name_font) > 260 \
                and size > 12:
            size -= 1
            name_font = _font(size, bold=True)
        draw.text((x, y + 186), civ["name"],
                  fill=(238, 240, 245), font=name_font)
        draw.text((x, y + 214), civ["bot_tier"].upper(),
                  fill=(150, 158, 172), font=_font(16))
    sheet.save(out_path, format="PNG")
    return out_path


def render_map(out_path):
    """Historic seeding simulation: empires own historic land
    (HARD -> MEDIUM -> EASY, free land only), player highlighted,
    plus a Europe inset with German states labeled."""
    import json as _json
    from bot.map_render import render_map_png, _load_projected
    tier_rank = {"hard": 0, "medium": 1, "easy": 2}
    claimed = {"Norway", "Sweden", "Finland", "Iceland"}
    ownership = {"player": {
        "name": "Concrete Republic", "color": "#6E7278",
        "provinces": sorted(claimed)}}
    for name, tier, _home, color in sorted(
            bc.ROSTER, key=lambda r: tier_rank[r[1]]):
        provinces = [p for p in bc.historic_provinces(name)
                     if p not in claimed]
        claimed.update(provinces)
        ownership[f"bot:{name}"] = {
            "name": name, "color": color, "provinces": provinces,
            "flag_image_b64": bc.make_flag_b64(color, tier, name)}
    png = render_map_png(ownership, highlight_id="player")
    import io as _io
    img = Image.open(_io.BytesIO(png)).convert("RGB")
    # Europe inset: crop lon -12..32, lat 36..62 from the render.
    from bot.map_render import _project
    x0, y0 = _project(4, 56)
    x1, y1 = _project(17, 46.5)
    # Vector-redraw the inset from polygons (sharp, not an
    # upscaled crop).
    scale = 1100 / (x1 - x0)
    inset = Image.new("RGB", (1100, int((y1 - y0) * scale)),
                      (94, 124, 152))
    draw = ImageDraw.Draw(inset)
    prov_color = {}
    for info in ownership.values():
        for prov in info["provinces"]:
            prov_color[prov] = info["color"]
    def _rgb(hexv):
        hexv = hexv.lstrip("#")
        return tuple(int(hexv[i:i + 2], 16) for i in (0, 2, 4))
    for name, rings in _load_projected():
        fill = _rgb(prov_color[name]) if name in prov_color \
            else (196, 198, 194)
        for ring, _c in rings:
            pts = [((px - x0) * scale, (py - y0) * scale)
                   for px, py in ring]
            if len(pts) >= 3:
                draw.polygon(pts, fill=fill,
                             outline=(228, 232, 234))
    # German state labels at polygon centroids.
    for name, rings in _load_projected():
        if not name.endswith("(Germany)"):
            continue
        pts = [pt for ring, _c in rings for pt in ring]
        if not pts:
            continue
        cx = (sum(p[0] for p in pts) / len(pts) - x0) * scale
        cy = (sum(p[1] for p in pts) / len(pts) - y0) * scale
        label = name.rsplit(" (", 1)[0]
        if label in ("Berlin", "Hamburg", "Bremen", "Saarland"):
            continue
        font = _font(21, bold=True)
        for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1)):
            draw.text((cx + dx, cy + dy), label, fill=(20, 24, 28),
                      font=font, anchor="mm")
        draw.text((cx, cy), label, fill=(255, 255, 255),
                  font=font, anchor="mm")
    draw.rectangle([0, 0, inset.width - 1, inset.height - 1],
                   outline=(232, 197, 90), width=3)
    canvas = Image.new("RGB", (img.width, img.height + inset.height),
                       (22, 25, 31))
    canvas.paste(img, (0, 0))
    canvas.paste(inset, ((img.width - inset.width) // 2, img.height))
    canvas.save(out_path, format="PNG")
    return out_path


if __name__ == "__main__":
    flags_out = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser(
        "~/workspace/your_files/flags-proof2.png")
    map_out = sys.argv[2] if len(sys.argv) > 2 else os.path.expanduser(
        "~/workspace/your_files/map-proof2.png")
    for out in (flags_out, map_out):
        os.makedirs(os.path.dirname(out), exist_ok=True)
    print(render(flags_out))
    print(render_map(map_out))
