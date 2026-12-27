"""Render ~/workspace/your_files/flags-proof.png: every bot flag plus
sample player flags (wide/tall-transparent/detailed/missing/corrupt)
at status, map-tile and warpreview-marker sizes, to eyeball glitches.
Run: python tools/flags_proof.py [out.png]
"""
import base64
import io
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from PIL import Image, ImageDraw, ImageFont

from bot import bot_countries as bc
from bot.customize import flag_image, process_flag_image, simplified_flag_image


def _font(size):
    for path in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
                 "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"):
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def _raw_b64(img, fmt="PNG"):
    buf = io.BytesIO()
    img.save(buf, format=fmt)
    return base64.b64encode(buf.getvalue()).decode()


def sample_player_civs():
    # Wide "photo" flag.
    wide = Image.new("RGB", (900, 300), (30, 90, 160))
    d = ImageDraw.Draw(wide)
    d.ellipse([380, 60, 520, 240], fill=(240, 200, 40))
    d.rectangle([0, 240, 900, 300], fill=(180, 40, 40))
    # Tall transparent logo.
    tall = Image.new("RGBA", (200, 800), (0, 0, 0, 0))
    d = ImageDraw.Draw(tall)
    d.polygon([(100, 40), (180, 400), (20, 400)], fill=(40, 160, 90, 255))
    d.ellipse([55, 430, 145, 520], fill=(250, 250, 250, 255))
    d.rectangle([85, 540, 115, 760], fill=(40, 160, 90, 255))
    # Detailed crest (busy at marker size).
    crest = Image.new("RGB", (480, 480), (245, 240, 225))
    d = ImageDraw.Draw(crest)
    for i in range(12):
        d.line([(240, 240), (240 + 220 * ((i % 3) - 1),
                             240 + 220 * ((i // 3) - 1))],
               fill=(160, 30, 30), width=6)
    d.ellipse([170, 170, 310, 310], outline=(30, 30, 120), width=14)
    d.text((240, 240), "NB", fill=(30, 30, 120), font=_font(64),
           anchor="mm")
    civs = []
    for name, color, img in (("Wide Photo", "#1E5AA0", wide),
                             ("Tall Logo", "#28A05A", tall),
                             ("Busy Crest", "#F5F0E1", crest)):
        b64, fmt, _size = process_flag_image(
            base64.b64decode(_raw_b64(img)))
        civs.append({"name": name, "map_color": color,
                     "flag_image_b64": b64, "flag_format": fmt})
    civs.append({"name": "No Flag", "map_color": "#8E44AD"})
    civs.append({"name": "Corrupt Flag", "map_color": "#C0392B",
                 "flag_image_b64": "!!!not-base64!!!",
                 "flag_format": "png"})
    return civs


def bot_civs():
    return [{"name": name, "map_color": color, "is_bot": True,
             "bot_tier": tier,
             "flag_image_b64": bc.make_flag_b64(color, tier, name),
             "flag_format": "png"}
            for name, tier, _home, color in bc.ROSTER]


def render(out_path):
    rows = bot_civs() + sample_player_civs()
    cols = 4
    cell_w, cell_h = 330, 215
    n_rows = (len(rows) + cols - 1) // cols
    sheet = Image.new("RGB", (cols * cell_w, n_rows * cell_h + 60),
                      (24, 26, 32))
    draw = ImageDraw.Draw(sheet)
    draw.text((16, 14), "NationBot flags proof — status 120x80 · "
              "map tile 72x48 · marker 38x26",
              fill=(255, 255, 255), font=_font(26))
    for i, civ in enumerate(rows):
        x = (i % cols) * cell_w + 16
        y = 60 + (i // cols) * cell_h + 10
        status = flag_image(civ, fallback=True).resize((120, 80))
        tile = flag_image(civ, fallback=True).resize((72, 48))
        marker = simplified_flag_image(civ, size=(38, 26))
        sheet.paste(status, (x, y))
        sheet.paste(tile, (x + 140, y + 16))
        sheet.paste(marker.resize((76, 52), Image.NEAREST),
                    (x + 228, y + 14))
        draw.rectangle([x, y, x + 120, y + 80], outline=(90, 95, 110))
        tier = civ.get("bot_tier", "player").upper()
        draw.text((x, y + 92), f"{civ['name']} ({tier})",
                  fill=(235, 238, 245), font=_font(19))
        draw.text((x, y + 120), "status      map tile    marker x2",
                  fill=(150, 155, 170), font=_font(15))
    sheet.save(out_path, format="PNG")
    return out_path


if __name__ == "__main__":
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser(
        "~/workspace/your_files/flags-proof.png")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    print(render(out))
