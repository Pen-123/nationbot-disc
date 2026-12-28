"""Profile cards: shareable nation card image (.card).

Pure PIL rendering (no Discord, no DB): the cog gathers the civ,
achievement count, title and leaderboard rank, this module draws
a 1200x630 card — flag, nation colour, headline stats, wonders
and achievements — sized for Discord embeds / social sharing.

Text is deliberately emoji-free: Pillow's bundled font has no
colour-emoji glyphs and would draw tofu boxes. Labels are plain
words, numbers are the same ones .status / .leaderboard show.
"""
import io

from PIL import Image, ImageDraw, ImageFont

CARD_W, CARD_H = 1200, 630
_BG = (24, 26, 34)
_PANEL = (34, 38, 50)
_TEXT = (240, 242, 248)
_MUTED = (165, 172, 190)
_GOLD = (232, 184, 75)


def _font(size):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:  # very old Pillow
        return ImageFont.load_default()


def _hex_rgb(value, fallback=(88, 101, 242)):
    text = str(value or "").strip().lstrip("#")
    if len(text) == 6:
        try:
            return tuple(int(text[i:i + 2], 16) for i in (0, 2, 4))
        except ValueError:
            pass
    return fallback


def _num(value):
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return "0"


def _fit(draw, text, size, max_width):
    """Shrink font until text fits; returns (font, text)."""
    text = str(text or "")
    while size > 18:
        font = _font(size)
        if draw.textlength(text, font=font) <= max_width:
            return font, text
        size -= 4
    font = _font(18)
    while text and draw.textlength(text + "…", font=font) > max_width:
        text = text[:-1]
    return font, text + ("…" if text else "")


def card_stats(civ, achievements=0, title=None, rank=None,
               power=None):
    """Flat display dict for a civ ({}-safe, unit-testable)."""
    civ = civ or {}
    resources = civ.get("resources") or {}
    population = civ.get("population") or {}
    military = civ.get("military") or {}
    territory = civ.get("territory") or {}
    from bot.wonders import BY_ID, owned_ids
    wonder_ids = owned_ids(civ)
    if civ.get("is_bot"):
        tier = str(civ.get("bot_tier") or "").upper()
        era = str(civ.get("bot_era") or "modern").capitalize()
        subtitle = f"Bot country · {tier} · {era} era"
    else:
        subtitle = title or "Player nation"
        if achievements:
            subtitle += f" · {achievements} achievements"
    _rebel = civ.get("rebel_active") or {}
    if _rebel:
        subtitle = (f"Rebel faction vs {_rebel.get('gov_name')} - "
                    f"{_rebel.get('share', 0):.0%} of split, "
                    f"victory at {_rebel.get('victory_share', 0.75):.0%}"
                    f" - Home: {_rebel.get('home_name')} (regent)")
    puppet_of = civ.get("puppet_of_name")
    if puppet_of:
        subtitle += f" · Puppet of {puppet_of}"
    return {
        "name": civ.get("name") or "Unknown Nation",
        "subtitle": subtitle,
        "rank": rank,
        "power": power,
        "provinces": len(civ.get("owned_territories") or []),
        "land": territory.get("land_size") or 0,
        "capital": civ.get("capital_province"),
        "gold": resources.get("gold") or 0,
        "citizens": population.get("citizens") or 0,
        "happiness": population.get("happiness") or 0,
        "soldiers": military.get("soldiers") or 0,
        "spies": military.get("spies") or 0,
        "tech": military.get("tech_level") or 1,
        "wonders": [BY_ID[i]["name"] for i in wonder_ids],
        "achievements": int(achievements or 0),
    }


def render_card(civ, achievements=0, title=None, rank=None,
                power=None):
    """PNG bytes for one nation's profile card."""
    stats = card_stats(civ, achievements, title, rank, power)
    from bot.customize import civ_color, flag_image
    accent = _hex_rgb(civ_color(civ))
    img = Image.new("RGB", (CARD_W, CARD_H), _BG)
    draw = ImageDraw.Draw(img)

    # Accent frame + header band in the nation's map colour.
    draw.rectangle([0, 0, CARD_W - 1, CARD_H - 1],
                   outline=accent, width=10)
    draw.rectangle([10, 10, CARD_W - 11, 150], fill=accent)
    # Darken the band a touch so white text always reads.
    overlay = Image.new("RGB", (CARD_W - 20, 140), (0, 0, 0))
    img.paste(Image.blend(img.crop((10, 10, CARD_W - 10, 150)),
                          overlay, 0.35), (10, 10))
    draw = ImageDraw.Draw(img)

    # Flag (left of header), bordered.
    try:
        flag = flag_image(civ, fallback=True).convert("RGB")
    except Exception:
        flag = Image.new("RGB", (240, 160), accent)
    flag = flag.resize((180, 120), Image.LANCZOS)
    img.paste(flag, (36, 20))
    draw.rectangle([36, 20, 36 + 180 - 1, 20 + 120 - 1],
                   outline=(255, 255, 255), width=3)

    font, name = _fit(draw, stats["name"], 64, CARD_W - 280)
    draw.text((244, 28), name, font=font, fill=(255, 255, 255))
    font, subtitle = _fit(draw, stats["subtitle"], 30,
                          CARD_W - 280)
    # Title may carry an emoji prefix from achievements.TITLES;
    # strip non-ASCII so the bundled font never draws tofu.
    subtitle = subtitle.replace("·", "-")
    subtitle = "".join(c for c in subtitle if ord(c) < 128)
    subtitle = " ".join(subtitle.split()).strip(" -") or subtitle
    draw.text((244, 104), subtitle, font=font,
              fill=(235, 238, 245))

    # Headline strip: rank / power / provinces.
    headlines = []
    if stats["rank"]:
        headlines.append(("RANK", f"#{stats['rank']}"))
    if stats["power"] is not None:
        headlines.append(("POWER", _num(stats["power"])))
    headlines.append(("PROVINCES", _num(stats["provinces"])))
    headlines.append(("LAND", f"{_num(stats['land'])} km2"))
    col_w = (CARD_W - 80) // max(1, len(headlines))
    for i, (label, value) in enumerate(headlines):
        x = 40 + i * col_w
        draw.rounded_rectangle(
            [x, 176, x + col_w - 16, 276], radius=14, fill=_PANEL)
        draw.text((x + 20, 192), label, font=_font(24),
                  fill=_MUTED)
        font, value = _fit(draw, value, 46, col_w - 52)
        draw.text((x + 20, 222), value, font=font, fill=_GOLD)

    # Stat grid (two columns of label/value rows).
    rows = [
        ("Gold", _num(stats["gold"])),
        ("Citizens", _num(stats["citizens"])),
        ("Happiness", f"{_num(stats['happiness'])}%"),
        ("Soldiers", _num(stats["soldiers"])),
        ("Spies", _num(stats["spies"])),
        ("Tech level", _num(stats["tech"])),
    ]
    if stats["capital"]:
        rows.append(("Capital", str(stats["capital"])))
    if not (civ or {}).get("is_bot"):
        rows.append(("Achievements",
                     _num(stats["achievements"])))
    col_x = [40, CARD_W // 2 + 20]
    for i, (label, value) in enumerate(rows[:8]):
        x = col_x[i % 2]
        y = 308 + (i // 2) * 56
        draw.text((x, y), label, font=_font(28), fill=_MUTED)
        font, value = _fit(draw, value, 30, 380)
        width = draw.textlength(value, font=font)
        draw.text((x + 500 - width, y), value, font=font,
                  fill=_TEXT)

    # Wonders footer.
    wonders = stats["wonders"]
    footer = ("Wonders: " + ", ".join(wonders)) if wonders \
        else "Wonders: none yet - build one with .wonders"
    draw.line([40, CARD_H - 84, CARD_W - 40, CARD_H - 84],
              fill=accent, width=3)
    font, footer = _fit(draw, footer, 28, CARD_W - 80)
    draw.text((40, CARD_H - 64), footer, font=font, fill=_TEXT)

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()
