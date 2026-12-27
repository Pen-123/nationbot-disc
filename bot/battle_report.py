"""Battle report image renderer (Pillow only, same style as map_render).

Pure function: battle data in, PNG bytes out. No Discord, no database,
no randomness — the same input always renders the same image, so it is
safe to call from any battle-resolution point (wrap in asyncio.to_thread
from async code; rendering is CPU work).

Style mirrors bot/map_render.py: dark-navy title bar (10, 25, 45),
tab20-ish palette, Pillow's bundled default font via load_default(size=).
"""
from functools import lru_cache
from io import BytesIO

from PIL import Image, ImageDraw, ImageFont

WIDTH, HEIGHT = 1200, 675
TITLE_H = 64
BG = (16, 28, 44)
PANEL = (24, 40, 62)
TITLE_BG = (10, 25, 45)
TEXT = (240, 245, 250)
MUTED = (160, 178, 198)
ATTACKER_COLOR = (214, 39, 40)    # tab20 red, as in map_render PALETTE
DEFENDER_COLOR = (31, 119, 180)   # tab20 blue
GOLD = (255, 187, 40)
GREEN = (44, 180, 90)


@lru_cache(maxsize=32)
def _font(size):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:  # very old Pillow
        return ImageFont.load_default()


def _num(value):
    """Coerce to a non-negative int, or None when unknown/missing."""
    if value is None:
        return None
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return None


def _fmt(value):
    return "-" if value is None else f"{value:,}"


def _fit(draw, text, max_width, start_size, min_size=16):
    """Shrink font until text fits; ellipsize at min_size if still wide."""
    text = str(text or "Unknown")
    size = start_size
    while size > min_size:
        font = _font(size)
        if draw.textlength(text, font=font) <= max_width:
            return text, font
        size -= 2
    font = _font(min_size)
    while text and draw.textlength(text + "…", font=font) > max_width:
        text = text[:-1]
    return (text + "…" if text else "…"), font


def _bar(draw, x, y, width, height, fraction, color):
    draw.rounded_rectangle([x, y, x + width, y + height], radius=6,
                           fill=(255, 255, 255, 28))
    filled = int(width * max(0.0, min(1.0, fraction)))
    if filled > 0:
        draw.rounded_rectangle([x, y, x + filled, y + height], radius=6,
                               fill=color)


def _side_panel(draw, x, width, name, role, color, forces, losses,
                max_forces, max_losses, is_winner):
    y = TITLE_H + 36
    draw.rounded_rectangle([x, y, x + width, y + 400], radius=16,
                           fill=PANEL, outline=color, width=3)
    draw.rectangle([x, y, x + width, y + 10], fill=color)
    label, font = _fit(draw, role, width - 40, 22)
    draw.text((x + width / 2, y + 44), label, fill=MUTED, font=font,
              anchor="mm")
    label, font = _fit(draw, name, width - 32, 40)
    draw.text((x + width / 2, y + 96), label, fill=TEXT, font=font,
              anchor="mm")
    if is_winner:
        draw.text((x + width / 2, y + 140), "VICTOR", fill=GOLD,
                  font=_font(26), anchor="mm")

    rows = [
        ("Forces fielded", forces,
         (forces / max_forces) if (forces is not None and max_forces) else 0),
        ("Losses", losses,
         (losses / max_losses) if (losses is not None and max_losses) else 0),
    ]
    row_y = y + 196
    for caption, value, fraction in rows:
        draw.text((x + 28, row_y), caption, fill=MUTED, font=_font(22),
                  anchor="lm")
        draw.text((x + width - 28, row_y), _fmt(value), fill=TEXT,
                  font=_font(30), anchor="rm")
        _bar(draw, x + 28, row_y + 24, width - 56, 16, fraction, color)
        row_y += 92
    survivors = None
    if forces is not None and losses is not None:
        survivors = max(0, forces - losses)
    draw.text((x + width / 2, row_y - 10),
              f"Survivors: {_fmt(survivors)}", fill=MUTED,
              font=_font(22), anchor="mm")


def render_battle_report_png(attacker_name=None, defender_name=None,
                             attacker_forces=None, defender_forces=None,
                             attacker_losses=None, defender_losses=None,
                             outcome=None, territory=None,
                             war_score_delta=None, spoils=None,
                             battle_kind=None, level=None, tactic=None,
                             province_captured=None,
                             war_name=None) -> bytes:
    """Render a battle report PNG.

    outcome: "attacker", "defender", "draw", or None (unknown).
    war_score_delta: (attacker_delta, defender_delta) or
        {"attacker": x, "defender": y}, or None.
    spoils: optional {resource: amount} shown in the footer.
    tactic: tactic key/label used by the attacker (e.g. "flank"),
        shown in the footer. province_captured: name(s) captured.
    war_name: shown in the title bar when known.
    Every field is optional; missing data renders as "-".
    """
    a_forces, d_forces = _num(attacker_forces), _num(defender_forces)
    a_losses, d_losses = _num(attacker_losses), _num(defender_losses)
    outcome = str(outcome).lower() if outcome else None
    if outcome not in ("attacker", "defender", "draw"):
        outcome = None

    image = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(image, "RGBA")

    # Title bar (map_render style)
    draw.rectangle([0, 0, WIDTH, TITLE_H], fill=TITLE_BG)
    title = str(war_name)[:64] if war_name else "Battle Report"
    if battle_kind:
        title += f" - {str(battle_kind)[:40]}"
    if level is not None:
        title += f" (Level {level})"
    label, font = _fit(draw, title, WIDTH - 44, 34)
    draw.text((22, TITLE_H / 2), label, fill=(255, 255, 255), font=font,
              anchor="lm")

    panel_w = 500
    max_forces = max(a_forces or 0, d_forces or 0)
    max_losses = max(a_losses or 0, d_losses or 0)
    _side_panel(draw, 40, panel_w, attacker_name or "Attacker", "ATTACKER",
                ATTACKER_COLOR, a_forces, a_losses, max_forces, max_losses,
                outcome == "attacker")
    _side_panel(draw, WIDTH - 40 - panel_w, panel_w,
                defender_name or "Defender", "DEFENDER", DEFENDER_COLOR,
                d_forces, d_losses, max_forces, max_losses,
                outcome == "defender")

    # VS badge
    cx, cy = WIDTH // 2, TITLE_H + 236
    draw.ellipse([cx - 52, cy - 52, cx + 52, cy + 52], fill=TITLE_BG,
                 outline=GOLD, width=3)
    draw.text((cx, cy), "VS", fill=GOLD, font=_font(40), anchor="mm")

    # Outcome banner
    banner_y = TITLE_H + 468
    if outcome == "attacker":
        banner = f"{attacker_name or 'Attacker'} wins the battle!"
        color = ATTACKER_COLOR
    elif outcome == "defender":
        banner = f"{defender_name or 'Defender'} holds the line!"
        color = DEFENDER_COLOR
    elif outcome == "draw":
        banner = "Stalemate — neither side breaks."
        color = MUTED
    else:
        banner = "Outcome unknown."
        color = MUTED
    label, font = _fit(draw, banner, WIDTH - 120, 36)
    draw.rounded_rectangle([60, banner_y, WIDTH - 60, banner_y + 62],
                           radius=12, fill=PANEL, outline=color, width=2)
    draw.text((WIDTH / 2, banner_y + 31), label, fill=TEXT, font=font,
              anchor="mm")

    # Footer: captured province / territory / war score / spoils / tactic
    footer = []
    if province_captured:
        footer.append(f"Captured: {str(province_captured)[:48]}")
    elif territory:
        footer.append(f"Territory: {str(territory)[:48]}")
    if war_score_delta is not None:
        if isinstance(war_score_delta, dict):
            a_delta = war_score_delta.get("attacker")
            d_delta = war_score_delta.get("defender")
        else:
            try:
                a_delta, d_delta = war_score_delta
            except (TypeError, ValueError):
                a_delta = d_delta = None
        if a_delta is not None or d_delta is not None:
            footer.append(
                f"War score: +{_fmt(_num(a_delta))} / +{_fmt(_num(d_delta))}")
    if spoils:
        parts = [f"{int(amount):,} {name}" for name, amount in
                 sorted(dict(spoils).items())
                 if _num(amount)]
        if parts:
            footer.append("Spoils: " + ", ".join(parts[:4]))
    if tactic:
        label_tactic = str(tactic).replace("_", " ").strip().title()
        if label_tactic:
            footer.append(f"Tactic: {label_tactic[:32]}")
    if footer:
        # Two short lines beat one shrunken line when there's a lot to say.
        if len(footer) > 2:
            half = (len(footer) + 1) // 2
            lines = ["   |   ".join(footer[:half]),
                     "   |   ".join(footer[half:])]
            ys = [HEIGHT - 52, HEIGHT - 22]
        else:
            lines = ["   |   ".join(footer)]
            ys = [HEIGHT - 34]
        for line, line_y in zip(lines, ys):
            label, font = _fit(draw, line, WIDTH - 80, 24)
            draw.text((WIDTH / 2, line_y), label, fill=MUTED, font=font,
                      anchor="mm")

    buf = BytesIO()
    # No optimize=True: it quadrupled encode time (~145ms vs ~35ms
    # locally for this 1200x675 image) to save ~2KB — on a throttled
    # host that was seconds of every .attack. Default compression.
    image.save(buf, format="PNG")
    return buf.getvalue()


def battle_report_file(filename="battle_report.png", **kwargs):
    """discord.File ready for ctx.send(file=...) / embed.set_image.

    discord is imported lazily so the renderer itself stays usable (and
    testable) without Discord.
    """
    import discord

    png = render_battle_report_png(**kwargs)
    return discord.File(BytesIO(png), filename=filename)
