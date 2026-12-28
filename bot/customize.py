"""Nation customization helpers: map colours and flag images.

Pure/local logic shared by the .color/.flag commands, the map PNG
renderer, the dashboard and .status. Everything stored on the civ doc
is plain JSON (hex string / base64 image) so it works identically on
Firestore, Turso and SQLite backends.
"""
import base64
import io
import ipaddress
import re
import socket
from urllib.parse import urlparse

from PIL import Image

# ---------------------------------------------------------------- colours
NAMED_COLORS = {
    "red": "#e03131", "crimson": "#c92a2a", "maroon": "#800000",
    "orange": "#f76707", "amber": "#f59f00", "gold": "#e8b400",
    "yellow": "#f2c94c", "lime": "#74b816", "green": "#2f9e44",
    "emerald": "#0ca678", "teal": "#1098ad", "cyan": "#15aabf",
    "sky": "#4dabf7", "blue": "#1971c2", "navy": "#1b3a6b",
    "indigo": "#3b5bdb", "violet": "#7048e8", "purple": "#862e9c",
    "magenta": "#c2255c", "pink": "#e64980", "rose": "#f06595",
    "brown": "#8d5a2b", "tan": "#d2b48c", "beige": "#e8dcc3",
    "white": "#f8f9fa", "silver": "#adb5bd", "grey": "#868e96",
    "gray": "#868e96", "black": "#212529", "olive": "#808000",
    "turquoise": "#40e0d0", "coral": "#ff7f50", "salmon": "#fa8072",
    "lavender": "#b197fc", "mint": "#63e6be", "peach": "#ffc9a3",
}

_HEX_RE = re.compile(r"^#?([0-9a-fA-F]{3}|[0-9a-fA-F]{6})$")


def parse_color(value):
    """'#rrggbb' (lowercase) from a hex code or colour name, else None."""
    if not value or not isinstance(value, str):
        return None
    text = value.strip().lower()
    if text in NAMED_COLORS:
        return NAMED_COLORS[text]
    match = _HEX_RE.match(text)
    if not match:
        return None
    digits = match.group(1).lower()
    if len(digits) == 3:
        digits = "".join(ch * 2 for ch in digits)
    return "#" + digits


def hex_to_rgb(value):
    """(r, g, b) tuple from a stored '#rrggbb', else None."""
    parsed = parse_color(value)
    if not parsed:
        return None
    return tuple(int(parsed[i:i + 2], 16) for i in (1, 3, 5))


# Distinct auto palette (max perceptual spread) for nations with no
# chosen colour; assignment avoids colours already in use.
DISTINCT_PALETTE = [
    "#e6194b", "#3cb44b", "#ffe119", "#4363d8", "#f58231",
    "#911eb4", "#46f0f0", "#f032e6", "#bcf60c", "#fabebe",
    "#008080", "#e6beff", "#9a6324", "#fffac8", "#800000",
    "#aaffc3", "#808000", "#ffd8b1", "#000075", "#808080",
    "#1abc9c", "#e74c3c", "#3498db", "#f39c12", "#2ecc71",
]
NEAR_DUPLICATE_DE = 18.0  # CIE76 ΔE below this reads as "same colour"


def _lab(rgb):
    def lin(c):
        c = c / 255
        return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4
    r, g, b = (lin(c) for c in rgb)
    x = (r * 0.4124 + g * 0.3576 + b * 0.1805) / 0.95047
    y = r * 0.2126 + g * 0.7152 + b * 0.0722
    z = (r * 0.0193 + g * 0.1192 + b * 0.9505) / 1.08883
    f = lambda t: t ** (1 / 3) if t > 0.008856 else 7.787 * t + 16 / 116
    return (116 * f(y) - 16, 500 * (f(x) - f(y)), 200 * (f(y) - f(z)))


def color_distance(a, b):
    """Perceptual (CIE76 ΔE) distance between two hex colours."""
    ra, rb = hex_to_rgb(a), hex_to_rgb(b)
    if not ra or not rb:
        return 999.0
    la, lb = _lab(ra), _lab(rb)
    return sum((x - y) ** 2 for x, y in zip(la, lb)) ** 0.5


def nearest_color_clash(color, used):
    """(name, colour, ΔE) of closest used colour, or None.
    used: iterable of (name, hex)."""
    best = None
    for name, other in used or []:
        if not other:
            continue
        dist = color_distance(color, other)
        if best is None or dist < best[2]:
            best = (name, other, dist)
    return best


def suggest_free_colors(used_hexes, count=3):
    """Palette colours far from everything in use."""
    used = [h for h in used_hexes or [] if h]
    picked = []
    pool = list(DISTINCT_PALETTE)
    while pool and len(picked) < count:
        best = max(pool, key=lambda c: min(
            [color_distance(c, u) for u in used + picked] or [999]))
        if used and min(color_distance(best, u) for u in used) \
                < NEAR_DUPLICATE_DE and picked:
            break
        picked.append(best)
        pool.remove(best)
    return picked


def assign_distinct_color(used_hexes):
    """First palette colour not clashing with used colours."""
    free = suggest_free_colors(used_hexes, count=1)
    return free[0] if free else DISTINCT_PALETTE[0]


def civ_color(civ):
    """Validated stored map colour for a civ doc, else None."""
    return parse_color((civ or {}).get("map_color"))


# ------------------------------------------------------------------- flags
MAX_FLAG_DOWNLOAD = 8 * 1024 * 1024     # refuse attachments/URLs bigger
MAX_FLAG_STORED = 200 * 1024             # cap on the re-encoded image
FLAG_MAX_DIM = 256
FLAG_W, FLAG_H = 240, 160               # every flag stored 3:2 RGB PNG
_ALLOWED_FORMATS = {"PNG", "JPEG", "WEBP", "GIF", "BMP"}


class FlagError(ValueError):
    """User-facing flag problem (message is safe to send as-is)."""


def _dominant_rgb(image):
    """Most common opaque colour (quantised), for padding/flattening."""
    small = image.convert("RGBA")
    small.thumbnail((48, 48), Image.LANCZOS)
    counts = {}
    for r, g, b, a in small.getdata():
        if a < 128:
            continue
        key = (r // 32 * 32, g // 32 * 32, b // 32 * 32)
        counts[key] = counts.get(key, 0) + 1
    if not counts:
        return (255, 255, 255)
    return max(counts, key=counts.get)


def normalize_flag_image(image, size=(FLAG_W, FLAG_H)):
    """Any image -> opaque RGB flag at exact 3:2.

    Fit-inside (never stretch, never crop the design away), pad the
    leftover band with the flag's dominant colour, flatten alpha on
    that colour. This is THE fix for stretched/glitched/transparent
    flags on map, markers, status and dashboard."""
    image = image.convert("RGBA")
    # Trim fully-transparent borders so logos fill the flag.
    bbox = image.getchannel("A").getbbox()
    if bbox:
        image = image.crop(bbox)
    pad = _dominant_rgb(image)
    canvas = Image.new("RGB", size, pad)
    fitted = image.copy()
    fitted.thumbnail(size, Image.LANCZOS)
    flat = Image.new("RGB", fitted.size, pad)
    flat.paste(fitted, (0, 0), fitted)
    canvas.paste(flat, ((size[0] - fitted.width) // 2,
                        (size[1] - fitted.height) // 2))
    return canvas


def _encode_png(image):
    buf = io.BytesIO()
    image.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def process_flag_image(raw):
    """Validate + normalize an uploaded flag.

    Returns (base64_str, 'png', byte_size): always a 240x160 RGB PNG,
    so every surface renders it identically. Raises FlagError with a
    friendly message for anything unusable (SVG included)."""
    if not raw:
        raise FlagError("That image was empty.")
    if len(raw) > MAX_FLAG_DOWNLOAD:
        raise FlagError("That image is too big (max 8 MB).")
    if raw.lstrip()[:200].lower().find(b"<svg") != -1:
        raise FlagError("SVG flags aren't allowed — upload a PNG, JPG, "
                        "WebP or GIF instead.")
    try:
        image = Image.open(io.BytesIO(raw))
        image.load()  # first frame for GIF/WebP animation
    except Exception:
        raise FlagError("That doesn't look like a valid image "
                        "(PNG, JPG, WebP or GIF).")
    if image.format not in _ALLOWED_FORMATS:
        raise FlagError("That image type isn't supported — use PNG, JPG, "
                        "WebP or GIF.")
    if image.width * image.height > 40_000_000:
        raise FlagError("That image is too large in dimensions.")
    flag = normalize_flag_image(image)
    data = _encode_png(flag)
    if len(data) > MAX_FLAG_STORED:  # noisy photo: quantise down
        data = _encode_png(flag.quantize(colors=128).convert("RGB"))
    if len(data) > MAX_FLAG_STORED:
        raise FlagError("That image is too detailed to store as a flag — "
                        "try a simpler/smaller one.")
    return base64.b64encode(data).decode("ascii"), "png", len(data)


def generated_flag_image(civ, size=(FLAG_W, FLAG_H)):
    """Fallback flag: clean two-stripe + disc from map colour.
    No initials/monograms — reads as a real flag at any size."""
    from PIL import ImageDraw
    civ = civ or {}
    rgb = hex_to_rgb(civ.get("map_color") or civ.get("color")) \
        or (0x5B, 0x7A, 0x99)
    img = Image.new("RGB", size, rgb)
    draw = ImageDraw.Draw(img)
    cream = (242, 237, 220)
    dark = tuple(int(c * 0.55) for c in rgb)
    # Cream middle stripe, dark disc centred on it.
    draw.rectangle([0, size[1] // 3, size[0], 2 * size[1] // 3],
                   fill=cream)
    cx, cy, r = size[0] // 2, size[1] // 2, size[1] // 4
    draw.ellipse([cx - r, cy - r, cx + r, cy + r], fill=dark)
    return img

def flag_image(civ, fallback=True):
    """PIL RGB flag for a civ/participant, normalized 3:2.

    Stored flags are re-normalized on read too, so legacy stretched/
    transparent/corrupt flags render clean everywhere; missing or
    corrupt falls back to a generated stripe+disc flag."""
    b64 = (civ or {}).get("flag_image_b64") or (civ or {}).get("flag_b64")
    if b64 and isinstance(b64, str):
        try:
            raw = base64.b64decode(b64, validate=True)
            image = Image.open(io.BytesIO(raw))
            image.load()
            return normalize_flag_image(image)
        except Exception:
            pass
    return generated_flag_image(civ) if fallback else None


def simplified_flag_image(civ, size=(57, 38)):
    """Marker-size flag: dominant-colour simplification so detailed
    flags stay readable at 19x13 instead of turning to mush."""
    img = flag_image(civ, fallback=True)
    small = img.resize(size, Image.LANCZOS)
    return small.quantize(colors=6).convert("RGB")


def flag_bytes(civ, fallback=False):
    """(png_bytes, 'png') normalized; (None, None) if no stored flag
    and fallback=False (so .flag can tell 'no flag yet')."""
    img = flag_image(civ, fallback=fallback)
    if img is None:
        return None, None
    return _encode_png(img), "png"


def flag_data_uri(civ, fallback=True):
    raw, _fmt = flag_bytes(civ, fallback=fallback)
    if raw is None:
        return None
    return "data:image/png;base64," + base64.b64encode(raw).decode("ascii")


# ------------------------------------------------- flag editor designs
# The pattern geometry below is THE flag-pattern renderer: historic
# bot flags (bot/bot_countries.make_flag_b64) and the player flag
# editor (.flag editor) both draw through it, so a pattern looks the
# same whoever flies it. Colours are (primary/field, secondary,
# accent). Keys are stored on the civ as flag_design, so never rename
# a key — add new patterns instead.
FLAG_PATTERNS = {
    "hband_disc": "Horizontal band + disc",
    "hbands2": "Two horizontal bands",
    "htricolore": "Horizontal tricolour",
    "vtricolore": "Vertical tricolour",
    "vbands_disc": "Vertical band + disc",
    "tricolore_disc": "Tricolour + disc",
    "cross": "Cross",
    "diagonal": "Diagonal sash",
    "chevron": "Chevron",
    "chevron_disc": "Chevron + disc",
    "canton_disc": "Canton + disc",
    "disc": "Rings",
    "disc_band": "Disc + bottom band",
    "quarters": "Quarters",
    "wave": "Wave",
    "wave_disc": "Wave + disc",
    "crescent": "Crescent + star",
    "union_jack": "Saltire + cross",
    "venice": "Ring + band",
    "soviet": "Hammer & sickle",
}

# Preset palette for the editor's colour dropdowns (Discord selects
# cap at 25 options; 21 leaves room). (label, hex)
FLAG_PALETTE = [
    ("Crimson", "#c92a2a"), ("Red", "#e03131"),
    ("Orange", "#f76707"), ("Gold", "#e8b400"),
    ("Yellow", "#f2c94c"), ("Lime", "#74b816"),
    ("Green", "#2f9e44"), ("Emerald", "#0ca678"),
    ("Teal", "#1098ad"), ("Sky", "#4dabf7"),
    ("Blue", "#1971c2"), ("Navy", "#1b3a6b"),
    ("Indigo", "#3b5bdb"), ("Violet", "#7048e8"),
    ("Purple", "#862e9c"), ("Pink", "#e64980"),
    ("Brown", "#8d5a2b"), ("Cream", "#f2eddc"),
    ("White", "#f8f9fa"), ("Silver", "#adb5bd"),
    ("Black", "#212529"),
]


def validate_flag_design(design):
    """Normalized {pattern, primary, secondary, accent} or FlagError.

    Colours accept anything parse_color does (hex or name) and come
    back as '#rrggbb'. Primary must differ from secondary or most
    patterns render as a blank rectangle."""
    design = design or {}
    pattern = str(design.get("pattern") or "").strip()
    if pattern not in FLAG_PATTERNS:
        raise FlagError(
            f"Unknown flag pattern {pattern!r} — pick one of: "
            + ", ".join(FLAG_PATTERNS))
    colors = {}
    for slot in ("primary", "secondary", "accent"):
        parsed = parse_color(design.get(slot))
        if not parsed:
            raise FlagError(
                f"The {slot} colour {design.get(slot)!r} isn't a "
                "colour I know — use a hex code like #ff0000 or a "
                "name like red.")
        colors[slot] = parsed
    if colors["primary"] == colors["secondary"]:
        raise FlagError(
            "Primary and secondary colours are the same — the "
            "pattern would be invisible. Pick two different colours.")
    return {"pattern": pattern, **colors}


def render_flag_design(design, size=(FLAG_W, FLAG_H)):
    """PIL RGB flag for a design dict (validated first).

    Geometry is authored on the 240x160 reference and scaled, so
    editor previews (480x320) and stored flags (240x160) match."""
    import math

    from PIL import ImageDraw
    design = validate_flag_design(design)
    field = hex_to_rgb(design["primary"])
    sec = hex_to_rgb(design["secondary"])
    acc = hex_to_rgb(design["accent"])
    W, H = size
    sx, sy = W / 240.0, H / 160.0

    def X(v):
        return v * sx

    def Y(v):
        return v * sy

    img = Image.new("RGB", size, field)
    draw = ImageDraw.Draw(img)
    pattern = design["pattern"]

    def disc(cx, cy, r, fill):
        draw.ellipse([X(cx - r), Y(cy - r), X(cx + r), Y(cy + r)],
                     fill=fill)

    def rect(x0, y0, x1, y1, fill):
        draw.rectangle([X(x0), Y(y0), X(x1), Y(y1)], fill=fill)

    def poly(pts, fill):
        draw.polygon([(X(x), Y(y)) for x, y in pts], fill=fill)

    def star(cx, cy, r, fill):
        pts = []
        for i in range(10):
            ang = -math.pi / 2 + i * math.pi / 5
            rad = r if i % 2 == 0 else r * 0.45
            pts.append((cx + rad * math.cos(ang),
                        cy + rad * math.sin(ang)))
        poly(pts, fill)

    if pattern == "htricolore":
        rect(0, 160 // 3, 240, 2 * 160 // 3, sec)
        rect(0, 2 * 160 // 3, 240, 160, acc)
    elif pattern == "vtricolore":
        rect(240 // 3, 0, 2 * 240 // 3, 160, sec)
        rect(2 * 240 // 3, 0, 240, 160, acc)
    elif pattern == "hbands2":
        rect(0, 80, 240, 160, sec)
    elif pattern == "quarters":
        rect(120, 0, 240, 80, sec)
        rect(0, 80, 120, 160, sec)
        disc(60, 40, 20, acc)
        disc(180, 120, 20, field)
    elif pattern == "venice":
        rect(0, 126, 240, 160, sec)
        disc(120, 63, 40, sec)
        disc(120, 63, 30, field)
        disc(120, 63, 14, acc)
    elif pattern == "disc":
        disc(120, 80, 42, sec)
        disc(120, 80, 30, field)
        disc(120, 80, 16, sec)
    elif pattern == "union_jack":
        # Simplified: white saltire, white cross, red cross.
        for pts in ([(0, 0), (34, 0), (240, 136), (240, 160),
                     (206, 160), (0, 24)],
                    [(240, 0), (240, 24), (34, 160), (0, 160),
                     (0, 136), (206, 0)]):
            poly(pts, sec)
        rect(94, 0, 146, 160, sec)
        rect(0, 54, 240, 106, sec)
        rect(105, 0, 135, 160, acc)
        rect(0, 65, 240, 95, acc)
    elif pattern == "soviet":
        # Hammer & sickle, canton-positioned like the real flag:
        # tapered sickle crescent opening upper-right, hammer
        # handle diagonal SW->NE crossing it, head at the NE end,
        # star above. (Old arc+blob read as an axe — 2026-12-28.)
        cx, cy = 82, 84
        # Sickle: outer arc from upper-right tip, around the left,
        # to the bottom tip; inner arc back (offset centre) so the
        # blade tapers to points at both ends.
        outer, inner = [], []
        for i in range(41):
            ang = math.radians(-58 - i * (212 / 40))
            outer.append((cx + 44 * math.cos(ang),
                          cy + 44 * math.sin(ang)))
        for i in range(41):
            ang = math.radians(-270 + i * (212 / 40))
            inner.append((cx + 9 + 35 * math.cos(ang),
                          cy - 5 + 35 * math.sin(ang)))
        poly(outer + inner, sec)
        # Hammer handle: thick diagonal SW -> NE.
        hx0, hy0, hx1, hy1 = cx - 28, cy + 34, cx + 26, cy - 20
        hw = 5  # half-width, perpendicular offset (0.707, 0.707)
        poly([(hx0 - hw, hy0 - hw), (hx0 + hw, hy0 + hw),
              (hx1 + hw, hy1 + hw), (hx1 - hw, hy1 - hw)], sec)
        # Hammer head: bar perpendicular to the handle at its NE
        # end (axis (0.707, 0.707), half-length 19, half-thick 7
        # along the handle direction (0.707, -0.707)).
        hcx, hcy = cx + 30, cy - 24
        poly([(hcx - 19 * 0.707 - 7 * 0.707,
               hcy - 19 * 0.707 + 7 * 0.707),
              (hcx + 19 * 0.707 - 7 * 0.707,
               hcy + 19 * 0.707 + 7 * 0.707),
              (hcx + 19 * 0.707 + 7 * 0.707,
               hcy + 19 * 0.707 - 7 * 0.707),
              (hcx - 19 * 0.707 + 7 * 0.707,
               hcy - 19 * 0.707 - 7 * 0.707)], sec)
        star(cx, 24, 12, sec)
    elif pattern == "crescent":
        disc(96, 80, 46, sec)
        disc(112, 80, 38, field)
        star(168, 80, 20, sec)
    elif pattern == "hband_disc":
        rect(0, 160 // 3, 240, 2 * 160 // 3, sec)
        disc(120, 80, 30, acc)
    elif pattern == "vbands_disc":
        rect(80, 0, 160, 160, sec)
        disc(120, 80, 30, acc)
    elif pattern == "tricolore_disc":
        rect(80, 0, 160, 160, sec)
        rect(160, 0, 240, 160, acc)
        disc(120, 80, 26, acc)
    elif pattern in ("wave", "wave_disc"):
        rect(0, 2 * 160 // 3, 240, 160, acc)
        pts = [(x, 80 + 16 * math.sin(x / 240 * 2 * math.pi))
               for x in range(0, 241, 4)]
        poly(pts + [(240, 2 * 160 // 3), (0, 2 * 160 // 3)], sec)
        if pattern == "wave_disc":
            disc(120, 160 // 3, 24, acc)
    elif pattern == "diagonal":
        poly([(0, 160), (240, 0), (240, 44), (66, 160)], sec)
        poly([(0, 160), (66, 160), (240, 44), (240, 62),
              (84, 160)], acc)
    elif pattern in ("chevron", "chevron_disc"):
        poly([(0, 0), (104, 80), (0, 160)], sec)
        poly([(0, 34), (64, 80), (0, 126)], acc)
        if pattern == "chevron_disc":
            disc(150, 80, 26, acc)
    elif pattern == "canton_disc":
        rect(0, 0, 120, 80, sec)
        disc(60, 40, 24, acc)
        rect(0, 2 * 160 // 3, 240, 160, sec)
    elif pattern == "cross":
        rect(100, 0, 140, 160, sec)
        rect(0, 60, 240, 100, sec)
    elif pattern == "disc_band":
        rect(0, 132, 240, 160, acc)
        disc(120, 66, 38, sec)
        disc(120, 66, 24, field)
    return img


def default_flag_design(civ):
    """Editor starting point: the civ's saved design if it has one,
    else a band+disc in its map colour (cream/gold, like the
    generated fallback flag)."""
    civ = civ or {}
    try:
        return validate_flag_design(civ.get("flag_design"))
    except FlagError:
        pass
    primary = civ_color(civ) or "#1b3a6b"
    secondary = "#f2eddc" if primary != "#f2eddc" else "#1b3a6b"
    return {"pattern": "hband_disc", "primary": primary,
            "secondary": secondary, "accent": "#e8b400"}


def flag_design_fields(design, updated_at=None):
    """Civ-doc fields persisting an editor design.

    The rendered PNG lands in flag_image_b64 — the same field an
    uploaded flag uses — so .map flags mode, .status and the
    dashboard pick the design up with no extra plumbing; the design
    dict rides along so the editor reopens where you left off."""
    design = validate_flag_design(design)
    data = _encode_png(render_flag_design(design))
    return {
        "flag_image_b64": base64.b64encode(data).decode("ascii"),
        "flag_format": "png",
        "flag_design": design,
        "flag_updated_at": updated_at,
    }


# ------------------------------------------------------------- URL fetching
def check_public_url(url):
    """Raise FlagError unless url is public http(s).

    Resolves the hostname and rejects private/loopback/link-local/
    reserved addresses (SSRF guard). Call from a thread: DNS lookup.
    """
    try:
        parsed = urlparse(url or "")
    except Exception:
        raise FlagError("That doesn't look like a valid image URL.")
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise FlagError("Give me a public http(s) image URL, or just "
                        "attach the image to your message.")
    host = parsed.hostname.lower()
    if host in ("localhost",) or host.endswith((".local", ".internal")):
        raise FlagError("That URL isn't a public image host.")
    try:
        infos = socket.getaddrinfo(host, None)
    except Exception:
        raise FlagError("Couldn't resolve that image URL's host.")
    for info in infos:
        try:
            addr = ipaddress.ip_address(info[4][0])
        except ValueError:
            raise FlagError("That URL isn't a public image host.")
        if (addr.is_private or addr.is_loopback or addr.is_link_local
                or addr.is_multicast or addr.is_reserved
                or addr.is_unspecified):
            raise FlagError("That URL isn't a public image host.")
    return url
