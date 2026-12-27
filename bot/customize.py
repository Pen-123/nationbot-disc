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
    """Fallback flag from map colour + initials — never blank."""
    from PIL import ImageDraw, ImageFont
    civ = civ or {}
    rgb = hex_to_rgb(civ.get("map_color") or civ.get("color")) \
        or (0x5D, 0xAD, 0xE2)
    img = Image.new("RGB", size, rgb)
    draw = ImageDraw.Draw(img)
    # Darker bottom band + white disc keeps it readable at 19x13.
    dark = tuple(int(c * 0.55) for c in rgb)
    draw.rectangle([0, size[1] * 3 // 4, size[0], size[1]], fill=dark)
    cx, cy, r = size[0] // 2, size[1] * 3 // 8, size[1] // 4
    draw.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(255, 255, 255))
    words = [w for w in str(civ.get("name") or "?").split() if w]
    initials = "".join(w[0] for w in words[:2]).upper() or "?"
    try:
        font = ImageFont.load_default(size=max(14, size[1] // 4))
    except TypeError:
        font = ImageFont.load_default()
    draw.text((cx, cy), initials, fill=dark, font=font, anchor="mm")
    return img


def flag_image(civ, fallback=True):
    """PIL RGB flag for a civ/participant, normalized 3:2.

    Stored flags are re-normalized on read too, so legacy stretched/
    transparent/corrupt flags render clean everywhere; missing or
    corrupt falls back to a generated colour+initials flag."""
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
