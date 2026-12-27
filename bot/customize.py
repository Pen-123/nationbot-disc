"""Nation customization helpers: map colours and flag images.

Pure/local logic shared by the .color/.flag commands, the map PNG
renderer, the dashboard and .status. Everything stored on the civ doc
is plain JSON (hex string / base64 image) so it works identically on
Firestore, Turso and SQLite backends.
"""
import base64
import binascii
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


def civ_color(civ):
    """Validated stored map colour for a civ doc, else None."""
    return parse_color((civ or {}).get("map_color"))


# ------------------------------------------------------------------- flags
MAX_FLAG_DOWNLOAD = 8 * 1024 * 1024     # refuse attachments/URLs bigger
MAX_FLAG_STORED = 200 * 1024             # cap on the re-encoded image
FLAG_MAX_DIM = 256
_ALLOWED_FORMATS = {"PNG", "JPEG", "WEBP", "GIF", "BMP"}


class FlagError(ValueError):
    """User-facing flag problem (message is safe to send as-is)."""


def process_flag_image(raw):
    """Validate + shrink an uploaded image.

    Returns (base64_str, format, byte_size). Raises FlagError with a
    friendly message for anything that is not a usable raster image
    (SVG included: script risk, and Pillow cannot decode it anyway).
    """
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
    # Decompression-bomb guard before converting/resizing.
    if image.width * image.height > 40_000_000:
        raise FlagError("That image is too large in dimensions.")
    image = image.convert("RGBA")
    image.thumbnail((FLAG_MAX_DIM, FLAG_MAX_DIM), Image.LANCZOS)

    def encode(img, fmt, **kw):
        buf = io.BytesIO()
        img.save(buf, format=fmt, **kw)
        return buf.getvalue()

    has_alpha = image.getchannel("A").getextrema()[0] < 255
    candidates = []
    if has_alpha:
        candidates.append(("png", encode(image, "PNG", optimize=True)))
    else:
        rgb = image.convert("RGB")
        candidates.append(("jpg", encode(rgb, "JPEG", quality=85)))
        candidates.append(("png", encode(image, "PNG", optimize=True)))
    fmt, data = min(candidates, key=lambda c: len(c[1]))

    # Still too big (noisy photo): shrink harder until it fits.
    while len(data) > MAX_FLAG_STORED and max(image.size) > 48:
        image = image.resize(
            (max(1, image.width * 3 // 4), max(1, image.height * 3 // 4)),
            Image.LANCZOS)
        if has_alpha:
            fmt, data = "png", encode(image, "PNG", optimize=True)
        else:
            fmt, data = "jpg", encode(image.convert("RGB"), "JPEG",
                                      quality=75)
    if len(data) > MAX_FLAG_STORED:
        raise FlagError("That image is too detailed to store as a flag — "
                        "try a simpler/smaller one.")
    return base64.b64encode(data).decode("ascii"), fmt, len(data)


def flag_bytes(civ):
    """(raw_bytes, format) for a civ's stored flag, else (None, None)."""
    b64 = (civ or {}).get("flag_image_b64")
    if not b64 or not isinstance(b64, str):
        return None, None
    try:
        raw = base64.b64decode(b64, validate=True)
    except (binascii.Error, ValueError):
        return None, None
    fmt = (civ or {}).get("flag_format")
    if fmt not in ("png", "jpg"):
        fmt = "png" if raw[:8] == b"\x89PNG\r\n\x1a\n" else "jpg"
    return raw, fmt


def flag_data_uri(civ):
    raw, fmt = flag_bytes(civ)
    if raw is None:
        return None
    mime = "image/png" if fmt == "png" else "image/jpeg"
    return f"data:{mime};base64," + base64.b64encode(raw).decode("ascii")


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
