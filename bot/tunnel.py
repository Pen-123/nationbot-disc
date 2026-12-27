"""Public dashboard URL: configured env first, else Cloudflare tunnel.

X Systems (Pterodactyl) has no Render-style public link, so by
default the bot runs a Cloudflare *quick tunnel* (cloudflared)
pointing at the local dashboard port and uses the resulting
https://*.trycloudflare.com URL for the .map 🌐 button. The URL
changes per restart; the button always reads the current one.

Priority:
  1. DASHBOARD_URL env (explicit public base URL) — no tunnel.
  2. WEBSITE_URL env (existing .overview var) — no tunnel.
  3. Cloudflare quick tunnel, unless NATIONBOT_TUNNEL=0.

Everything here is best-effort: any download/tunnel failure logs a
warning, hides the button, and never affects the bot. The dashboard
itself is read-only (GET-only guard in web/dashboard.py), which is
what makes exposing it through a public tunnel acceptable.

cloudflared is pinned to an official release and SHA256-verified
before it is ever executed.
"""
import hashlib
import logging
import os
import platform
import re
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

logger = logging.getLogger(__name__)

CLOUDFLARED_VERSION = "2026.12.2"
# Official release checksums (github.com/cloudflare/cloudflared
# releases, 2026.12.2).
_ASSETS = {
    "amd64": ("cloudflared-linux-amd64",
              "758796d8fdea3c095a6899865e50a7a80b99d12d63a6e0e881ac14dcb1da51c2"),
    "arm64": ("cloudflared-linux-arm64",
              "4dcab96c353485a9b7f3919c2762f2875560553469460c821a696b6f16e2d947"),
}
_TUNNEL_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")

_state = {"url": None, "process": None}
_lock = threading.Lock()


def dashboard_port():
    """Dashboard bind port: PORT, else Pterodactyl's SERVER_PORT."""
    for var in ("PORT", "SERVER_PORT"):
        raw = (os.getenv(var) or "").strip()
        if raw:
            try:
                port = int(raw)
            except ValueError:
                continue
            if 1 <= port <= 65535:
                return port
    return 5000


def configured_dashboard_url():
    """Explicit public base URL from env, or None."""
    for var in ("DASHBOARD_URL", "WEBSITE_URL"):
        base = (os.getenv(var) or "").strip().rstrip("/")
        if base.startswith(("http://", "https://")):
            return base
    return None


def tunnel_disabled():
    return (os.getenv("NATIONBOT_TUNNEL") or "").strip().lower() in (
        "0", "false", "no", "off")


def should_start_tunnel():
    return not configured_dashboard_url() and not tunnel_disabled()


def get_tunnel_url():
    with _lock:
        return _state["url"]


def _set_tunnel_url(url):
    with _lock:
        _state["url"] = url


def public_dashboard_url():
    """Current public base URL: configured env, else live tunnel."""
    return configured_dashboard_url() or get_tunnel_url()


def parse_tunnel_url(text):
    match = _TUNNEL_RE.search(text or "")
    return match.group(0) if match else None


def _arch():
    machine = platform.machine().lower()
    if machine in ("x86_64", "amd64"):
        return "amd64"
    if machine in ("aarch64", "arm64"):
        return "arm64"
    return None


def _cache_path(asset):
    base = os.getenv("NATIONBOT_CACHE_DIR")
    root = Path(base) if base else Path.home() / ".cache" / "nationbot"
    return root / f"cloudflared-{CLOUDFLARED_VERSION}-{asset}"


def _sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_cloudflared():
    """Path to a checksum-verified pinned cloudflared, or None."""
    arch = _arch()
    if arch is None or platform.system() != "Linux":
        logger.warning("cloudflared tunnel unsupported on %s/%s",
                       platform.system(), platform.machine())
        return None
    asset, expected = _ASSETS[arch]
    path = _cache_path(asset)
    try:
        if path.exists() and _sha256(path) == expected:
            return path
        path.parent.mkdir(parents=True, exist_ok=True)
        url = ("https://github.com/cloudflare/cloudflared/releases/"
               f"download/{CLOUDFLARED_VERSION}/{asset}")
        logger.info("Downloading cloudflared %s (%s) for dashboard tunnel",
                    CLOUDFLARED_VERSION, asset)
        tmp = path.with_suffix(".tmp")
        with urllib.request.urlopen(url, timeout=120) as response, \
                open(tmp, "wb") as out:
            while True:
                chunk = response.read(1 << 20)
                if not chunk:
                    break
                out.write(chunk)
        if _sha256(tmp) != expected:
            tmp.unlink(missing_ok=True)
            logger.warning("cloudflared checksum mismatch — tunnel disabled")
            return None
        tmp.chmod(0o755)
        tmp.replace(path)
        return path
    except Exception as exc:
        logger.warning("cloudflared download failed (%s) — tunnel disabled",
                       exc)
        return None


def _run_tunnel(port):
    """Blocking tunnel supervisor (daemon thread). Retries a few
    times; the stored URL is cleared whenever the tunnel dies so
    the .map button never points at a dead link."""
    binary = ensure_cloudflared()
    if binary is None:
        return
    for attempt in range(3):
        try:
            process = subprocess.Popen(
                [str(binary), "tunnel", "--no-autoupdate",
                 "--url", f"http://127.0.0.1:{port}"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1)
        except Exception as exc:
            logger.warning("cloudflared failed to start (%s)", exc)
            return
        with _lock:
            _state["process"] = process
        try:
            for line in process.stdout:
                url = parse_tunnel_url(line)
                if url and url != get_tunnel_url():
                    _set_tunnel_url(url)
                    logger.info("🌐 Dashboard tunnel live: %s/map", url)
            process.wait()
        except Exception as exc:
            logger.warning("cloudflared tunnel error (%s)", exc)
        finally:
            _set_tunnel_url(None)
            with _lock:
                _state["process"] = None
        if attempt < 2:
            logger.warning("cloudflared tunnel exited; retrying in 15s")
            time.sleep(15)
    logger.warning("cloudflared tunnel gave up; .map link hidden")


def start_tunnel_async(port=None):
    """Start the quick tunnel in a daemon thread when appropriate.

    Returns True if a tunnel thread was started. Never raises."""
    try:
        if not should_start_tunnel():
            if configured_dashboard_url():
                logger.info("Dashboard URL from env: %s",
                            configured_dashboard_url())
            else:
                logger.info("Dashboard tunnel disabled (NATIONBOT_TUNNEL=0)")
            return False
        thread = threading.Thread(
            target=_run_tunnel, args=(port or dashboard_port(),),
            name="cloudflare-tunnel", daemon=True)
        thread.start()
        return True
    except Exception as exc:
        logger.warning("tunnel startup failed (%s); bot unaffected", exc)
        return False
