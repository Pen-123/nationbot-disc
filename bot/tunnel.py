"""Public dashboard URL via env and/or a Cloudflare tunnel.

X Systems (Pterodactyl) has no Render-style public link, so by
default the bot runs a Cloudflare *quick tunnel* (cloudflared)
pointing at the local dashboard port and uses the resulting
https://*.trycloudflare.com URL for the .map 🌐 button. The URL
changes per restart; the button always reads the current one.

For a *stable* link, set CLOUDFLARE_TUNNEL_TOKEN (fallback:
TUNNEL_TOKEN) to the token of a named tunnel created in the
Cloudflare Zero Trust dashboard, with a public hostname there
pointing at http://localhost:<dashboard port>, and set
DASHBOARD_URL to that hostname (https://map.example.com). The bot
then runs `cloudflared tunnel run --token <token>` and the public
URL is DASHBOARD_URL — it survives restarts. Setup steps are in
README.md ("Stable dashboard link"). The token is a secret: it is
passed to cloudflared as an argument (unavoidable) but is never
logged; tunnel output and errors are redacted before logging.

Priority:
  1. Tunnel token set — named tunnel; public URL is DASHBOARD_URL
     (WEBSITE_URL accepted as a fallback). The tunnel runs even
     though the URL is configured, because it is what serves it.
     Token set but no DASHBOARD_URL: the tunnel still runs, a
     warning is logged, and the button stays hidden (the bot
     cannot know the hostname configured in Cloudflare).
  2. DASHBOARD_URL / WEBSITE_URL env, no token — no tunnel; the
     host is assumed to serve that URL itself.
  3. Cloudflare quick tunnel (changing trycloudflare URL).
  NATIONBOT_TUNNEL=0 disables both tunnel modes.
  A named tunnel that repeatedly exits without ever registering
  (bad/expired token) falls back to mode 3 after a capped number
  of retries, and the quick URL then wins over DASHBOARD_URL.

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
import socket
import subprocess
import threading
import time
import urllib.error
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

_state = {"url": None, "process": None, "fallback_quick": False}

# Supervisor retry caps: a named tunnel that never registers a
# connection (bad/expired token, wrong hostname config) is tried
# this many times, then the supervisor falls back to a quick
# tunnel instead of leaving the dashboard link dead. A named
# tunnel that DID register keeps the plain retry cap — that is a
# transient network drop, and the stable hostname is worth more
# than a changing quick URL. Quick tunnels get their own cap.
MAX_NAMED_ATTEMPTS = 3
MAX_QUICK_ATTEMPTS = 3
RETRY_DELAY_SECONDS = 15
MAX_RETRY_DELAY_SECONDS = 300
# Health monitor: a cloudflared that stays alive but stops serving
# (quick tunnel "randomly expires") is killed after this many
# consecutive failed checks so the supervisor respawns it and the
# .map button picks up the fresh URL — no bot restart needed.
# The probe hits /health, NOT /map: /map renders the ownership
# payload + hall of fame (DB-backed, can be slow or 500 under
# quota), so a slow page used to look like a dead tunnel and the
# monitor killed a healthy cloudflared every ~3 minutes, churning
# the public URL. /health is a fixed JSON reply with no DB query
# (initialize_services() is a no-op once services exist). A public
# failure only counts toward killing when the LOCAL dashboard
# answers /health — if localhost is down, respawning cloudflared
# cannot fix it and must not churn the URL. A DNS resolution
# failure from inside the container is likewise INCONCLUSIVE,
# not tunnel death: the host resolver often cannot resolve
# *.trycloudflare.com even while public users reach it fine
# (seen live 2026-12-29: local /health 200, public probe
# "Name or service not known"). DNS failures never count toward
# killing; HTTP 502/503/504, timeouts and refused connections do.
HEALTH_INTERVAL_SECONDS = 60
HEALTH_FAILURES_TO_KILL = 3
HEALTH_GRACE_SECONDS = 90
HEALTH_PATH = "/health"
HEALTH_TIMEOUT_SECONDS = 8
LOCAL_HEALTH_TIMEOUT_SECONDS = 3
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
    from urllib.parse import urlparse
    for var in ("DASHBOARD_URL", "WEBSITE_URL"):
        base = (os.getenv(var) or "").strip().rstrip("/")
        if not base or " " in base:
            continue
        parsed = urlparse(base)
        if parsed.scheme.lower() in ("http", "https") \
                and parsed.netloc and not parsed.query \
                and not parsed.fragment and not parsed.username:
            # Normalise scheme case; drop any path (base only,
            # callers append /map).
            return f"{parsed.scheme.lower()}://{parsed.netloc}"
        logger.warning("%s is not a valid base URL, ignoring", var)
    return None


def tunnel_disabled():
    return (os.getenv("NATIONBOT_TUNNEL") or "").strip().lower() in (
        "0", "false", "no", "off")


def tunnel_token():
    """Named-tunnel token from env, or None. Secret — never log it."""
    for var in ("CLOUDFLARE_TUNNEL_TOKEN", "TUNNEL_TOKEN"):
        token = (os.getenv(var) or "").strip()
        if token:
            return token
    return None


def tunnel_mode():
    """Which dashboard-link mode the env selects:
    "off" | "named" | "configured" | "quick"."""
    if tunnel_disabled():
        return "off"
    if tunnel_token():
        return "named"
    if configured_dashboard_url():
        return "configured"
    return "quick"


def should_start_tunnel():
    return tunnel_mode() in ("named", "quick")


def get_tunnel_url():
    with _lock:
        return _state["url"]


def _set_tunnel_url(url):
    with _lock:
        _state["url"] = url


def public_dashboard_url():
    """Current public base URL.

    Named tunnel: DASHBOARD_URL (the stable hostname). Configured
    env without a token: that URL. Quick tunnel: the live
    trycloudflare URL, or None until it is up. Once the named
    tunnel has repeatedly failed to register and the supervisor
    fell back to a quick tunnel, the quick URL wins — the stable
    hostname is dead (bad token) and must not shadow it."""
    with _lock:
        fallback = _state["fallback_quick"]
    if fallback:
        return get_tunnel_url()
    return configured_dashboard_url() or get_tunnel_url()


def _redact(text, token):
    """str(text) with the tunnel token scrubbed, safe to log."""
    text = str(text)
    if token:
        text = text.replace(token, "***")
    return text


def _tunnel_command(binary, port, token=None):
    """cloudflared argv. Named mode's token sits in argv (the only
    way `tunnel run` accepts it) — never log this list."""
    if token:
        return [str(binary), "tunnel", "run", "--token", token]
    return [str(binary), "tunnel", "--no-autoupdate",
            "--url", f"http://127.0.0.1:{port}"]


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


_UNSET = object()


_DNS_MARKERS = (
    "name or service not known", "temporary failure in name resolution",
    "nodename nor servname", "no address associated with hostname",
    "name resolution", "getaddrinfo failed", "gaierror",
)


def _is_dns_error(exc):
    """True if exc (or its cause/reason chain) is a DNS lookup
    failure — socket.gaierror, usually wrapped in URLError."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, socket.gaierror):
            return True
        text = f"{type(exc).__name__}: {exc}".lower()
        if any(marker in text for marker in _DNS_MARKERS):
            return True
        exc = (getattr(exc, "reason", None)
               or getattr(exc, "__cause__", None)
               or getattr(exc, "__context__", None))
    return False


def _reason_is_dns(reason):
    text = str(reason or "").lower()
    return text.startswith("dns") or any(
        marker in text for marker in _DNS_MARKERS)


def _probe(base_url, path=HEALTH_PATH, timeout=None, opener=None):
    """GET base_url+path; return (ok, reason).

    ok means the dashboard answered HTTP <500 — the tunnel (or
    localhost) is serving, even if the app reports degraded.
    reason names the failure for the log: HTTP status, or the
    exception type/message (timeout, DNS, connection refused…),
    instead of a bare failure count nobody can diagnose. DNS
    failures are prefixed "DNS" so the monitor can treat them
    as inconclusive (see module comment)."""
    if not base_url:
        return False, "no URL yet"
    timeout = HEALTH_TIMEOUT_SECONDS if timeout is None else timeout
    open_fn = opener or urllib.request.urlopen
    request = urllib.request.Request(
        base_url.rstrip("/") + path, method="GET",
        headers={"User-Agent": "nationbot-tunnel-health"})
    try:
        with open_fn(request, timeout=timeout) as response:
            status = int(getattr(response, "status", 200))
    except urllib.error.HTTPError as exc:
        # urlopen raises for 4xx/5xx; the status is the reason.
        status = int(exc.code)
    except Exception as exc:
        label = "DNS" if _is_dns_error(exc) else type(exc).__name__
        return False, f"{label}: {exc}"[:200]
    if status < 500:
        return True, f"HTTP {status}"
    return False, f"HTTP {status}"


def _probe_health(base_url, timeout=None, opener=None):
    """Probe /health, falling back to / if /health 404s (a very
    old dashboard build). A 404 from both means something else
    is serving that URL — unhealthy, with the status logged."""
    ok, reason = _probe(base_url, HEALTH_PATH, timeout, opener)
    if reason != "HTTP 404":
        return ok, reason
    ok, root_reason = _probe(base_url, "/", timeout, opener)
    if ok and root_reason != "HTTP 404":
        return True, f"/health 404, / {root_reason}"
    return False, f"/health 404, / {root_reason}"


def _tunnel_healthy(url, opener=None):
    """(ok, reason) for the public tunnel URL's /health."""
    return _probe_health(url, opener=opener)


def _local_healthy(port, opener=None):
    """(ok, reason) for the dashboard on localhost — separates
    'dashboard down' (respawn cannot help) from 'tunnel down'."""
    return _probe_health(f"http://127.0.0.1:{port}",
                         timeout=LOCAL_HEALTH_TIMEOUT_SECONDS,
                         opener=opener)


def _as_probe_result(result):
    """Normalise an injected healthy() result: bool or (ok, why)."""
    if isinstance(result, tuple):
        ok = bool(result[0])
        reason = str(result[1]) if len(result) > 1 else ""
        return ok, reason or ("ok" if ok else "unhealthy")
    return bool(result), "ok" if result else "unhealthy"


def _health_monitor(process, configured, interval=None,
                    failures_to_kill=None, grace=None,
                    healthy=None, sleep=None, port=None,
                    local_healthy=None):
    """Kill a hung cloudflared whose URL stopped answering.

    Process exit alone is handled by the supervisor loop; this
    covers the silent case (process alive, tunnel dead). A public
    failure only counts toward killing when the local dashboard
    answers /health: if localhost is down the dashboard is the
    problem, respawning cloudflared fixes nothing, and killing it
    would just churn the public URL every few minutes."""
    interval = HEALTH_INTERVAL_SECONDS if interval is None else interval
    failures_to_kill = (HEALTH_FAILURES_TO_KILL
                        if failures_to_kill is None
                        else failures_to_kill)
    grace = HEALTH_GRACE_SECONDS if grace is None else grace
    healthy = healthy or _tunnel_healthy
    if local_healthy is None and port is not None:
        local_healthy = lambda: _local_healthy(port)  # noqa: E731
    sleep = sleep or threading.Event().wait
    if grace:
        sleep(grace)
    failures = 0
    dns_notice_url = None
    while process.poll() is None:
        url = configured or get_tunnel_url()
        if url:
            ok, reason = _as_probe_result(healthy(url))
            if ok:
                if failures:
                    logger.info(
                        "cloudflared health check recovered for %s "
                        "(%s)", url, reason)
                failures = 0
                dns_notice_url = None
            elif _reason_is_dns(reason):
                # Host resolver cannot resolve the tunnel host:
                # inconclusive from inside the container, public
                # users may reach it fine. Never counts toward
                # killing, never resets banked real failures, and
                # logs once per URL instead of every minute.
                # (cloudflared --metrics /ready would sidestep DNS
                # entirely, but needs a free local port plumbed
                # through supervisor+monitor; process exit is
                # already handled by the supervisor, so DNS-
                # inconclusive is the robust minimum.)
                if dns_notice_url != url:
                    dns_notice_url = url
                    logger.info(
                        "cloudflared health probe cannot resolve "
                        "%s from this host (%s) — DNS failure is "
                        "inconclusive, not tunnel death; keeping "
                        "the tunnel (public users may still reach "
                        "it). Real failures (HTTP 5xx, timeout, "
                        "refused) still count.", url, reason)
            else:
                dns_notice_url = None
                local_ok, local_reason = (True, "not checked") \
                    if local_healthy is None else _as_probe_result(
                        local_healthy())
                if not local_ok:
                    # Dashboard itself is down: never kill the
                    # tunnel for it, and don't bank failures that
                    # would kill it the moment localhost returns.
                    failures = 0
                    logger.warning(
                        "dashboard not answering locally (%s) — "
                        "public tunnel check also failed (%s) for "
                        "%s; NOT killing cloudflared, respawn "
                        "cannot fix a down dashboard",
                        local_reason, reason, url)
                else:
                    failures += 1
                    logger.warning(
                        "cloudflared health check failed (%s/%s) "
                        "for %s: %s (local dashboard ok: %s)",
                        failures, failures_to_kill, url, reason,
                        local_reason)
                    if failures >= failures_to_kill:
                        logger.warning(
                            "cloudflared tunnel dead but process "
                            "alive and local dashboard healthy — "
                            "killing it so the supervisor respawns "
                            "a fresh tunnel (new .map link, no "
                            "restart)")
                        try:
                            process.terminate()
                        except Exception:
                            pass
                        return failures
        sleep(interval)
    return failures


def _run_one_tunnel(binary, port, token, configured):
    """Run cloudflared once until it exits. Returns True if it
    ever came up (named: registered a connection; quick: printed
    its URL), False if it died without coming up (bad token /
    bad config), or None if it could not even start."""
    try:
        process = subprocess.Popen(
            _tunnel_command(binary, port, token),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1)
    except Exception as exc:
        logger.warning("cloudflared failed to start (%s)",
                       _redact(exc, token))
        return None
    with _lock:
        _state["process"] = process
    threading.Thread(
        target=_health_monitor, args=(process, configured),
        kwargs={"port": port},
        name="cloudflare-tunnel-health", daemon=True).start()
    announced = False
    try:
        if token and configured:
            _set_tunnel_url(configured)
        for line in process.stdout:
            if token:
                # Named tunnel: the hostname lives in the
                # Cloudflare config, not in this output. Only
                # note the first registered connection; never
                # log output lines (they could echo secrets).
                if not announced and \
                        "Registered tunnel connection" in line:
                    announced = True
                    if configured:
                        logger.info(
                            "🌐 Named dashboard tunnel live: %s/map",
                            configured)
                    else:
                        logger.info(
                            "🌐 Named dashboard tunnel connected "
                            "(DASHBOARD_URL unset, .map link hidden)")
            else:
                url = parse_tunnel_url(line)
                if url:
                    announced = True
                    if url != get_tunnel_url():
                        _set_tunnel_url(url)
                        logger.info("🌐 Dashboard tunnel live: %s/map",
                                    url)
        process.wait()
    except Exception as exc:
        logger.warning("cloudflared tunnel error (%s)",
                       _redact(exc, token))
    finally:
        _set_tunnel_url(None)
        with _lock:
            _state["process"] = None
    return announced


def _run_tunnel(port, token=_UNSET, _max_cycles=None):
    """Blocking tunnel supervisor (daemon thread). NEVER gives up
    while the bot is up: a tunnel that dies (quick tunnels expire
    randomly, cloudflared crashes, network drops) is respawned
    with capped backoff, the stored URL is cleared on death and
    replaced on respawn, and the .map button always reads the
    current URL. Backoff resets whenever a tunnel actually came
    up. Only exceptions: cloudflared cannot exec at all (return),
    and a named tunnel that NEVER registers (bad/expired token)
    falls back to quick after MAX_NAMED_ATTEMPTS consecutive
    failures. `_max_cycles` bounds total runs for tests."""
    if token is _UNSET:
        token = tunnel_token()
    binary = ensure_cloudflared()
    if binary is None:
        return
    with _lock:
        _state["fallback_quick"] = False
    cycles = 0

    def _cycle():
        # Count actual runs; True while more cycles allowed.
        return _max_cycles is None or cycles < _max_cycles

    if token:
        configured = configured_dashboard_url()
        never_registered = 0
        delay = RETRY_DELAY_SECONDS
        while True:
            cycles += 1
            came_up = _run_one_tunnel(binary, port, token, configured)
            if came_up is None:
                return  # cannot exec; quick won't help
            if came_up:
                never_registered = 0
                delay = RETRY_DELAY_SECONDS
                logger.warning(
                    "cloudflared named tunnel exited; respawning "
                    "in %ss (stable link returns, no bot restart "
                    "needed)", delay)
            else:
                never_registered += 1
                if never_registered >= MAX_NAMED_ATTEMPTS:
                    break
                logger.warning(
                    "cloudflared named tunnel exited without "
                    "registering (%s/%s); retrying in %ss",
                    never_registered, MAX_NAMED_ATTEMPTS, delay)
            if not _cycle():
                return
            time.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)
        logger.warning(
            "cloudflared named tunnel never registered after %s "
            "attempts (bad/expired CLOUDFLARE_TUNNEL_TOKEN?) — "
            "falling back to a quick tunnel; fix the token and "
            "restart for the stable link", MAX_NAMED_ATTEMPTS)
        with _lock:
            _state["fallback_quick"] = True
    delay = RETRY_DELAY_SECONDS
    while True:
        cycles += 1
        came_up = _run_one_tunnel(binary, port, None, None)
        if came_up is None:
            return
        if came_up:
            delay = RETRY_DELAY_SECONDS
        if not _cycle():
            return
        logger.warning(
            "cloudflared quick tunnel exited; respawning in %ss "
            "(fresh .map link, no bot restart needed)", delay)
        time.sleep(delay)
        delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)


def start_tunnel_async(port=None):
    """Start the named or quick tunnel in a daemon thread when the
    env selects one (see tunnel_mode).

    Returns True if a tunnel thread was started. Never raises,
    and never logs the tunnel token."""
    try:
        mode = tunnel_mode()
        if mode == "off":
            logger.info("Dashboard tunnel disabled (NATIONBOT_TUNNEL=0)")
            return False
        if mode == "configured":
            logger.info("Dashboard URL from env: %s",
                        configured_dashboard_url())
            return False
        with _lock:
            _state["fallback_quick"] = False
        token = tunnel_token() if mode == "named" else None
        if mode == "named":
            url = configured_dashboard_url()
            if url:
                logger.info(
                    "Named Cloudflare tunnel: stable dashboard URL %s",
                    url)
            else:
                logger.warning(
                    "CLOUDFLARE_TUNNEL_TOKEN is set but DASHBOARD_URL "
                    "is not — the named tunnel will still run, but "
                    "the bot does not know its public hostname, so "
                    "the .map link stays hidden. Set "
                    "DASHBOARD_URL=https://<your-tunnel-hostname>.")
        thread = threading.Thread(
            target=_run_tunnel,
            args=(port or dashboard_port(), token),
            name="cloudflare-tunnel", daemon=True)
        thread.start()
        return True
    except Exception as exc:
        logger.warning("tunnel startup failed (%s); bot unaffected",
                       _redact(exc, tunnel_token()))
        return False
