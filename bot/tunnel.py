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
  0. Render (RENDER / RENDER_EXTERNAL_URL / hostname / service id):
     Render already serves a permanent public URL, so the tunnel
     is auto-disabled and RENDER_EXTERNAL_URL is the dashboard URL
     unless DASHBOARD_URL/WEBSITE_URL explicitly overrides it.
     NATIONBOT_TUNNEL=force is the only override back to a tunnel.
  1. Tunnel token set — named tunnel; public URL is DASHBOARD_URL
     (WEBSITE_URL accepted as a fallback). The tunnel runs even
     though the URL is configured, because it is what serves it.
     Token set but no DASHBOARD_URL: the tunnel still runs, a
     warning is logged, and the button stays hidden (the bot
     cannot know the hostname configured in Cloudflare).
  2. DASHBOARD_URL / WEBSITE_URL env, no token — no tunnel; the
     host is assumed to serve that URL itself.
  2b. Cloudflare Worker front door (bot/cf_worker.py): when
     CF_API_TOKEN/CF_ACCOUNT_ID are set, player-facing links use
     the stable workers.dev hostname (CF_PUBLIC_URL /
     PUBLIC_DASHBOARD_URL / CF_WORKERS_SUBDOMAIN env, else the
     account subdomain discovered via the Cloudflare API). This
     is display-only and does NOT stop the quick tunnel — the
     tunnel is the Worker's backend. While discovery is pending
     the link is hidden rather than showing the rotating
     trycloudflare hostname.
  3. Cloudflare quick tunnel (changing trycloudflare URL) —
     only shown when no stable URL above is configured.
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

A printed quick-tunnel URL is NOT live: cloudflared assigns the
hostname before it connects to the Cloudflare edge, and on hosts
where QUIC/UDP egress is blocked (common on Pterodactyl) it may
never register, so the hostname never gets public DNS and the
page does not load for anyone (seen live 2026-12-29). The URL is
only announced/stored after a "Registered tunnel connection"
line; if none arrives within the registration timeout the
process is killed and retried with the other protocol
(http2 first by default, then quic; NATIONBOT_TUNNEL_PROTOCOL
overrides). Relevant cloudflared output lines are logged
(redacted, capped) so the next failure shows its reason.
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

_state = {"url": None, "process": None, "fallback_quick": False,
          "registered": False, "pending_url": None}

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
# Registration: URL printed != tunnel live (see module docstring).
# Default protocol order puts http2 (TCP) first because QUIC
# (UDP 7844) egress is commonly blocked on Pterodactyl-style
# hosts; quic is the fallback if http2 never registers.
DEFAULT_PROTOCOLS = ("http2", "quic")
REGISTER_TIMEOUT_SECONDS = 60
PROTOCOL_RETRY_DELAY_SECONDS = 3
# Cap relevant cloudflared lines logged per run (rate limit).
MAX_LOGGED_LINES = 40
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


def _valid_base_url(var, base):
    from urllib.parse import urlparse
    base = (base or "").strip().rstrip("/")
    if not base or " " in base:
        return None
    parsed = urlparse(base)
    if parsed.scheme.lower() in ("http", "https") \
            and parsed.netloc and not parsed.query \
            and not parsed.fragment and not parsed.username:
        # Normalise scheme case; drop any path (base only,
        # callers append /map).
        return f"{parsed.scheme.lower()}://{parsed.netloc}"
    logger.warning("%s is not a valid base URL, ignoring", var)
    return None


def on_render():
    """True on Render, which injects RENDER=true plus
    RENDER_EXTERNAL_URL/HOSTNAME and RENDER_SERVICE_ID."""
    if (os.getenv("RENDER") or "").strip().lower() in (
            "1", "true", "yes", "on"):
        return True
    return any((os.getenv(var) or "").strip() for var in (
        "RENDER_EXTERNAL_URL", "RENDER_EXTERNAL_HOSTNAME",
        "RENDER_SERVICE_ID"))


def render_dashboard_url():
    """Render's permanent public URL, or None."""
    url = _valid_base_url(
        "RENDER_EXTERNAL_URL", os.getenv("RENDER_EXTERNAL_URL"))
    if url:
        return url
    host = (os.getenv("RENDER_EXTERNAL_HOSTNAME") or "").strip()
    if host and " " not in host and "/" not in host:
        return _valid_base_url(
            "RENDER_EXTERNAL_HOSTNAME", f"https://{host}")
    return None


def configured_dashboard_url():
    """Public base URL from env, or None.

    Explicit DASHBOARD_URL/WEBSITE_URL win; on Render the
    platform's RENDER_EXTERNAL_URL is the default, so no manual
    DASHBOARD_URL is needed there."""
    for var in ("DASHBOARD_URL", "WEBSITE_URL"):
        url = _valid_base_url(var, os.getenv(var))
        if url:
            return url
    return render_dashboard_url()


def backend_url_for_worker():
    """Real backend URL to push as Worker BACKEND_URL, or None.

    On Render prefer RENDER_EXTERNAL_URL even if DASHBOARD_URL
    was (wrongly) set to the workers.dev front door; a
    workers.dev URL is never a backend (self-proxy, Error 1016).
    Quick-tunnel hosts return None here — rotation pushes."""
    render = render_dashboard_url()
    if on_render() and render:
        return render
    url = configured_dashboard_url()
    if not url:
        return None
    try:
        from bot.cf_worker import is_worker_public_url
        if is_worker_public_url(url):
            return render  # may be None off Render
    except Exception:
        pass
    return url


def _push_worker_backend_at_startup():
    """Push permanent backend URL to the Worker on startup.

    Render auto-disables the tunnel, so no rotation ever fires
    notify_backend_url there; without this push workers.dev
    keeps proxying to the last dead trycloudflare hostname."""
    try:
        from bot.cf_worker import push_startup_backend_url
        source = ("RENDER_EXTERNAL_URL" if on_render()
                  and render_dashboard_url()
                  else "DASHBOARD_URL/WEBSITE_URL")
        return push_startup_backend_url(
            backend_url_for_worker(), source=source)
    except Exception as exc:
        logger.warning("Worker BACKEND_URL startup push failed (%s)",
                       type(exc).__name__)
        return False


def tunnel_disabled():
    return (os.getenv("NATIONBOT_TUNNEL") or "").strip().lower() in (
        "0", "false", "no", "off")


def tunnel_forced():
    return (os.getenv("NATIONBOT_TUNNEL") or "").strip().lower() in (
        "force", "forced")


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
    if on_render() and not tunnel_forced():
        # Render serves the dashboard at its permanent URL;
        # a quick tunnel would only mint a changing
        # trycloudflare hostname that breaks Activity/OAuth
        # mappings. Named tunnels are redundant there too.
        return "configured" if configured_dashboard_url() else "off"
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
        changed = _state["url"] != url
        _state["url"] = url
    if url and changed:
        # Point the Cloudflare Worker (Discord Activity front
        # door) at the fresh backend URL. Fire-and-forget,
        # no-op unless CF_API_TOKEN/CF_ACCOUNT_ID are set.
        try:
            from bot.cf_worker import notify_backend_url
            notify_backend_url(url)
        except Exception:
            pass


def _set_registered(value, pending_url=None):
    with _lock:
        _state["registered"] = bool(value)
        if pending_url is not None:
            _state["pending_url"] = pending_url


def tunnel_registered():
    with _lock:
        return bool(_state["registered"])


def tunnel_protocols():
    """Ordered protocols to try. Env NATIONBOT_TUNNEL_PROTOCOL:
    unset/auto = http2 then quic; http2/quic = only that one."""
    raw = (os.getenv("NATIONBOT_TUNNEL_PROTOCOL") or "").strip().lower()
    if raw in ("", "auto"):
        return list(DEFAULT_PROTOCOLS)
    if raw in ("http2", "quic"):
        return [raw]
    logger.warning(
        "NATIONBOT_TUNNEL_PROTOCOL=%r not recognised "
        "(use auto, http2 or quic); using auto", raw)
    return list(DEFAULT_PROTOCOLS)


def register_timeout():
    raw = (os.getenv("NATIONBOT_TUNNEL_REGISTER_TIMEOUT") or "").strip()
    try:
        return max(10, min(300, int(raw))) if raw else \
            REGISTER_TIMEOUT_SECONDS
    except ValueError:
        return REGISTER_TIMEOUT_SECONDS


def stable_dashboard_url():
    """Stable player-facing base URL, or None.

    DASHBOARD_URL/WEBSITE_URL/Render first, then the Cloudflare
    Worker hostname (bot.cf_worker.public_url). Never returns
    the rotating trycloudflare tunnel URL."""
    url = configured_dashboard_url()
    if url:
        return url
    try:
        from bot.cf_worker import public_url
        return public_url()
    except Exception:
        return None


def public_dashboard_url():
    """Current public base URL for player-facing links.

    Every link shown to users (.map button, .dashboard, .link,
    .overview, live-war) resolves through here. Priority:
    configured stable URL (DASHBOARD_URL/WEBSITE_URL/Render),
    then the stable Cloudflare Worker hostname, then — only
    when no Worker front door is configured — the live quick
    tunnel. If the Worker is configured but its hostname is not
    known yet (subdomain discovery pending), return None so the
    link stays hidden instead of leaking the rotating
    trycloudflare backend. Once a named tunnel has repeatedly
    failed and the supervisor fell back to quick, the dead
    DASHBOARD_URL must not shadow the live backend — but the
    Worker hostname still wins, since the Worker is repointed
    at the quick tunnel automatically."""
    with _lock:
        fallback = _state["fallback_quick"]
    if not fallback:
        url = configured_dashboard_url()
        if url:
            return url
    try:
        from bot import cf_worker
        url = cf_worker.public_url()
        if url:
            return url
        if cf_worker.configured():
            return None
    except Exception:
        pass
    return get_tunnel_url()


def _redact(text, token):
    """str(text) with the tunnel token scrubbed, safe to log."""
    text = str(text)
    if token:
        text = text.replace(token, "***")
    return text


def _tunnel_command(binary, port, token=None, protocol="http2"):
    """cloudflared argv. Named mode's token sits in argv (the only
    way `tunnel run` accepts it) — never log this list.
    --protocol forces http2 (TCP) or quic (UDP) instead of
    cloudflared's auto, which can hang unregistered when UDP
    egress is blocked."""
    if token:
        return [str(binary), "tunnel", "run",
                "--protocol", protocol, "--token", token]
    return [str(binary), "tunnel", "--no-autoupdate",
            "--protocol", protocol,
            "--url", f"http://127.0.0.1:{port}"]


_LOG_MARKERS = (
    "registered tunnel connection", "err", "error", "failed",
    "failure", "retrying", "protocol", "quic", "http2",
    "connection", "edge", "unable", "timeout", "timed out",
    "refused", "unreachable", "dns", "tls", "handshake",
)


def _relevant_log_line(line):
    text = (line or "").strip()
    if not text:
        return None
    lowered = text.lower()
    if any(marker in lowered for marker in _LOG_MARKERS):
        return text[:300]
    return None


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
                    local_healthy=None, registered=None):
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
            elif _reason_is_dns(reason) and (
                    registered is None or registered()):
                # Registered tunnel + host resolver cannot resolve
                # the tunnel host:
                # inconclusive from inside the container, public
                # users may reach it fine. Never counts toward
                # killing, never resets banked real failures, and
                # logs once per URL instead of every minute.
                # DNS + NEVER registered is different: the
                # hostname was never published, so it falls into
                # the real-failure branch below and counts toward
                # kill/retry with the other protocol.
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


def _registration_watchdog(process, registered_event, done_event,
                           timeout, protocol, pending):
    """Kill cloudflared if it never registers in time.

    A printed URL with no "Registered tunnel connection" means
    the edge connection failed (e.g. QUIC/UDP blocked) and the
    hostname has no public DNS — waiting forever leaves a dead
    link announced as live. Killing lets the supervisor retry
    with the other protocol."""
    if done_event.wait(timeout):
        return False
    if registered_event.is_set():
        return False
    poll = getattr(process, "poll", None)
    if poll is not None and poll() is not None:
        return False
    logger.warning(
        "cloudflared did not register within %ss (protocol=%s, "
        "pending URL %s) — the hostname likely has no public "
        "DNS and the page will not load; killing it to retry "
        "with the other protocol. If every protocol fails, use "
        "a named tunnel (CLOUDFLARE_TUNNEL_TOKEN + "
        "DASHBOARD_URL, see README 'Stable dashboard link').",
        timeout, protocol, pending.get("url") or "not printed yet")
    try:
        process.terminate()
    except Exception:
        pass
    if not done_event.wait(5):
        kill = getattr(process, "kill", None)
        if kill is not None:
            try:
                kill()
            except Exception:
                pass
    return True


def _run_one_tunnel(binary, port, token, configured,
                    protocol="http2", _register_timeout=None):
    """Run cloudflared once until it exits. Returns True only if
    it REGISTERED a tunnel connection (a printed quick-tunnel
    URL alone is not live), False if it died/was killed without
    registering, or None if it could not even start."""
    try:
        process = subprocess.Popen(
            _tunnel_command(binary, port, token, protocol),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1)
    except Exception as exc:
        logger.warning("cloudflared failed to start (%s)",
                       _redact(exc, token))
        return None
    with _lock:
        _state["process"] = process
    _set_registered(False, pending_url="")
    registered_event = threading.Event()
    done_event = threading.Event()
    pending = {"url": None}
    threading.Thread(
        target=_health_monitor, args=(process, configured),
        kwargs={"port": port, "registered": tunnel_registered},
        name="cloudflare-tunnel-health", daemon=True).start()
    threading.Thread(
        target=_registration_watchdog,
        args=(process, registered_event, done_event,
              register_timeout() if _register_timeout is None
              else _register_timeout, protocol, pending),
        name="cloudflare-tunnel-registration",
        daemon=True).start()
    registered = False
    announced = False
    logged = 0
    suppressed = 0

    def _announce():
        nonlocal announced
        if announced or not registered:
            return
        if token:
            announced = True
            if configured:
                _set_tunnel_url(configured)
                logger.info(
                    "🌐 Named dashboard tunnel live: %s/app "
                    "(protocol=%s)", configured, protocol)
            else:
                logger.info(
                    "🌐 Named dashboard tunnel connected "
                    "(DASHBOARD_URL unset, .map link hidden)")
        elif pending["url"]:
            announced = True
            _set_tunnel_url(pending["url"])
            logger.info("🌐 Dashboard tunnel live (backend): %s "
                        "(protocol=%s) — quick-tunnel DNS can "
                        "take a few minutes (~10) to propagate; "
                        "do not restart repeatedly, a new URL "
                        "resets propagation", pending["url"],
                        protocol)

    try:
        for line in process.stdout:
            relevant = _relevant_log_line(line)
            if relevant is not None:
                if logged < MAX_LOGGED_LINES:
                    logged += 1
                    logger.info("cloudflared: %s",
                                _redact(relevant, token))
                else:
                    suppressed += 1
            if "Registered tunnel connection" in line:
                if not registered:
                    registered = True
                    registered_event.set()
                    _set_registered(True)
                _announce()
            if not token:
                url = parse_tunnel_url(line)
                if url and url != pending["url"]:
                    pending["url"] = url
                    _set_registered(registered, pending_url=url)
                    if not registered:
                        logger.info(
                            "cloudflared quick tunnel URL assigned "
                            "%s (protocol=%s) — waiting for "
                            "registration, NOT live yet",
                            url, protocol)
                    _announce()
        process.wait()
    except Exception as exc:
        logger.warning("cloudflared tunnel error (%s)",
                       _redact(exc, token))
    finally:
        done_event.set()
        if suppressed:
            logger.info(
                "cloudflared: %s further relevant lines "
                "suppressed (rate limit)", suppressed)
        _set_tunnel_url(None)
        _set_registered(False, pending_url="")
        with _lock:
            _state["process"] = None
    return registered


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

    protocols = tunnel_protocols()
    protocol_index = 0
    if token:
        configured = configured_dashboard_url()
        never_registered = 0
        delay = RETRY_DELAY_SECONDS
        while True:
            cycles += 1
            protocol = protocols[protocol_index % len(protocols)]
            came_up = _run_one_tunnel(binary, port, token, configured,
                                      protocol=protocol)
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
                protocol_index += 1  # try the other protocol next
                if never_registered >= MAX_NAMED_ATTEMPTS:
                    break
                logger.warning(
                    "cloudflared named tunnel exited without "
                    "registering (%s/%s, protocol=%s); retrying "
                    "in %ss", never_registered,
                    MAX_NAMED_ATTEMPTS, protocol, delay)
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
    unregistered_streak = 0
    while True:
        cycles += 1
        protocol = protocols[protocol_index % len(protocols)]
        came_up = _run_one_tunnel(binary, port, None, None,
                                  protocol=protocol)
        if came_up is None:
            return
        if came_up:
            # Stick with the protocol that registered.
            unregistered_streak = 0
            delay = RETRY_DELAY_SECONDS
            wait = delay
        else:
            unregistered_streak += 1
            protocol_index += 1
            # First unregistered attempt: switch protocol fast.
            # Both protocols failed: normal capped backoff.
            wait = (PROTOCOL_RETRY_DELAY_SECONDS
                    if unregistered_streak < len(protocols)
                    else delay)
        if not _cycle():
            return
        logger.warning(
            "cloudflared quick tunnel exited (registered=%s, "
            "protocol=%s); respawning in %ss (fresh .map link, "
            "no bot restart needed)", came_up, protocol, wait)
        time.sleep(wait)
        if not came_up and \
                unregistered_streak >= len(protocols):
            delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)


def start_tunnel_async(port=None):
    """Start the named or quick tunnel in a daemon thread when the
    env selects one (see tunnel_mode).

    Returns True if a tunnel thread was started. Never raises,
    and never logs the tunnel token."""
    try:
        mode = tunnel_mode()
        if mode != "quick":
            # Permanent-URL hosts (Render/configured/named/off
            # with a dashboard URL): no tunnel rotation will
            # ever repoint the Worker, so push at startup.
            _push_worker_backend_at_startup()
        if mode == "off":
            if on_render() and not tunnel_forced():
                logger.info(
                    "Render detected: Cloudflare tunnel "
                    "auto-disabled (no RENDER_EXTERNAL_URL; set "
                    "DASHBOARD_URL for a public link)")
            else:
                logger.info(
                    "Dashboard tunnel disabled (NATIONBOT_TUNNEL=0)")
            return False
        if mode == "configured":
            if on_render() and not tunnel_forced():
                logger.info(
                    "Render detected: dashboard URL %s; "
                    "Cloudflare tunnel auto-disabled",
                    configured_dashboard_url())
            else:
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
