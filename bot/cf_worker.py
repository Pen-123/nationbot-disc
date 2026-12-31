"""Keep the Cloudflare Worker's BACKEND_URL pointed at the live tunnel.

The Discord Activity front door is a Cloudflare Worker on a stable
workers.dev hostname (nationbot.multibots.workers.dev); it reverse-
proxies to the Flask dashboard on X Systems. That backend is only
reachable through the quick tunnel, whose trycloudflare hostname
changes on every restart/respawn — so on every tunnel URL discovery
the bot pushes the fresh URL into the Worker's BACKEND_URL secret
via the Cloudflare API. Nobody re-pastes anything by hand. On a
host with a permanent public URL (Render's RENDER_EXTERNAL_URL or
DASHBOARD_URL) there is no tunnel rotation, so startup pushes that
configured URL instead — otherwise the Worker keeps proxying to a
dead trycloudflare hostname (Cloudflare Error 1016).

Env (host env vars only, never commit / paste in chat):
  CF_API_TOKEN   API token with Workers Scripts Edit permission
                 (fallback name: CLOUDFLARE_API_TOKEN)
  CF_ACCOUNT_ID  Cloudflare account id (dashboard sidebar / URL)
  CF_WORKER_NAME Worker script name (default "nationbot")
  CF_PUBLIC_URL  optional stable public base URL shown to players
                 (fallback name: PUBLIC_DASHBOARD_URL), e.g.
                 https://nationbot.multibots.workers.dev
  CF_WORKERS_SUBDOMAIN
                 optional workers.dev account subdomain; the
                 public URL is then derived as
                 https://<CF_WORKER_NAME>.<subdomain>.workers.dev

Player-facing links (.map button, .link, .overview, live-war)
must show the stable Worker hostname, never the rotating
trycloudflare backend. public_url() resolves it with zero extra
setup in the normal case: CF_PUBLIC_URL wins, then
CF_WORKERS_SUBDOMAIN derivation, then the account subdomain is
discovered once via the Cloudflare API
(GET /accounts/{id}/workers/subdomain) using the same token and
cached. Discovery runs in a daemon thread and never blocks a
command; until it lands, callers fall back to the tunnel URL.

All three token+account unset = feature off, one info log, bot
unaffected. Updates run in a daemon thread with retry/backoff and
never block the tunnel supervisor or the bot. The token is only
ever sent in the Authorization header and is never logged; API
error bodies are logged without it (they cannot contain it).

Uses PATCH .../secrets-bulk (JSON Merge Patch): only BACKEND_URL
is touched, other Worker secrets (e.g. BACKEND_SECRET) survive.
The single-secret PUT endpoint must NOT be used here — it can
replace the whole secret set.
"""
import json
import logging
import re
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

logger = logging.getLogger(__name__)

API_BASE = "https://api.cloudflare.com/client/v4"
SECRET_NAME = "BACKEND_URL"
DEFAULT_WORKER_NAME = "nationbot"
MAX_ATTEMPTS = 5
RETRY_DELAYS = (2, 5, 15, 30)  # seconds between attempts
REQUEST_TIMEOUT = 15

_lock = threading.Lock()
_state = {"last_pushed": None, "in_flight": None, "warned_off": False,
          "subdomain": None, "subdomain_in_flight": False,
          "subdomain_next_try": 0.0}
_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
SUBDOMAIN_RETRY_SECONDS = 300


def _config():
    """(token, account_id, worker_name); token/account may be None."""
    token = (os.getenv("CF_API_TOKEN")
             or os.getenv("CLOUDFLARE_API_TOKEN") or "").strip()
    account = (os.getenv("CF_ACCOUNT_ID") or "").strip()
    worker = (os.getenv("CF_WORKER_NAME")
              or DEFAULT_WORKER_NAME).strip() or DEFAULT_WORKER_NAME
    return token or None, account or None, worker


def configured():
    token, account, _ = _config()
    return bool(token and account)


def missing_config_vars():
    """Env var names still needed for BACKEND_URL pushes."""
    token, account, _ = _config()
    missing = []
    if not token:
        missing.append("CF_API_TOKEN (or CLOUDFLARE_API_TOKEN)")
    if not account:
        missing.append("CF_ACCOUNT_ID")
    return missing


def _valid_label(value):
    value = (value or "").strip().lower()
    return value if _LABEL_RE.match(value) else None


def _env_public_url():
    for var in ("CF_PUBLIC_URL", "PUBLIC_DASHBOARD_URL"):
        raw = (os.getenv(var) or "").strip().rstrip("/")
        if not raw:
            continue
        if _valid_backend_url(raw):
            parsed = urllib.parse.urlparse(raw)
            return f"{parsed.scheme.lower()}://{parsed.netloc}"
        logger.warning("%s is not a valid base URL, ignoring", var)
    return None


def _derived_public_url(subdomain):
    _, _, worker = _config()
    worker = _valid_label(worker)
    subdomain = _valid_label(subdomain)
    if worker and subdomain:
        return f"https://{worker}.{subdomain}.workers.dev"
    return None


def public_url():
    """Stable player-facing Worker base URL, or None if unknown.

    Never returns the trycloudflare backend. Kicks off one-shot
    API subdomain discovery (background) when the auto-updater is
    configured but no env override is set."""
    url = _env_public_url()
    if url:
        return url
    url = _derived_public_url(os.getenv("CF_WORKERS_SUBDOMAIN"))
    if url:
        return url
    if not configured():
        return None
    with _lock:
        subdomain = _state["subdomain"]
    url = _derived_public_url(subdomain)
    if url:
        return url
    _ensure_subdomain_discovery()
    return None


def _fetch_subdomain(opener=None):
    """GET the account workers.dev subdomain. Returns it or None;
    detail logging never contains the token."""
    token, account, _ = _config()
    if not token or not account:
        return None
    endpoint = (
        f"{API_BASE}/accounts/{urllib.parse.quote(account, safe='')}"
        "/workers/subdomain")
    request = urllib.request.Request(
        endpoint, method="GET",
        headers={"Authorization": f"Bearer {token}",
                 "User-Agent": "nationbot-cf-worker-updater"})
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(request, timeout=REQUEST_TIMEOUT) as response:
            payload = response.read()
        data = json.loads(payload.decode("utf-8", "replace"))
        subdomain = _valid_label(
            ((data.get("result") or {}).get("subdomain")))
    except Exception as exc:
        logger.warning(
            "Cloudflare workers.dev subdomain discovery failed "
            "(%s) — .map may show the tunnel URL until it "
            "succeeds; set CF_WORKERS_SUBDOMAIN or CF_PUBLIC_URL "
            "to skip discovery", type(exc).__name__)
        return None
    if subdomain:
        with _lock:
            _state["subdomain"] = subdomain
        logger.info("☁️ Stable public URL: %s",
                    _derived_public_url(subdomain))
    return subdomain


def _ensure_subdomain_discovery(_opener=None, _thread_factory=None):
    """Background one-shot discovery, cooldown on failure."""
    if _env_public_url() or _valid_label(
            os.getenv("CF_WORKERS_SUBDOMAIN")):
        return False
    with _lock:
        if _state["subdomain"] or _state["subdomain_in_flight"]:
            return False
        if time.monotonic() < _state["subdomain_next_try"]:
            return False
        _state["subdomain_in_flight"] = True

    def _run():
        try:
            if not _fetch_subdomain(opener=_opener):
                with _lock:
                    _state["subdomain_next_try"] = (
                        time.monotonic() + SUBDOMAIN_RETRY_SECONDS)
        finally:
            with _lock:
                _state["subdomain_in_flight"] = False

    factory = _thread_factory or (
        lambda target: threading.Thread(
            target=target, name="cf-subdomain-discovery",
            daemon=True))
    factory(_run).start()
    return True


def _valid_backend_url(url):
    if not url or not isinstance(url, str):
        return False
    parsed = urllib.parse.urlparse(url.strip())
    return (parsed.scheme in ("http", "https")
            and bool(parsed.netloc)
            and not parsed.username and not parsed.password
            and not parsed.query and not parsed.fragment)


def is_worker_public_url(url):
    """True if `url` is the Worker's own public hostname.

    Pushing that as BACKEND_URL makes the Worker proxy to itself
    (Error 1016 / loop) — the classic DASHBOARD_URL=
    https://….workers.dev mistake. The backend must be the real
    host URL (Render / tunnel / named-tunnel hostname)."""
    if not _valid_backend_url(url):
        return False
    host = (urllib.parse.urlparse(url.strip()).hostname or "").lower()
    if host.endswith(".workers.dev"):
        return True
    for known in (_env_public_url(),
                  _derived_public_url(os.getenv("CF_WORKERS_SUBDOMAIN"))):
        if known and (urllib.parse.urlparse(known).hostname or "").lower() == host:
            return True
    return False


def _push_once(url, opener=None):
    """One PATCH attempt. Returns (ok, detail); detail never
    contains the API token."""
    token, account, worker = _config()
    if not token or not account:
        return False, "CF_API_TOKEN/CF_ACCOUNT_ID unset"
    endpoint = (
        f"{API_BASE}/accounts/{urllib.parse.quote(account, safe='')}"
        f"/workers/scripts/{urllib.parse.quote(worker, safe='')}"
        "/secrets-bulk")
    body = json.dumps({"secrets": {SECRET_NAME: {
        "name": SECRET_NAME, "type": "secret_text",
        "text": url.rstrip("/"),
    }}}).encode("utf-8")
    request = urllib.request.Request(
        endpoint, data=body, method="PATCH",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "nationbot-cf-worker-updater",
        })
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(request, timeout=REQUEST_TIMEOUT) as response:
            status = int(getattr(response, "status", 200))
            payload = response.read()
    except urllib.error.HTTPError as exc:
        status = int(exc.code)
        try:
            payload = exc.read()
        except Exception:
            payload = b""
    except Exception as exc:  # DNS, timeout, TLS, refused...
        return False, f"{type(exc).__name__}: {exc}"[:200]
    success = None
    errors = ""
    try:
        data = json.loads(payload.decode("utf-8", "replace"))
        success = data.get("success")
        errs = data.get("errors") or []
        errors = "; ".join(
            f"{e.get('code')}: {e.get('message')}"
            for e in errs if isinstance(e, dict))[:300]
    except Exception:
        pass
    if 200 <= status < 300 and success is not False:
        return True, f"HTTP {status}"
    return False, f"HTTP {status}" + (f" {errors}" if errors else "")


def _push_with_retry(url, opener=None, sleep=None):
    sleep = sleep or time.sleep
    detail = ""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        ok, detail = _push_once(url, opener=opener)
        if ok:
            _, _, worker = _config()
            logger.info(
                "☁️ Cloudflare Worker %s BACKEND_URL updated -> %s "
                "(attempt %s)", worker, url, attempt)
            with _lock:
                _state["last_pushed"] = url
            return True
        logger.warning(
            "Cloudflare Worker BACKEND_URL update failed "
            "(attempt %s/%s): %s", attempt, MAX_ATTEMPTS, detail)
        if attempt < MAX_ATTEMPTS:
            sleep(RETRY_DELAYS[min(attempt - 1,
                                   len(RETRY_DELAYS) - 1)])
    logger.warning(
        "Cloudflare Worker BACKEND_URL still stale after %s "
        "attempts (%s) — Activity may 502 until the next tunnel "
        "respawn/restart retries; check CF_API_TOKEN permissions "
        "(Workers Scripts Edit) and CF_ACCOUNT_ID/CF_WORKER_NAME",
        MAX_ATTEMPTS, detail)
    return False


def notify_backend_url(url, _opener=None, _sleep=None,
                       _thread_factory=None):
    """Fire-and-forget: point the Worker at `url` if configured.

    Returns True if an update was started (or already current),
    False if the feature is off / url invalid. Never raises,
    never blocks the caller on the network."""
    try:
        if not _valid_backend_url(url):
            return False
        url = url.strip().rstrip("/")
        if is_worker_public_url(url):
            logger.warning(
                "Refusing to push %s as Cloudflare Worker "
                "BACKEND_URL: that is the Worker's own public "
                "hostname (self-proxy / Error 1016). Point "
                "DASHBOARD_URL at the real backend host "
                "(e.g. the *.onrender.com URL) or unset it on "
                "Render so RENDER_EXTERNAL_URL is used; never "
                "set DASHBOARD_URL to the workers.dev address.",
                url)
            return False
        if not configured():
            with _lock:
                warned = _state["warned_off"]
                _state["warned_off"] = True
            if not warned:
                logger.warning(
                    "Cloudflare Worker BACKEND_URL NOT updated: "
                    "missing env var(s) %s on THIS host — set "
                    "them in the host env (on Render: the Render "
                    "service's Environment page, not the old "
                    "host) and restart, or nationbot."
                    "multibots.workers.dev keeps proxying to the "
                    "stale/dead backend (Error 1016). See "
                    "docs/CLOUDFLARE_WORKER.md",
                    ", ".join(missing_config_vars()))
            return False
        with _lock:
            if _state["last_pushed"] == url:
                return True
            if _state["in_flight"] == url:
                return True
            _state["in_flight"] = url

        def _run():
            try:
                _push_with_retry(url, opener=_opener, sleep=_sleep)
            finally:
                with _lock:
                    if _state["in_flight"] == url:
                        _state["in_flight"] = None

        factory = _thread_factory or (
            lambda target: threading.Thread(
                target=target, name="cf-worker-updater",
                daemon=True))
        factory(_run).start()
        _ensure_subdomain_discovery()
        return True
    except Exception as exc:  # belt and braces: never break tunnel
        logger.warning("Cloudflare Worker updater error (%s)",
                       type(exc).__name__)
        return False


def push_startup_backend_url(url, source="configured dashboard URL"):
    """Startup push for permanent-URL hosts (Render/named/configured).

    Tunnel hosts push on rotation via notify_backend_url; Render
    auto-disables the tunnel, so without this the Worker never
    learns the *.onrender.com backend. Retry/backoff and the
    missing-env warning live in notify_backend_url."""
    if not url:
        if not (configured() or _env_public_url()
                or os.getenv("RENDER_EXTERNAL_URL")
                or os.getenv("RENDER")):
            return False  # no Worker front door in use at all
        logger.warning(
            "Cloudflare Worker BACKEND_URL not pushed at startup: "
            "no %s known (set DASHBOARD_URL, or on Render check "
            "RENDER_EXTERNAL_URL) — workers.dev may proxy to a "
            "dead backend (Error 1016)", source)
        return False
    logger.info(
        "Cloudflare Worker BACKEND_URL startup push: %s (%s)",
        url, source)
    return notify_backend_url(url)


def _reset_state_for_tests():
    with _lock:
        _state.update(last_pushed=None, in_flight=None,
                      warned_off=False, subdomain=None,
                      subdomain_in_flight=False,
                      subdomain_next_try=0.0)
