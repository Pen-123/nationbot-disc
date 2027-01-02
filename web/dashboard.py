from flask import (Flask, render_template, jsonify, send_file,
                   make_response, redirect, request)
import json
import os
import sys
import logging
import copy
import hashlib
import re
import secrets
import threading
import time
from io import BytesIO
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

# Add the parent directory to the path so we can import bot modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot.database import Database
from bot.civilization import CivilizationManager
from bot.map_render import PALETTE, UNOWNED, render_map_png
from bot.achievements import civ_stats, evaluate, title_for
from bot import i18n as i18n_core
from bot import market as market_core
from bot import auction as auction_core
from bot.utils import format_number, get_civilization_rank, get_happiness_status
from bot.quota import QuotaExceededError, is_quota_error
from bot import web_login as web_login_core
try:
    from bot.seasons import hall_of_fame as _seasons_hall_of_fame
except Exception:  # seasons module absent/broken: map still renders
    _seasons_hall_of_fame = None

load_dotenv()

app = Flask(__name__)
# No hardcoded fallback: set FLASK_SECRET_KEY in the environment for a
# stable key across restarts; otherwise a random per-process key is used.
app.config['SECRET_KEY'] = os.getenv('FLASK_SECRET_KEY') or secrets.token_hex(32)


@app.after_request
def _gzip_response(response):
    # The interactive map embeds ~170KB of geometry; gzip cuts
    # the wire size ~3x over the Cloudflare tunnel to phones.
    from flask import request as _req
    if (response.status_code == 200
            and "gzip" in (_req.headers.get("Accept-Encoding") or "")
            and response.mimetype in ("text/html",
                                      "application/json")
            and not response.headers.get("Content-Encoding")):
        body = response.get_data()
        if len(body) > 1024:
            import gzip as _gzip
            response.set_data(_gzip.compress(body, compresslevel=6))
            response.headers["Content-Encoding"] = "gzip"
            response.headers["Vary"] = "Accept-Encoding"
            response.headers.pop("Content-Length", None)
    return response


# --- i18n (loop round 3): ?lang=en|ar|ur|es + nb_lang cookie ---
# Key strings only (nav/headlines via bot.i18n); ar/ur render RTL.
@app.context_processor
def _inject_i18n():
    lang = (i18n_core.normalize_language(request.args.get("lang"))
            or i18n_core.normalize_language(
                request.cookies.get("nb_lang"))
            or i18n_core.DEFAULT_LANGUAGE)
    return {
        "lang": lang,
        "lang_dir": "rtl" if i18n_core.is_rtl(lang) else "ltr",
        "languages": i18n_core.LANGUAGES,
        "t": lambda key, **fmt: i18n_core.t(lang, key, **fmt),
    }


@app.after_request
def _remember_language(response):
    lang = i18n_core.normalize_language(request.args.get("lang"))
    if lang:
        response.set_cookie("nb_lang", lang,
                            max_age=365 * 24 * 3600,
                            samesite="Lax")
    return response


_WRITE_POST_PATHS = (
    "/api/activity/token", "/auth/code", "/auth/logout",
    # Authenticated website attacking commands (bot/web_attack.py):
    # session + CSRF + same-origin + rate limit checked in-handler.
    "/api/app/attack/preview", "/api/app/attack/action",
    # Authenticated /app command centre (bot/web_commands.py).
    "/api/app/command",
    # Authenticated /app pact discussion (bot/web_discussion.py).
    "/api/app/discussion")


@app.before_request
def _activity_proxy_prefix():
    """Discord Activity proxy joins paths onto the root-mapping
    target.  With target host/app (or a relative URL resolved
    under /app/), Flask sees /app/api/... and /app/auth/... —
    rewrite those to the real routes instead of 404ing.  Also
    covers /activity/... and doubled /app/app."""
    from flask import request as _req
    path = _req.path
    for prefix in ("/app", "/activity"):
        while path.startswith(prefix + "/"):
            rest = path[len(prefix):]
            if rest == "/" or rest.startswith(
                    ("/api/", "/auth/", "/app/", "/activity/")):
                path = rest if rest != "/" else prefix
                if path in ("/app", "/activity"):
                    break
                continue
            break
    if path != _req.path:
        _req.environ["PATH_INFO"] = path


@app.before_request
def _read_only_guard():
    # The dashboard is public read-only stats (it may be exposed via
    # a Cloudflare quick tunnel): reject every non-GET request except
    # the explicit auth / authenticated-attack POSTs above, so no
    # other write/admin surface can ever be reached through it.
    from flask import request as _req
    if (_req.method not in ("GET", "HEAD", "OPTIONS")
            and not (_req.method == "POST"
                     and _req.path in _WRITE_POST_PATHS)):
        return ("Method not allowed", 405,
                {"Allow": "GET, HEAD, OPTIONS"})

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Globals for DB / civ manager (lazy init)
db = None
civ_manager = None

# Set by main.py when the Discord bot connects/disconnects (same
# process); /health reports it honestly instead of guessing.
# "guilds"/"usernames" are a live in-memory snapshot published by
# main.py from the Discord gateway cache (zero DB reads): guilds =
# [{name, member_count, icon_url}], usernames = {user_id:
# {"username", "display_name"}}. Empty when the bot is offline or has
# not connected yet; pages render an honest empty state then.
# ---- malformed-doc guards -------------------------------------------
# The dashboard renders whatever is in the DB, including legacy /
# hand-edited / half-migrated docs where a field that should be a
# dict is a string, a number is text, a list is a dict, etc. One
# bad doc must degrade to empty/zero for that row, never 500 the
# whole page. These coercions are applied at every read choke
# point below; GET handlers stay read-only (see _read_only_guard
# and the expire=False / settle=False / read_only=True calls).

def _as_dict(value):
    return value if isinstance(value, dict) else {}


def _as_list(value):
    return value if isinstance(value, list) else []


def _as_num(value, default=0):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default
    return value


def _as_str(value, default=None):
    return value if isinstance(value, str) and value else default


def _dict_rows(value):
    """List of only the dict rows in value (docs from a scan)."""
    return [row for row in _as_list(value) if isinstance(row, dict)]


def _nested(civ, field, key, default=0):
    return _as_num(_as_dict(_as_dict(civ).get(field)).get(key),
                   default)


BOT_STATE = {"connected": None, "guilds": [], "usernames": {}}
_BOT_STATE_LOCK = threading.Lock()

# Live bot runtime (same process only): main.py registers the bot +
# its event loop so website actions run through the real Discord
# cogs with shared per-user locks and cooldown tables.
_BOT_RUNTIME = {"bot": None, "loop": None}


def register_bot_runtime(bot, loop=None):
    global db, civ_manager
    with _BOT_STATE_LOCK:
        _BOT_RUNTIME["bot"] = bot
        if loop is not None:
            _BOT_RUNTIME["loop"] = loop
    if bot is not None:
        # Share the bot's DB/manager instead of a second instance
        # with its own caches.
        db = getattr(bot, "db", db)
        civ_manager = getattr(bot, "civ_manager", civ_manager)


def publish_bot_snapshot(guilds=None, usernames=None):
    """Thread-safe snapshot swap from main.py (bot thread) while Flask
    threads read. Passing None leaves that half untouched."""
    with _BOT_STATE_LOCK:
        if guilds is not None:
            BOT_STATE["guilds"] = copy.deepcopy(_dict_rows(guilds))
        if usernames is not None:
            BOT_STATE["usernames"] = copy.deepcopy(
                _as_dict(usernames))
        BOT_STATE["connected"] = True


def note_username(user_id, username, display_name=None):
    """Record one live username (command author / member update)."""
    if not user_id or not username:
        return
    with _BOT_STATE_LOCK:
        BOT_STATE.setdefault("usernames", {})[str(user_id)] = {
            "username": str(username),
            "display_name": str(display_name or username),
        }


def clear_bot_snapshot():
    """Bot disconnected: servers/usernames unknown again (honest
    empty state instead of a stale server list)."""
    with _BOT_STATE_LOCK:
        BOT_STATE.update(connected=False, guilds=[], usernames={})


def _snapshot_usernames():
    with _BOT_STATE_LOCK:
        return copy.deepcopy(_as_dict(BOT_STATE.get("usernames")))


def _servers():
    """Guild list for display; [] unless the bot is connected."""
    with _BOT_STATE_LOCK:
        if BOT_STATE.get("connected") is not True:
            return []
        return copy.deepcopy(_dict_rows(BOT_STATE.get("guilds")))


def resolve_username(civ):
    """(username, display_name) for a civ dict: stored
    discord_username first, then the live snapshot, else (None, None).
    Never falls back to the raw user_id."""
    civ = _as_dict(civ)
    if not civ:
        return None, None
    username = _as_str(civ.get("discord_username"))
    display = _as_str(civ.get("discord_display_name"))
    if not username:
        live = _snapshot_usernames().get(str(civ.get("user_id") or ""))
        if isinstance(live, dict):
            username = _as_str(live.get("username"))
            display = display or _as_str(live.get("display_name"))
        elif isinstance(live, str) and live:
            username = live
    return username, display or username

QUOTA_NOTICE = ("Data temporarily unavailable (Firestore daily quota "
                "exceeded) — showing the last cached data if available. "
                "Quota resets at midnight Pacific.")


def _breaker():
    return getattr(db, "breaker", None) if db is not None else None


def _quota_open():
    breaker = _breaker()
    return bool(breaker is not None and breaker.is_open())


def _log_db_error(context, exc):
    """Quota errors: one warning per backoff window (via breaker),
    never a traceback per page hit. Other errors keep tracebacks."""
    breaker = _breaker()
    if is_quota_error(exc):
        if breaker is not None:
            breaker.note_error(exc, context)
        else:
            logger.warning("Firestore quota exceeded in %s", context)
        return True
    logger.exception("Error in %s: %s", context, exc)
    return False


def get_db_path() -> str:
    return os.getenv("DATABASE_PATH", "warbot.db")


def initialize_services():
    """Lazy initialization of services to improve startup time."""
    global db, civ_manager
    try:
        if db is None:
            db = Database(db_path=get_db_path())
            logger.info("Database connection established")

        if civ_manager is None:
            civ_manager = CivilizationManager(db)
            logger.info("Civilization manager initialized")

        return db, civ_manager
    except Exception as e:
        logger.error(f"Error initializing services: {e}")
        return None, None


# In-memory cache for the rendered map PNG (bytes, keyed by ownership hash)
_MAP_CACHE = {"key": None, "png": None, "ts": 0.0}
_MAP_LOCK = threading.Lock()


def _env_ttl(name, default):
    """Safe TTL parse: a typo'd env var must not crash the bot
    (dashboard is imported by main.py)."""
    try:
        return max(0, int(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        logger.warning("Bad %s env value, using %ss", name, default)
        return default


CACHE_TTL = _env_ttl("MAP_CACHE_TTL", 300)

# Dashboard stats are expensive (full civ scan + wars + alliances +
# events). Cache the computed dict 5 min (was 30s — quota survival;
# stats being minutes stale is fine) and serve stale on quota/error
# instead of re-querying or showing empty-as-if-no-civs.
_STATS_CACHE = {"value": None, "ts": 0.0}
STATS_CACHE_TTL = _env_ttl("STATS_CACHE_TTL", 300)
_STATS_LOCK = threading.Lock()

# Whole homepage bundle (stats+top+events+alliances) cached 2 min,
# single-flight refresh, stale-served on quota/error. Before this,
# every homepage hit past the 12s bulk TTL re-queried civs (N docs),
# events, wars and alliances — a few hits/minute alone could burn
# the 50k/day free-tier read quota.
_HOME_CACHE = {"value": None, "ts": 0.0, "db_id": None}
HOME_CACHE_TTL = _env_ttl("HOME_CACHE_TTL", 120)
_HOME_LOCK = threading.Lock()

# /api/ownership poll cache: /app polls every 10s per viewer and
# the payload rebuild renders every owner's flag data-URI. 5s
# single-flight cache + ETag/304 keeps it live but cheap.
_OWNERSHIP_CACHE = {"value": None, "ts": 0.0, "db_id": None}
OWNERSHIP_CACHE_TTL = _env_ttl("OWNERSHIP_CACHE_TTL", 5)
_OWNERSHIP_LOCK = threading.Lock()

# Market/auctions pages: 60s cache, stale on quota.
_LIST_CACHE = {}
_LIST_LOCK = threading.Lock()
LIST_CACHE_TTL = 60

# Hall of fame (past season champions) changes once a week; the
# /map page was streaming season_results on every request.
_HOF_CACHE = {"value": None, "ts": 0.0, "db_id": None}
HOF_CACHE_TTL = 3600  # seconds (weekly data; was 60)



def _compute_home_bundle():
    """All homepage sections from shared fetches (one civ snapshot,
    one wars query, one alliances stream, one events query)."""
    civilizations = _dict_rows(
        db.get_all_civilizations(max_stale_age=300))
    wars = _dict_rows(db.get_wars(status="ongoing",
                                  resolve_names=False))
    alliance_docs = [_as_dict(doc.to_dict()) for doc in
                     db.client.collection("alliances").stream()]
    raw_events = _dict_rows(
        db.get_recent_events(200, resolve_names=False))
    stats = _compute_dashboard_stats(
        civilizations=civilizations, wars=wars,
        alliance_count=len(alliance_docs), raw_events=raw_events)
    # Warm the stats cache so /api/stats shares this refresh.
    _STATS_CACHE.update(value=copy.deepcopy(stats), ts=time.monotonic())
    name_by_id = {str(c.get("user_id")): _as_str(c.get("name"))
                  for c in civilizations if c.get("user_id")}
    for event in raw_events:
        uid = event.get("user_id")
        event["civ_name"] = (name_by_id.get(str(uid)) or "Unknown") \
            if uid else "System"
    return {
        "stats": stats,
        "top_civs": get_top_civilizations(10, civilizations=civilizations),
        "recent_events": _format_events(raw_events[:20]),
        "alliances": _alliance_info_from(civilizations, wars,
                                         alliance_docs),
    }


def _home_bundle():
    """(bundle, quota_notice_or_None). Single-flight refresh; stale
    bundle served on quota/error instead of re-querying per hit."""
    now = time.monotonic()
    cached = _HOME_CACHE["value"]
    if (cached is not None and _HOME_CACHE["db_id"] == id(db)
            and now - _HOME_CACHE["ts"] < HOME_CACHE_TTL):
        return copy.deepcopy(cached), (QUOTA_NOTICE if _quota_open()
                                        else None)
    if _quota_open():
        # Breaker open: zero queries. Stale if we have it, else empty
        # sections WITH an honest quota notice (not fake-empty stats).
        if cached is not None and _HOME_CACHE["db_id"] == id(db):
            return copy.deepcopy(cached), QUOTA_NOTICE
        return {"stats": get_empty_stats(), "top_civs": [],
                "recent_events": [], "alliances": []}, QUOTA_NOTICE
    with _HOME_LOCK:  # single-flight: one refresh, others wait+reuse
        now = time.monotonic()
        cached = _HOME_CACHE["value"]
        if (cached is not None and _HOME_CACHE["db_id"] == id(db)
                and now - _HOME_CACHE["ts"] < HOME_CACHE_TTL):
            return copy.deepcopy(cached), None
        try:
            bundle = _compute_home_bundle()
        except Exception as e:
            quota = _log_db_error("dashboard homepage", e)
            if cached is not None and _HOME_CACHE["db_id"] == id(db):
                return copy.deepcopy(cached), (QUOTA_NOTICE if quota
                                                else None)
            if quota:
                return {"stats": get_empty_stats(), "top_civs": [],
                        "recent_events": [], "alliances": []}, QUOTA_NOTICE
            raise
        _HOME_CACHE.update(value=copy.deepcopy(bundle),
                           ts=time.monotonic(), db_id=id(db))
        return bundle, None


@app.route('/')
def dashboard():
    """Main dashboard page (cached bundle; see _home_bundle).
    Discord Activities load at /?frame_id=... — serve the app
    there directly (no redirect, query string preserved)."""
    if request.args.get("frame_id"):
        return activity_app()
    try:
        initialize_services()
        if db is None or civ_manager is None:
            return render_template('index.html',
                                   stats=get_empty_stats(),
                                   top_civs=[],
                                   recent_events=[],
                                   alliances=[],
                                   servers=_servers(),
                                   error="Database connection failed")
        bundle, notice = _home_bundle()
        # Username overlay at render time: the bundle is cached 120s,
        # but the live snapshot may have arrived since it was built.
        for civ in _dict_rows(bundle.get("top_civs")):
            if not civ.get("username"):
                username, display = resolve_username(civ)
                civ["username"] = civ["discord_username"] = username
                civ["discord_display_name"] = display
        return render_template('index.html', error=notice,
                               servers=_servers(), **bundle)
    except Exception as e:
        _log_db_error("dashboard homepage", e)
        return render_template('index.html',
                               stats=get_empty_stats(),
                               top_civs=[],
                               recent_events=[],
                               alliances=[],
                               servers=_servers(),
                               error="Dashboard temporarily unavailable")


def _slugify_name(name):
    """Create a stable URL slug from a civilization name."""
    value = str(name or "").strip().lower()
    value = re.sub(r"[^a-z0-9]+", "-", value)
    return value.strip("-")[:48]



def _find_civilization_by_slug(slug):
    """Find a civilization by its public URL slug."""
    initialize_services()
    if db is None:
        return None
    wanted = _slugify_name(slug)
    wanted_compact = re.sub(r"[^a-z0-9]", "", wanted)
    if not wanted:
        return None
    for civ in _dict_rows(db.get_all_civilizations(max_stale_age=300)):
        candidates = [
            civ.get("name"),
            civ.get("country_name"),
            civ.get("nation_name"),
            civ.get("display_name"),
        ]
        for name in candidates:
            candidate = _slugify_name(name)
            if candidate == wanted:
                return civ
            if candidate and re.sub(r"[^a-z0-9]", "", candidate) == wanted_compact:
                return civ
    return None



def _civilization_stats(civ):
    civ = _as_dict(civ)
    username, display = resolve_username(civ)
    from bot import bot_countries as _bc
    is_bot = False
    bot_name = None
    try:
        is_bot = bool(_bc.is_bot(civ))
        if is_bot:
            bot_name = _as_str(_bc.bot_label(civ))
    except Exception:
        is_bot, bot_name = False, None
    return {
        "name": bot_name or _as_str(civ.get("name"), "Unknown"),
        "is_bot": is_bot,
        "bot_tier": _as_str(civ.get("bot_tier")) if is_bot else None,
        "username": username,
        "discord_username": username,
        "discord_display_name": display,
        "ideology": _as_str(civ.get("ideology"), "None"),
        "region": _as_str(civ.get("region"), "Unknown"),
        "population": _nested(civ, "population", "citizens"),
        "happiness": _nested(civ, "population", "happiness"),
        "land": _nested(civ, "territory", "land_size"),
        "gold": _nested(civ, "resources", "gold"),
        "food": _nested(civ, "resources", "food"),
        "soldiers": _nested(civ, "military", "soldiers"),
        "spies": _nested(civ, "military", "spies"),
    }


def _generate_overview(civ):
    """Deterministic intelligence brief built from the civ's own stats."""
    stats = _civilization_stats(civ)
    happiness = stats["happiness"] or 0
    mood = ("content" if happiness >= 70 else
            "stable" if happiness >= 45 else
            "restless" if happiness >= 25 else "on the brink of revolt")
    military = stats["soldiers"] + stats["spies"] * 5
    posture = ("a major military power" if military >= 50000 else
               "a credible regional force" if military >= 5000 else
               "lightly defended" if military > 0 else "effectively demilitarised")
    lines = [
        f"{stats['name']} is a {stats['ideology']} state in {stats['region']} "
        f"with {stats['population']:,} citizens across {stats['land']:,} km². "
        f"Public happiness sits at {happiness}%, leaving the population {mood}.",
        f"Treasury reserves stand at {stats['gold']:,} gold with "
        f"{stats['food']:,} food stockpiled. The armed forces field "
        f"{stats['soldiers']:,} soldiers and {stats['spies']:,} spies, "
        f"making it {posture}.",
    ]
    union = _as_dict(_as_dict(civ).get("union"))
    if _as_list(union.get("members")):
        lines.append(
            f"It acts as part of the "
            f"{_as_str(union.get('name'), 'unnamed')} union "
            f"({len(_as_list(union.get('members')))} members)."
        )
    civil_war = _as_dict(_as_dict(civ).get("civil_war"))
    rebels = _as_list(civil_war.get("rebel_territories"))
    if rebels:
        lines.append(
            f"Warning: rebels currently hold {len(rebels)} "
            f"territor{'y' if len(rebels) == 1 else 'ies'} "
            f"({', '.join(map(str, rebels[:5]))})."
        )
    return "\n\n".join(lines)



def _achievements_summary(civ):
    """Achievements + quest info for the overview page (cheap:
    two single-doc reads). Returns None when unavailable."""
    user_id = _as_dict(civ).get("user_id")
    if not user_id or db is None:
        return None
    try:
        unlocked = _as_dict(db.get_achievements(user_id))
        profile = _as_dict(db.get_daily_quest_profile(user_id))
        _newly, rows = evaluate(civ_stats(_as_dict(civ), profile),
                                unlocked.keys())
        rows = _dict_rows(rows)
        unlocked_rows = [r for r in rows if r.get("unlocked")]
        return {
            "unlocked_count": len(unlocked_rows),
            "total": len(rows),
            "title": title_for(len(unlocked_rows)),
            "unlocked": [_as_str(_as_dict(r.get("achievement")).get(
                "title"), "Achievement") for r in unlocked_rows],
            "quest_streak": int(_as_num(profile.get("streak"))),
            "quests_claimed": int(_as_num(profile.get("total_claimed"))),
        }
    except Exception:
        logger.warning("Achievements summary unavailable")
        return None


def _render_country_overview(slug):
    try:
        civ = _find_civilization_by_slug(slug)
    except Exception as e:
        if _log_db_error("country overview", e):
            return render_template('404.html', message=QUOTA_NOTICE), 503
        raise
    if not civ:
        logger.info("Overview lookup failed for slug=%r", slug)
        return not_found(None)

    overview = _generate_overview(civ)
    return render_template(
        "overview.html", civ=_civilization_stats(civ), overview=overview,
        achievements=_achievements_summary(civ))


@app.route('/<slug>')
def country_overview(slug):
    """Public country page, e.g. /united-sqr-cosmo-republic."""
    if slug.lower() in {"api", "map", "map.png", "static", "favicon.ico", "country", "health", "wars", "logs", "updates", "agents", "leaders", "app", "activity", "auth", "sdk"}:
        return not_found(None)
    return _render_country_overview(slug)


@app.route('/country/<slug>')
def country_overview_page(slug):
    """Compatibility URL for /country/<slug>."""
    return _render_country_overview(slug)


@app.route('/api/stats')
def api_stats():
    """API endpoint for dashboard statistics"""
    try:
        initialize_services()
        if db is None or civ_manager is None:
            return jsonify(get_empty_stats())
        return jsonify(get_dashboard_stats())
    except Exception as e:
        _log_db_error("api stats", e)
        return jsonify(get_empty_stats())


@app.route('/api/civilizations')
def api_civilizations():
    """API endpoint for civilization data"""
    try:
        initialize_services()
        if db is None or civ_manager is None:
            return jsonify([])
        civs = get_top_civilizations(50)
        return jsonify(civs)
    except Exception as e:
        _log_db_error("api civilizations", e)
        return jsonify([])


@app.route('/api/events')
def api_events():
    """API endpoint for recent events"""
    try:
        initialize_services()
        if db is None or civ_manager is None:
            return jsonify([])
        events = get_recent_events(50)
        return jsonify(events)
    except Exception as e:
        _log_db_error("api events", e)
        return jsonify([])


def _ownership():
    """{map_id: {name, slug, provinces, rebel_provinces}} from territories.

    map_id is the owner user_id, or "union:<member ids>" for union members
    (they share one colour/name, as on map.png). "slug" is the public
    /<slug> overview of a representative civ (the owner, or one union
    member), or None when the owner has no civ record. Returns {} when
    the DB is unavailable or errors — callers render an unowned map.
    """
    try:
        initialize_services()
        if db is None:
            return {}
        # Stale snapshots (5 min): map/ownership hits must not stream
        # 176 territory docs + N civs per request.
        territories = _as_dict(
            db.get_all_territories(max_stale_age=300))
        try:
            civs = _dict_rows(
                db.get_all_civilizations(max_stale_age=300))
        except Exception:
            civs = []
    except Exception as e:
        _log_db_error("ownership lookup", e)
        return {}
    civ_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}
    try:
        from bot import pacts as _pacts
        pact_by_member = _as_dict(
            _pacts.pact_info_by_member(db)) if db else {}
    except Exception:
        pact_by_member = {}
    ownership = {}
    # Legacy subdivided-country docs expand to their states;
    # explicit state docs win over the parent doc.
    try:
        from bot.regions import PARENT_STATES
    except Exception:
        PARENT_STATES = {}
    expanded = {}
    for province_name, data in territories.items():
        if province_name not in PARENT_STATES:
            expanded[province_name] = data
    for province_name, data in territories.items():
        if province_name in PARENT_STATES:
            for state in PARENT_STATES[province_name]:
                expanded.setdefault(state, data)
    territories = expanded
    for province_name, data in territories.items():
        if not isinstance(province_name, str):
            continue
        owner_id = _as_dict(data).get("owner_id")
        if not owner_id or isinstance(owner_id, (dict, list)):
            continue
        owner_id = str(owner_id)
        civ = civ_by_id.get(owner_id)
        union = _as_dict((civ or {}).get("union"))
        union_members = [str(m) for m in _as_list(union.get("members"))]
        if len(union_members) >= 2:
            members = tuple(sorted(union_members))
            map_id = "union:" + ":".join(members)
            name = (_as_str(union.get("name"))
                    or _as_str((civ or {}).get("name"))
                    or owner_id[:6])
        else:
            map_id = owner_id
            from bot import bot_countries as _bc
            try:
                name = (_as_str(_bc.bot_label(civ))
                        if _bc.is_bot(civ) else None)
            except Exception:
                name = None
            name = name or _as_str((civ or {}).get("name")) \
                or owner_id[:6]
        if len(union_members) >= 2:
            member_usernames = []
            for member_id in members:
                member_civ = civ_by_id.get(member_id)
                member_name, _ = resolve_username(
                    member_civ or {"user_id": member_id})
                if member_name:
                    member_usernames.append(member_name)
            owner_username, owner_display = None, None
        else:
            member_usernames = []
            owner_username, owner_display = resolve_username(
                civ or {"user_id": owner_id})
        info = ownership.setdefault(map_id, {
            "name": name,
            "slug": _slugify_name((civ or {}).get("name")) or None,
            "owner_username": owner_username,
            "owner_display_name": owner_display,
            "owner_usernames": member_usernames,
            "provinces": [], "rebel_provinces": [],
            "color": None, "flag_image_b64": None, "flag_format": None,
            "pact": _as_dict(pact_by_member.get(owner_id)) or None,
        })
        if civ:
            if not info["color"] and _as_str(civ.get("map_color")):
                info["color"] = civ["map_color"]
            if not info["flag_image_b64"] \
                    and _as_str(civ.get("flag_image_b64")):
                info["flag_image_b64"] = civ["flag_image_b64"]
                info["flag_format"] = _as_str(civ.get("flag_format"))
            if civ.get("puppet_of"):
                over = civ_by_id.get(str(civ["puppet_of"])) or {}
                info["puppet_of"] = str(civ["puppet_of"])
                info["overlord_name"] = _as_str(over.get("name"))
                info["overlord_color"] = _as_str(
                    over.get("map_color"))
                info["overlord_flag_image_b64"] = _as_str(
                    over.get("flag_image_b64"))
        info["provinces"].append(province_name)
        rebels = _as_list(_as_dict((civ or {}).get("civil_war"))
                          .get("rebel_territories"))
        if province_name in rebels:
            info["rebel_provinces"].append(province_name)
    return ownership


# Game province name -> map-data country name variants. Keep in sync with
# the alias table in bot/map_render.py (deliberately exact-match only:
# "Niger" must not claim "Nigeria").
_MAP_ALIASES = {
    "côte d'ivoire": "ivory coast",
    "cabo verde": "cape verde",
    "united states of america": "united states",
    "bosnia and herz.": "bosnia and herzegovina",
    "dem. rep. congo": "dr congo",
    "congo": "republic of the congo",
    "eswatini": "eswatini",
}


def _owner_colors(ownership):
    """map_id -> '#rrggbb', same palette/order as the PNG map.

    A civ's custom map_color (.color) overrides the palette slot.
    """
    from bot.customize import parse_color
    ordered = PALETTE[::2] + PALETTE[1::2]
    colors = {}
    for i, (map_id, info) in enumerate(_as_dict(ownership).items()):
        colors[map_id] = (parse_color(_as_dict(info).get("color"))
                          or "#%02x%02x%02x" % ordered[i % len(ordered)])
    # Puppets: overlord colour tinted lighter, own name label.
    for map_id, info in _as_dict(ownership).items():
        info = _as_dict(info)
        if info.get("puppet_of"):
            oc = parse_color(info.get("overlord_color")) or colors.get(
                str(info["puppet_of"]))
            if oc:
                r, g, b = (int(oc[i:i + 2], 16) for i in (1, 3, 5))
                colors[map_id] = "#%02x%02x%02x" % tuple(
                    int(c + (255 - c) * 0.38) for c in (r, g, b))
    return colors


def _owner_stats(ownership):
    """HOI4 click-panel stats per map_id (union members summed).

    Best-effort per source: a broken navy/wars/alliances read leaves
    that field empty instead of breaking the whole map. All reads
    ride the bulk/stale caches so the panel costs no extra scans
    beyond one civ bulk read."""
    stats = {}
    if db is None:
        return stats
    try:
        civs = _dict_rows(db.get_all_civilizations(max_stale_age=120))
    except Exception:
        civs = []
    civ_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}

    def _collection_totals(name, keys):
        totals = {}
        try:
            for doc in db.client.collection(name).stream():
                data = _as_dict(doc.to_dict())
                totals[str(doc.id)] = sum(
                    _as_num(data.get(k)) for k in keys)
        except Exception:
            pass
        return totals

    navy = _collection_totals(
        "navy", ("frigate", "destroyer", "battleship",
                 "aircraft_carrier", "submarine"))
    air = _collection_totals("airforce", ("fighter", "attacker", "bomber"))
    try:
        wars = _dict_rows(db.get_wars(resolve_names=False))
    except Exception:
        wars = []
    alliances = []
    try:
        for doc in db.client.collection("alliances").stream():
            data = _as_dict(doc.to_dict())
            alliances.append({
                "name": _as_str(data.get("name"), "Alliance"),
                "members": [str(m) for m in
                            _as_list(data.get("members"))],
            })
    except Exception:
        pass

    from bot import bot_countries as _bc
    for map_id, info in _as_dict(ownership).items():
        map_id = str(map_id)
        member_ids = (map_id.split(":")[1:]
                      if map_id.startswith("union:") else [map_id])
        members = [civ_by_id[m] for m in member_ids if m in civ_by_id]
        def _sum(getter):
            total = 0
            for civ in members:
                try:
                    total += int(getter(civ) or 0)
                except Exception:
                    pass
            return total
        happiness = [_nested(c, "population", "happiness", None)
                     for c in members]
        happiness = [h for h in happiness if h is not None]
        def _is_bot(civ):
            try:
                return bool(_bc.is_bot(civ))
            except Exception:
                return False
        bot = next((c for c in members if _is_bot(c)), None)
        member_set = set(member_ids)
        war_rows = []
        for war in wars:
            atk, dfn = str(war.get("attacker_id")), str(war.get("defender_id"))
            if atk in member_set or dfn in member_set:
                enemy_id = dfn if atk in member_set else atk
                enemy = civ_by_id.get(enemy_id) or {}
                raw_score = _as_dict(war.get("war_score"))
                points = _as_dict(raw_score.get("points"))
                def _pts(uid):
                    return int(_as_num(points.get(str(uid)), 0) or 0)
                war_rows.append({
                    "name": _as_str(war.get("war_name"), "War"),
                    "enemy": _as_str(enemy.get("name")) or (
                        "Rebels" if enemy_id.startswith("rebels:")
                        else "Unknown"),
                    # Same shared points the Active Fronts panel
                    # shows, from this nation's side.
                    "score_points": sum(_pts(m) for m in member_ids),
                    "enemy_points": _pts(enemy_id),
                    "battles": int(_as_num(
                        raw_score.get("battles"), 0) or 0),
                })
        ally_names = []
        for alliance in alliances:
            if member_set & set(alliance["members"]):
                ally_names.append(alliance["name"])
                for mid in alliance["members"]:
                    if mid not in member_set and civ_by_id.get(mid):
                        ally_names.append(civ_by_id[mid].get("name"))
        stats[map_id] = {
            "is_bot": bool(bot),
            "bot_tier": ((_as_str(bot.get("bot_tier"), "").upper()
                          or None) if bot else None),
            "population": _sum(
                lambda c: _nested(c, "population", "citizens")),
            "soldiers": _sum(
                lambda c: _nested(c, "military", "soldiers")),
            # Bot countries keep their fleet as civ navy_ships
            # (no navy-collection doc), players in the collection.
            "navy": (sum(navy.get(m, 0) for m in member_ids)
                     + _sum(lambda c: _as_num(c.get("navy_ships")))),
            "has_port": any(bool(c.get("has_port"))
                            for c in members),
            # Anchor for fleet/air map markers: a member capital
            # the owner actually holds, else None (marker falls
            # back to a coastal/first province).
            "capital_province": next(
                (c.get("capital_province") for c in members
                 if c.get("capital_province")
                 in (info.get("provinces") or [])), None),
            "airforce": sum(air.get(m, 0) for m in member_ids),
            "gold": _sum(lambda c: _nested(c, "resources", "gold")),
            "tech_level": max(
                [_as_num(_nested(c, "military", "tech_level", 1), 1)
                 for c in members] or [1]),
            "happiness": (round(sum(happiness) / len(happiness))
                          if happiness else None),
            "ideology": next((_as_str(c.get("ideology"))
                              for c in members
                              if _as_str(c.get("ideology"))), None),
            "union_members": [
                (_as_str(civ_by_id[m].get("name")) or m)
                for m in member_ids if m in civ_by_id]
            if map_id.startswith("union:") else [],
            "alliances": sorted({a for a in ally_names
                                 if isinstance(a, str) and a}),
            "wars": war_rows,
        }
    return stats



_CENTROIDS = None


def _province_centroids():
    """{province name lower: (x, y)} in 1600x1032 map units,
    averaged over the simplified ring points the canvas draws
    (same delta-encoded paths), so markers sit on their province."""
    global _CENTROIDS
    if _CENTROIDS is not None:
        return _CENTROIDS
    centroids = {}
    for country in _map_countries():
        sx = sy = n = 0
        for path in country.get("paths") or []:
            # "Mx,yldx,dy dxdy...Z" — deltas in tenths.
            head, _, body = path[1:].partition("l")
            try:
                x = round(float(head.split(",")[0]) * 10)
                y = round(float(head.split(",")[1]) * 10)
            except (ValueError, IndexError):
                continue
            points = [(x, y)]
            for pair in body.rstrip("Z").split():
                if "," in pair:
                    dx, dy = pair.split(",", 1)
                else:  # negative dy glues onto dx: "12-34"
                    cut = pair.rfind("-", 1)
                    if cut <= 0:
                        continue
                    dx, dy = pair[:cut], pair[cut:]
                try:
                    x += int(dx)
                    y += int(dy)
                except ValueError:
                    continue
                points.append((x, y))
            for px, py in points:
                sx += px / 10
                sy += py / 10
                n += 1
        if n:
            centroids[str(country.get("name", "")).casefold()] = (
                round(sx / n, 1), round(sy / n, 1))
    _CENTROIDS = centroids
    return centroids


def _marker_province(provinces, capital, coastal_only=False):
    """Where a fleet/air marker anchors: capital first (coastal
    capital for fleets), else first coastal province for fleets,
    else capital/first province. Deterministic (sorted)."""
    provinces = sorted(provinces or [])
    if not provinces:
        return None
    try:
        from bot.adjacency import coastal
    except Exception:
        coastal = lambda _p: False
    if coastal_only:
        if capital in provinces and coastal(capital):
            return capital
        for province in provinces:
            if coastal(province):
                return province
        return None  # never anchor a fleet inland
    if capital in provinces:
        return capital
    return provinces[0]


def _fleet_air_markers(owners):
    """⚓/✈️ map markers from owner stats: one fleet marker (at a
    coastal province/capital) and one air marker (at the capital)
    per owner with ships/planes. Counts are the nation's totals —
    the game has no per-province fleet positions, so the marker is
    an anchor, not a unit location. Owners with no drawable
    province centroid are skipped, never guessed."""
    centroids = _province_centroids()
    markers = []
    for owner in owners or []:
        stats = owner.get("stats") or {}
        for kind, count, coastal_only in (
                ("fleet", stats.get("navy"), True),
                ("air", stats.get("airforce"), False)):
            try:
                count = int(count or 0)
            except (TypeError, ValueError):
                count = 0
            if count <= 0:
                continue
            province = _marker_province(
                owner.get("provinces"),
                stats.get("capital_province"),
                coastal_only=coastal_only)
            if not province:
                continue
            point = centroids.get(str(province).casefold())
            if point is None:
                alias = _MAP_ALIASES.get(str(province).casefold())
                point = centroids.get(alias) if alias else None
            if point is None:
                continue
            markers.append({
                "owner_id": owner.get("id"),
                "name": owner.get("name"),
                "color": owner.get("color"),
                "kind": kind, "count": count,
                "province": province,
                "x": point[0], "y": point[1],
                "has_port": bool(stats.get("has_port")),
                "coastal": kind == "fleet",
            })
    return markers


def _ownership_payload():
    """JSON-able ownership for /api/ownership and the /map page.

    owners: legend rows sorted by province count (name/slug/colour/count).
    provinces: province name -> owner summary (rebel flag included).
    """
    ownership = _ownership()
    colors = _owner_colors(ownership)
    owner_stats = _owner_stats(ownership)
    from bot.customize import flag_data_uri
    owners, provinces = [], {}
    for map_id, info in _as_dict(ownership).items():
        info = _as_dict(info)
        pact = _as_dict(info.get("pact"))
        owner_provinces = [p for p in _as_list(info.get("provinces"))
                           if isinstance(p, str)]
        rebels = {str(p).casefold()
                  for p in _as_list(info.get("rebel_provinces"))}
        owners.append({
            "id": map_id,
            "name": (_as_str(info.get("name"), "Unknown")
                     + (f" (puppet of {info.get('overlord_name')})"
                        if info.get("puppet_of")
                        and info.get("overlord_name") else "")),
            "slug": _as_str(info.get("slug")),
            "owner_username": _as_str(info.get("owner_username")),
            "owner_display_name": _as_str(
                info.get("owner_display_name")),
            "owner_usernames": [u for u in
                                _as_list(info.get("owner_usernames"))
                                if isinstance(u, str)],
            "color": colors.get(map_id),
            "flag": flag_data_uri(
                dict(info, flag_image_b64=(
                    _as_str(pact.get("flag_image_b64"))
                    or _as_str(info.get("overlord_flag_image_b64"))
                    or _as_str(info.get("flag_image_b64"))))),
            "pact": ({"name": _as_str(pact.get("name")),
                      "color": _as_str(pact.get("color"))}
                     if pact else None),
            "province_count": len(owner_provinces),
            "provinces": sorted(owner_provinces),
            "stats": _as_dict(_as_dict(owner_stats).get(map_id)),
        })
        for province in owner_provinces:
            provinces[province] = {
                "owner_id": map_id,
                "owner_name": _as_str(info.get("name"), "Unknown"),
                "owner_username": _as_str(info.get("owner_username")),
                "owner_usernames": [u for u in
                                    _as_list(info.get(
                                        "owner_usernames"))
                                    if isinstance(u, str)],
                "slug": _as_str(info.get("slug")),
                "color": colors.get(map_id),
                "pact_name": _as_str(pact.get("name")),
                "pact_color": _as_str(pact.get("color")),
                "flag_owner": map_id,  # generated fallback flag always exists
                "rebel": str(province).casefold() in rebels,
            }
            # Also key by the map-data spelling so the SVG lookup is direct.
            alias = _MAP_ALIASES.get(str(province).casefold())
            if alias:
                provinces.setdefault(alias.title(), provinces[province])
    owners.sort(key=lambda o: (-o["province_count"], o["name"].casefold()))
    coalitions = []
    wars = []
    try:
        from bot import coalition as _coal
        if db is not None:
            from bot import war_names as _wn
            _war_names = {str(w.get("id")): _as_str(w.get("war_name"))
                          for w in _dict_rows(
                              _wn.ensure_war_names(db, read_only=True))}
            for coal in _dict_rows(_coal.active_coalitions(db)):
                coalitions.append({
                    "war_id": coal.get("war_id"),
                    "war_name": _war_names.get(
                        str(coal.get("war_id"))),
                    "side_principal_id": coal.get("side_principal_id"),
                    "enemy_principal_id": coal.get(
                        "enemy_principal_id"),
                    "members": [str(m) for m in
                                _as_list(coal.get("members"))],
                })
            # Ongoing wars for the map wars panel: click a war to
            # zoom to its theatre. Sides are map owner ids
            # (union-aware), coalition members included.
            civ_to_map = {}
            for map_id in ownership:
                if map_id.startswith("union:"):
                    for member in map_id.split(":")[1:]:
                        civ_to_map[member] = map_id
                else:
                    civ_to_map[map_id] = map_id
            owner_name = {o["id"]: o["name"] for o in owners}
            coal_by_war = {}
            for coal in coalitions:
                coal_by_war.setdefault(
                    str(coal["war_id"]), []).append(coal)
            for war in _dict_rows(db.get_wars(
                    status="ongoing", resolve_names=False)):
                sides = []
                for principal in (str(war.get("attacker_id")),
                                  str(war.get("defender_id"))):
                    member_ids = [principal]
                    for coal in coal_by_war.get(str(war.get("id")),
                                                []):
                        if str(coal["side_principal_id"]) == principal:
                            member_ids += coal["members"]
                    map_ids = sorted({civ_to_map[m] for m in member_ids
                                      if m in civ_to_map})
                    sides.append({
                        "owner_ids": map_ids,
                        "name": " + ".join(
                            owner_name.get(m, "Unknown")
                            for m in map_ids) or "Unknown",
                    })
                if sides[0]["owner_ids"] and sides[1]["owner_ids"]:
                    wars.append({
                        "id": str(war.get("id")),
                        "name": _war_names.get(str(war.get("id")))
                        or _as_str(war.get("war_name")) or "War",
                        "sides": sides,
                        "score": _as_num(war.get("war_score"), None),
                    })
    except Exception:
        coalitions = []
        wars = []
    markers = _fleet_air_markers(owners)
    for owner in owners:
        owner["markers"] = [m for m in markers
                            if m["owner_id"] == owner["id"]]
    return {"owners": owners, "provinces": provinces,
            "markers": markers,
            "coalitions": coalitions, "wars": wars,
            "unowned_color": "#%02x%02x%02x" % UNOWNED,
            "database_available": db is not None}


def _ownership_payload_cached():
    """_ownership_payload() behind the 5s single-flight cache."""
    now = time.monotonic()
    entry = _OWNERSHIP_CACHE
    if (entry["value"] is not None and entry["db_id"] == id(db)
            and now - entry["ts"] < OWNERSHIP_CACHE_TTL):
        return entry["value"]
    with _OWNERSHIP_LOCK:
        now = time.monotonic()
        if (entry["value"] is not None
                and entry["db_id"] == id(db)
                and now - entry["ts"] < OWNERSHIP_CACHE_TTL):
            return entry["value"]
        value = _ownership_payload()
        entry.update(value=value, ts=time.monotonic(),
                     db_id=id(db))
        return value


def _slim_ownership(payload, keep_flags=False):
    """Poll-sized ownership for /app (?slim=1).

    Drops per-province username/slug/pact duplicates, owner
    slug/usernames, the duplicated per-owner marker lists and
    flag data-URIs (the client keeps the flags it got with the
    page load and merges them back by owner id). Adds a content
    ``version`` so the client can skip re-rendering unchanged
    polls entirely.
    """
    owners = [{
        "id": o.get("id"), "name": o.get("name"),
        "color": o.get("color"), "pact": o.get("pact"),
        "province_count": o.get("province_count"),
        "provinces": o.get("provinces") or [],
        "stats": o.get("stats") or {},
        **({"flag": o.get("flag")} if keep_flags else {}),
    } for o in payload.get("owners") or []]
    provinces = {
        name: {"owner_id": info.get("owner_id"),
               "owner_name": info.get("owner_name"),
               "color": info.get("color"),
               "rebel": bool(info.get("rebel"))}
        for name, info in (payload.get("provinces") or {}).items()}
    markers = [{
        "owner_id": m.get("owner_id"), "kind": m.get("kind"),
        "count": m.get("count"), "x": m.get("x"), "y": m.get("y"),
        "coastal": bool(m.get("coastal")),
    } for m in payload.get("markers") or []]
    slim = {"owners": owners, "provinces": provinces,
            "markers": markers,
            "unowned_color": payload.get("unowned_color"),
            "database_available": payload.get("database_available")}
    slim["version"] = hashlib.md5(json.dumps(
        slim, sort_keys=True, default=str).encode()).hexdigest()
    return slim


def _slim_wars(wars):
    """Poll-sized war rows for /app: only what the fronts panel,
    ticker and war rings render (no alliance member lists,
    loss/territory totals or display timestamps)."""
    out = []
    for w in wars or []:
        score = w.get("score") or {}
        out.append({
            "id": w.get("id"), "name": w.get("name"),
            "status": w.get("status"),
            "attacker": {"id": (w.get("attacker") or {}).get("id"),
                         "name": (w.get("attacker") or {}).get("name")},
            "defender": {"id": (w.get("defender") or {}).get("id"),
                         "name": (w.get("defender") or {}).get("name")},
            "score": {
                "attacker_points": score.get("attacker_points"),
                "defender_points": score.get("defender_points"),
                "attacker_pct": score.get("attacker_pct"),
                "battles": score.get("battles"),
            },
        })
    return out


def _etag_json(payload, cache_control=None):
    """jsonify + strong ETag; If-None-Match hits return 304 with
    no body (the 10s /app poll is usually unchanged)."""
    body = json.dumps(payload, separators=(",", ":"),
                      default=str).encode()
    etag = '"' + hashlib.md5(body).hexdigest() + '"'
    if request.headers.get("If-None-Match") == etag:
        response = make_response("", 304)
    else:
        response = make_response(body)
        response.mimetype = "application/json"
    response.headers["ETag"] = etag
    response.headers["Cache-Control"] = (cache_control or
        "private, max-age=0, must-revalidate")
    return response


# Interactive-map geometry: data/map_polygons.json projected
# server-side to SVG path strings in a 1600x1032 viewBox
# (lon -180..180, lat 85..-60, matching bot/map_render.py).
# Douglas-Peucker simplification only (epsilon 0.85 units):
# coastlines/borders stay recognizable at deep zoom. The old
# integer + Manhattan-decimation turned small state provinces
# into triangles/shards. Coordinates delta-encoded in tenths.
_MAP_PATHS = None
_MAP_W, _MAP_H = 1600, 1032


def _simplify_line(points, epsilon):
    if len(points) <= 2:
        return points
    ax, ay = points[0]
    bx, by = points[-1]
    dx, dy = bx - ax, by - ay
    length = (dx * dx + dy * dy) ** 0.5 or 1e-9
    dmax, index = 0.0, 0
    for i in range(1, len(points) - 1):
        x, y = points[i]
        dist = abs(dy * x - dx * y + bx * ay - by * ax) / length
        if dist > dmax:
            dmax, index = dist, i
    if dmax > epsilon:
        left = _simplify_line(points[:index + 1], epsilon)
        right = _simplify_line(points[index:], epsilon)
        return left[:-1] + right
    return [points[0], points[-1]]


def _simplify_ring(points, epsilon=0.85):
    """Douglas-Peucker for a closed ring: split at the point
    farthest from the start, simplify both halves. Keeps ring
    shape/coastlines, drops collinear jitter only."""
    if len(points) <= 4:
        return points
    if points[0] == points[-1]:
        points = points[:-1]
    if len(points) <= 4:
        return points
    ax, ay = points[0]
    far = max(range(1, len(points)),
              key=lambda i: (points[i][0] - ax) ** 2
              + (points[i][1] - ay) ** 2)
    first = _simplify_line(points[:far + 1], epsilon)
    second = _simplify_line(points[far:] + [points[0]], epsilon)
    return first[:-1] + second[:-1]


def _map_countries():
    """[{name, paths: ['M..l..Z', ...]}] delta-encoded in tenths
    of a map unit, or [] if the data file is missing."""
    global _MAP_PATHS
    if _MAP_PATHS is not None:
        return _MAP_PATHS
    path = os.getenv("MAP_POLYGONS_PATH") or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "data", "map_polygons.json")
    countries = []
    try:
        with open(path) as f:
            raw = json.load(f)
        for country in _dict_rows(raw):
            paths = []
            for ring in _as_list(country.get("polygons")):
                points = [((_as_num(lon) + 180.0) / 360.0 * _MAP_W,
                           (85.0 - max(-60.0, min(85.0, _as_num(lat))))
                           / 145.0 * _MAP_H)
                          for point in _as_list(ring)
                          if isinstance(point, (list, tuple))
                          and len(point) >= 2
                          for lon, lat in [point[:2]]]
                if len(points) < 3:
                    continue
                simplified = _simplify_ring(points)
                if len(simplified) < 3:
                    simplified = points
                tenths = [(round(x * 10), round(y * 10))
                          for x, y in simplified]
                # Drop consecutive duplicates from rounding.
                deduped = [tenths[0]]
                for pt in tenths[1:]:
                    if pt != deduped[-1]:
                        deduped.append(pt)
                if len(deduped) < 3:
                    continue
                parts = [f"M{deduped[0][0] / 10:.1f},"
                         f"{deduped[0][1] / 10:.1f}l"]
                for (x0, y0), (x1, y1) in zip(deduped, deduped[1:]):
                    dx, dy = x1 - x0, y1 - y0
                    parts.append(f"{dx},{dy}" if dy >= 0
                                 else f"{dx}{dy}")
                paths.append(" ".join(parts) + "Z")
            if paths:
                countries.append({
                    "name": _as_str(country.get("name"), "?"),
                    "paths": paths})
    except Exception:
        logger.exception("Interactive map data unavailable (%s)", path)
        countries = []
    _MAP_PATHS = countries
    return countries


def _hall_of_fame():
    """Past season champions via bot.seasons.hall_of_fame (added by the
    seasons phase); [] when the helper/DB is unavailable. Champion names
    get a /<slug> link to their overview when slugifiable."""
    if _seasons_hall_of_fame is None:
        return []
    try:
        initialize_services()
        if db is None:
            return []
    except Exception:
        logger.exception("Hall of fame lookup failed")
        return []
    now = time.monotonic()
    if (_HOF_CACHE["value"] is not None
            and _HOF_CACHE["db_id"] == id(db)
            and now - _HOF_CACHE["ts"] < HOF_CACHE_TTL):
        return copy.deepcopy(_HOF_CACHE["value"])
    if _quota_open():
        return copy.deepcopy(_HOF_CACHE["value"]) or []
    try:
        weeks = _dict_rows(_seasons_hall_of_fame(db, limit=5))
    except Exception as e:
        _log_db_error("hall of fame lookup", e)
        return copy.deepcopy(_HOF_CACHE["value"]) or []
    for week in weeks:
        champions = _dict_rows(week.get("champions"))
        week["champions"] = champions
        for champion in champions:
            champion["slug"] = _slugify_name(
                champion.get("name")) or None
    _HOF_CACHE.update(value=copy.deepcopy(weeks), ts=now, db_id=id(db))
    return weeks


@app.route('/map')
def interactive_map():
    """Interactive world map: countries coloured by owner, click a country
    to open the owner's /<slug> overview. Renders grey/unowned with a
    notice when the DB is unavailable."""
    payload = _ownership_payload_cached()
    return render_template(
        'map.html', countries=_map_countries(), owners=payload["owners"],
        provinces=payload["provinces"],
        markers=payload.get("markers") or [],
        wars=payload.get("wars") or [],
        unowned_color=payload["unowned_color"],
        database_available=payload["database_available"],
        map_width=_MAP_W, map_height=_MAP_H,
        hall_of_fame=_hall_of_fame())


def _cached_list(key, fetch):
    """60s single-flight list cache; stale on quota/error.
    Returns (items, available, quota_notice)."""
    now = time.monotonic()
    entry = _LIST_CACHE.get(key)
    if entry and entry["db_id"] == id(db) and now - entry["ts"] < LIST_CACHE_TTL:
        return copy.deepcopy(entry["value"]), True, None
    if _quota_open():
        if entry and entry["db_id"] == id(db):
            return copy.deepcopy(entry["value"]), True, QUOTA_NOTICE
        return [], False, QUOTA_NOTICE
    with _LIST_LOCK:
        entry = _LIST_CACHE.get(key)
        if entry and entry["db_id"] == id(db) \
                and time.monotonic() - entry["ts"] < LIST_CACHE_TTL:
            return copy.deepcopy(entry["value"]), True, None
        try:
            items = fetch()
            if not isinstance(items, list):
                items = []
        except Exception as e:
            quota = _log_db_error(key + " lookup", e)
            if entry and entry["db_id"] == id(db):
                return copy.deepcopy(entry["value"]), True, \
                    (QUOTA_NOTICE if quota else None)
            return [], False, (QUOTA_NOTICE if quota else None)
        _LIST_CACHE[key] = {"value": copy.deepcopy(items),
                            "ts": time.monotonic(), "db_id": id(db)}
        return items, True, None


# --- Website Discord login (Operation D-T-A, website-first) ---
# OAuth2 identify for the normal website, plus a .link one-time
# code fallback for when the quick-tunnel hostname changed and
# Discord's registered redirect URI no longer matches. Session
# is a signed, httpOnly cookie; no access token is stored.
_SESSION_COOKIE = "nb_session"
_STATE_COOKIE = "nb_oauth_state"
_CSRF_COOKIE = "nb_csrf"
_CODE_FAILURES = {}          # ip -> [monotonic timestamps]
_CODE_FAILURE_LOCK = threading.Lock()
_LOGIN_NOTICES = {
    "denied": "Discord login was cancelled.",
    "bad_state": "Login expired or was tampered with — try again.",
    "failed": "Discord login failed — try again or use a .link code.",
    "oauth_unconfigured": "Discord OAuth is not configured on "
                          "the host yet — use a .link code.",
    "bad_code": "That code is invalid, expired or already used. "
                "Run .link in Discord for a fresh one.",
    "rate_limited": "Too many code attempts — wait a few minutes.",
    "logged_out": "Logged out.",
}


def _sign_payload(salt, payload):
    """Signed cookie value: b64url(json).issued.hmac — stdlib
    only, keyed by FLASK_SECRET_KEY (random per-process if unset,
    which just logs everyone out on restart)."""
    import base64
    import hmac as _hmac
    body = base64.urlsafe_b64encode(
        json.dumps(payload, separators=(",", ":")).encode()
    ).decode().rstrip("=")
    issued = str(int(time.time()))
    sig = _hmac.new(
        str(app.config['SECRET_KEY']).encode(),
        f"{salt}.{body}.{issued}".encode(),
        hashlib.sha256).hexdigest()
    return f"{body}.{issued}.{sig}"


def _unsign_payload(salt, raw, max_age):
    import base64
    import hmac as _hmac
    try:
        body, issued, sig = str(raw or "").split(".")
        issued_i = int(issued)
    except (ValueError, TypeError):
        return None
    if issued_i > time.time() + 60 \
            or time.time() - issued_i > max_age:
        return None
    expected = _hmac.new(
        str(app.config['SECRET_KEY']).encode(),
        f"{salt}.{body}.{issued}".encode(),
        hashlib.sha256).hexdigest()
    if not secrets.compare_digest(expected, sig):
        return None
    try:
        padded = body + "=" * (-len(body) % 4)
        return json.loads(base64.urlsafe_b64decode(padded))
    except Exception:
        return None


def _cookie_secure():
    if request.is_secure:
        return True
    if (request.headers.get("X-Forwarded-Proto") or "") \
            .split(",")[0].strip().lower() == "https":
        return True
    from bot.tunnel import configured_dashboard_url
    base = configured_dashboard_url() or ""
    return base.startswith("https://")


def _in_activity_iframe():
    origin = request.headers.get("Origin") or ""
    referer = request.headers.get("Referer") or ""
    return bool(request.args.get("frame_id")
                or ".discordsays.com" in origin
                or ".discordsays.com" in referer)


def _set_cookie(response, name, value, max_age, path="/"):
    # Cross-site Activity iframe: Lax cookies are dropped there;
    # Discord requires SameSite=None; Partitioned (CHIPS).
    if _in_activity_iframe():
        response.set_cookie(
            name, value, max_age=max_age, path=path,
            httponly=True, samesite="None", secure=True,
            partitioned=True)
    else:
        response.set_cookie(name, value, max_age=max_age,
                            path=path, httponly=True,
                            samesite="Lax",
                            secure=_cookie_secure())


def _current_web_user():
    raw = request.cookies.get(_SESSION_COOKIE)
    if not raw:
        return None
    data = _unsign_payload("nationbot-web-session", raw,
                           web_login_core.SESSION_TTL_SECONDS)
    if not isinstance(data, dict):
        return None
    uid = str(data.get("user_id") or "")
    if not uid.isdigit():
        return None
    return {
        "user_id": uid,
        "username": _as_str(data.get("username"), "")[:64],
        "display_name": _as_str(data.get("display_name"), "")[:64],
        "method": _as_str(data.get("method"), "discord")[:16],
    }


def _login_response(user, method):
    """Redirect to /app with a fresh signed session cookie."""
    payload = {
        "user_id": str(user["user_id"]),
        "username": str(user.get("username") or "")[:64],
        "display_name": str(user.get("display_name")
                            or user.get("username") or "")[:64],
        "method": method,
        "iat": int(time.time()),
    }
    response = redirect("/app", code=303)
    _set_cookie(response, _SESSION_COOKIE,
                _sign_payload("nationbot-web-session", payload),
                web_login_core.SESSION_TTL_SECONDS)
    # Rotate CSRF token across the privilege boundary.
    _set_cookie(response, _CSRF_COOKIE, secrets.token_urlsafe(32),
                web_login_core.SESSION_TTL_SECONDS)
    response.headers["Cache-Control"] = "no-store"
    return response


def _csrf_token():
    return request.cookies.get(_CSRF_COOKIE) or ""


def _csrf_ok():
    sent = (request.form.get("csrf_token")
            or request.headers.get("X-CSRF-Token") or "")
    if not sent and request.is_json:
        sent = _as_str(_as_dict(
            request.get_json(silent=True)).get("csrf_token"), "")
    cookie = _csrf_token()
    return bool(sent and cookie
                and secrets.compare_digest(str(sent), cookie))


def _same_origin_ok():
    """Reject cross-site POSTs when the browser sends Origin."""
    origin = request.headers.get("Origin")
    if not origin:
        return True
    from urllib.parse import urlparse
    host = urlparse(origin).netloc
    return host == request.host or host.endswith(
        ".discordsays.com")


def _oauth_configured():
    return bool(os.getenv("DISCORD_CLIENT_ID")
                and os.getenv("DISCORD_CLIENT_SECRET"))


def _oauth_redirect_uri():
    """Registered redirect: DASHBOARD_URL (stable) wins; the
    current origin is only a local-dev fallback — Discord
    rejects any URI not registered verbatim in the portal, so
    a changed trycloudflare hostname breaks OAuth until the
    portal is updated (use .link codes meanwhile)."""
    from bot.tunnel import configured_dashboard_url
    base = configured_dashboard_url() or request.host_url.rstrip("/")
    return base + "/auth/discord/callback"


def _my_owner(owners, user):
    if not user:
        return None
    uid = user["user_id"]
    for owner in owners:
        oid = str(owner.get("id") or "")
        if oid == uid or (oid.startswith("union:")
                          and uid in oid.split(":")[1:]):
            return owner
    return None


def _command_catalogue():
    try:
        from bot import web_commands
        return web_commands.catalogue()
    except Exception:
        logger.exception("command catalogue unavailable")
        return []


@app.route('/app', strict_slashes=False)
@app.route('/activity', strict_slashes=False)
@app.route('/app/<path:_subpath>', strict_slashes=False)
@app.route('/activity/<path:_subpath>', strict_slashes=False)
def activity_app(_subpath=None):
    """Operation D-T-A: HOI4-style full-screen map. Same page in a
    Discord Activity iframe and normal web; SDK/auth only engage
    when Discord supplies frame_id (see activity.html). Website
    visitors log in via /auth/discord or a .link code."""
    payload = _slim_ownership(_ownership_payload_cached(),
                              keep_flags=True)
    user = _current_web_user()
    mine = _my_owner(payload["owners"], user)
    csrf = _csrf_token() or secrets.token_urlsafe(32)
    response = make_response(render_template(
        'activity.html', countries=[],
        owners=payload["owners"], provinces=payload["provinces"],
        markers=payload.get("markers") or [],
        ownership_version=payload.get("version"),
        unowned_color=payload["unowned_color"],
        discord_client_id=os.getenv("DISCORD_CLIENT_ID") or "",
        web_user=user,
        my_nation=(mine or {}).get("name"),
        my_owner_id=(mine or {}).get("id"),
        oauth_enabled=_oauth_configured(),
        csrf_token=csrf,
        login_notice=_LOGIN_NOTICES.get(
            request.args.get("login") or ""),
        command_catalogue=[],
        map_width=_MAP_W, map_height=_MAP_H))
    if not _csrf_token():
        # Same value the form just rendered with.
        _set_cookie(response, _CSRF_COOKIE, csrf,
                    web_login_core.SESSION_TTL_SECONDS)
    return response


@app.route('/auth/discord')
def auth_discord():
    """Start website OAuth2 identify (CSRF state cookie)."""
    if not _oauth_configured():
        return redirect("/app?login=oauth_unconfigured", code=303)
    import urllib.parse
    state = secrets.token_urlsafe(32)
    params = urllib.parse.urlencode({
        "client_id": os.getenv("DISCORD_CLIENT_ID"),
        "redirect_uri": _oauth_redirect_uri(),
        "response_type": "code",
        "scope": "identify",
        "state": state,
    })
    response = redirect(
        "https://discord.com/oauth2/authorize?" + params, code=303)
    _set_cookie(response, _STATE_COOKIE,
                _sign_payload("nationbot-oauth-state", state),
                600, path="/auth")
    response.headers["Cache-Control"] = "no-store"
    return response


def _discord_fetch_user(access_token):
    import urllib.request
    req = urllib.request.Request(
        "https://discord.com/api/users/@me",
        headers={"Authorization": f"Bearer {access_token}"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    uid = str(data.get("id") or "")
    if not uid.isdigit():
        return None
    return {"user_id": uid,
            "username": str(data.get("username") or "")[:64],
            "display_name": str(data.get("global_name")
                                or data.get("username") or "")[:64]}


@app.route('/auth/discord/callback')
def auth_discord_callback():
    def _fail(reason):
        response = redirect(f"/app?login={reason}", code=303)
        response.delete_cookie(_STATE_COOKIE, path="/auth")
        response.headers["Cache-Control"] = "no-store"
        return response
    if request.args.get("error"):
        return _fail("denied")
    if not _oauth_configured():
        return _fail("oauth_unconfigured")
    # CSRF: state must match the signed cookie we set.
    expected = _unsign_payload(
        "nationbot-oauth-state",
        request.cookies.get(_STATE_COOKIE) or "", 600)
    sent = request.args.get("state") or ""
    if not expected or not secrets.compare_digest(str(expected),
                                                  sent):
        return _fail("bad_state")
    code = request.args.get("code") or ""
    if not code or len(code) > 512:
        return _fail("failed")
    try:
        token = _discord_token_exchange(
            code, redirect_uri=_oauth_redirect_uri())
        user = _discord_fetch_user(token) if token else None
    except Exception:
        logger.warning("Discord website OAuth exchange failed")
        user = None
    if not user:
        return _fail("failed")
    response = _login_response(user, "discord")
    response.delete_cookie(_STATE_COOKIE, path="/auth")
    return response


@app.route('/auth/code', methods=["POST"])
def auth_code():
    """Redeem a .link one-time code (tunnel-URL-proof login)."""
    if not _same_origin_ok() or not _csrf_ok():
        return redirect("/app?login=bad_state", code=303)
    ip = request.remote_addr or "unknown"
    now = time.monotonic()
    with _CODE_FAILURE_LOCK:
        recent = [t for t in _CODE_FAILURES.get(ip, [])
                  if now - t < 600]
        _CODE_FAILURES[ip] = recent
        if len(recent) >= 10:
            return redirect("/app?login=rate_limited", code=303)
    initialize_services()
    user = web_login_core.redeem_code(
        db, request.form.get("code") or "")
    if not user:
        with _CODE_FAILURE_LOCK:
            _CODE_FAILURES.setdefault(ip, []).append(now)
        return redirect("/app?login=bad_code", code=303)
    return _login_response(user, "code")


@app.route('/auth/logout', methods=["POST"])
def auth_logout():
    if not _same_origin_ok() or not _csrf_ok():
        return redirect("/app?login=bad_state", code=303)
    response = redirect("/app?login=logged_out", code=303)
    response.delete_cookie(_SESSION_COOKIE, path="/")
    _set_cookie(response, _CSRF_COOKIE, secrets.token_urlsafe(32),
                web_login_core.SESSION_TTL_SECONDS)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route('/api/activity/config')
def api_activity_config():
    """Public Activity config: client id only, never the secret."""
    return jsonify({
        "client_id": os.getenv("DISCORD_CLIENT_ID") or None,
        "activity_enabled": bool(os.getenv("DISCORD_CLIENT_ID")),
        "oauth_enabled": _oauth_configured(),
        "scopes": ["identify"],
    })


def _discord_token_exchange(code, redirect_uri=None):
    """Exchange an OAuth code server-side. Returns the access
    token or None. Secret stays in env, never logged. Website
    OAuth must repeat the exact redirect_uri; Activity codes
    have none."""
    import urllib.parse
    import urllib.request
    form = {
        "client_id": os.getenv("DISCORD_CLIENT_ID") or "",
        "client_secret": os.getenv("DISCORD_CLIENT_SECRET") or "",
        "grant_type": "authorization_code",
        "code": code,
    }
    if redirect_uri:
        form["redirect_uri"] = redirect_uri
    body = urllib.parse.urlencode(form).encode()
    req = urllib.request.Request(
        "https://discord.com/api/oauth2/token", data=body,
        headers={"Content-Type":
                 "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    token = data.get("access_token")
    return token if isinstance(token, str) and token else None


@app.route('/api/activity/token', methods=["POST"])
def api_activity_token():
    """Env-gated OAuth identify exchange for Discord Activities.
    Returns the access token to the SDK and establishes the same
    signed web session website login uses, so Attack + command
    centre work inside the Activity iframe."""
    if not _oauth_configured():
        return jsonify({"error": "oauth not configured"}), 503
    code = _as_str(_as_dict(request.get_json(silent=True)).get("code"))
    if not code or len(code) > 512:
        return jsonify({"error": "invalid code"}), 400
    try:
        token = _discord_token_exchange(code)
    except Exception:
        logger.warning("Discord Activity token exchange failed")
        token = None
    if not token:
        return jsonify({"error": "token exchange failed"}), 502
    user = None
    try:
        user = _discord_fetch_user(token)
    except Exception:
        logger.warning("Discord Activity user fetch failed")
    payload = {"access_token": token}
    csrf = secrets.token_urlsafe(32)
    if user:
        payload["user"] = user
        payload["csrf_token"] = csrf
    response = jsonify(payload)
    if user:
        session_payload = {
            "user_id": str(user["user_id"]),
            "username": str(user.get("username") or "")[:64],
            "display_name": str(user.get("display_name")
                                or user.get("username")
                                or "")[:64],
            "method": "activity",
            "iat": int(time.time()),
        }
        _set_cookie(response, _SESSION_COOKIE,
                    _sign_payload("nationbot-web-session",
                                  session_payload),
                    web_login_core.SESSION_TTL_SECONDS)
        _set_cookie(response, _CSRF_COOKIE, csrf,
                    web_login_core.SESSION_TTL_SECONDS)
    response.headers["Cache-Control"] = "no-store"
    return response


# ---- website attacking commands (/app Attack panel) -------------
# Authenticated (Discord OAuth / .link session) only, CSRF +
# same-origin, rate-limited, and executed through the real Discord
# command callbacks in bot/web_attack.py — no guard bypass.
_ATTACK_RATE = {}            # (kind, user_id, ip) -> [monotonic]
_ATTACK_RATE_LOCK = threading.Lock()
_ATTACK_RATE_LIMITS = {"preview": (30, 60), "action": (12, 60),
                       "command": (30, 60), "discussion": (30, 60)}


def _attack_rate_ok(kind, user_id):
    limit, window = _ATTACK_RATE_LIMITS[kind]
    key = (kind, str(user_id), request.remote_addr or "unknown")
    now = time.monotonic()
    with _ATTACK_RATE_LOCK:
        recent = [t for t in _ATTACK_RATE.get(key, [])
                  if now - t < window]
        if len(recent) >= limit:
            _ATTACK_RATE[key] = recent
            return False
        recent.append(now)
        _ATTACK_RATE[key] = recent
        return True


def _attack_gate(kind):
    """(user, error_response) — session, CSRF, origin, rate."""
    user = _current_web_user()
    if not user:
        return None, (jsonify({
            "error": "Login with Discord or a .link code first.",
            "login_required": True}), 401)
    if not _same_origin_ok() or not _csrf_ok():
        return None, (jsonify({
            "error": "CSRF / origin check failed — reload /app."}),
            403)
    if not _attack_rate_ok(kind, user["user_id"]):
        return None, (jsonify({
            "error": "Too many requests — slow down."}), 429)
    return user, None


def _attack_payload():
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return None
    payload = dict(payload)
    payload.pop("csrf_token", None)
    return payload


@app.route('/api/app/attack/preview', methods=["POST"])
def api_app_attack_preview():
    user, error = _attack_gate("preview")
    if error:
        return error
    payload = _attack_payload()
    if payload is None:
        return jsonify({"error": "JSON object required"}), 400
    initialize_services()
    if db is None:
        return jsonify({"error": "database unavailable"}), 503
    from bot import web_attack
    try:
        result = web_attack.preview(
            db, civ_manager, user, payload,
            bot=_BOT_RUNTIME.get("bot"),
            loop=_BOT_RUNTIME.get("loop"))
    except web_attack.WebAttackError as exc:
        return jsonify({"error": exc.message}), exc.status
    except Exception:
        logger.exception("web attack preview failed")
        return jsonify({"error": "preview failed — try again"}), 500
    response = jsonify(result)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route('/api/app/attack/action', methods=["POST"])
def api_app_attack_action():
    user, error = _attack_gate("action")
    if error:
        return error
    payload = _attack_payload()
    if payload is None:
        return jsonify({"error": "JSON object required"}), 400
    action = payload.pop("action", None)
    if action not in ("justify", "declare", "attack"):
        return jsonify({
            "error": "action must be justify, declare or attack"}), 400
    initialize_services()
    if db is None:
        return jsonify({"error": "database unavailable"}), 503
    from bot import web_attack
    try:
        result = web_attack.execute(
            db, civ_manager, user, action, payload,
            bot=_BOT_RUNTIME.get("bot"),
            loop=_BOT_RUNTIME.get("loop"))
    except web_attack.WebAttackError as exc:
        return jsonify({"error": exc.message}), exc.status
    except Exception:
        logger.exception("web attack action failed")
        return jsonify({"error": "action failed — check .status "
                                  "in Discord before retrying"}), 500
    response = jsonify(result)
    response.headers["Cache-Control"] = "no-store"
    return response



@app.route('/api/app/commands')
def api_app_commands():
    """Command-centre catalogue (palette/search data), lazy-
    loaded by /app on first open instead of inlining ~51KB into
    every page. ETag + 5min cache: it only changes on deploy."""
    from bot import web_commands
    return _etag_json(
        {"commands": web_commands.catalogue(),
         "coverage": web_commands.coverage()},
        cache_control="private, max-age=300, stale-while-revalidate=3600")


@app.route('/api/app/command', methods=["POST"])
def api_app_command():
    """Run one whitelisted command (bot/web_commands.py) for the
    logged-in user: session + CSRF + same-origin/discordsays +
    rate limit in front of the real Discord callback."""
    user, error = _attack_gate("command")
    if error:
        return error
    payload = _attack_payload()
    if payload is None:
        return jsonify({"error": "JSON object required"}), 400
    name = payload.get("command")
    args = payload.get("args") or ""
    if not isinstance(name, str) or not isinstance(args, str):
        return jsonify({"error": "command/args must be text"}), 400
    initialize_services()
    if db is None:
        return jsonify({"error": "database unavailable"}), 503
    from bot import web_commands
    try:
        result = web_commands.run(
            db, civ_manager, user, name, args,
            bot=_BOT_RUNTIME.get("bot"),
            loop=_BOT_RUNTIME.get("loop"))
    except web_commands.WebCommandError as exc:
        return jsonify({"error": exc.message}), exc.status
    except Exception:
        logger.exception("web command failed")
        return jsonify({"error": "command failed — check "
                                  ".status in Discord before "
                                  "retrying"}), 500
    response = jsonify(result)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route('/api/app/discussion', methods=["POST"])
def api_app_discussion():
    """Pact discussion panel (bot/web_discussion.py): same login +
    CSRF + same-origin + rate gate as attack/command, same
    discussion core as `.pact discuss` in Discord."""
    user, error = _attack_gate("discussion")
    if error:
        return error
    payload = _attack_payload()
    if payload is None:
        return jsonify({"error": "JSON object required"}), 400
    initialize_services()
    if db is None:
        return jsonify({"error": "database unavailable"}), 503
    from bot import web_discussion
    try:
        result = web_discussion.handle(
            db, civ_manager, user, payload,
            bot=_BOT_RUNTIME.get("bot"),
            loop=_BOT_RUNTIME.get("loop"))
    except web_discussion.WebDiscussionError as exc:
        return jsonify({"error": exc.message}), exc.status
    except Exception:
        logger.exception("web discussion failed")
        return jsonify({"error": "discussion failed — try again"}), 500
    response = jsonify(result)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route('/market')
def marketplace():
    """Player marketplace listings (read-only; trading in Discord).
    expire=False keeps GET side-effect free; 60s cache (quota)."""
    initialize_services()
    if db is None:
        return render_template('market.html', listings=[],
                               database_available=False)
    # Normalize types the template formats/slices, so a malformed
    # listing doc renders as zeros instead of 500ing the page.
    listings, available, notice = _cached_list("market", lambda: [
        {**l, "emoji": market_core.SELLABLE.get(
            _as_str(l.get("resource"), ""), "📦"),
         "resource": _as_str(l.get("resource"), "unknown"),
         "amount": _as_num(l.get("amount")),
         "price": _as_num(l.get("price")),
         "seller_name": _as_str(l.get("seller_name"), "Unknown"),
         "expires_at": _as_str(l.get("expires_at"), ""),
         "unit_price": _as_num(l.get("price"))
         / max(1, _as_num(l.get("amount"), 1))}
        for l in _dict_rows(market_core.list_active(db, expire=False))])
    return render_template('market.html', listings=listings,
                           database_available=available, notice=notice)


@app.route('/auctions')
def auctions_page():
    """Live auctions (read-only; bidding in Discord). settle=False
    keeps GET side-effect free; 60s cache (quota)."""
    initialize_services()
    if db is None:
        return render_template('auctions.html', auctions=[],
                               database_available=False)
    auctions, available, notice = _cached_list("auctions", lambda: [
        {**a, "emoji": market_core.SELLABLE.get(
            _as_str(a.get("resource"), ""), "📦"),
         "resource": _as_str(a.get("resource"), "unknown"),
         "amount": _as_num(a.get("amount")),
         "current_bid": _as_num(a.get("current_bid")),
         "starting_price": _as_num(a.get("starting_price")),
         "buyout_price": _as_num(a.get("buyout_price")),
         "seller_name": _as_str(a.get("seller_name"), "Unknown"),
         "high_bidder_name": _as_str(a.get("high_bidder_name")),
         "ends_at": _as_str(a.get("ends_at"), "")}
        for a in _dict_rows(auction_core.list_active(db, settle=False))])
    return render_template('auctions.html', auctions=auctions,
                           database_available=available, notice=notice)


@app.route('/api/ownership')
def api_ownership():
    """Ownership JSON: owners (legend) + province -> owner. No
    geometry. ?slim=1 is the /app poll shape (no flag data-URIs
    or duplicated fields, content version included); both
    shapes are 5s-cached and ETag/304-aware."""
    payload = _ownership_payload_cached()
    if request.args.get("slim") in ("1", "true", "yes"):
        payload = _slim_ownership(payload)
    return _etag_json(payload)


@app.route('/api/map/geometry')
def api_map_geometry():
    """Province geometry for /app, split out of the HTML so the
    browser/CDN caches it across loads (160KB JSON / ~64KB gzip
    was inlined into every /app response). Geometry only changes
    on deploy: day-long cache + ETag revalidation."""
    return _etag_json(
        {"countries": _map_countries(),
         "map_width": _MAP_W, "map_height": _MAP_H},
        cache_control="public, max-age=86400, stale-while-revalidate=604800")




@app.route('/map.png')
def map_png():
    """Current world map PNG (ownership), rendered with Pillow only.

    Cached by ownership hash for MAP_CACHE_TTL seconds; the cache stores
    PNG bytes so concurrent requests never share a BytesIO cursor.
    """
    from flask import request as _request
    from bot.map_render import normalize_map_mode
    mode = normalize_map_mode(_request.args.get("mode")) or "colors"
    try:
        ownership = _ownership()
        key = hashlib.md5(
            (json.dumps(ownership, sort_keys=True, default=str)
             + mode).encode()
        ).hexdigest()
        now = time.monotonic()
        with _MAP_LOCK:
            if _MAP_CACHE["key"] != key or _MAP_CACHE["png"] is None or now - _MAP_CACHE["ts"] >= CACHE_TTL:
                _MAP_CACHE.update(
                    key=key, png=render_map_png(ownership, mode=mode), ts=now)
            png = _MAP_CACHE["png"]
        response = make_response(
            send_file(BytesIO(png), mimetype='image/png')
        )
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return response
    except Exception:
        logger.exception("Failed to generate map.png")
        try:
            return send_file(BytesIO(render_map_png({})),
                             mimetype='image/png')
        except Exception:
            return ("map unavailable", 503)


@app.route('/api/leaderboard/<category>')
def api_leaderboard(category):
    """API endpoint for specific leaderboards"""
    try:
        valid_categories = ['power', 'population', 'military', 'resources', 'happiness']

        if category not in valid_categories:
            return jsonify({"error": "Invalid category"}), 400

        initialize_services()
        if db is None or civ_manager is None:
            return jsonify([])

        leaderboard = get_leaderboard_by_category(category, 20)
        return jsonify(leaderboard)
    except Exception as e:
        _log_db_error("api leaderboard", e)
        return jsonify([])


@app.route('/health')
def health_check():
    """Health for deployment monitoring. Always 200 (Render must not
    kill the service over quota); status/database/bot fields are
    honest: degraded + quota_exceeded while the breaker is open."""
    initialize_services()
    quota = _quota_open()
    if db is None:
        db_status = "disconnected"
    elif quota:
        db_status = "quota_exceeded"
    else:
        db_status = "connected"
    bot_connected = BOT_STATE.get("connected")
    bot_status = ("connected" if bot_connected else
                  "disconnected" if bot_connected is False else "unknown")
    degraded = db is None or quota or bot_connected is False
    return jsonify({
        "status": "degraded" if degraded else "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "warbot-dashboard",
        "database": db_status,
        "civilization_manager": "initialized" if civ_manager is not None
                                else "uninitialized",
        "bot": bot_status,
        "guilds": len(_servers()),
        "quota_breaker_open": quota,
        "quota_retry_after_seconds": _quota_retry_after(quota),
    }), 200


def _quota_retry_after(quota):
    try:
        breaker = _breaker()
        if quota and breaker:
            return round(_as_num(breaker.remaining_seconds()))
    except Exception:
        pass
    return 0


def get_dashboard_stats():
    """Dashboard statistics (5-min cache, single-flight, stale on
    quota/error — never re-query per hit, never fake-empty)."""
    now = time.monotonic()
    if (_STATS_CACHE["value"] is not None
            and now - _STATS_CACHE["ts"] < STATS_CACHE_TTL):
        return copy.deepcopy(_STATS_CACHE["value"])
    if _quota_open():
        return copy.deepcopy(_STATS_CACHE["value"]) \
            if _STATS_CACHE["value"] is not None else get_empty_stats()
    with _STATS_LOCK:
        now = time.monotonic()
        if (_STATS_CACHE["value"] is not None
                and now - _STATS_CACHE["ts"] < STATS_CACHE_TTL):
            return copy.deepcopy(_STATS_CACHE["value"])
        try:
            stats = _compute_dashboard_stats()
        except Exception as e:
            _log_db_error("dashboard stats", e)
            if _STATS_CACHE["value"] is not None:
                return copy.deepcopy(_STATS_CACHE["value"])
            return get_empty_stats()
        if stats.get("total_civilizations") or _STATS_CACHE["value"] is None:
            _STATS_CACHE.update(value=copy.deepcopy(stats), ts=now)
        return stats



def _compute_dashboard_stats(civilizations=None, wars=None,
                             alliance_count=None, raw_events=None):
    """Stats from shared fetches when given (homepage bundle), else
    fetch (stale civ snapshot; events capped at 200 reads — the 24h
    count saturates at 200 instead of streaming up to 1000 docs).
    Malformed docs/fields count as zero, never crash the page."""
    if db is None:
        initialize_services()
    if civilizations is None:
        civilizations = db.get_all_civilizations(max_stale_age=300)
    civilizations = _dict_rows(civilizations)
    if not civilizations:
        return get_empty_stats()
    total_population = sum(_nested(civ, "population", "citizens")
                           for civ in civilizations)
    total_resources = sum(
        sum(_as_num(v) for v in _as_dict(civ.get("resources")).values())
        for civ in civilizations)
    if wars is None:
        wars = db.get_wars(status="ongoing", resolve_names=False)
    wars = _dict_rows(wars)
    if alliance_count is None:
        alliance_count = sum(1 for _ in
                             db.client.collection("alliances").stream())
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)
    if raw_events is None:
        raw_events = db.get_recent_events(
            limit=200, resolve_names=False, since=yesterday.isoformat())
    recent_events = 0
    for ev in _dict_rows(raw_events):
        ts = ev.get("timestamp")
        if ts:
            try:
                if isinstance(ts, str):
                    ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                if not isinstance(ts, datetime):
                    continue
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                if ts >= yesterday:
                    recent_events += 1
            except Exception:
                pass
    happiness_values = [
        _nested(civ, "population", "happiness", None)
        for civ in civilizations]
    happiness_values = [h for h in happiness_values if h is not None]
    avg_happiness = sum(happiness_values) / len(happiness_values) \
        if happiness_values else 0
    ideology_count = {}
    for civ in civilizations:
        ideology = _as_str(civ.get("ideology"), "None")
        ideology_count[ideology] = ideology_count.get(ideology, 0) + 1
    return {
        "total_civilizations": len(civilizations),
        "total_population": total_population,
        "total_resources": total_resources,
        "active_wars": len(wars),
        "total_alliances": _as_num(alliance_count),
        "recent_events": recent_events,
        "average_happiness": round(avg_happiness, 1),
        "ideology_distribution": ideology_count
    }



def get_top_civilizations(limit=10, civilizations=None):
    """Get top civilizations by power score (malformed docs rank
    with zeroed fields instead of crashing the leaderboard)."""
    try:
        if db is None:
            initialize_services()
        if civilizations is None:
            civilizations = db.get_all_civilizations(max_stale_age=300)
        civilizations = _dict_rows(civilizations)
        if not civilizations:
            logger.info("No civilizations found for leaderboard")
            return []
        # Bulk power assembly (one prestige stream); per-civ
        # get_civilization_power cost 2 doc reads per civ here.
        try:
            powers = _as_dict(
                civ_manager.get_powers_for_civs(civilizations))
        except Exception:
            powers = {}
        civ_scores = []
        for civ in civilizations:
            power = powers.get(str(civ.get("user_id")), (0, 0))
            power_score = _as_num(
                power[0] if isinstance(power, (tuple, list)) and power
                else power)
            rank, rank_emoji = get_civilization_rank(power_score)
            happiness = _nested(civ, "population", "happiness")
            happiness_status, happiness_emoji = \
                get_happiness_status(happiness)
            username, display = resolve_username(civ)
            hyper = civ.get("hyper_items")
            civ_scores.append({
                "name": _as_str(civ.get("name"), "Unknown"),
                "user_id": civ.get("user_id"),
                "username": username,
                "discord_username": username,
                "discord_display_name": display,
                "power_score": power_score,
                "rank": rank,
                "rank_emoji": rank_emoji,
                "ideology": _as_str(civ.get("ideology"), "None"),
                "population": _nested(civ, "population", "citizens"),
                "happiness": happiness,
                "happiness_status": happiness_status,
                "happiness_emoji": happiness_emoji,
                "resources": _as_dict(civ.get("resources")),
                "military": _as_dict(civ.get("military")),
                "territory": _nested(civ, "territory", "land_size"),
                "last_active": _as_str(civ.get("last_active"), ""),
                "hyper_items": len(hyper) if isinstance(
                    hyper, (list, dict)) else 0
            })
        civ_scores.sort(key=lambda x: x["power_score"], reverse=True)
        return civ_scores[:limit]
    except Exception as e:
        _log_db_error("dashboard top civilizations", e)
        return []



def _format_events(events):
    formatted = []
    for event in _dict_rows(events):
        event_type = _as_str(event.get("event_type"), "")
        formatted.append({
            "title": _as_str(event.get("title"), "Event"),
            "description": _as_str(event.get("description"), ""),
            "event_type": event_type,
            "event_icon": get_event_icon(event_type),
            "civilization": _as_str(event.get("civ_name"), "Global"),
            "timestamp": event.get("timestamp")
            if isinstance(event.get("timestamp"), (str, int, float))
            else "",
            "time_ago": get_time_ago(parse_timestamp(
                event.get("timestamp"))),
            "effects": _as_dict(event.get("effects"))
        })
    return formatted



def get_recent_events(limit=20, civilizations=None):
    """Recent events formatted; author names from the civ snapshot."""
    try:
        if db is None:
            initialize_services()
        events = _dict_rows(db.get_recent_events(
            limit, resolve_names=False))
        if civilizations is None:
            civilizations = db.get_all_civilizations(max_stale_age=300)
        name_by_id = {str(c.get("user_id")): _as_str(c.get("name"))
                      for c in _dict_rows(civilizations)
                      if c.get("user_id")}
        for event in events:
            uid = event.get("user_id")
            event["civ_name"] = (name_by_id.get(str(uid)) or "Unknown") \
                if uid else "System"
        return _format_events(events)
    except Exception as e:
        _log_db_error("dashboard recent events", e)
        return []



def parse_timestamp(value):
    """Parse sqlite/iso timestamps safely (anything else: now)."""
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value.strip():
        return datetime.now()
    text = value.strip()
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        logger.warning("Unexpected timestamp format: %r", value)
        return datetime.now()



def _alliance_info_from(civilizations, wars, alliance_docs):
    name_by_id = {str(c.get("user_id")): _as_str(c.get("name"))
                  for c in _dict_rows(civilizations)
                  if c.get("user_id")}
    wars = _dict_rows(wars)
    alliances = []
    for data in _dict_rows(alliance_docs):
        members = [str(m) for m in _as_list(data.get("members"))]
        member_set = set(members)
        alliances.append({
            "name": _as_str(data.get("name"), "Unknown"),
            "leader_id": data.get("leader_id")
            if isinstance(data.get("leader_id"), (str, int)) else "",
            "member_count": len(members),
            "member_names": [name_by_id[m] for m in members
                             if name_by_id.get(m)],
            "created_at": _as_str(data.get("created_at"), ""),
            "active_wars": sum(
                1 for war in wars
                if str(war.get("attacker_id")) in member_set
                or str(war.get("defender_id")) in member_set),
        })
    return alliances


def get_alliance_info(civilizations=None):
    """Alliance information (quota errors log once, no traceback spam)."""
    try:
        if db is None:
            initialize_services()
        if civilizations is None:
            civilizations = db.get_all_civilizations(max_stale_age=300)
        wars = db.get_wars(status="ongoing", resolve_names=False)
        docs = [_as_dict(doc.to_dict()) for doc in
                db.client.collection("alliances").stream()]
        return _alliance_info_from(civilizations, wars, docs)
    except Exception as e:
        _log_db_error("dashboard alliance info", e)
        return []



def get_leaderboard_by_category(category, limit=20):
    """Get leaderboard for specific category (malformed fields
    rank as zero)."""
    try:
        if db is None:
            initialize_services()
        civilizations = _dict_rows(
            db.get_all_civilizations(max_stale_age=300))
        if not civilizations:
            logger.info("No civilizations found for leaderboard")
            return []
        powers = {}
        if category == "power":
            try:
                powers = _as_dict(
                    civ_manager.get_powers_for_civs(civilizations))
            except Exception:
                powers = {}
        leaderboard = []
        for civ in civilizations:
            entry = {
                "name": _as_str(civ.get("name"), "Unknown"),
                "user_id": civ.get("user_id"),
                "ideology": _as_str(civ.get("ideology"), "None")
            }
            if category == "power":
                power = powers.get(str(civ.get("user_id")), (0, 0))
                entry["value"] = _as_num(
                    power[0] if isinstance(power, (tuple, list))
                    and power else power)
                entry["display"] = format_number(entry["value"])
            elif category == "population":
                entry["value"] = _nested(civ, "population", "citizens")
                entry["display"] = format_number(entry["value"])
            elif category == "military":
                entry["value"] = (
                    _nested(civ, "military", "soldiers")
                    + _nested(civ, "military", "spies"))
                entry["display"] = format_number(entry["value"])
            elif category == "resources":
                entry["value"] = sum(
                    _as_num(v) for v in
                    _as_dict(civ.get("resources")).values())
                entry["display"] = format_number(entry["value"])
            elif category == "happiness":
                entry["value"] = _nested(civ, "population", "happiness")
                entry["display"] = f"{entry['value']}%"
            else:
                continue
            leaderboard.append(entry)
        leaderboard.sort(key=lambda x: x["value"], reverse=True)
        return leaderboard[:limit]
    except Exception as e:
        _log_db_error("dashboard leaderboard", e)
        return []



def get_time_ago(timestamp):
    """Get human-readable time ago string ("Unknown" when the
    stored value is not a timestamp at all)."""
    now = datetime.now(timezone.utc)
    if isinstance(timestamp, str):
        try:
            timestamp = datetime.fromisoformat(
                timestamp.replace("Z", "+00:00"))
        except Exception:
            return "Unknown"
    if not isinstance(timestamp, datetime):
        return "Unknown"
    if timestamp.tzinfo is None:  # legacy naive-UTC stored strings
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    diff = now - timestamp
    if diff.days > 0:
        return f"{diff.days} day{'s' if diff.days > 1 else ''} ago"
    elif diff.seconds >= 3600:
        hours = diff.seconds // 3600
        return f"{hours} hour{'s' if hours > 1 else ''} ago"
    elif diff.seconds >= 60:
        minutes = diff.seconds // 60
        return f"{minutes} minute{'s' if minutes > 1 else ''} ago"
    else:
        return "Just now"


def get_event_icon(event_type):
    """Get appropriate icon for event type"""
    event_icons = {
        "war_declaration": "⚔️",
        "victory": "🏆",
        "defeat": "💔",
        "alliance": "🤝",
        "trade": "💰",
        "nuclear_attack": "☢️",
        "random_event": "🎲",
        "global_event": "🌍",
        "store_purchase": "🏪",
        "black_market": "🕴️",
        "diplomacy": "📜",
        "resource_transfer": "📦",
        "obliteration": "💥",
        "siege": "🏰",
        "espionage": "🕵️"
    }

    return event_icons.get(event_type, "📰") \
        if isinstance(event_type, str) else "📰"


def get_empty_stats():
    """Return empty statistics for when no data is available"""
    return {
        "total_civilizations": 0,
        "total_population": 0,
        "total_resources": 0,
        "active_wars": 0,
        "total_alliances": 0,
        "recent_events": 0,
        "average_happiness": 0,
        "ideology_distribution": {}
    }


# ---- wars / alliance wars / logs / updates -------------------------
# Read-only views over wars + alliance_wars + province_campaigns +
# events. Live war viewing is plain 10s JS polling of
# /api/wars/<id> (no websockets: the dashboard is a sync Flask app
# behind a tunnel, and a 10s bundle cache below means any number of
# pollers costs at most one DB scan per 10s). Power is displayed
# exactly as the game computes it (power_score as-is, commas only);
# rank always comes from bot.utils.get_civilization_rank, so a
# power rescale in bot core needs no website change.

WARS_CACHE_TTL = 10  # seconds; matches the detail-page poll rate
_WARS_CACHE = {"value": None, "ts": 0.0, "db_id": None}
_WARS_LOCK = threading.Lock()
_WARS_CAP = 200      # wars listed/returned at most
_LOGS_CAP = 200      # log entries returned at most


def _ts_str(value):
    """Timestamp -> ISO string ('' when unknown). Accepts ISO
    strings, datetimes and epoch seconds (campaign history)."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return datetime.fromtimestamp(
                value, tz=timezone.utc).isoformat()
        except (OverflowError, OSError, ValueError):
            return ""
    return value.strip() if isinstance(value, str) else ""


def _ts_display(value):
    text = _ts_str(value)
    return text[:16].replace("T", " ") if text else "—"


def _stream_docs(name, cap=1000):
    """(docs, ok): collection docs as dicts with id, capped.
    ( [], False ) on any DB error — callers render an honest
    unavailable state instead of a 500."""
    if db is None:
        return [], False
    try:
        docs = []
        for doc in db.client.collection(name).stream():
            data = _as_dict(doc.to_dict())
            data["id"] = str(doc.id)
            docs.append(data)
            if len(docs) >= cap:
                break
        return docs, True
    except Exception as e:
        _log_db_error(f"{name} lookup", e)
        return [], False


def _war_context():
    """Civ snapshot + power scores shared by every war summary.
    One bulk civ read + one bulk power assembly (prestige stream);
    each part degrades to empty on error."""
    civs, by_id, powers = [], {}, {}
    try:
        # 15s stale cap (was 120s): live-war forces/win chances and
        # preview_version must move when armies change, not lag
        # two minutes behind the battle that changed them. The
        # wars bundle itself is cached, so this streams at most
        # once per bundle rebuild while someone is watching.
        civs = _dict_rows(db.get_all_civilizations(max_stale_age=15))
    except Exception as e:
        _log_db_error("wars civ lookup", e)
    province_counts = {}
    try:
        for _prov, info in _as_dict(
                db.get_all_territories(max_stale_age=15)).items():
            owner = str(_as_dict(info).get("owner_id") or "")
            if owner:
                province_counts[owner] = \
                    province_counts.get(owner, 0) + 1
    except Exception as e:
        _log_db_error("wars territories lookup", e)
    for civ in civs:
        uid = civ.get("user_id") or civ.get("id")
        if uid:
            by_id[str(uid)] = civ
    if civ_manager is not None and civs:
        try:
            powers = _as_dict(civ_manager.get_powers_for_civs(civs))
        except Exception:
            powers = {}
    return {"civs": civs, "by_id": by_id, "powers": powers,
            "province_counts": province_counts}


def _participant(uid, ctx, fallback_name=None):
    """One belligerent for display: name resolved from the civ
    snapshot, power_score as-is with commas, rank via
    get_civilization_rank. Unknown/rebel ids degrade gracefully."""
    uid = str(uid or "")
    civ = _as_dict(ctx["by_id"].get(uid))
    name = (_as_str(civ.get("name")) or _as_str(fallback_name)
            or ("Rebels" if uid.startswith("rebels:") else "Unknown"))
    power = ctx["powers"].get(uid)
    if isinstance(power, (tuple, list)):
        power = power[0] if power else 0
    power_score = _as_num(power, None)
    if power_score is None:  # no bulk power: stored field, as-is
        power_score = _as_num(civ.get("power_score"))
    try:
        rank, rank_emoji = get_civilization_rank(power_score)
    except Exception:
        rank, rank_emoji = "Unknown", ""
    username, _display = resolve_username(civ or {"user_id": uid})
    return {
        "id": uid,
        "name": name,
        "slug": _slugify_name(civ.get("name")) or None,
        "username": username,
        "power_score": power_score,
        "power_display": f"{int(power_score):,}",
        "rank": rank,
        "rank_emoji": rank_emoji,
        "gold": int(_nested(civ, "resources", "gold")),
        "soldiers": int(_nested(civ, "military", "soldiers")),
        "province_count": int(
            (ctx.get("province_counts") or {}).get(uid)
            or len(_as_list(civ.get("owned_territories")))),
        "navy_ships": int(_as_num(civ.get("navy_ships"))),
        "planes": int(_as_num(civ.get("planes"))),
    }


def _score_parts(war):
    """Normalised war_score dict. Legacy numeric war_score (or a
    missing one) yields empty points — never invent a score."""
    raw = _as_dict(_as_dict(war).get("war_score"))

    def _by_uid(field):
        return {str(k): int(_as_num(v))
                for k, v in _as_dict(raw.get(field)).items()}

    return {
        "points": _by_uid("points"),
        "battles": int(_as_num(raw.get("battles"))),
        "losses_inflicted": _by_uid("losses_inflicted"),
        "territories_taken": _by_uid("territories_taken"),
        "last_battle": _as_dict(raw.get("last_battle")) or None,
        "battles_log": _dict_rows(raw.get("battles_log")),
        "updated_at": _ts_str(raw.get("updated_at")),
    }


def _pact_field(aw, stamp, side, *keys):
    """First usable pact name/members across the alliance_wars doc
    shapes (attacker_pact_name / attacker_pact / attacker{name,
    members}) and the war doc's alliance_war stamp."""
    for source in (aw, stamp):
        source = _as_dict(source)
        for key in keys:
            value = source.get(key)
            if isinstance(value, str) and value:
                return value
            if isinstance(value, dict) and _as_str(value.get("name")):
                return value["name"]
    nested = _as_dict(_as_dict(aw).get(side))
    return _as_str(nested.get("name"))


def _member_ids(aw, side):
    aw = _as_dict(aw)
    for key in (f"{side}_members", f"{side}_member_ids"):
        ids = [str(m) for m in _as_list(aw.get(key))
               if isinstance(m, (str, int))]
        if ids:
            return ids
    nested = _as_dict(aw.get(side))
    return [str(m) for m in _as_list(nested.get("members"))
            if isinstance(m, (str, int))]


def _war_summary(war, ctx, aw=None):
    """JSON-able war row: participants, shared score, alliance
    sides, declared/ended. Alliance side points sum every member's
    war_score points (the shared score bar); plain wars use the
    two principals."""
    war = _as_dict(war)
    aw = _as_dict(aw)
    stamp = _as_dict(war.get("alliance_war"))
    score = _score_parts(war)
    attacker = _participant(war.get("attacker_id"), ctx,
                            war.get("attacker_name"))
    defender = _participant(war.get("defender_id"), ctx,
                            war.get("defender_name"))
    atk_pact = _pact_field(aw, stamp, "attacker",
                           "attacker_pact_name", "attacker_pact")
    def_pact = _pact_field(aw, stamp, "defender",
                           "defender_pact_name", "defender_pact")
    atk_members = _member_ids(aw, "attacker")
    def_members = _member_ids(aw, "defender")
    is_alliance = bool(aw or stamp or atk_pact or def_pact)

    def _side_points(member_ids, principal_id):
        ids = member_ids or [str(principal_id or "")]
        return sum(score["points"].get(uid, 0) for uid in ids)

    def _side_total(field, member_ids, principal_id):
        ids = member_ids or [str(principal_id or "")]
        return sum(score[field].get(uid, 0) for uid in ids)

    atk_points = _side_points(atk_members, war.get("attacker_id"))
    def_points = _side_points(def_members, war.get("defender_id"))
    total_points = atk_points + def_points
    status = ("ongoing" if _as_str(war.get("result"), "ongoing")
              == "ongoing" and _as_str(aw.get("status"), "ongoing")
              == "ongoing" else "ended")
    war_id = str(war.get("id") or aw.get("war_id") or aw.get("id")
                 or "")
    name = _as_str(war.get("war_name")) or (
        f"{atk_pact} vs {def_pact}" if atk_pact and def_pact
        else f"{attacker['name']} vs {defender['name']}")
    declared = _ts_str(war.get("declared_at")
                       or aw.get("declared_at"))
    ended = _ts_str(war.get("ended_at") or aw.get("ended_at"))
    last_battle = score["last_battle"] or {}
    return {
        "id": war_id,
        "name": name,
        "status": status,
        "result": _as_str(war.get("result"), status),
        "is_alliance_war": is_alliance,
        "attacker": attacker,
        "defender": defender,
        "alliance": {
            "attacker_pact": atk_pact,
            "defender_pact": def_pact,
            "attacker_members": [_participant(m, ctx)
                                 for m in atk_members],
            "defender_members": [_participant(m, ctx)
                                 for m in def_members],
        } if is_alliance else None,
        "score": {
            "attacker_points": atk_points,
            "defender_points": def_points,
            "attacker_pct": (round(100 * atk_points / total_points, 1)
                             if total_points else 50.0),
            "battles": score["battles"] or len(score["battles_log"]),
            "attacker_losses_inflicted": _side_total(
                "losses_inflicted", atk_members,
                war.get("attacker_id")),
            "defender_losses_inflicted": _side_total(
                "losses_inflicted", def_members,
                war.get("defender_id")),
            "attacker_territories_taken": _side_total(
                "territories_taken", atk_members,
                war.get("attacker_id")),
            "defender_territories_taken": _side_total(
                "territories_taken", def_members,
                war.get("defender_id")),
            "last_battle_at": _ts_str(last_battle.get("at")),
        },
        "declared_at": declared,
        "declared_display": _ts_display(declared),
        "ended_at": ended,
        "ended_display": _ts_display(ended) if ended else None,
        "url": f"/wars/{war_id}",
    }


def _build_wars_bundle():
    """Everything wars/logs pages need, one pass: war summaries
    (alliance docs merged in; an alliance war whose principal war
    doc is gone still gets a row), raw docs for detail/logs,
    province campaigns and recent events."""
    ctx = _war_context()
    war_docs, wars_ok = _stream_docs("wars")
    aw_docs, _aw_ok = _stream_docs("alliance_wars")
    campaigns, _camp_ok = _stream_docs("province_campaigns")
    ai_agents, _ai_ok = _stream_docs("ai_agents")
    ai_agent_log, _ailog_ok = _stream_docs("ai_agent_log", cap=300)
    try:
        events = _dict_rows(db.get_recent_events(
            100, resolve_names=False))
    except Exception as e:
        _log_db_error("wars events lookup", e)
        events = []
    aw_by_war = {}
    for aw in aw_docs:
        key = str(aw.get("war_id") or aw.get("id") or "")
        if key:
            aw_by_war[key] = aw
    summaries, seen = [], set()
    for war in war_docs:
        war_id = str(war.get("id") or "")
        seen.add(war_id)
        summaries.append(_war_summary(war, ctx, aw_by_war.get(war_id)))
    for war_id, aw in aw_by_war.items():
        if war_id in seen:
            continue
        # Principal war doc missing (wiped/legacy): row from the
        # alliance doc alone so the alliance war still shows.
        pseudo = {
            "id": war_id,
            "attacker_id": aw.get("attacker_leader_id")
            or _as_dict(aw.get("attacker")).get("leader_id"),
            "defender_id": aw.get("defender_leader_id")
            or _as_dict(aw.get("defender")).get("leader_id"),
            "result": _as_str(aw.get("status"), "ongoing"),
            "declared_at": aw.get("declared_at"),
            "ended_at": aw.get("ended_at"),
        }
        summaries.append(_war_summary(pseudo, ctx, aw))
    # Ongoing first, then newest declared.
    summaries.sort(key=lambda w: (w["status"] != "ongoing",
                                  _neg_ts(w["declared_at"])))
    return {
        "wars": summaries[:_WARS_CAP],
        "raw_wars": {str(w.get("id")): w for w in war_docs},
        "aw_by_war": aw_by_war,
        "campaigns": campaigns,
        "ai_agents": ai_agents,
        "ai_agent_log": ai_agent_log,
        "events": events,
        "ctx": ctx,
        "available": wars_ok,
    }


def _neg_ts(text):
    """Sort key: newest ISO timestamp first (empty last)."""
    return tuple(-ord(c) for c in (text or "")) or (0,)


def _wars_bundle():
    """(bundle, notice). 10s single-flight cache keyed by DB
    identity; stale served on quota/error, honest empty bundle
    (available=False) when the DB is down. Deep-copied so callers
    can filter/mutate freely."""
    initialize_services()
    empty = {"wars": [], "raw_wars": {}, "aw_by_war": {},
             "campaigns": [], "ai_agents": [], "ai_agent_log": [],
             "events": [],
             "ctx": {"civs": [], "by_id": {}, "powers": {},
                    "province_counts": {}},
             "available": False}
    if db is None:
        return empty, "Database unavailable — wars will appear " \
                      "once the database reconnects."
    now = time.monotonic()
    cached = _WARS_CACHE["value"]
    fresh = (cached is not None and _WARS_CACHE["db_id"] == id(db)
             and now - _WARS_CACHE["ts"] < WARS_CACHE_TTL)
    if fresh:
        return copy.deepcopy(cached), (QUOTA_NOTICE
                                        if _quota_open() else None)
    if _quota_open():
        if cached is not None and _WARS_CACHE["db_id"] == id(db):
            return copy.deepcopy(cached), QUOTA_NOTICE
        return empty, QUOTA_NOTICE
    with _WARS_LOCK:
        cached = _WARS_CACHE["value"]
        if (cached is not None and _WARS_CACHE["db_id"] == id(db)
                and time.monotonic() - _WARS_CACHE["ts"]
                < WARS_CACHE_TTL):
            return copy.deepcopy(cached), None
        try:
            bundle = _build_wars_bundle()
        except Exception as e:
            quota = _log_db_error("wars bundle", e)
            if cached is not None and _WARS_CACHE["db_id"] == id(db):
                return copy.deepcopy(cached), (QUOTA_NOTICE
                                                if quota else None)
            return empty, (QUOTA_NOTICE if quota else
                           "Wars temporarily unavailable.")
        _WARS_CACHE.update(value=copy.deepcopy(bundle),
                           ts=time.monotonic(), db_id=id(db))
        notice = None if bundle["available"] else \
            "Database unavailable — wars will appear once the " \
            "database reconnects."
        return bundle, notice


def _war_search_text(war):
    parts = [war["name"], war["id"], war["result"],
             war["attacker"]["name"], war["defender"]["name"]]
    alliance = war.get("alliance") or {}
    parts += [alliance.get("attacker_pact") or "",
              alliance.get("defender_pact") or ""]
    for side in ("attacker_members", "defender_members"):
        parts += [m["name"] for m in alliance.get(side) or []]
    return " ".join(parts).casefold()


def _filter_wars(wars, status="all", alliance_only=False, q=""):
    status = status if status in ("ongoing", "ended") else "all"
    q = (q or "").strip().casefold()
    out = []
    for war in wars:
        if status != "all" and war["status"] != status:
            continue
        if alliance_only and not war["is_alliance_war"]:
            continue
        if q and q not in _war_search_text(war):
            continue
        out.append(war)
    return out


def _battle_text(entry, ctx):
    """Human one-liner for a battles_log / last_battle entry."""
    atk = (_as_str(entry.get("attacker_name"))
           or _participant(entry.get("attacker_id"), ctx)["name"])
    dfn = (_as_str(entry.get("defender_name"))
           or _participant(entry.get("defender_id"), ctx)["name"])
    outcome = _as_str(entry.get("outcome"), "")
    if outcome == "attacker":
        verdict = f"{atk} won"
    elif outcome == "defender":
        verdict = f"{dfn} won"
    elif outcome:
        verdict = outcome
    else:
        verdict = "battle"
    bits = [f"⚔️ {atk} vs {dfn} — {verdict}"]
    place = _as_str(entry.get("province_captured")) \
        or _as_str(entry.get("territory"))
    if place:
        bits.append(f"📍 {place}")
    kind = _as_str(entry.get("battle_kind")) \
        or _as_str(entry.get("tactic"))
    if kind:
        bits.append(kind)
    a_loss = int(_as_num(entry.get("attacker_losses")))
    d_loss = int(_as_num(entry.get("defender_losses")))
    if a_loss or d_loss:
        bits.append(f"losses {a_loss:,}–{d_loss:,}")
    spoils = _as_dict(entry.get("spoils"))
    gold = int(_as_num(spoils.get("gold")))
    if gold:
        bits.append(f"💰 {gold:,} gold spoils")
    return " · ".join(bits)


def _alliance_log_entries(aw):
    """alliance_wars log[]/events[]/history[] (dicts or strings)
    normalised to timeline entries; [] when the doc has none."""
    aw = _as_dict(aw)
    raw = []
    for key in ("log", "events", "history"):
        raw = _as_list(aw.get(key))
        if raw:
            break
    entries = []
    for item in raw:
        if isinstance(item, str) and item.strip():
            entries.append({"at": "", "type": "alliance",
                            "text": item.strip()})
        elif isinstance(item, dict):
            text = (_as_str(item.get("text"))
                    or _as_str(item.get("message"))
                    or _as_str(item.get("description"))
                    or _as_str(item.get("title")))
            if not text:
                continue
            entries.append({
                "at": _ts_str(item.get("at") or item.get("ts")
                              or item.get("timestamp")
                              or item.get("created_at")),
                "type": _as_str(item.get("type"), "alliance"),
                "text": text,
            })
    return entries


def _war_timeline(war, summary, aw, ctx):
    """Battle log + alliance log + declared/ended markers,
    newest first. last_battle is included only when it is not
    already the tail of battles_log."""
    score = _score_parts(war)
    entries = []
    seen = set()
    battles = list(score["battles_log"])
    last = score["last_battle"]
    if last:
        key = (_ts_str(last.get("at")),
               str(last.get("attacker_id") or ""))
        logged = {(_ts_str(b.get("at")),
                   str(b.get("attacker_id") or ""))
                  for b in battles}
        if key not in logged:
            battles.append(last)
    for battle in battles:
        at = _ts_str(battle.get("at") or battle.get("ts")
                     or battle.get("timestamp"))
        text = _battle_text(battle, ctx)
        if (at, text) in seen:
            continue
        seen.add((at, text))
        entries.append({"at": at, "type": "battle", "text": text,
                        "outcome": _as_str(battle.get("outcome"))})
    for entry in _alliance_log_entries(aw):
        if (entry["at"], entry["text"]) in seen:
            continue
        seen.add((entry["at"], entry["text"]))
        entries.append({**entry, "outcome": None})
    if summary["declared_at"]:
        entries.append({
            "at": summary["declared_at"], "type": "declared",
            "text": f"📜 War declared: {summary['name']}",
            "outcome": None})
    if summary["status"] == "ended" and summary["ended_at"]:
        entries.append({
            "at": summary["ended_at"], "type": "ended",
            "text": f"🏳️ War ended ({summary['result']}): "
                    f"{summary['score']['attacker_points']}–"
                    f"{summary['score']['defender_points']} after "
                    f"{summary['score']['battles']} battle"
                    f"{'' if summary['score']['battles'] == 1 else 's'}",
            "outcome": None})
    entries.sort(key=lambda e: _neg_ts(e["at"]))
    for entry in entries:
        entry["at_display"] = _ts_display(entry["at"]) \
            if entry["at"] else "—"
        entry["time_ago"] = get_time_ago(entry["at"]) \
            if entry["at"] else ""
    return entries


def _war_campaigns(bundle, participant_ids):
    """Province capture meters touching this war's participants."""
    out = []
    ctx = bundle["ctx"]
    for camp in bundle["campaigns"]:
        atk_id = str(camp.get("attacker_id") or "")
        def_id = str(camp.get("defender_id") or "")
        if not ({atk_id, def_id} & participant_ids):
            continue
        progress = _as_num(camp.get("progress"),
                           _as_num(camp.get("meter")))
        progress = max(0.0, min(100.0, float(progress)))
        history = _dict_rows(camp.get("history"))
        out.append({
            "province": _as_str(camp.get("province"), "Unknown"),
            "operation": _as_str(camp.get("operation")),
            "attacker": _participant(atk_id, ctx)["name"],
            "defender": _participant(def_id, ctx)["name"],
            "progress": progress,
            "progress_display": f"{progress:.0f}%",
            "wins": int(_as_num(camp.get("wins"))),
            "losses": int(_as_num(camp.get("losses"))),
            "captured": bool(camp.get("captured"))
            or progress >= 100,
            "last_story": _as_str(history[-1].get("story"))
            if history else None,
            "history": [{
                "ts": _as_num(h.get("ts")),
                "before": _as_num(h.get("before")),
                "after": _as_num(h.get("after")),
                "won": bool(h.get("won")),
                "story": _as_str(h.get("story")),
            } for h in history[-30:]],
        })
    out.sort(key=lambda c: -c["progress"])
    return out[:20]


def _war_detail(bundle, war_id):
    """Full live-view payload for one war, or None if unknown."""
    summary = next((w for w in bundle["wars"]
                    if w["id"] == str(war_id)), None)
    if summary is None:
        return None
    raw = _as_dict(bundle["raw_wars"].get(str(war_id)))
    aw = bundle["aw_by_war"].get(str(war_id))
    ctx = bundle["ctx"]
    alliance = summary.get("alliance") or {}
    atk_side = alliance.get("attacker_members") \
        or [summary["attacker"]]
    def_side = alliance.get("defender_members") \
        or [summary["defender"]]
    participant_ids = {p["id"] for p in atk_side + def_side}
    participant_ids |= {summary["attacker"]["id"],
                        summary["defender"]["id"]}
    timeline = _war_timeline(raw, summary, aw, ctx)
    # Economy / headline ticker: only facts the data actually has.
    ticker = []
    for person in atk_side + def_side:
        ticker.append(
            f"{person['rank_emoji']} {person['name']} — power "
            f"{person['power_display']} ({person['rank']}) · "
            f"💰 {person['gold']:,} gold · "
            f"🪖 {person['soldiers']:,} soldiers")
    for event in bundle["events"]:
        if str(event.get("user_id") or "") in participant_ids:
            title = _as_str(event.get("title")) \
                or _as_str(event.get("description"))
            if title:
                ticker.append(f"📰 {title}")
        if len(ticker) >= 10:
            break
    ended_summary = None
    if summary["status"] == "ended":
        score = summary["score"]
        if score["attacker_points"] > score["defender_points"]:
            leader = (alliance.get("attacker_pact")
                      or summary["attacker"]["name"])
        elif score["defender_points"] > score["attacker_points"]:
            leader = (alliance.get("defender_pact")
                      or summary["defender"]["name"])
        else:
            leader = None
        ended_summary = (
            f"This war has ended ({summary['result']}). Final "
            f"score {score['attacker_points']}–"
            f"{score['defender_points']} over {score['battles']} "
            f"battle{'' if score['battles'] == 1 else 's'}"
            + (f", {leader} ahead on points." if leader
               else ", honours even on points."))
    # Win chances for BOTH sides from score + forces + provinces
    # (shared formula with the GIF renderer, so page and video
    # agree). Ongoing wars are never 0/100: either side can win.
    from bot.war_preview import win_chances_from
    _points = [summary["score"]["attacker_points"],
               summary["score"]["defender_points"]]
    _forces = [sum(p["soldiers"] + p.get("navy_ships", 0) * 250
                   + p.get("planes", 0) * 150 for p in side)
               for side in (atk_side, def_side)]
    _provinces = [sum(p.get("province_count", 0) for p in side)
                  for side in (atk_side, def_side)]
    _chances = win_chances_from(_points, _forces, _provinces)
    if summary["status"] == "ended":
        _result = str(summary["result"] or "").lower()
        if any(tok in _result for tok in
               ("peace", "draw", "stalemate", "white")):
            _chances = [50.0, 50.0]
        elif _result.startswith("attacker"):
            _chances = [100.0, 0.0]
        elif _result.startswith("defender"):
            _chances = [0.0, 100.0]
    detail = {
        **summary,
        "live": summary["status"] == "ongoing",
        "poll_seconds": 5,
        "win_chances": {"attacker": _chances[0],
                        "defender": _chances[1]},
        "map_url": "/map",
        "sides": {
            "attacker": {
                "label": alliance.get("attacker_pact")
                or summary["attacker"]["name"],
                "participants": atk_side,
                "points": summary["score"]["attacker_points"],
                "win_chance": _chances[0],
                "forces": _forces[0],
                "province_count": _provinces[0],
            },
            "defender": {
                "label": alliance.get("defender_pact")
                or summary["defender"]["name"],
                "participants": def_side,
                "points": summary["score"]["defender_points"],
                "win_chance": _chances[1],
                "forces": _forces[1],
                "province_count": _provinces[1],
            },
        },
        "timeline": timeline,
        "campaigns": _war_campaigns(bundle, participant_ids),
        "preview_gif_url": f"/api/wars/{war_id}/preview.gif",
        "preview_poster_url": f"/api/wars/{war_id}/preview.jpg",
        "live_url": f"/wars/{war_id}/live",
        "ticker": ticker[:10],
        "ended_summary": ended_summary,
    }
    detail["frames"] = _war_frames(detail)
    # preview_version is a content hash of EVERYTHING the GIF
    # shows. The old battles-points-campaign-sum string did not
    # move when forces/provinces changed, when a battle landed in
    # battles_log without changing points, or when campaign
    # progress moved between provinces (same sum) — so the
    # template never swapped the video and live looked frozen.
    _score = _score_parts(raw)
    _version_payload = {
        "war_id": str(war_id), "status": summary["status"],
        "result": summary["result"], "name": summary["name"],
        "score": detail["score"], "win_chances": detail["win_chances"],
        "battles_log": _score["battles_log"],
        "last_battle": _score["last_battle"],
        "points_by_uid": _score["points"],
        "losses_by_uid": _score["losses_inflicted"],
        "territories_by_uid": _score["territories_taken"],
        "participants": [[
            {k: person.get(k) for k in (
                "id", "name", "soldiers", "province_count",
                "navy_ships", "planes", "power_score")}
            for person in side] for side in (atk_side, def_side)],
        "campaigns": [[c["province"], c["progress"], c["wins"],
                       c["losses"], c["captured"], c["operation"],
                       len(c.get("history") or [])]
                      for c in detail["campaigns"]],
    }
    detail["preview_version"] = "live2-" + hashlib.md5(json.dumps(
        _version_payload, sort_keys=True,
        default=str).encode()).hexdigest()[:16]
    return detail


def _war_frames(detail):
    """Replay frames for the livestream player scrubber.

    Built from real campaign history (each offensive's before/after
    meter + story) when present; otherwise a labelled simulated
    front interpolated from current meters. attacker_pct is the
    mean campaign progress (or score share with no campaigns)."""
    camps = detail.get("campaigns") or []
    events = []
    for camp in camps:
        for h in camp.get("history") or []:
            events.append((h["ts"], camp["province"], h))
    frames = []
    if events:
        events.sort(key=lambda e: e[0])
        state = {c["province"]: 0.0 for c in camps}
        frames.append({"label": "Declaration", "text": "The war begins.",
                       "attacker_pct": 50.0, "simulated": False,
                       "campaigns": [{"province": k, "progress": v}
                                     for k, v in state.items()]})
        for _ts, province, h in events:
            state[province] = max(0.0, min(100.0, h["after"]))
            mean = sum(state.values()) / max(1, len(state))
            frames.append({
                "label": province,
                "text": h.get("story") or
                        f"{province} meter moves to {h['after']:.0f}%.",
                "attacker_pct": round(mean, 1), "simulated": False,
                "campaigns": [{"province": k, "progress": v}
                              for k, v in state.items()]})
    else:
        # No recorded offensives: interpolate current meters in
        # stages, clearly labelled simulated in the player.
        for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
            snap = [{"province": c["province"],
                     "progress": round(c["progress"] * frac, 1)}
                    for c in camps]
            mean = (sum(x["progress"] for x in snap) / len(snap)
                    if snap else detail["score"]["attacker_pct"])
            frames.append({
                "label": f"Front {int(frac * 100)}%",
                "text": "Simulated front from current capture "
                        "meters (no recorded offensives yet).",
                "attacker_pct": round(mean, 1), "simulated": True,
                "campaigns": snap})
    frames.append({
        "label": "Now" if detail.get("live") else "Final",
        "text": (detail.get("timeline") or [{}])[0].get("text")
                or "Current state of the war.",
        "attacker_pct": detail["score"]["attacker_pct"],
        "simulated": not events,
        "campaigns": [{"province": c["province"],
                       "progress": c["progress"]} for c in camps]})
    return frames[-60:]


_PREVIEW_CACHE = {}
_PREVIEW_LOCK = threading.Lock()
# Bump when the renderer changes what a given war state looks
# like, so a cached predetermined-sweep GIF can never be served
# for the same data hash after the live-war fix.
_PREVIEW_RENDERER_VERSION = "live2"


def _preview_cached(version, render):
    with _PREVIEW_LOCK:
        cached = _PREVIEW_CACHE.pop(version, None)
        if cached is not None:
            _PREVIEW_CACHE[version] = cached  # LRU touch
            return cached
    rendered = render()
    with _PREVIEW_LOCK:
        while len(_PREVIEW_CACHE) >= 8:
            _PREVIEW_CACHE.pop(next(iter(_PREVIEW_CACHE)), None)
        _PREVIEW_CACHE[version] = rendered
    return rendered


def _war_preview_gif(bundle, war_id):
    """Looping war-preview GIF bytes via bot.war_preview (the same
    Pillow renderer as .warpreview: real-border frontline, flag
    markers, troop counters), cached by a hash of the full
    assembled data (battles_log, score, forces, provinces, flags)
    so any state change re-renders and unchanged wars serve
    instantly. Returns (gif_bytes, version) or (None, None)."""
    raw = bundle["raw_wars"].get(str(war_id))
    if raw is None or db is None:
        return None, None
    from bot import war_preview
    data = war_preview.assemble_preview_data(db, dict(raw))
    version = f"{_PREVIEW_RENDERER_VERSION}-web60-" + hashlib.md5(
        json.dumps(data, sort_keys=True,
                   default=str).encode()).hexdigest()[:16]
    gif = _preview_cached(
        version, lambda: war_preview.render_war_preview_gif(
            data, frames=60, max_width=420))
    return gif, version


def _war_preview_poster(bundle, war_id):
    """Static map JPEG shown instantly while the GIF renders/loads
    (the GIF alone left a black stage for tens of seconds)."""
    raw = bundle["raw_wars"].get(str(war_id))
    if raw is None or db is None:
        return None, None
    from bot import war_preview
    data = war_preview.assemble_preview_data(db, dict(raw))
    version = f"{_PREVIEW_RENDERER_VERSION}-poster-" + hashlib.md5(
        json.dumps(data, sort_keys=True,
                   default=str).encode()).hexdigest()[:16]
    poster = _preview_cached(
        version, lambda: war_preview.render_war_preview_poster(data))
    return poster, version


def _log_entries(bundle):
    """Combined war log: every war's battles, alliance-war log
    entries and recent world events, newest first, capped.
    Entry type is battle/alliance/<event_type>; category groups
    event types under 'event' for filtering."""
    ctx = bundle["ctx"]
    entries = []
    for summary in bundle["wars"]:
        raw = _as_dict(bundle["raw_wars"].get(summary["id"]))
        score = _score_parts(raw)
        battles = list(score["battles_log"])
        last = score["last_battle"]
        if last:
            key = (_ts_str(last.get("at")),
                   str(last.get("attacker_id") or ""))
            if key not in {(_ts_str(b.get("at")),
                            str(b.get("attacker_id") or ""))
                           for b in battles}:
                battles.append(last)
        for battle in battles:
            entries.append({
                "type": "battle", "category": "battle",
                "at": _ts_str(battle.get("at")
                              or battle.get("timestamp")),
                "text": _battle_text(battle, ctx),
                "war_id": summary["id"], "war_name": summary["name"],
                "url": summary["url"],
            })
        for entry in _alliance_log_entries(
                bundle["aw_by_war"].get(summary["id"])):
            entries.append({
                "type": entry["type"], "category": "alliance",
                "at": entry["at"], "text": entry["text"],
                "war_id": summary["id"], "war_name": summary["name"],
                "url": summary["url"],
            })
    name_by_id = {uid: _as_str(c.get("name"))
                  for uid, c in ctx["by_id"].items()}
    for event in bundle["events"]:
        event_type = _as_str(event.get("event_type"), "event")
        title = _as_str(event.get("title"), "Event")
        description = _as_str(event.get("description"), "")
        uid = str(event.get("user_id") or "")
        civ_name = name_by_id.get(uid) if uid else None
        text = f"{get_event_icon(event_type)} {title}"
        if civ_name:
            text += f" — {civ_name}"
        if description and description != title:
            text += f": {description}"
        war_id = _as_str(event.get("war_id"))
        entries.append({
            "type": event_type, "category": "event",
            "at": _ts_str(event.get("timestamp")
                          or event.get("created_at")),
            "text": text,
            "war_id": war_id,
            "war_name": None,
            "url": f"/wars/{war_id}" if war_id else None,
        })
    agent_names = {}
    for raw_agent in bundle.get("ai_agents") or []:
        nid = _first_str(raw_agent, "nation_id", "user_id",
                         "civ_id", "bot_id") \
            or str(raw_agent.get("id") or "")
        aname = _first_str(raw_agent, "nation_name", "name")
        if nid and aname:
            agent_names[nid] = aname
    for raw_entry in bundle.get("ai_agent_log") or []:
        parsed = _agent_log_entry(raw_entry, agent_names)
        entries.append({
            "type": "ai_agent", "category": "ai_agent",
            "at": parsed["at"],
            "text": f"🤖 {parsed['agent_name']}: {parsed['text']}",
            "war_id": _as_str(_as_dict(raw_entry).get("war_id")),
            "war_name": None,
            "url": "/agents",
        })
    entries.sort(key=lambda e: _neg_ts(e["at"]))
    for entry in entries:
        entry["at_display"] = _ts_display(entry["at"]) \
            if entry["at"] else "—"
        entry["time_ago"] = get_time_ago(entry["at"]) \
            if entry["at"] else ""
    return entries


def _filter_logs(entries, type_filter="", war_id="", q="",
                 limit=100):
    type_filter = (type_filter or "").strip().casefold()
    war_id = (war_id or "").strip()
    q = (q or "").strip().casefold()
    out = []
    for entry in entries:
        if type_filter and type_filter not in (
                entry["type"].casefold(), entry["category"]):
            continue
        if war_id and entry.get("war_id") != war_id:
            continue
        if q and q not in (entry["text"] + " "
                           + (entry.get("war_name") or "")
                           ).casefold():
            continue
        out.append(entry)
    try:
        limit = int(limit)
    except (TypeError, ValueError):
        limit = 100
    return out[:max(1, min(_LOGS_CAP, limit))]


# ---- contributor update log (docs/UPDATE_LOG.md) ------------------
# Rendered safely: every line is HTML-escaped first, then a tiny
# markdown subset (**bold**, `code`, [text](url) with http/https or
# site-relative URLs only) is applied to the escaped text. Raw HTML
# in the file can never reach the page.

_UPDATE_LOG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "docs", "UPDATE_LOG.md")
_UPDATE_LOG_CACHE = {"mtime": None, "value": None}


def _md_inline(text):
    import html as _html
    from markupsafe import Markup
    out = _html.escape(text or "")

    def _link(match):
        label, url = match.group(1), match.group(2)
        if url.startswith(("https://", "http://", "/")) \
                and '"' not in url and "&lt;" not in url:
            return f'<a href="{url}">{label}</a>'
        return label

    out = re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)", _link, out)
    out = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    return Markup(out)


def _update_log():
    """{intro, entries:[{title, blocks:[{kind, html}]}]} parsed
    from docs/UPDATE_LOG.md (## = entry, ### = subheading,
    - = bullet). Missing/unreadable file -> empty entries with an
    honest notice; cached by mtime."""
    try:
        mtime = os.path.getmtime(_UPDATE_LOG_PATH)
    except OSError:
        return {"intro": None, "entries": [],
                "notice": "Update log file not found "
                          "(docs/UPDATE_LOG.md)."}
    if _UPDATE_LOG_CACHE["mtime"] == mtime \
            and _UPDATE_LOG_CACHE["value"] is not None:
        return copy.deepcopy(_UPDATE_LOG_CACHE["value"])
    try:
        with open(_UPDATE_LOG_PATH, encoding="utf-8") as handle:
            lines = handle.read().splitlines()
    except OSError:
        return {"intro": None, "entries": [],
                "notice": "Update log could not be read."}
    intro_lines, entries, current = [], [], None
    pending = None  # (kind, text) block being accumulated

    def _flush():
        nonlocal pending
        if pending is None:
            return
        kind, text = pending
        block = {"kind": kind, "html": _md_inline(text.strip())}
        if current is None:
            if kind == "para":
                intro_lines.append(block["html"])
        else:
            current["blocks"].append(block)
        pending = None

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("## "):
            _flush()
            current = {"title": stripped[3:].strip(), "blocks": []}
            entries.append(current)
        elif stripped.startswith("# "):
            _flush()  # page title; template provides its own
        elif stripped.startswith("### "):
            _flush()
            pending = ("heading", stripped[4:].strip())
            _flush()
        elif stripped.startswith(("- ", "* ")):
            _flush()
            pending = ("bullet", stripped[2:].strip())
        elif not stripped:
            _flush()
        elif pending is not None:
            pending = (pending[0], pending[1] + " " + stripped)
        else:
            pending = ("para", stripped)
    _flush()
    from markupsafe import Markup
    value = {
        "intro": Markup(" ").join(intro_lines) if intro_lines
        else None,
        "entries": entries,
        "notice": None if entries else
        "No update entries yet — contributors: add one to "
        "docs/UPDATE_LOG.md.",
    }
    _UPDATE_LOG_CACHE.update(mtime=mtime, value=copy.deepcopy(value))
    return value


# ---- wars / logs / updates routes ---------------------------------

def _war_filter_args():
    status = (request.args.get("status") or "all").strip().lower()
    if status not in ("ongoing", "ended", "all"):
        status = "all"
    alliance_only = (request.args.get("alliance") or "").strip() \
        in ("1", "true", "yes", "on")
    return status, alliance_only, (request.args.get("q") or "")[:100]


@app.route('/wars')
def wars_page():
    """Active + past wars, alliance wars section, server-side
    filters (?status=ongoing|ended|all, ?alliance=1, ?q=)."""
    bundle, notice = _wars_bundle()
    status, alliance_only, q = _war_filter_args()
    wars = _filter_wars(bundle["wars"], status, alliance_only, q)
    return render_template(
        'wars.html', wars=wars,
        alliance_wars=[w for w in wars if w["is_alliance_war"]],
        ongoing=[w for w in wars if w["status"] == "ongoing"],
        ended=[w for w in wars if w["status"] == "ended"],
        status=status, alliance_only=alliance_only, q=q,
        database_available=bundle["available"], notice=notice)


@app.route('/api/wars')
def api_wars():
    bundle, notice = _wars_bundle()
    status, alliance_only, q = _war_filter_args()
    wars = _filter_wars(bundle["wars"], status, alliance_only, q)
    if request.args.get("slim") in ("1", "true", "yes"):
        slim = _slim_wars(wars)
        return _etag_json({
            "wars": slim,
            "version": hashlib.md5(json.dumps(
                slim, sort_keys=True, default=str).encode()
            ).hexdigest(),
            "database_available": bundle["available"],
            "notice": notice,
        })
    return jsonify({
        "wars": wars,
        "alliance_wars": [w for w in wars if w["is_alliance_war"]],
        "counts": {
            "total": len(wars),
            "ongoing": sum(1 for w in wars
                           if w["status"] == "ongoing"),
            "ended": sum(1 for w in wars
                         if w["status"] == "ended"),
            "alliance": sum(1 for w in wars
                            if w["is_alliance_war"]),
        },
        "filters": {"status": status,
                    "alliance": alliance_only, "q": q},
        "database_available": bundle["available"],
        "notice": notice,
    })


@app.route('/wars/<war_id>')
def war_detail_page(war_id):
    """Live action view: sides, shared score bar, battle timeline,
    province meters, ticker; JS polls /api/wars/<id> every 10s."""
    bundle, notice = _wars_bundle()
    war = _war_detail(bundle, war_id)
    if war is None:
        if not bundle["available"]:
            return render_template(
                'war_detail.html', war=None, war_id=war_id,
                database_available=False, notice=notice), 503
        return not_found(None)
    return render_template(
        'war_detail.html', war=war, war_id=war_id,
        database_available=bundle["available"], notice=notice)


@app.route('/api/wars/<war_id>')
def api_war_detail(war_id):
    bundle, notice = _wars_bundle()
    war = _war_detail(bundle, war_id)
    if war is None:
        if not bundle["available"]:
            return jsonify({"error": "database unavailable",
                            "database_available": False,
                            "notice": notice}), 503
        return jsonify({"error": "war not found",
                        "database_available": True}), 404
    return jsonify({**war,
                    "database_available": bundle["available"],
                    "notice": notice})


@app.route('/wars/<war_id>/live')
def war_live_page(war_id):
    """Livestream-style player: war-preview GIF + live overlay,
    replay scrubber. Same template, player mode."""
    bundle, notice = _wars_bundle()
    war = _war_detail(bundle, war_id)
    if war is None:
        if not bundle["available"]:
            return render_template(
                'war_detail.html', war=None, war_id=war_id,
                database_available=False, notice=notice), 503
        return not_found(None)
    return render_template(
        'war_detail.html', war=war, war_id=war_id, player=True,
        database_available=bundle["available"], notice=notice)


@app.route('/api/wars/<war_id>/preview.gif')
def api_war_preview_gif(war_id):
    """Looping war-preview GIF (bot.war_preview renderer, cached
    by data hash; ?v= busts the browser cache on new battles)."""
    bundle, _notice = _wars_bundle()
    detail = _war_detail(bundle, war_id)
    if detail is None:
        return jsonify({"error": "war not found"}), 404
    try:
        gif, version = _war_preview_gif(bundle, war_id)
    except Exception:
        logger.exception("war preview gif render failed")
        gif, version = None, None
    if gif is None:
        return jsonify({"error": "preview unavailable"}), 503
    response = make_response(send_file(
        BytesIO(gif), mimetype='image/gif'))
    # ?v=<preview_version> is a content hash: that URL's bytes
    # never change, so cache it hard. A stale/missing v gets the
    # current GIF but must not be cached under the old URL.
    response.headers["Cache-Control"] = (
        "public, max-age=31536000, immutable"
        if request.args.get("v") == detail["preview_version"]
        else "no-cache")
    response.headers["X-Preview-Version"] = version or ""
    return response


@app.route('/api/wars/<war_id>/preview.jpg')
def api_war_preview_poster(war_id):
    """Static war-map poster JPEG (instant first paint for the
    livestream player while the animated GIF loads)."""
    bundle, _notice = _wars_bundle()
    detail = _war_detail(bundle, war_id)
    if detail is None:
        return jsonify({"error": "war not found"}), 404
    try:
        poster, version = _war_preview_poster(bundle, war_id)
    except Exception:
        logger.exception("war preview poster render failed")
        poster, version = None, None
    if poster is None:
        return jsonify({"error": "preview unavailable"}), 503
    response = make_response(send_file(
        BytesIO(poster), mimetype='image/jpeg'))
    response.headers["Cache-Control"] = (
        "public, max-age=31536000, immutable"
        if request.args.get("v") == detail["preview_version"]
        else "no-cache")
    response.headers["X-Preview-Version"] = version or ""
    return response


@app.route('/tos')
@app.route('/terms', strict_slashes=False)
def tos_page():
    """Terms of Service (bot/legal.py, linked by .tos)."""
    from bot.legal import TOS_SECTIONS
    return render_template('legal.html', title='Terms of Service',
                           heading='📜 Terms of Service',
                           sections=TOS_SECTIONS)


@app.route('/pp')
@app.route('/privacy', strict_slashes=False)
def pp_page():
    """Privacy Policy (bot/legal.py, linked by .pp)."""
    from bot.legal import PP_SECTIONS
    return render_template('legal.html', title='Privacy Policy',
                           heading='🔒 Privacy Policy',
                           sections=PP_SECTIONS)


@app.route('/roadmap')
def roadmap_page():
    """Roadmap from bot/roadmap.py (single source of truth)."""
    from bot.roadmap import roadmap_payload
    return render_template('roadmap.html',
                           roadmap=roadmap_payload())


@app.route('/api/roadmap')
def api_roadmap():
    from bot.roadmap import roadmap_payload
    return jsonify(roadmap_payload())


def _log_filter_args():
    return ((request.args.get("type") or "")[:50],
            (request.args.get("war") or "")[:100],
            (request.args.get("q") or "")[:100],
            request.args.get("limit") or 100)


@app.route('/logs')
def logs_page():
    """War logs timeline: battles + alliance log + world events,
    filterable by ?type= ?war= ?q=, newest first, capped."""
    bundle, notice = _wars_bundle()
    type_filter, war_id, q, limit = _log_filter_args()
    entries = _log_entries(bundle)
    types = sorted({e["type"] for e in entries})
    logs = _filter_logs(entries, type_filter, war_id, q, limit)
    return render_template(
        'logs.html', logs=logs, types=types,
        type_filter=type_filter, war_id=war_id, q=q,
        wars=bundle["wars"],
        database_available=bundle["available"], notice=notice)


@app.route('/api/logs')
def api_logs():
    bundle, notice = _wars_bundle()
    type_filter, war_id, q, limit = _log_filter_args()
    entries = _log_entries(bundle)
    logs = _filter_logs(entries, type_filter, war_id, q, limit)
    return jsonify({
        "logs": logs,
        "count": len(logs),
        "types": sorted({e["type"] for e in entries}),
        "filters": {"type": type_filter, "war": war_id, "q": q},
        "database_available": bundle["available"],
        "notice": notice,
    })


@app.route('/updates')
def updates_page():
    """Contributor update log from docs/UPDATE_LOG.md."""
    log = _update_log()
    return render_template('updates.html', intro=log["intro"],
                           entries=log["entries"],
                           notice=log["notice"])


# ---- AI agents -----------------------------------------------------
# bot/ai_agents.py persists ai_agents (nation id/name, persona,
# since, actions, last action, status active/retired, plus the
# agent's goal/goal_progress, thinking/rationale,
# plan/optimal_plan, threats/threat_assessment, chosen_action/why,
# next_moves, power and wars) and ai_agent_log (timestamp, agent,
# action, text). Field-name variants are tolerated defensively so
# the page works whatever exact keys the bot writes. Agents act
# every 2 minutes by default (AI_AGENTS_INTERVAL_MINUTES env
# override, same as bot/ai_agents.py) while awake, 13:00-01:00
# GST (Asia/Dubai), and sleep 01:00-13:00 GST (token saving).

def _ai_tick_minutes():
    import os
    try:
        return max(1, min(120, int(os.getenv(
            "AI_AGENTS_INTERVAL_MINUTES", "2"))))
    except ValueError:
        return 2


_AI_TICK_MINUTES = _ai_tick_minutes()


def _first_str(doc, *keys):
    for key in keys:
        value = _as_str(_as_dict(doc).get(key))
        if value:
            return value
    return None


def _clip(text, limit=2000):
    text = str(text).strip()
    return text if len(text) <= limit else text[:limit].rstrip() + "…"


def _agent_text(value, *keys, limit=2000):
    """Free text from a str, a dict (first usable of keys), or a
    list of strs/dicts joined with spaces. None when unusable.
    Callers render it escaped (Jinja autoescape / JSON)."""
    if isinstance(value, str) and value.strip():
        return _clip(value, limit)
    if isinstance(value, dict):
        for key in keys or ("text", "summary", "description",
                            "detail", "name", "title"):
            text = _agent_text(value.get(key), limit=limit)
            if text:
                return text
        return None
    if isinstance(value, list):
        parts = [t for t in (_agent_text(v, *keys, limit=limit)
                             for v in value[:10]) if t]
        return _clip(" ".join(parts), limit) if parts else None
    return None


def _agent_value_text(value):
    """Payoff/risk/level cell: strings as-is, numbers formatted,
    anything else None."""
    if isinstance(value, str) and value.strip():
        return _clip(value, 200)
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return f"{value:,.0f}" if float(value).is_integer() \
            else f"{value:,.2f}"
    return _agent_text(value, limit=200)


def _agent_window(now=None):
    """Awake/sleeping state + GST clock + next tick estimate.
    Active 13:00-01:00 GST (Asia/Dubai), sleeping 01:00-13:00 GST,
    i.e. 09:00-21:00 UTC. Next tick: next tick-interval boundary
    (default 2-minute) while
    awake (rolling to the next 13:00 GST wake-up once the shift
    ends at 01:00 GST), else today's 13:00 GST wake-up."""
    from zoneinfo import ZoneInfo
    gst = ZoneInfo("Asia/Dubai")
    now_utc = now or datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    now_gst = now_utc.astimezone(gst)
    windows = []
    for day_offset in (-1, 0, 1):
        start_date = (now_gst + timedelta(days=day_offset)).date()
        start = datetime(start_date.year, start_date.month,
                         start_date.day, 13, 0, tzinfo=gst)
        windows.append((start, start + timedelta(hours=12)))
    active_window = next(
        ((s, e) for s, e in windows if s <= now_utc < e), None)
    is_active = active_window is not None
    if is_active:
        start, end = active_window
        # Next tick boundary (estimate; bot tick phase unknown).
        epoch = now_utc.timestamp()
        step = _ai_tick_minutes() * 60
        next_tick = datetime.fromtimestamp(
            (int(epoch // step) + 1) * step, tz=timezone.utc)
        if next_tick >= end:
            next_tick = next(s for s, _e in windows if s > now_utc)
    else:
        start, end = next((s, e) for s, e in windows
                          if s > now_utc)
        next_tick = start
    # zoneinfo tzname for Asia/Dubai is "+04", not "GST" — label
    # the clock explicitly so players read GST.
    def _fmt(value):
        return value.astimezone(gst).strftime("%Y-%m-%d %H:%M GST")

    return {
        "is_active": is_active,
        "state": "active" if is_active else "sleeping",
        "timezone": "Asia/Dubai",
        "active_hours": "13:00–01:00 GST",
        "sleep_hours": "01:00–13:00 GST",
        "now_gst": _fmt(now_gst),
        "active_from_gst": _fmt(start),
        "active_until_gst": _fmt(end),
        "next_tick_estimate": next_tick.astimezone(
            timezone.utc).isoformat(),
        "next_tick_gst": _fmt(next_tick),
        "tick_minutes": _ai_tick_minutes(),
    }


def _goal_parts(raw):
    """Current goal (survive/attack/expand/economy/alliance/
    revenge/become superpower/…) + progress. Goal may be a string
    or a dict; progress may sit beside it (goal_progress) or
    inside it, as a 0-1 fraction, a 0-100 percent, a numeric
    string, or free text."""
    goal_raw = raw.get("goal") or raw.get("current_goal") \
        or raw.get("objective")
    goal = _agent_text(goal_raw, "name", "type", "title",
                       "goal", "description", limit=200)
    if goal:
        goal = goal.replace("_", " ").strip()
    progress = None
    for source in (raw, _as_dict(goal_raw)):
        for key in ("goal_progress", "progress",
                    "goal_progress_pct", "progress_pct",
                    "completion"):
            if source.get(key) is not None:
                progress = source[key]
                break
        if progress is not None:
            break
    pct, progress_text = None, None
    if isinstance(progress, str):
        progress_text = _clip(progress, 200) or None
        try:
            progress = float(progress.strip().rstrip("%"))
        except ValueError:
            progress = None
    if isinstance(progress, (int, float)) \
            and not isinstance(progress, bool):
        value = float(progress)
        pct = round(value * 100 if 0 <= value <= 1 else value, 1)
        pct = max(0.0, min(100.0, pct))
        if pct == int(pct):
            pct = int(pct)
        progress_text = f"{pct}%"
    detail = _agent_text(goal_raw, "description", "detail",
                         "target", limit=500)
    if detail == goal:
        detail = None
    return {"goal": goal, "goal_detail": detail,
            "goal_progress_pct": pct,
            "goal_progress_text": progress_text}


def _plan_parts(raw):
    """Optimal plan as ranked steps with payoff/risk. Accepts
    plan/optimal_plan as a list of {step/action, payoff, risk,
    score} dicts (or plain strings), or a dict wrapping the list
    under steps/items/actions. Ranked by score when scores are
    present, else by an explicit rank, else in written order."""
    plan_raw = None
    for key in ("optimal_plan", "plan", "steps", "strategy_plan"):
        if raw.get(key) is not None:
            plan_raw = raw[key]
            break
    summary = _agent_text(plan_raw, "summary", "rationale",
                          "description", limit=1000) \
        if isinstance(plan_raw, dict) else None
    if isinstance(plan_raw, dict):
        rows = []
        for key in ("steps", "items", "actions", "plan",
                    "optimal_plan"):
            if isinstance(plan_raw.get(key), list):
                rows = plan_raw[key]
                break
    else:
        rows = _as_list(plan_raw)
    steps = []
    for row in rows[:25]:
        if isinstance(row, dict):
            text = _agent_text(
                row, "step", "action", "title", "name", "text",
                "description", "detail", limit=500)
            if not text:
                continue
            score = None
            for key in ("score", "expected_value", "ev", "value",
                        "priority"):
                if isinstance(row.get(key), (int, float)) \
                        and not isinstance(row.get(key), bool):
                    score = row[key]
                    break
            rank = row.get("rank")
            steps.append({
                "step": text,
                "payoff": _agent_value_text(
                    row.get("payoff", row.get(
                        "expected_payoff", row.get(
                            "gain", row.get("reward",
                                            row.get("benefit")))))),
                "risk": _agent_value_text(
                    row.get("risk", row.get(
                        "downside", row.get("cost")))),
                "score": score,
                "_rank": rank if isinstance(rank, (int, float))
                and not isinstance(rank, bool) else None,
            })
        else:
            text = _agent_text(row, limit=500)
            if text:
                steps.append({"step": text, "payoff": None,
                              "risk": None, "score": None,
                              "_rank": None})
    if any(s["score"] is not None for s in steps):
        steps.sort(key=lambda s: (s["score"] is None,
                                  -(s["score"] or 0)))
    elif any(s["_rank"] is not None for s in steps):
        steps.sort(key=lambda s: (s["_rank"] is None,
                                  s["_rank"] or 0))
    ranked = []
    for index, step in enumerate(steps[:10], start=1):
        ranked.append({"rank": index, "step": step["step"],
                       "payoff": step["payoff"],
                       "risk": step["risk"],
                       "score": step["score"]})
    return {"plan_summary": summary, "plan": ranked}


def _threat_parts(raw):
    """Threat assessment: summary + items. Accepts
    threats/threat_assessment as free text, a list of strings or
    {name/nation, level/severity, detail} dicts, a dict with
    summary + items, or a name -> level/detail mapping."""
    summary, items = None, []

    def _add_item(name, level, detail):
        if name or detail:
            items.append({
                "name": _clip(name, 200) if name else "Threat",
                "level": _agent_value_text(level),
                "detail": _clip(detail, 500) if detail else None,
            })

    for key in ("threat_assessment", "threats", "threat"):
        value = raw.get(key)
        if value is None:
            continue
        if isinstance(value, str):
            summary = summary or _agent_text(value, limit=1000)
        elif isinstance(value, list):
            for row in value[:25]:
                if isinstance(row, dict):
                    _add_item(
                        _agent_text(row, "name", "nation",
                                    "threat", "target", "title",
                                    limit=200),
                        next((row[k] for k in
                              ("level", "severity", "risk",
                               "threat_level")
                              if row.get(k) is not None), None),
                        _agent_text(row, "detail", "description",
                                    "reason", "why", "note",
                                    limit=500))
                else:
                    _add_item(_agent_text(row, limit=200), None,
                              None)
        elif isinstance(value, dict):
            summary = summary or _agent_text(
                value, "summary", "assessment", "description",
                limit=1000)
            rows = []
            for sub in ("items", "threats", "list", "entries"):
                if isinstance(value.get(sub), list):
                    rows = value[sub]
                    break
            if rows:
                for row in rows[:25]:
                    if isinstance(row, dict):
                        _add_item(
                            _agent_text(row, "name", "nation",
                                        "threat", "target",
                                        "title", limit=200),
                            next((row[k] for k in
                                  ("level", "severity", "risk",
                                   "threat_level")
                                  if row.get(k) is not None), None),
                            _agent_text(row, "detail",
                                        "description", "reason",
                                        "why", "note", limit=500))
                    else:
                        _add_item(_agent_text(row, limit=200),
                                  None, None)
            elif _agent_text(value, "name", "nation", "threat",
                             limit=200):
                _add_item(
                    _agent_text(value, "name", "nation", "threat",
                                "target", "title", limit=200),
                    next((value[k] for k in
                          ("level", "severity", "risk",
                           "threat_level")
                          if value.get(k) is not None), None),
                    _agent_text(value, "detail", "description",
                                "reason", "why", "note",
                                limit=500))
            else:  # name -> level/detail mapping
                for name, detail in list(value.items())[:25]:
                    if name in ("summary", "assessment",
                                "description"):
                        continue
                    if isinstance(detail, dict):
                        _add_item(
                            str(name),
                            next((detail[k] for k in
                                  ("level", "severity", "risk",
                                   "threat_level")
                                  if detail.get(k) is not None),
                                 None),
                            _agent_text(detail, "detail",
                                        "description", "reason",
                                        "why", "note", limit=500))
                    else:
                        _add_item(str(name), detail, None)
    return {"threat_summary": summary, "threats": items[:10]}


def _chosen_parts(raw):
    """Chosen action + why. chosen_action/decision may be a
    string or {action, why/reason}; why may also sit beside it."""
    chosen_raw = None
    for key in ("chosen_action", "decision", "chosen"):
        if raw.get(key) is not None:
            chosen_raw = raw[key]
            break
    action = _agent_text(chosen_raw, "action", "name", "title",
                         "text", "step", limit=500)
    why = _agent_text(chosen_raw, "why", "reason", "rationale",
                      "because", limit=1000) \
        if isinstance(chosen_raw, dict) else None
    if not why:
        why = _agent_text(
            next((raw[k] for k in
                  ("chosen_action_why", "why", "action_why",
                   "action_reason", "decision_reason")
                  if raw.get(k) is not None), None), limit=1000)
    return {"chosen_action": action, "chosen_why": why}


def _next_moves_parts(raw):
    """Next intended moves: list of strings or
    {move/action/text, when/timing, why/detail} dicts, or one
    string. Normalised to [{text, detail}]."""
    moves_raw = None
    for key in ("next_moves", "next_intended_moves", "next_move",
                "upcoming_moves", "intended_moves"):
        if raw.get(key) is not None:
            moves_raw = raw[key]
            break
    if isinstance(moves_raw, dict):
        for key in ("moves", "items", "steps", "list"):
            if isinstance(moves_raw.get(key), list):
                moves_raw = moves_raw[key]
                break
        else:
            moves_raw = [moves_raw]
    elif isinstance(moves_raw, str):
        moves_raw = [moves_raw]
    moves = []
    for row in _as_list(moves_raw)[:25]:
        if isinstance(row, dict):
            text = _agent_text(row, "move", "action", "text",
                               "step", "title", "name", limit=500)
            if not text:
                continue
            detail_bits = [
                _agent_text(row, "when", "timing", "eta",
                            limit=200),
                _agent_text(row, "why", "detail", "description",
                            "reason", limit=500),
            ]
            detail = " — ".join(b for b in detail_bits if b) \
                or None
            moves.append({"text": text, "detail": detail})
        else:
            text = _agent_text(row, limit=500)
            if text:
                moves.append({"text": text, "detail": None})
    return moves[:10]


def _agent_wars(raw, nation_id, bundle):
    """Wars involving this agent: derived from the bundle's war
    summaries (principal or alliance member) merged with any
    wars list the agent doc itself carries (ids or dicts),
    de-duplicated by war id."""
    wars, seen = [], set()
    for war in bundle.get("wars") or []:
        alliance = _as_dict(war.get("alliance"))
        atk_ids = {war["attacker"]["id"]} | {
            m["id"] for m in alliance.get("attacker_members")
            or []}
        def_ids = {war["defender"]["id"]} | {
            m["id"] for m in alliance.get("defender_members")
            or []}
        if nation_id in atk_ids:
            side, opponent = "attacker", war["defender"]["name"]
        elif nation_id in def_ids:
            side, opponent = "defender", war["attacker"]["name"]
        else:
            continue
        seen.add(war["id"])
        wars.append({
            "id": war["id"], "name": war["name"],
            "status": war["status"], "url": war["url"],
            "side": side, "opponent": opponent,
            "is_alliance_war": war["is_alliance_war"],
        })
    raw_wars = raw.get("wars") or raw.get("active_wars") \
        or raw.get("war_ids")
    if isinstance(raw_wars, dict):
        raw_wars = [dict(_as_dict(v), id=k)
                    for k, v in raw_wars.items()]
    for row in _as_list(raw_wars)[:25]:
        if isinstance(row, dict):
            war_id = _first_str(row, "id", "war_id") or ""
            name = _agent_text(row, "name", "war_name", "title",
                               limit=200)
            status = _first_str(row, "status", "result") \
                or "ongoing"
            opponent = _agent_text(row, "opponent",
                                   "opponent_name", "enemy",
                                   limit=200)
            side = _first_str(row, "side", "role")
            is_alliance = bool(row.get("is_alliance_war")
                               or row.get("alliance"))
        elif isinstance(row, (str, int)):
            war_id, name, status = str(row), None, "ongoing"
            opponent, side, is_alliance = None, None, False
        else:
            continue
        if not war_id or war_id in seen:
            continue
        seen.add(war_id)
        wars.append({
            "id": war_id, "name": name or f"War {war_id}",
            "status": status, "url": f"/wars/{war_id}",
            "side": side, "opponent": opponent,
            "is_alliance_war": is_alliance,
        })
    wars.sort(key=lambda w: w["status"] != "ongoing")
    return wars[:10]


def _agent_log_entry(raw, agent_names):
    raw = _as_dict(raw)
    agent_id = _first_str(raw, "agent_id", "nation_id", "user_id",
                          "civ_id", "bot_id") or ""
    raw_agent = _first_str(raw, "agent")
    if not agent_id and raw_agent in agent_names:
        agent_id = raw_agent
    agent_name = (_first_str(raw, "agent_name", "nation_name",
                             "name")
                  or agent_names.get(agent_id)
                  or raw_agent
                  or "AI agent")
    action = _first_str(raw, "action", "kind", "type") or "action"
    text = (_first_str(raw, "text", "message", "detail",
                       "description") or action)
    at = _ts_str(raw.get("timestamp") or raw.get("at")
                 or raw.get("ts") or raw.get("created_at"))
    return {
        "at": at,
        "at_display": _ts_display(at) if at else "—",
        "time_ago": get_time_ago(at) if at else "",
        "agent_id": agent_id,
        "agent_name": agent_name,
        "action": action,
        "text": text,
    }


def _agents_payload(bundle, agent_filter=None):
    """Current (active) agents with persona/power/thinking/plan/
    goal/threats/chosen action/next moves/wars/last actions,
    retired agents, recent agent log, awake window + GST clock.
    With agent_filter (doc id, nation id, name or slug,
    case-insensitive) only that agent is returned and the log is
    filtered to them; an unknown filter returns no agents plus
    the available list so callers can 404 with choices."""
    ctx = bundle["ctx"]
    window = _agent_window()
    raw_agents = bundle.get("ai_agents") or []
    agent_names = {}
    for raw in raw_agents:
        nation_id = _first_str(raw, "nation_id", "user_id",
                               "civ_id", "bot_id") \
            or str(raw.get("id") or "")
        # Agent docs may carry no name at all: resolve it from
        # the civ snapshot so log entries name their agent.
        civ = _as_dict(ctx["by_id"].get(nation_id))
        name = _first_str(raw, "nation_name", "name",
                          "agent_name") \
            or _as_str(civ.get("name"))
        if name:
            if nation_id:
                agent_names[nation_id] = name
            if raw.get("id"):
                agent_names[str(raw["id"])] = name
    log = [_agent_log_entry(entry, agent_names)
           for entry in bundle.get("ai_agent_log") or []]
    log.sort(key=lambda e: _neg_ts(e["at"]))
    agents, retired = [], []
    for raw in raw_agents:
        doc_id = str(raw.get("id") or "")
        nation_id = _first_str(raw, "nation_id", "user_id",
                               "civ_id", "bot_id") or doc_id
        persona_raw = raw.get("persona")
        if isinstance(persona_raw, dict):
            persona = (_first_str(persona_raw, "name", "title")
                       or "AI agent")
            persona_detail = _first_str(
                persona_raw, "description", "detail", "traits",
                "style")
        else:
            persona = _as_str(persona_raw, "AI agent")
            persona_detail = _first_str(raw, "persona_detail",
                                        "description")
        status = (_first_str(raw, "status", "state")
                  or "active").casefold()
        person = _participant(nation_id, ctx,
                              _first_str(raw, "nation_name", "name"))
        # The agent doc's own power wins when the bot writes one;
        # otherwise the nation's computed power, as before.
        power_score, rank, rank_emoji = (
            person["power_score"], person["rank"],
            person["rank_emoji"])
        raw_power = raw.get("power", raw.get("power_score"))
        if isinstance(raw_power, (int, float)) \
                and not isinstance(raw_power, bool):
            power_score = raw_power
            try:
                rank, rank_emoji = get_civilization_rank(
                    power_score)
            except Exception:
                pass
        actions_raw = raw.get("actions")
        if isinstance(actions_raw, list):
            action_count = len(actions_raw)
        else:
            action_count = int(_as_num(
                actions_raw, _as_num(raw.get("action_count"),
                                     _as_num(raw.get(
                                         "total_actions")))))
        last_raw = raw.get("last_action")
        if isinstance(last_raw, dict):
            last_action = (_first_str(last_raw, "text", "action",
                                      "message"))
            last_at = _ts_str(last_raw.get("at")
                              or last_raw.get("timestamp"))
        else:
            last_action = _as_str(last_raw)
            last_at = _ts_str(raw.get("last_action_at"))
        own_log = [e for e in log
                   if e["agent_id"] in (nation_id, doc_id)
                   or e["agent_name"] == person["name"]][:10]
        if not last_action and own_log:
            last_action = own_log[0]["text"]
            last_at = own_log[0]["at"]
        since = _ts_str(raw.get("since") or raw.get("created_at")
                        or raw.get("started_at")
                        or raw.get("assigned_at"))
        thinking = None
        for key in ("thinking", "rationale", "thoughts",
                    "reasoning", "strategy", "mindset"):
            thinking = _agent_text(raw.get(key), limit=2000)
            if thinking:
                break
        aliases = []
        for alias in (doc_id, nation_id, person["name"],
                      person["slug"],
                      _first_str(raw, "name", "agent_name",
                                 "nation_name")):
            if alias and alias not in aliases:
                aliases.append(alias)
        agent = {
            "id": doc_id or nation_id,
            "nation_id": nation_id,
            "name": person["name"],
            "slug": person["slug"],
            "aliases": aliases,
            "persona": persona,
            "ideology": _as_str(raw.get("ideology")) or person.get("ideology"),
            "persona_detail": persona_detail,
            "since": since,
            "since_display": _ts_display(since) if since else "—",
            "status": status,
            "state": ("retired" if status == "retired"
                      else window["state"]),
            "power_score": power_score,
            "power_display": f"{int(power_score):,}",
            "rank": rank,
            "rank_emoji": rank_emoji,
            "gold": person["gold"],
            "soldiers": person["soldiers"],
            "actions": action_count,
            "last_action": last_action,
            "last_action_at": last_at,
            "last_action_display": _ts_display(last_at)
            if last_at else None,
            "recent_actions": own_log,
            "thinking": thinking,
            "next_moves": _next_moves_parts(raw),
            "wars": _agent_wars(raw, nation_id, bundle),
            **_goal_parts(raw),
            **_plan_parts(raw),
            **_threat_parts(raw),
            **_chosen_parts(raw),
        }
        (retired if status == "retired" else agents).append(agent)
    agents.sort(key=lambda a: -_as_num(a["power_score"]))
    from urllib.parse import quote
    available = [{
        "id": a["id"], "nation_id": a["nation_id"],
        "name": a["name"], "persona": a["persona"],
        "status": a["status"], "state": a["state"],
        "url": "/agents?agent=" + quote(str(a["id"]), safe=""),
    } for a in agents + retired]
    query = (agent_filter or "").strip()
    selected = None
    if query:
        folded = query.casefold()
        selected = next(
            (a for a in agents + retired
             if folded in {str(alias).casefold()
                           for alias in a["aliases"]}), None)
    total_count = len(agents)
    if query and selected is not None:
        agents = [selected] if selected in agents else []
        retired = [selected] if selected in retired else []
        log = [e for e in log
               if e["agent_id"] in (selected["id"],
                                    selected["nation_id"])
               or e["agent_name"] == selected["name"]][:30]
    elif query:
        agents, retired, log = [], [], []
    else:
        log = log[:30]
    return {
        "agents": agents,
        "retired": retired,
        "count": len(agents),
        "total_count": total_count,
        "selected": selected,
        "available": available,
        "filter": {"agent": query or None,
                   "matched": (selected is not None)
                   if query else None},
        "log": log,
        "window": window,
        "database_available": bundle["available"],
    }


def _agent_filter_arg():
    return (request.args.get("agent") or "").strip() or None


@app.route('/agents')
def agents_page():
    """The AI agents running the top bot nations: persona, power,
    thinking, optimal plan, goal, threats, chosen action, next
    moves, wars and action log, awake/sleeping window with the
    GST clock. ?agent=<id|name> filters to one agent (404 with
    the available agents listed when the filter matches none)."""
    bundle, notice = _wars_bundle()
    payload = _agents_payload(bundle, _agent_filter_arg())
    status = 200
    if payload["filter"]["agent"] \
            and not payload["filter"]["matched"]:
        status = 404
        notice = (f"No AI agent matches "
                  f"“{payload['filter']['agent']}”. "
                  f"Pick one of the agents below.")
    return render_template('agents.html', notice=notice,
                           **payload), status


@app.route('/api/agents')
def api_agents():
    """JSON agents; ?agent=<id|name> filters to one agent, or
    404 {error, available, …} for an unknown agent."""
    bundle, notice = _wars_bundle()
    payload = _agents_payload(bundle, _agent_filter_arg())
    if payload["filter"]["agent"] \
            and not payload["filter"]["matched"]:
        return jsonify({**payload, "error": "agent not found",
                        "notice": notice}), 404
    return jsonify({**payload, "notice": notice})


# ---- AI pact leaders ------------------------------------------------
# bot/web_leaders.py: every pact + leader personality/greeting,
# latest discussion log and aggregate leader memory (no member
# ids).  Same 10s single-flight bundle pattern as _wars_bundle:
# stale served on quota/error, honest empty + notice when down.
_LEADERS_CACHE = {"value": None, "ts": 0.0, "db_id": None}
_LEADERS_LOCK = threading.Lock()
LEADERS_CACHE_TTL = 10  # seconds; matches WARS_CACHE_TTL


def _leaders_bundle():
    """(payload, notice) for /leaders + /api/leaders."""
    from bot import web_leaders
    initialize_services()
    empty = web_leaders.empty_payload(False)
    if db is None:
        return empty, "Database unavailable — pact leaders will " \
                      "appear once the database reconnects."
    now = time.monotonic()
    cached = _LEADERS_CACHE["value"]
    fresh = (cached is not None and _LEADERS_CACHE["db_id"] == id(db)
             and now - _LEADERS_CACHE["ts"] < LEADERS_CACHE_TTL)
    if fresh:
        return copy.deepcopy(cached), (QUOTA_NOTICE
                                        if _quota_open() else None)
    if _quota_open():
        if cached is not None and _LEADERS_CACHE["db_id"] == id(db):
            return copy.deepcopy(cached), QUOTA_NOTICE
        return empty, QUOTA_NOTICE
    with _LEADERS_LOCK:
        cached = _LEADERS_CACHE["value"]
        if (cached is not None and _LEADERS_CACHE["db_id"] == id(db)
                and time.monotonic() - _LEADERS_CACHE["ts"]
                < LEADERS_CACHE_TTL):
            return copy.deepcopy(cached), None
        try:
            payload = web_leaders.build(db)
        except Exception as e:
            quota = _log_db_error("leaders bundle", e)
            if cached is not None \
                    and _LEADERS_CACHE["db_id"] == id(db):
                return copy.deepcopy(cached), (QUOTA_NOTICE
                                                if quota else None)
            return empty, (QUOTA_NOTICE if quota else
                           "Pact leaders temporarily unavailable.")
        _LEADERS_CACHE.update(value=copy.deepcopy(payload),
                              ts=time.monotonic(), db_id=id(db))
        notice = None if payload["database_available"] else \
            "Database unavailable — pact leaders will appear " \
            "once the database reconnects."
        return payload, notice


@app.route('/leaders')
def leaders_page():
    """Every pact's leader: AI/human, tier, ideology, personality
    traits, greeting voice, member count, recent discussion log
    and aggregate leader memory.  Logged-in members get a talk
    form posting to the existing /api/app/discussion endpoint
    (same login + CSRF + rate gate as /app); logged out, a
    login/.link hint pointing at /app."""
    payload, notice = _leaders_bundle()
    user = _current_web_user()
    csrf = _csrf_token() or secrets.token_urlsafe(32)
    response = make_response(render_template(
        'leaders.html', notice=notice, web_user=user,
        csrf_token=csrf, **payload))
    if not _csrf_token():
        # Same value the talk form just rendered with.
        _set_cookie(response, _CSRF_COOKIE, csrf,
                    web_login_core.SESSION_TTL_SECONDS)
    return response


@app.route('/api/leaders')
def api_leaders():
    """JSON pact leaders (bot/web_leaders.py shape + notice)."""
    payload, notice = _leaders_bundle()
    return jsonify({**payload, "notice": notice})


# Error handlers
@app.errorhandler(404)
def not_found(error):
    return render_template('404.html'), 404


@app.errorhandler(500)
def internal_error(error):
    return render_template('404.html',
                           message="Something went wrong on our side."), 500


if __name__ == '__main__':
    # Get port from environment variable or default to 5000
    port = int(os.environ.get('PORT', 5000))
    logger.info(f"Starting server on port {port}")
    app.run(host='0.0.0.0', port=port, debug=False)
