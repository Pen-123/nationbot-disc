from flask import Flask, render_template, jsonify, send_file, make_response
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
from bot import market as market_core
from bot import auction as auction_core
from bot.utils import format_number, get_civilization_rank, get_happiness_status
from bot.quota import QuotaExceededError, is_quota_error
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


@app.before_request
def _read_only_guard():
    # The dashboard is public read-only stats (it may be exposed via
    # a Cloudflare quick tunnel): reject every non-GET request so no
    # write/admin surface can ever be reached through it.
    from flask import request as _req
    if _req.method not in ("GET", "HEAD", "OPTIONS"):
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
    """Main dashboard page (cached bundle; see _home_bundle)."""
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
    if slug.lower() in {"api", "map", "map.png", "static", "favicon.ico", "country", "health"}:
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
                war_rows.append({
                    "name": _as_str(war.get("war_name"), "War"),
                    "enemy": _as_str(enemy.get("name")) or (
                        "Rebels" if enemy_id.startswith("rebels:")
                        else "Unknown"),
                    "score": _as_num(war.get("war_score"), None),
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
    payload = _ownership_payload()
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
    """Ownership JSON: owners (legend) + province -> owner. No geometry."""
    return jsonify(_ownership_payload())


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
