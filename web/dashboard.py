from flask import Flask, render_template, jsonify, send_file, make_response
import json
import os
import sys
import logging
import copy
import hashlib
import re
import secrets
import time
from io import BytesIO
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

# Add the parent directory to the path so we can import bot modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot.database import Database
from bot.civilization import CivilizationManager
from bot.map_render import render_map_png
from bot.achievements import civ_stats, evaluate, title_for
from bot.utils import format_number, get_civilization_rank, get_happiness_status

load_dotenv()

app = Flask(__name__)
# No hardcoded fallback: set FLASK_SECRET_KEY in the environment for a
# stable key across restarts; otherwise a random per-process key is used.
app.config['SECRET_KEY'] = os.getenv('FLASK_SECRET_KEY') or secrets.token_hex(32)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Globals for DB / civ manager (lazy init)
db = None
civ_manager = None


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
CACHE_TTL = int(os.getenv("MAP_CACHE_TTL", "15"))  # seconds

# Dashboard stats are expensive (full civ scan + wars + alliances +
# 1000 events). Cache the computed dict; bulk civ reads are also cached
# inside Database, but this avoids the other collections entirely.
_STATS_CACHE = {"value": None, "ts": 0.0}
STATS_CACHE_TTL = int(os.getenv("STATS_CACHE_TTL", "30"))  # seconds


@app.route('/')
def dashboard():
    """Main dashboard page"""
    try:
        initialize_services()

        # Check if services are properly initialized
        if db is None or civ_manager is None:
            return render_template('index.html',
                                   stats=get_empty_stats(),
                                   top_civs=[],
                                   recent_events=[],
                                   alliances=[],
                                   error="Database connection failed")

        # Get statistics
        stats = get_dashboard_stats()

        # Get top civilizations
        top_civs = get_top_civilizations(10)

        # Get recent events
        recent_events = get_recent_events(20)

        # Get alliance information
        alliances = get_alliance_info()

        # Render template (index.html should include an <img src="/map.png">)
        return render_template('index.html',
                               stats=stats,
                               top_civs=top_civs,
                               recent_events=recent_events,
                               alliances=alliances)
    except Exception as e:
        logger.exception(f"Error loading dashboard: {e}")
        return render_template('index.html',
                               stats=get_empty_stats(),
                               top_civs=[],
                               recent_events=[],
                               alliances=[],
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

    for civ in db.get_all_civilizations():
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
    return {
        "name": civ.get("name", "Unknown"),
        "ideology": civ.get("ideology") or "None",
        "region": civ.get("region") or "Unknown",
        "population": civ.get("population", {}).get("citizens", 0),
        "happiness": civ.get("population", {}).get("happiness", 0),
        "land": civ.get("territory", {}).get("land_size", 0),
        "gold": civ.get("resources", {}).get("gold", 0),
        "food": civ.get("resources", {}).get("food", 0),
        "soldiers": civ.get("military", {}).get("soldiers", 0),
        "spies": civ.get("military", {}).get("spies", 0),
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
    union = civ.get("union") or {}
    if union.get("members"):
        lines.append(
            f"It acts as part of the {union.get('name') or 'unnamed'} union "
            f"({len(union['members'])} members)."
        )
    civil_war = civ.get("civil_war") or {}
    rebels = civil_war.get("rebel_territories") or []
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
    user_id = civ.get("user_id")
    if not user_id or db is None:
        return None
    try:
        unlocked = db.get_achievements(user_id)
        profile = db.get_daily_quest_profile(user_id)
        _newly, rows = evaluate(civ_stats(civ, profile), unlocked.keys())
        unlocked_rows = [r for r in rows if r["unlocked"]]
        return {
            "unlocked_count": len(unlocked_rows),
            "total": len(rows),
            "title": title_for(len(unlocked_rows)),
            "unlocked": [r["achievement"]["title"] for r in unlocked_rows],
            "quest_streak": int(profile.get("streak", 0) or 0),
            "quests_claimed": int(profile.get("total_claimed", 0) or 0),
        }
    except Exception:
        logger.exception("Achievements summary failed")
        return None


def _render_country_overview(slug):
    civ = _find_civilization_by_slug(slug)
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
    if slug.lower() in {"api", "map.png", "static", "favicon.ico", "country"}:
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
        logger.exception(f"Error getting stats: {e}")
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
        logger.exception(f"Error getting civilizations: {e}")
        return jsonify([])


@app.route('/api/events')
def api_events():
    """API endpoint for recent events"""
    try:
        initialize_services()
        if db is None or civ_manager is None:
            return jsonify([])
        events = get_recent_events(100)
        return jsonify(events)
    except Exception as e:
        logger.exception(f"Error getting events: {e}")
        return jsonify([])


@app.route('/map.png')
def map_png():
    """Current world map PNG (ownership), rendered with Pillow only.

    Cached by ownership hash for MAP_CACHE_TTL seconds; the cache stores
    PNG bytes so concurrent requests never share a BytesIO cursor.
    """
    try:
        initialize_services()
        ownership = {}
        if db is not None:
            territories = db.get_all_territories()
            try:
                civs = db.get_all_civilizations()
            except Exception:
                civs = []
            civ_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}
            for province_name, data in territories.items():
                owner_id = data.get("owner_id")
                if not owner_id:
                    continue
                owner_id = str(owner_id)
                civ = civ_by_id.get(owner_id)
                union = (civ or {}).get("union")
                if union and union.get("members"):
                    members = tuple(sorted(str(m) for m in union.get("members", [])))
                    map_id = "union:" + ":".join(members)
                    name = union.get("name") or (civ or {}).get("name") or owner_id[:6]
                else:
                    map_id = owner_id
                    name = (civ or {}).get("name") or owner_id[:6]
                info = ownership.setdefault(
                    map_id, {"provinces": [], "name": name, "rebel_provinces": []}
                )
                info["provinces"].append(province_name)
                if civ and province_name in ((civ.get("civil_war") or {}).get("rebel_territories") or []):
                    info["rebel_provinces"].append(province_name)

        key = hashlib.md5(
            json.dumps(ownership, sort_keys=True).encode()
        ).hexdigest()
        now = time.monotonic()
        if _MAP_CACHE["key"] != key or _MAP_CACHE["png"] is None or now - _MAP_CACHE["ts"] >= CACHE_TTL:
            _MAP_CACHE.update(key=key, png=render_map_png(ownership), ts=now)

        response = make_response(
            send_file(BytesIO(_MAP_CACHE["png"]), mimetype='image/png')
        )
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return response
    except Exception:
        logger.exception("Failed to generate map.png")
        return send_file(BytesIO(render_map_png({})), mimetype='image/png')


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
        logger.exception(f"Error getting leaderboard for {category}: {e}")
        return jsonify([])


@app.route('/health')
def health_check():
    """Health check endpoint for deployment monitoring"""
    initialize_services()
    db_status = "connected" if db is not None else "disconnected"
    civ_manager_status = "initialized" if civ_manager is not None else "uninitialized"

    return jsonify({
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "service": "warbot-dashboard",
        "database": db_status,
        "civilization_manager": civ_manager_status
    }), 200


def get_dashboard_stats():
    """Get overall dashboard statistics using Firestore (30s cache)."""
    now = time.monotonic()
    if (_STATS_CACHE["value"] is not None
            and now - _STATS_CACHE["ts"] < STATS_CACHE_TTL):
        return copy.deepcopy(_STATS_CACHE["value"])
    stats = _compute_dashboard_stats()
    if stats.get("total_civilizations") or _STATS_CACHE["value"] is None:
        _STATS_CACHE.update(value=copy.deepcopy(stats), ts=now)
    return stats


def _compute_dashboard_stats():
    try:
        if db is None:
            initialize_services()
        civilizations = db.get_all_civilizations()

        if not civilizations:
            logger.info("No civilizations found in database - returning empty stats")
            return get_empty_stats()

        # Calculate totals
        total_population = sum(civ['population']['citizens'] for civ in civilizations if 'population' in civ)
        total_resources = sum(
            sum(civ['resources'].values()) for civ in civilizations if 'resources' in civ
        )

        # Get active wars from Firestore
        wars = db.get_wars(status="ongoing")
        active_wars = len(wars)

        # Get total alliances
        alliances_ref = db.client.collection("alliances")
        docs = alliances_ref.stream()
        total_alliances = sum(1 for _ in docs)

        # Get recent events count (last 24 hours)
        yesterday = datetime.now(timezone.utc) - timedelta(days=1)
        events = db.get_recent_events(limit=1000)  # get many and filter by timestamp
        recent_events = 0
        for ev in events:
            ts = ev.get('timestamp')
            if ts:
                try:
                    if isinstance(ts, str):
                        ts = datetime.fromisoformat(ts.replace('Z', '+00:00'))
                    if ts.tzinfo is None:
                        ts = ts.replace(tzinfo=timezone.utc)
                    if ts >= yesterday:
                        recent_events += 1
                except:
                    pass

        # Calculate average happiness
        happiness_values = [civ['population']['happiness'] for civ in civilizations if 'population' in civ and 'happiness' in civ['population']]
        avg_happiness = sum(happiness_values) / len(happiness_values) if happiness_values else 0

        # Get ideology distribution
        ideology_count = {}
        for civ in civilizations:
            ideology = civ.get('ideology', 'None')
            if ideology is None:
                ideology = "None"
            ideology_count[ideology] = ideology_count.get(ideology, 0) + 1

        return {
            "total_civilizations": len(civilizations),
            "total_population": total_population,
            "total_resources": total_resources,
            "active_wars": active_wars,
            "total_alliances": total_alliances,
            "recent_events": recent_events,
            "average_happiness": round(avg_happiness, 1),
            "ideology_distribution": ideology_count
        }

    except Exception as e:
        logger.exception(f"Error calculating dashboard stats: {e}")
        return get_empty_stats()


def get_top_civilizations(limit=10):
    """Get top civilizations by power score"""
    try:
        if db is None:
            initialize_services()
        civilizations = db.get_all_civilizations()

        if not civilizations:
            logger.info("No civilizations found for leaderboard")
            return []

        # Calculate power scores and sort
        civ_scores = []
        for civ in civilizations:
            power_score = civ_manager.get_civilization_power(civ['user_id'])
            rank, rank_emoji = get_civilization_rank(power_score)
            happiness_status, happiness_emoji = get_happiness_status(civ['population']['happiness'])

            ideology = civ.get('ideology', 'None')
            if ideology is None:
                ideology = "None"

            civ_scores.append({
                "name": civ['name'],
                "user_id": civ['user_id'],
                "power_score": power_score,
                "rank": rank,
                "rank_emoji": rank_emoji,
                "ideology": ideology,
                "population": civ['population']['citizens'],
                "happiness": civ['population']['happiness'],
                "happiness_status": happiness_status,
                "happiness_emoji": happiness_emoji,
                "resources": civ['resources'],
                "military": civ['military'],
                "territory": civ['territory']['land_size'],
                "last_active": civ.get('last_active', ''),
                "hyper_items": len(civ.get('hyper_items', []))
            })

        civ_scores.sort(key=lambda x: x['power_score'], reverse=True)
        return civ_scores[:limit]

    except Exception as e:
        logger.exception(f"Error getting top civilizations: {e}")
        return []


def get_recent_events(limit=20):
    """Get recent events with formatting using Firestore"""
    try:
        if db is None:
            initialize_services()
        events = db.get_recent_events(limit)

        if not events:
            logger.info("No events found in database")
            return []

        formatted_events = []
        for event in events:
            timestamp = parse_timestamp(event.get('timestamp'))
            time_ago = get_time_ago(timestamp)
            event_icon = get_event_icon(event['event_type'])

            formatted_events.append({
                "title": event['title'],
                "description": event['description'],
                "event_type": event['event_type'],
                "event_icon": event_icon,
                "civilization": event.get('civ_name', 'Global'),
                "timestamp": event['timestamp'],
                "time_ago": time_ago,
                "effects": event.get('effects', {})
            })

        return formatted_events

    except Exception as e:
        logger.exception(f"Error getting recent events: {e}")
        return []


def parse_timestamp(value):
    """Parse sqlite/iso timestamps safely."""
    if isinstance(value, datetime):
        return value
    if not value:
        return datetime.now()

    text = str(value).strip()
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)

    try:
        return datetime.fromisoformat(text)
    except ValueError:
        logger.warning(f"Unexpected timestamp format: {value!r}")
        return datetime.now()


def get_alliance_info():
    """Get alliance information using Firestore"""
    try:
        if db is None:
            initialize_services()
        alliances_ref = db.client.collection("alliances")
        docs = alliances_ref.stream()
        alliances = []

        for doc in docs:
            data = doc.to_dict()
            members = data.get("members", [])
            member_names = []
            for member_id in members:
                civ = civ_manager.get_civilization(member_id)
                if civ:
                    member_names.append(civ['name'])

            # Count active wars for this alliance (any member in war)
            active_wars = 0
            wars = db.get_wars(status="ongoing")
            for war in wars:
                a = war.get("attacker_id")
                d = war.get("defender_id")
                if a in members or d in members:
                    active_wars += 1

            alliances.append({
                "name": data.get('name', 'Unknown'),
                "leader_id": data.get('leader_id', ''),
                "member_count": len(members),
                "member_names": member_names,
                "created_at": data.get('created_at', ''),
                "active_wars": active_wars
            })

        return alliances

    except Exception as e:
        logger.exception(f"Error getting alliance info: {e}")
        return []


def get_leaderboard_by_category(category, limit=20):
    """Get leaderboard for specific category"""
    try:
        if db is None:
            initialize_services()
        civilizations = db.get_all_civilizations()

        if not civilizations:
            logger.info("No civilizations found for leaderboard")
            return []

        leaderboard = []
        for civ in civilizations:
            ideology = civ.get('ideology', 'None')
            if ideology is None:
                ideology = "None"

            entry = {
                "name": civ['name'],
                "user_id": civ['user_id'],
                "ideology": ideology
            }

            if category == 'power':
                entry['value'] = civ_manager.get_civilization_power(civ['user_id'])
                entry['display'] = format_number(entry['value'])
            elif category == 'population':
                entry['value'] = civ['population']['citizens']
                entry['display'] = format_number(entry['value'])
            elif category == 'military':
                entry['value'] = civ['military']['soldiers'] + civ['military']['spies']
                entry['display'] = format_number(entry['value'])
            elif category == 'resources':
                entry['value'] = sum(civ['resources'].values())
                entry['display'] = format_number(entry['value'])
            elif category == 'happiness':
                entry['value'] = civ['population']['happiness']
                entry['display'] = f"{entry['value']}%"

            leaderboard.append(entry)

        leaderboard.sort(key=lambda x: x['value'], reverse=True)
        return leaderboard[:limit]

    except Exception as e:
        logger.exception(f"Error getting {category} leaderboard: {e}")
        return []


def get_time_ago(timestamp):
    """Get human-readable time ago string"""
    now = datetime.now()
    if isinstance(timestamp, str):
        try:
            timestamp = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
        except:
            return "Unknown"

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

    return event_icons.get(event_type, "📰")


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
    return render_template('index.html',
                           stats=get_empty_stats(),
                           top_civs=[],
                           recent_events=[],
                           alliances=[],
                           error="Page not found"), 404


@app.errorhandler(500)
def internal_error(error):
    return render_template('index.html',
                           stats=get_empty_stats(),
                           top_civs=[],
                           recent_events=[],
                           alliances=[],
                           error="Internal server error"), 500


if __name__ == '__main__':
    # Get port from environment variable or default to 5000
    port = int(os.environ.get('PORT', 5000))
    logger.info(f"Starting server on port {port}")
    app.run(host='0.0.0.0', port=port, debug=False)
