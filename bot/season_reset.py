"""Seasonal resets (loop round 3): the big season, on top of the
weekly power-gained race in bot/seasons.py.

An admin starts a season (`.season start [days]`, default 30,
7-90). `.season info` shows number/length/end + live top-10 by
power. Ending a season (`.season end`, admin, confirm button; or
starting the next one) does, exactly once per season number:

1. Archive final standings -> season_archive/{n} (humans ranked by
   power, bots listed unranked) — `.season archive [n]` reads it.
2. Pay end-of-season rewards + titles to top-10 humans (reward
   lands AFTER the reset, so winners start the new season ahead;
   titles append to civ season_titles, cap 12, + season_wins).
3. Soft-reset every civ: resources/population/military/land back
   to starter values, owned territories released (territories
   docs owner_id cleared), navy/airforce/military_tech zeroed.
   PRESERVED: identity (name/ideology/region/flag), bank account
   + credit card (civ["bank"]), loan_credit + loans, purchased/
   selected cards, hyper items, prestige, titles, language.

Idempotency: the archive doc is written first and its existence
makes a repeat end a no-op ("already_ended"), so rewards/reset
can never double-apply for one season number. State lives in
season_meta/current. All functions are sync (call via to_thread).
"""
import copy
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

META_COLLECTION = "season_meta"
ARCHIVE_COLLECTION = "season_archive"
DEFAULT_LENGTH_DAYS = 30
MIN_LENGTH_DAYS = 7
MAX_LENGTH_DAYS = 90
STARTER = {
    "resources": {"gold": 500, "food": 300, "stone": 100,
                  "wood": 100},
    "population": {"citizens": 100, "happiness": 50, "hunger": 0,
                   "employed": 50},
    "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
    "territory": {"land_size": 1000},
}
# End-of-season table (bigger than the weekly race: this is the
# whole-season podium). Ranks 11+ get the participation pack.
END_REWARDS = {
    1: {"gold": 20000, "food": 8000, "stone": 3000, "wood": 3000},
    2: {"gold": 14000, "food": 5600, "stone": 2000, "wood": 2000},
    3: {"gold": 10000, "food": 4000, "stone": 1500, "wood": 1500},
    4: {"gold": 7000, "food": 2800},
    5: {"gold": 5500, "food": 2200},
    6: {"gold": 4500, "food": 1800},
    7: {"gold": 3500, "food": 1400},
    8: {"gold": 2800, "food": 1100},
    9: {"gold": 2200, "food": 900},
    10: {"gold": 1700, "food": 700},
}
PARTICIPATION_REWARD = {"gold": 750, "food": 300}
END_TITLES = {
    1: "👑 Season Sovereign",
    2: "🥈 Season Viceroy",
    3: "🥉 Season Marshal",
}
FINALIST_TITLE = "🏁 Season Finalist"  # ranks 4-10
MAX_TITLES_KEPT = 12
ROWS_KEPT = 100


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def clamp_length(days):
    try:
        days = int(days)
    except (TypeError, ValueError):
        return DEFAULT_LENGTH_DAYS
    return max(MIN_LENGTH_DAYS, min(MAX_LENGTH_DAYS, days))


def reward_for(rank):
    return dict(END_REWARDS.get(int(rank or 0),
                                PARTICIPATION_REWARD))


def title_for(rank):
    rank = int(rank or 0)
    if rank in END_TITLES:
        return END_TITLES[rank]
    if 3 < rank <= 10:
        return FINALIST_TITLE
    return None


def _meta(db):
    doc = db.client.collection(META_COLLECTION) \
        .document("current").get()
    return (doc.to_dict() or {}) if doc.exists else {}


def _save_meta(db, meta):
    db.client.collection(META_COLLECTION).document("current") \
        .set(meta)


def season_info(db, now=None):
    """Current season state + countdown (read-only)."""
    now = _now(now)
    meta = _meta(db)
    if not meta:
        return {"status": "not_started", "season_number": 1,
                "length_days": DEFAULT_LENGTH_DAYS,
                "started_at": None, "ends_at": None,
                "seconds_left": None, "expired": False}
    ends = _parse(meta.get("ends_at"))
    seconds_left = None
    if ends is not None:
        seconds_left = max(0, int((ends - now).total_seconds()))
    return {
        "status": meta.get("status", "active"),
        "season_number": int(meta.get("season_number") or 1),
        "length_days": int(meta.get("length_days")
                           or DEFAULT_LENGTH_DAYS),
        "started_at": meta.get("started_at"),
        "ends_at": meta.get("ends_at"),
        "seconds_left": seconds_left,
        "expired": bool(meta.get("status") == "active"
                        and ends is not None and now >= ends),
        "started_by": meta.get("started_by"),
    }


def _power(civ):
    try:
        from bot.civilization import CivilizationManager
        return int(CivilizationManager.power_from_civ(civ))
    except Exception:
        return 0


def standings(db, civs=None):
    """Live standings: humans ranked by power, bots unranked."""
    if civs is None:
        civs = db.get_all_civilizations() or []
    rows = []
    for civ in civs:
        uid = str(civ.get("user_id") or civ.get("id") or "")
        if not uid:
            continue
        rows.append({
            "user_id": uid,
            "name": civ.get("name") or uid,
            "power": _power(civ),
            "is_bot": bool(civ.get("is_bot")),
            "gold": int(((civ.get("resources") or {})
                         .get("gold") or 0)),
            "territories": len(civ.get("owned_territories") or []),
        })
    humans = sorted((r for r in rows if not r["is_bot"]),
                    key=lambda r: (-r["power"], r["name"]))
    for i, row in enumerate(humans, 1):
        row["rank"] = i
        row["reward"] = reward_for(i)
        row["title"] = title_for(i)
    bots = sorted((r for r in rows if r["is_bot"]),
                  key=lambda r: -r["power"])
    for row in bots:
        row["rank"] = None
    return humans + bots


def start_season(db, length_days=None, now=None, started_by=None):
    """Start the next season. If one is still active this is a
    rollover: the active season is ended (archive+rewards+soft
    reset) first, then the new one begins. Returns a summary."""
    now = _now(now)
    info = season_info(db, now=now)
    ended = None
    if info["status"] == "active":
        ended = end_season(db, now=now, ended_by=started_by)
        if ended["status"] not in ("ended", "already_ended"):
            return {"status": "error", "reason": "end_failed",
                    "ended": ended}
        number = info["season_number"] + 1
    elif info["status"] == "ended":
        number = info["season_number"] + 1
    else:  # not_started
        number = info["season_number"]
    length = clamp_length(length_days
                          if length_days is not None
                          else info["length_days"])
    meta = {
        "season_number": number, "status": "active",
        "length_days": length, "started_at": _iso(now),
        "ends_at": _iso(now + timedelta(days=length)),
        "started_by": str(started_by) if started_by else None,
    }
    _save_meta(db, meta)
    return {"status": "started", "season_number": number,
            "length_days": length, "started_at": meta["started_at"],
            "ends_at": meta["ends_at"], "ended_previous": ended}


def _soft_reset_civ(civ, reward):
    """Starter stats + end reward; preserved fields untouched
    (they simply aren't in the update dict)."""
    resources = dict(STARTER["resources"])
    for key, amount in (reward or {}).items():
        resources[key] = resources.get(key, 0) + int(amount)
    return {
        "resources": resources,
        "population": dict(STARTER["population"]),
        "military": dict(STARTER["military"]),
        "territory": dict(STARTER["territory"]),
        "owned_territories": [],
        "victory_achieved": False,
    }


def end_season(db, now=None, ended_by=None):
    """Archive + rewards/titles + soft reset, exactly once."""
    now = _now(now)
    info = season_info(db, now=now)
    if info["status"] == "not_started":
        return {"status": "error", "reason": "not_started"}
    number = info["season_number"]
    archive_ref = db.client.collection(ARCHIVE_COLLECTION) \
        .document(str(number))
    if archive_ref.get().exists:
        return {"status": "already_ended", "season_number": number}
    civs = db.get_all_civilizations() or []
    rows = standings(db, civs=civs)
    archive = {
        "season_number": number,
        "started_at": info["started_at"],
        "ended_at": _iso(now),
        "length_days": info["length_days"],
        "ended_by": str(ended_by) if ended_by else None,
        "standings": rows[:ROWS_KEPT],
        "participants": sum(1 for r in rows if not r["is_bot"]),
    }
    # Archive first: its existence is the once-only guard.
    archive_ref.set(copy.deepcopy(archive))

    by_id = {str(c.get("user_id") or c.get("id") or ""): c
             for c in civs}
    rank_of = {r["user_id"]: r for r in rows if r["rank"]}
    reset_count = 0
    for uid, civ in by_id.items():
        if not uid:
            continue
        row = rank_of.get(uid)
        reward = row["reward"] if row else {}
        updates = _soft_reset_civ(civ, reward)
        if row and row["title"]:
            titles = list(civ.get("season_titles") or [])
            titles.append({"season": number, "rank": row["rank"],
                           "title": row["title"]})
            updates["season_titles"] = titles[-MAX_TITLES_KEPT:]
            updates["season_title"] = row["title"]
            if row["rank"] == 1:
                updates["season_wins"] = \
                    int(civ.get("season_wins") or 0) + 1
        db.update_civilization(uid, updates)
        for coll, zero in (
                ("navy", {"frigate": 0, "destroyer": 0,
                          "battleship": 0, "aircraft_carrier": 0,
                          "submarine": 0}),
                ("airforce", {"fighter": 0, "attacker": 0,
                              "bomber": 0}),
                ("military_tech", {"ground_tech": 1,
                                   "naval_tech": 1,
                                   "air_tech": 1})):
            try:
                db.client.collection(coll).document(uid).set(zero)
            except Exception:
                logger.exception("season reset %s/%s", coll, uid)
        reset_count += 1
    # Release every owned territory back to unowned.
    released = 0
    try:
        for doc in db.client.collection("territories").stream():
            data = doc.to_dict() or {}
            if data.get("owner_id"):
                doc.reference.update({"owner_id": None})
                released += 1
    except Exception:
        logger.exception("season reset territory release")
    meta = _meta(db)
    meta.update({"status": "ended", "ended_at": _iso(now)})
    _save_meta(db, meta)
    try:
        db.invalidate_bulk_cache("civilizations", "territories")
    except Exception:
        pass
    return {"status": "ended", "season_number": number,
            "participants": archive["participants"],
            "reset_count": reset_count,
            "territories_released": released,
            "champion": next((r for r in rows if r["rank"] == 1),
                             None),
            "standings": rows[:10]}


def get_archive(db, season_number=None):
    """One archived season (latest when number omitted) or None."""
    coll = db.client.collection(ARCHIVE_COLLECTION)
    if season_number is not None:
        doc = coll.document(str(int(season_number))).get()
        return (doc.to_dict() or None) if doc.exists else None
    docs = [d.to_dict() or {} for d in coll.stream()]
    if not docs:
        return None
    return max(docs, key=lambda d: int(d.get("season_number")
                                       or 0))


def list_archives(db, limit=10):
    docs = [d.to_dict() or {}
            for d in db.client.collection(ARCHIVE_COLLECTION)
            .stream()]
    docs.sort(key=lambda d: -int(d.get("season_number") or 0))
    return [{"season_number": d.get("season_number"),
             "ended_at": d.get("ended_at"),
             "participants": d.get("participants"),
             "champion": next(
                 (r.get("name") for r in d.get("standings") or []
                  if r.get("rank") == 1), None)}
            for d in docs[:limit]]
