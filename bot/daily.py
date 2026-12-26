"""Daily login streak: 7-day escalating reward calendar.

Distinct from the daily-quest claim streak (bot.quests.next_streak,
50x/day capped 350, paid on first quest claim): this is a pure
show-up-and-claim login reward, so it pays much less than quest
income. Rewards are 100/125/150/175/200/250/350 gold across the
7-day cycle — max 350/day and 1,350/week, vs ~750-1,250/day for a
full day of quests. Day 8 of an unbroken streak wraps to day 1.

Rules: one claim per UTC day (same boundary as quests/seasons);
claiming the day after your last claim extends the streak, missing
a full UTC day resets it to 1. Current + best streak are tracked.
Claiming is one Firestore transaction re-reading civ + streak doc,
so double-clicks / racing ``.daily claim`` cannot pay twice, and a
player with no civilization consumes nothing.

Persistence (new collection only, backwards-compatible):
  daily_streaks/{user_id}
      {user_id, streak, best_streak, last_claim_date (YYYY-MM-DD),
       total_claims, updated_at}

Sync/blocking (Firestore) — callers run these via asyncio.to_thread.
"""
import logging
from datetime import date, datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "daily_streaks"
REWARDS = [100, 125, 150, 175, 200, 250, 350]   # gold, cycle days 1-7
WEEK_TOTAL = sum(REWARDS)                        # 1,350


def _as_date(today):
    if today is None:
        return datetime.now(timezone.utc).date()
    if isinstance(today, datetime):
        return today.date()
    if isinstance(today, str):
        return date.fromisoformat(today)
    return today


def cycle_day_for_streak(streak):
    """1-7 position in the reward cycle for a streak length (>=1)."""
    return (max(1, int(streak)) - 1) % len(REWARDS) + 1


def reward_for_streak(streak):
    return REWARDS[cycle_day_for_streak(streak) - 1]


def preview(profile, today=None):
    """What claiming today would do, without writing anything.

    Returns {claimed_today, streak (live streak: 0 if broken/never),
    best_streak, next_streak, cycle_day, reward_today, broken}.
    `cycle_day`/`reward_today` describe today's claim (or the claim
    already made today).
    """
    today = _as_date(today)
    profile = profile or {}
    streak = int(profile.get("streak", 0) or 0)
    best = int(profile.get("best_streak", 0) or 0)
    last = profile.get("last_claim_date")
    if last == today.isoformat():
        return {"claimed_today": True, "streak": streak,
                "best_streak": max(best, streak), "next_streak": streak,
                "cycle_day": cycle_day_for_streak(streak),
                "reward_today": reward_for_streak(streak),
                "broken": False}
    alive = last == (today - timedelta(days=1)).isoformat() and streak > 0
    next_streak = streak + 1 if alive else 1
    return {"claimed_today": False, "streak": streak if alive else 0,
            "best_streak": best, "next_streak": next_streak,
            "cycle_day": cycle_day_for_streak(next_streak),
            "reward_today": reward_for_streak(next_streak),
            "broken": bool(last) and not alive}


def calendar_rows(profile, today=None):
    """7 rows {day, reward, state} for the calendar embed.

    state: "claimed" (earlier in this cycle), "today_claimed",
    "today" (claimable now), "upcoming".
    """
    info = preview(profile, today)
    position = info["cycle_day"]
    rows = []
    for day in range(1, len(REWARDS) + 1):
        if day < position:
            state = "claimed"
        elif day == position:
            state = "today_claimed" if info["claimed_today"] else "today"
        else:
            state = "upcoming"
        rows.append({"day": day, "reward": REWARDS[day - 1],
                     "state": state})
    return rows


def status_line(profile, today=None):
    """One line for .status (coordinator integration); None if the
    player has never claimed, so status stays unchanged for them."""
    if not profile:
        return None
    info = preview(profile, today)
    if info["claimed_today"]:
        return (f"🔥 Daily streak: {info['streak']} day(s) "
                f"(best {info['best_streak']}) — claimed today ✅")
    if info["streak"]:
        return (f"🔥 Daily streak: {info['streak']} day(s) "
                f"(best {info['best_streak']}) — `.daily` to keep it")
    return (f"🔥 Daily streak reset (best {info['best_streak']}) "
            f"— `.daily` to restart")


# ------------------------------------------------------------------ db
def _run_transaction(db, fn):
    runner = getattr(db, "_run_transaction", None)
    if callable(runner):
        return runner(fn)
    raise RuntimeError("Database transaction helper unavailable")


def get_profile(db, user_id):
    doc = db.client.collection(COLLECTION).document(str(user_id)).get()
    return (doc.to_dict() or {}) if doc.exists else {}


def claim_daily(db, user_id, today=None):
    """Claim today's login reward exactly once, atomically.

    Returns {"status": "no_civ"|"already_claimed"|"claimed",
             "streak", "best_streak", "cycle_day", "gold",
             "profile": {...}}.
    """
    user_id = str(user_id)
    today = _as_date(today)

    def _txn(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        ref = db.client.collection(COLLECTION).document(user_id)
        civ_doc = civ_ref.get(transaction=txn)
        doc = ref.get(transaction=txn)
        if not civ_doc.exists:
            return {"status": "no_civ", "streak": 0, "best_streak": 0,
                    "cycle_day": 1, "gold": 0, "profile": {}}
        profile = (doc.to_dict() or {}) if doc.exists else {}
        info = preview(profile, today)
        if info["claimed_today"]:
            return {"status": "already_claimed",
                    "streak": info["streak"],
                    "best_streak": info["best_streak"],
                    "cycle_day": info["cycle_day"], "gold": 0,
                    "profile": profile}
        streak = info["next_streak"]
        gold = info["reward_today"]
        profile = {
            "user_id": user_id,
            "streak": streak,
            "best_streak": max(info["best_streak"], streak),
            "last_claim_date": today.isoformat(),
            "total_claims": int(profile.get("total_claims", 0) or 0) + 1,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        civ = civ_doc.to_dict() or {}
        resources = dict(civ.get("resources") or {})
        resources["gold"] = resources.get("gold", 0) + gold
        txn.set(ref, profile, merge=True)
        txn.update(civ_ref, {"resources": resources,
                             "last_active": profile["updated_at"]})
        return {"status": "claimed", "streak": streak,
                "best_streak": profile["best_streak"],
                "cycle_day": info["cycle_day"], "gold": gold,
                "profile": profile}

    result = _run_transaction(db, _txn)
    if result.get("gold"):
        db.invalidate_bulk_cache("civilizations")
    return result
