"""New-player tutorial: guided 8-step questline (pure logic + persistence).

No tutorial/onboarding system existed before this module (audit
2026-12-26: only daily quests + their claim streak). This extends the
existing machinery instead of duplicating it:

  * Step completion is auto-detected from real civilization state
    (territories, bonuses, wonders, union, quest profile/today's quest
    counters, season snapshot) plus command-completion tags recorded by
    the cog's own ``on_command_completion`` listener into the new
    ``tutorial_progress`` collection — no existing file needs a hook.
  * Rewards are paid once, inside one Firestore transaction that
    re-reads civ + progress + quest docs, so double-clicking Claim or
    racing ``.tutorial claim`` cannot pay twice (same pattern as
    Database.claim_daily_quests / unlock_achievements).

Balance: step rewards total 1,200 gold one-time — roughly one day of
daily-quest income (~750-1,250) spread across the whole onboarding.
Established ("veteran") civilizations whose steps are already satisfied
auto-complete them too, but each step pays at most
``VETERAN_STEP_CAP`` (25 gold, 200 max total) so the rollout is not a
windfall. Veteran status is decided once, the first time the tutorial
is opened/claimed, and persisted on the progress doc.

Persistence (new collection only, backwards-compatible):
  tutorial_progress/{user_id}
      {user_id, actions: [tag, ...], claimed_steps: [step_id, ...],
       skipped: bool, veteran: bool, started_at, updated_at,
       completed_at|skipped_at}

Sync/blocking (Firestore) — callers run these via asyncio.to_thread.
"""
import logging
from datetime import date, datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "tutorial_progress"
VETERAN_STEP_CAP = 25
VETERAN_AGE = timedelta(hours=48)

STEPS = [
    {"id": "founding", "title": "Found your civilization",
     "instruction": "Create your nation with `.start <name>`.",
     "reward_gold": 100},
    {"id": "gather", "title": "Gather resources",
     "instruction": "Run `.gather` (or `.work` / `.farm` / `.mine`) to "
                    "bring in resources.",
     "reward_gold": 100},
    {"id": "tax", "title": "Passive tax",
     "instruction": "Run `.tax` — citizens pay hourly into your "
                    "treasury; `.tax <0-30>` sets the rate.",
     "reward_gold": 100},
    {"id": "build_buy", "title": "Build or buy something",
     "instruction": "Visit `.store` and buy an upgrade, or train "
                    "soldiers with `.buysoldiers`.",
     "reward_gold": 150},
    {"id": "territory_map", "title": "See your land",
     "instruction": "View the world with `.map`, check `.territories`, "
                    "or claim land with `.expand`.",
     "reward_gold": 150},
    {"id": "quests", "title": "Daily quests",
     "instruction": "Open `.quests` — finishing 3 a day pays "
                    "~750-1,250 gold. Claim with `.questclaim`.",
     "reward_gold": 150},
    {"id": "alliance_trade_spy", "title": "Meet your neighbours",
     "instruction": "Propose `.ally` or `.trade` to another ruler, or "
                    "scout one with `.spy @user scout`. No humans "
                    "online? `.bots` — 🟢 (EASY) bot countries accept "
                    "most alliances (`.ally Kingdom of Prussia Iron Pact`).",
     "reward_gold": 200},
    {"id": "war_justify", "title": "Justify, then declare",
     "instruction": "No instant wars! `.justify <nation>` → pick "
                    "🏴 conquest / 🕊️ liberation / 🎭 puppet → wait "
                    "1 minute → `.declare <nation>` → `.attack`. "
                    "Winning? `.annex <nation>` chooses: annex land "
                    "(50/province, 1,000 cap), puppet them (500, "
                    "they pay up to 1,000/15min, less if you're rich), "
                    "or liberate their "
                    "conquests. 🏛️ Every nation has a CAPITAL "
                    "(+20% defence, shown in `.status`): capture "
                    "the enemy capital and their nation CRUMBLES "
                    "— winner takes all, big empires split into "
                    "successor states (Soviet→Free Russia). "
                    "Defend yours!",
     "reward_gold": 150},
    {"id": "wonders_season", "title": "Wonders & seasons",
     "instruction": "Browse `.wonders` for permanent buffs and "
                    "`.season` for this week's standings race.",
     "reward_gold": 250},
]
BY_ID = {s["id"]: s for s in STEPS}
TOTAL_REWARD = sum(s["reward_gold"] for s in STEPS)          # 1,350
VETERAN_TOTAL_CAP = VETERAN_STEP_CAP * len(STEPS)            # 225

# command name -> tutorial action tags it proves. Matched on the
# completed command's name by the cog listener (same approach as
# bot.quests.COUNTER_COMMANDS). .tutorial/.daily themselves are absent
# so opening the tutorial never completes a step.
COMMAND_ACTIONS = {
    "gather": {"gather"}, "farm": {"gather"}, "mine": {"gather"},
    "harvest": {"gather"}, "fish": {"gather"}, "drill": {"gather"},
    "labor": {"gather"},
    "tax": {"tax"}, "work": {"gather", "tax"},
    "store": {"build_buy"}, "blackmarket": {"build_buy"},
    "buycard": {"build_buy"}, "buysoldiers": {"build_buy"},
    "buytech": {"build_buy"}, "train": {"build_buy"},
    "build": {"build_buy"}, "upgrade": {"build_buy"},
    "map": {"territory_map"}, "territories": {"territory_map"},
    "states": {"territory_map"}, "expand": {"territory_map"},
    "rapidexpansion": {"territory_map"}, "reclaim": {"territory_map"},
    "quests": {"quests"}, "questclaim": {"quests"},
    "ally": {"alliance_trade_spy"}, "acceptally": {"alliance_trade_spy"},
    "trade": {"alliance_trade_spy"}, "accepttrade": {"alliance_trade_spy"},
    "send": {"alliance_trade_spy"}, "spy": {"alliance_trade_spy"},
    "spyname": {"alliance_trade_spy"}, "unite": {"alliance_trade_spy"},
    "justify": {"war_justify"}, "declare": {"war_justify"},
    "wonders": {"wonders_season"}, "season": {"wonders_season"},
    "seasonclaim": {"wonders_season"}, "event": {"wonders_season"},
}


def actions_for_command(command_name):
    return set(COMMAND_ACTIONS.get((command_name or "").lower(), ()))


def _as_datetime(now):
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, datetime):
        return now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    if isinstance(now, date):
        return datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
    raise TypeError(f"now must be datetime/date/None, got {type(now)!r}")


def _parse_created(civ):
    raw = (civ or {}).get("created_at")
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(str(raw))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def is_veteran(civ, now=None, quest_profile=None):
    """Established civ at first tutorial contact (reward-capped).

    Age is the main signal (existing players at rollout); the stat
    signals catch old civs whose created_at predates that field.
    """
    civ = civ or {}
    created = _parse_created(civ)
    if created is not None and _as_datetime(now) - created >= VETERAN_AGE:
        return True
    if int((quest_profile or {}).get("total_claimed", 0) or 0) >= 10:
        return True
    if civ.get("wonders"):
        return True
    return int((civ.get("military") or {}).get("tech_level", 1) or 1) >= 3


def step_payout(step, veteran):
    return min(step["reward_gold"], VETERAN_STEP_CAP) if veteran \
        else step["reward_gold"]


def step_satisfied(step_id, civ, progress=None, extras=None):
    """Auto-detect one step from civ state + recorded actions + extras.

    extras: {"quest_counters": today's daily-quest counters,
             "quest_profile": daily_quest_profiles doc,
             "season_snapshot": bool}
    """
    civ = civ or {}
    actions = set((progress or {}).get("actions") or [])
    extras = extras or {}
    counters = extras.get("quest_counters") or {}
    resources = civ.get("resources") or {}
    military = civ.get("military") or {}
    union = civ.get("union") or {}

    if step_id == "founding":
        return bool(civ)
    if step_id == "gather":
        total = sum(v for v in resources.values()
                    if isinstance(v, (int, float)))
        return ("gather" in actions
                or int(counters.get("economy_actions", 0) or 0) >= 1
                or total > 1100)  # starter stockpile totals 1,000
    if step_id == "tax":
        return "tax" in actions
    if step_id == "build_buy":
        return ("build_buy" in actions
                or bool(civ.get("bonuses"))
                or bool(civ.get("purchased_cards"))
                or len(civ.get("hyper_items") or []) > 1
                or int(military.get("soldiers", 10) or 0) > 10
                or int(military.get("tech_level", 1) or 1) > 1
                or int(counters.get("store_actions", 0) or 0) >= 1)
    if step_id == "territory_map":
        return ("territory_map" in actions
                or bool(civ.get("owned_territories"))
                or int(counters.get("map_views", 0) or 0) >= 1
                or int(counters.get("territory_actions", 0) or 0) >= 1)
    if step_id == "quests":
        return ("quests" in actions
                or int((extras.get("quest_profile") or {})
                       .get("total_claimed", 0) or 0) > 0)
    if step_id == "alliance_trade_spy":
        return ("alliance_trade_spy" in actions
                or len(union.get("members") or []) >= 2
                or int(counters.get("diplomacy_actions", 0) or 0) >= 1)
    if step_id == "war_justify":
        return ("war_justify" in actions
                or bool(civ.get("war_justifications"))
                or bool(civ.get("puppets"))
                or int(military.get("soldiers", 0) or 0) >= 100)
    if step_id == "wonders_season":
        return ("wonders_season" in actions
                or bool(civ.get("wonders"))
                or bool(extras.get("season_snapshot")))
    return False


def evaluate_steps(civ, progress=None, extras=None, veteran=False):
    """Display/claim rows for every step, in order."""
    progress = progress or {}
    claimed = set(progress.get("claimed_steps") or [])
    rows = []
    for step in STEPS:
        # Veterans have already played the game (some steps, e.g. tax,
        # leave no state trace to prove it): every step auto-completes
        # for them, at the capped payout.
        satisfied = veteran or step_satisfied(
            step["id"], civ, progress, extras)
        rows.append({
            "step": step,
            "satisfied": satisfied,
            "claimed": step["id"] in claimed,
            "claimable": satisfied and step["id"] not in claimed
                         and not progress.get("skipped"),
            "payout": step_payout(step, veteran),
        })
    return rows


def progress_summary(progress):
    """One line for .status (coordinator integration); None when the
    tutorial was never opened, skipped, or fully claimed."""
    progress = progress or {}
    if not progress or progress.get("skipped"):
        return None
    claimed = len(set(progress.get("claimed_steps") or []) & set(BY_ID))
    if claimed >= len(STEPS):
        return None
    return f"🎓 Tutorial: {claimed}/{len(STEPS)} steps claimed — `.tutorial`"


# ------------------------------------------------------------------ db
def _run_transaction(db, fn):
    runner = getattr(db, "_run_transaction", None)
    if callable(runner):
        return runner(fn)
    raise RuntimeError("Database transaction helper unavailable")


def _extras(db, user_id, today):
    """Quest/season signals for step detection (plain reads)."""
    from bot.seasons import week_id_for
    quest_doc = db.client.collection("daily_quests").document(
        f"{user_id}_{today.isoformat()}").get()
    profile_doc = db.client.collection("daily_quest_profiles").document(
        str(user_id)).get()
    season_doc = db.client.collection("seasons").document(
        f"{week_id_for(today)}_{user_id}").get()
    return {
        "quest_counters": ((quest_doc.to_dict() or {}).get("counters") or {})
                          if quest_doc.exists else {},
        "quest_profile": (profile_doc.to_dict() or {})
                         if profile_doc.exists else {},
        "season_snapshot": season_doc.exists,
    }


def get_progress(db, user_id):
    doc = db.client.collection(COLLECTION).document(str(user_id)).get()
    return (doc.to_dict() or {}) if doc.exists else {}


def ensure_progress(db, user_id, civ, now=None):
    """Create the progress doc / stamp veteran+started_at once.

    Returns (progress, extras) for display. Safe to call repeatedly.
    """
    user_id = str(user_id)
    now = _as_datetime(now)
    extras = _extras(db, user_id, now.date())

    def _txn(txn):
        ref = db.client.collection(COLLECTION).document(user_id)
        doc = ref.get(transaction=txn)
        progress = (doc.to_dict() or {}) if doc.exists else {}
        updates = {}
        if "veteran" not in progress:
            updates["veteran"] = is_veteran(
                civ, now, extras["quest_profile"])
        if not progress.get("started_at"):
            updates["started_at"] = now.isoformat()
        if updates or not doc.exists:
            updates.update({"user_id": user_id,
                            "updated_at": now.isoformat()})
            txn.set(ref, updates, merge=True)
            progress.update(updates)
        return progress

    return _run_transaction(db, _txn), extras


def record_action(db, user_id, command_name, now=None):
    """Record tutorial action tags for a completed command.

    Returns the tags recorded ([] for unmapped commands). One small
    transaction so concurrent commands can't clobber each other's tags.
    """
    tags = actions_for_command(command_name)
    if not tags:
        return []
    user_id = str(user_id)
    now = _as_datetime(now)

    def _txn(txn):
        ref = db.client.collection(COLLECTION).document(user_id)
        doc = ref.get(transaction=txn)
        progress = (doc.to_dict() or {}) if doc.exists else {}
        actions = sorted(set(progress.get("actions") or []) | tags)
        if actions != sorted(progress.get("actions") or []):
            txn.set(ref, {"user_id": user_id, "actions": actions,
                          "updated_at": now.isoformat()}, merge=True)
        return sorted(tags)

    return _run_transaction(db, _txn)


def claim_tutorial(db, user_id, now=None):
    """Pay every satisfied, unclaimed step exactly once, atomically.

    Returns {"status": "no_civ"|"skipped"|"claimed"|"nothing",
             "claimed_steps": [ids], "gold": int, "veteran": bool,
             "progress": {...}, "rows": evaluate_steps(...)}.
    """
    user_id = str(user_id)
    now = _as_datetime(now)
    today = now.date()
    from bot.seasons import week_id_for

    def _txn(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        prog_ref = db.client.collection(COLLECTION).document(user_id)
        quest_ref = db.client.collection("daily_quests").document(
            f"{user_id}_{today.isoformat()}")
        profile_ref = db.client.collection(
            "daily_quest_profiles").document(user_id)
        season_ref = db.client.collection("seasons").document(
            f"{week_id_for(today)}_{user_id}")
        # All reads before any write (Firestore transaction rule).
        civ_doc = civ_ref.get(transaction=txn)
        prog_doc = prog_ref.get(transaction=txn)
        quest_doc = quest_ref.get(transaction=txn)
        profile_doc = profile_ref.get(transaction=txn)
        season_doc = season_ref.get(transaction=txn)
        if not civ_doc.exists:
            return {"status": "no_civ", "claimed_steps": [], "gold": 0,
                    "veteran": False, "progress": {}, "rows": []}
        civ = civ_doc.to_dict() or {}
        progress = (prog_doc.to_dict() or {}) if prog_doc.exists else {}
        extras = {
            "quest_counters": ((quest_doc.to_dict() or {})
                               .get("counters") or {})
                              if quest_doc.exists else {},
            "quest_profile": (profile_doc.to_dict() or {})
                             if profile_doc.exists else {},
            "season_snapshot": season_doc.exists,
        }
        veteran = progress.get("veteran")
        if veteran is None:
            veteran = is_veteran(civ, now, extras["quest_profile"])
        rows = evaluate_steps(civ, progress, extras, veteran)
        if progress.get("skipped"):
            return {"status": "skipped", "claimed_steps": [], "gold": 0,
                    "veteran": veteran, "progress": progress, "rows": rows}
        claimable = [r for r in rows if r["claimable"]]
        gold = sum(r["payout"] for r in claimable)
        claimed = list(progress.get("claimed_steps") or []) + \
            [r["step"]["id"] for r in claimable]
        progress = {**progress, "user_id": user_id, "veteran": veteran,
                    "claimed_steps": claimed,
                    "started_at": progress.get("started_at")
                                  or now.isoformat(),
                    "updated_at": now.isoformat()}
        if len(set(claimed) & set(BY_ID)) >= len(STEPS):
            progress["completed_at"] = progress.get("completed_at") \
                or now.isoformat()
        txn.set(prog_ref, progress, merge=True)
        if gold:
            resources = dict(civ.get("resources") or {})
            resources["gold"] = resources.get("gold", 0) + gold
            txn.update(civ_ref, {"resources": resources,
                                 "last_active": now.isoformat()})
        return {"status": "claimed" if claimable else "nothing",
                "claimed_steps": [r["step"]["id"] for r in claimable],
                "gold": gold, "veteran": veteran, "progress": progress,
                "rows": evaluate_steps(civ, progress, extras, veteran)}

    result = _run_transaction(db, _txn)
    if result.get("gold"):
        db.invalidate_bulk_cache("civilizations")
    return result


def skip_tutorial(db, user_id, now=None):
    """Skip the tutorial, forfeiting unclaimed step rewards.

    Returns {"status": "skipped"|"already_skipped"|"already_complete",
             "progress": {...}}. Idempotent.
    """
    user_id = str(user_id)
    now = _as_datetime(now)

    def _txn(txn):
        ref = db.client.collection(COLLECTION).document(user_id)
        doc = ref.get(transaction=txn)
        progress = (doc.to_dict() or {}) if doc.exists else {}
        claimed = set(progress.get("claimed_steps") or []) & set(BY_ID)
        if len(claimed) >= len(STEPS):
            return {"status": "already_complete", "progress": progress}
        if progress.get("skipped"):
            return {"status": "already_skipped", "progress": progress}
        progress = {**progress, "user_id": user_id, "skipped": True,
                    "skipped_at": now.isoformat(),
                    "started_at": progress.get("started_at")
                                  or now.isoformat(),
                    "updated_at": now.isoformat()}
        txn.set(ref, progress, merge=True)
        return {"status": "skipped", "progress": progress}

    return _run_transaction(db, _txn)
