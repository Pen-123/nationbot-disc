"""Weekly seasons: power-gained standings, placement rewards, hall of fame.

A season is one ISO week (Mon 00:00 UTC -> next Mon 00:00 UTC). Each
player's score is *power gained during the week*: current power minus a
snapshot taken the first time they are sighted that week. That makes
the race about growth, not about who has played longest — a brand-new
civilization snapshots at starting power and competes on equal footing.

Persistence (new collections only, nothing existing is reshaped):
  seasons/{week_id}_{user_id}   one snapshot/claim doc per player-week
      {week_id, user_id, name, snapshot_power, snapshot_at,
       claimed, claimed_rank, claimed_reward, claimed_title,
       claimed_tier, claimed_at}
  season_results/{week_id}      frozen final standings for an ended week
      {week_id, week_start, week_end, finalized_at, participants,
       rows: [{rank, user_id, name, snapshot_power, final_power,
               delta, claimed, reward, title, tier,
               claimed_reward?, claimed_title?}, ...]}
      (top 50 rows kept, so participation rewards stay claimable;
       `participants` is the full field size, not len(rows))
  civilizations/{user_id}       gains season_title (latest, display
      string) + season_titles (last 12 {week_id, rank, title}) on a
      top-10 claim. Titles are cosmetic only: the achievements title
      ladder is derived from unlock counts and HyperItems are powerful
      consumables, so neither existing system is a safe weekly grant.

Why freeze? Power keeps changing after the week ends, so standings
recomputed on Wednesday would credit Monday-Wednesday gains to last
week. finalize_week() freezes an ended week's standings the first
time anyone finalizes/claims (create-if-absent transaction; first
freeze wins). For exact week-boundary fairness the coordinator may
call finalize_week() from a scheduled job right after Monday 00:00
UTC — until then the first claim freezes it, which is the documented
fallback. Only players with a snapshot that week are ranked in the
freeze (someone never sighted that week has no baseline and is not
retroactively ranked at delta 0).

Rewards (positive gain required) scale by placement and by field
size, sized against the existing economy: a full day of daily quests
pays ~750-1,250 gold-equivalent, so a week of quests is ~5,250-8,750.
Base table (fields of <=4 players): podium 5,000/3,500/2,500 gold,
ranks 4-10 taper 1,750 -> 400, and everyone else who grew gets a flat
250-gold participation reward (ranks 11-50, the frozen rows kept).
Food is 40% of gold throughout. Bigger fields pay more: +5% per
participant beyond 4, capped at x1.75 (19+ participants), applied to
ranks 1-10 only — participation stays flat so padding the field with
alts can't inflate it. Even capped, 1st place (8,750 gold) is about
one week of quest income for the single best grower in a large field,
not a multiple of it. The exact reward is frozen into the results row
at finalize time, so later table tweaks never change a claimable week.

Anti-loop: claiming adds resources, which is power. If the player
already has a snapshot for the *current* week, its baseline is raised
by exactly the power the reward granted, in the same transaction — a
season prize can never count as this week's growth. (No snapshot yet
needs no fix: first sight snapshots the post-reward power.)

All functions take an injectable `now` (datetime or date) so tests are
deterministic. Sync/blocking (Firestore) — callers run them via
asyncio.to_thread, same as the rest of Database.
"""
import logging
from datetime import date, datetime, timedelta, timezone

logger = logging.getLogger(__name__)

from bot.power import POWER_SCALE as _POWER_SCALE

SEASONS_COLLECTION = "seasons"
RESULTS_COLLECTION = "season_results"
PODIUM_N = 3
TOP_N = PODIUM_N  # back-compat alias (hall-of-fame podium size)
REWARD_RANKS = 10       # placement rewards; beyond this, participation
ROWS_KEPT = 50          # frozen rows, so ranks 11-50 can claim
# Base tables, before field-size scaling. SEASON_REWARDS stays the
# podium table: bot/commands/seasons.py renders its footer by
# iterating it with a medal per rank, so ranks 4-10 live separately.
SEASON_REWARDS = {
    1: {"gold": 5000, "food": 2000},
    2: {"gold": 3500, "food": 1400},
    3: {"gold": 2500, "food": 1000},
}
PLACEMENT_REWARDS = {
    4: {"gold": 1750, "food": 700},
    5: {"gold": 1250, "food": 500},
    6: {"gold": 1000, "food": 400},
    7: {"gold": 800, "food": 320},
    8: {"gold": 650, "food": 260},
    9: {"gold": 500, "food": 200},
    10: {"gold": 400, "food": 160},
}
_BASE_REWARDS = {**SEASON_REWARDS, **PLACEMENT_REWARDS}
PARTICIPATION_REWARD = {"gold": 250, "food": 100}
# Field-size scaling for ranks 1-10: +5% per participant beyond the
# first 4, capped at x1.75 (reached at 19 participants).
FIELD_BONUS_PER_PLAYER = 0.05
FIELD_BONUS_FREE_PLAYERS = 4
FIELD_MULTIPLIER_CAP = 1.75
SEASON_TITLES = {
    1: "🏆 Season Champion",
    2: "🥈 Season Runner-Up",
    3: "🥉 Season Bronze",
}
FINALIST_TITLE = "🏁 Season Finalist"  # ranks 4-10
MAX_SEASON_TITLES_KEPT = 12


def field_multiplier(participants):
    """Reward multiplier for a field of `participants` ranked players."""
    extra = max(0, int(participants or 0) - FIELD_BONUS_FREE_PLAYERS)
    return round(min(FIELD_MULTIPLIER_CAP,
                     1.0 + extra * FIELD_BONUS_PER_PLAYER), 2)


def season_tier(rank):
    """'podium' (1-3) / 'placement' (4-10) / 'participation' (11+)."""
    rank = int(rank or 0)
    if rank <= 0:
        return None
    if rank <= PODIUM_N:
        return "podium"
    if rank <= REWARD_RANKS:
        return "placement"
    return "participation"


def season_title_for(rank):
    """Cosmetic title for a rank, or None for participation ranks."""
    rank = int(rank or 0)
    if rank in SEASON_TITLES:
        return SEASON_TITLES[rank]
    if PODIUM_N < rank <= REWARD_RANKS:
        return FINALIST_TITLE
    return None


def season_reward_for(rank, participants=0, delta=1):
    """Exact reward dict for a rank in a field of `participants`.

    {} when there was no positive gain. Ranks 1-10 scale with field
    size (rounded to the nearest 10); participation is flat.
    """
    rank = int(rank or 0)
    if rank <= 0 or int(delta or 0) <= 0:
        return {}
    if rank > REWARD_RANKS:
        return dict(PARTICIPATION_REWARD)
    multiplier = field_multiplier(participants)
    return {resource: int(round(amount * multiplier / 10.0)) * 10
            for resource, amount in _BASE_REWARDS[rank].items()}


# ---------------------------------------------------------------- weeks
def _as_datetime(now):
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, datetime):
        return now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    if isinstance(now, date):
        return datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
    raise TypeError(f"now must be datetime/date/None, got {type(now)!r}")


def week_id_for(day):
    """ISO week id, e.g. '2026-W52'. Accepts date or datetime."""
    if isinstance(day, datetime):
        day = day.date()
    iso = day.isocalendar()
    return f"{iso[0]}-W{iso[1]:02d}"


def week_bounds(week_id):
    """(monday, next_monday) dates for a week id; end is exclusive."""
    year, _, week = str(week_id).partition("-W")
    monday = date.fromisocalendar(int(year), int(week), 1)
    return monday, monday + timedelta(days=7)


def current_week_id(now=None):
    return week_id_for(_as_datetime(now).date())


def previous_week_id(now=None):
    return week_id_for(_as_datetime(now).date() - timedelta(days=7))


def is_week_ended(week_id, now=None):
    _start, end = week_bounds(week_id)
    return _as_datetime(now).date() >= end


# ---------------------------------------------------------------- power
def civilization_power(civ):
    """Power of a civilization dict: the central bot.power formula
    (x35 rescale), computed from an already-fetched dict so
    standings don't re-read every civ through the manager's cache.
    Missing sections count as zero instead of raising, so one
    malformed civ can't zero the whole table. Agrees with
    CivilizationManager for un-prestiged civs."""
    from bot.power import civilization_power as _power
    return _power(civ)


def _baseline_power(snap, current=None):
    """Snapshot baseline in CURRENT (x35) power units.

    Snapshots taken before the 2026-12-28 rescale stored legacy
    power and carry no snapshot_power_scale; multiply those up by
    POWER_SCALE instead of reading the rescale as a giant fake
    weekly gain. New snapshots stamp the scale they were taken at.
    """
    from bot.power import POWER_SCALE
    raw = (snap or {}).get("snapshot_power", current)
    try:
        raw = int(raw or 0)
    except (TypeError, ValueError):
        raw = int(current or 0)
    scale = (snap or {}).get("snapshot_power_scale") or 1
    try:
        scale = int(scale)
    except (TypeError, ValueError):
        scale = 1
    if scale < POWER_SCALE:
        return raw * (POWER_SCALE // max(1, scale)) \
            if POWER_SCALE % max(1, scale) == 0 else \
            int(raw * POWER_SCALE / max(1, scale))
    return raw


# ---------------------------------------------------------------- helpers
def _doc_id(week_id, user_id):
    return f"{week_id}_{user_id}"


def _run_transaction(db, fn):
    runner = getattr(db, "_run_transaction", None)
    if callable(runner):
        return runner(fn)
    raise RuntimeError("Database transaction helper unavailable")


def _season_docs(db, week_id):
    """{user_id: snapshot doc} for one week."""
    docs = {}
    for doc in (db.client.collection(SEASONS_COLLECTION)
                .where("week_id", "==", week_id).stream()):
        data = doc.to_dict() or {}
        uid = str(data.get("user_id") or doc.id.split("_", 1)[-1])
        docs[uid] = data
    return docs


def ensure_snapshots(db, week_id, civs, now=None):
    """Snapshot every civ lacking one this week (first sight = baseline).

    Returns {user_id: snapshot doc}. Existing snapshots are never
    overwritten. New players are handled naturally: their first sight
    (whenever in the week it happens) is their baseline, so they only
    score growth after that moment.
    """
    now = _as_datetime(now)
    existing = _season_docs(db, week_id)
    for civ in civs or []:
        uid = str(civ.get("user_id") or "")
        if not uid or uid in existing:
            continue
        doc = {
            "week_id": week_id,
            "user_id": uid,
            "name": civ.get("name", "Unknown"),
            "snapshot_power": civilization_power(civ),
            "snapshot_power_scale": _POWER_SCALE,
            "snapshot_at": now.isoformat(),
            "claimed": False,
        }
        # Create-if-absent inside a transaction so two concurrent
        # .season calls can't overwrite each other's baseline with a
        # later (higher) power.
        def _txn(txn, uid=uid, doc=doc):
            ref = db.client.collection(SEASONS_COLLECTION).document(
                _doc_id(week_id, uid))
            snap = ref.get(transaction=txn)
            if snap.exists:
                return snap.to_dict() or doc
            txn.set(ref, doc)
            return doc
        existing[uid] = _run_transaction(db, _txn)
    return existing


def _rank_rows(civs_by_id, snapshots):
    rows = []
    for uid, snap in snapshots.items():
        civ = civs_by_id.get(uid)
        if civ is None:
            continue  # civilization deleted since snapshot
        current = civilization_power(civ)
        baseline = _baseline_power(snap, current)
        rows.append({
            "user_id": uid,
            "name": civ.get("name") or snap.get("name", "Unknown"),
            "snapshot_power": baseline,
            "current_power": current,
            "final_power": current,
            "delta": current - baseline,
            "claimed": bool(snap.get("claimed")),
        })
    # Deterministic: gain, then absolute power, then user id. Ranks are
    # positions (no shared ranks) so the podium is always exactly 3.
    rows.sort(key=lambda r: (-r["delta"], -r["current_power"], r["user_id"]))
    for i, row in enumerate(rows, start=1):
        row["rank"] = i
        # Live standings: a preview (the field can still grow, raising
        # the multiplier). finalize_week freezes this exact dict.
        row["reward"] = season_reward_for(i, len(rows), row["delta"])
        row["title"] = season_title_for(i)
        row["tier"] = season_tier(i)
    return rows


def _frozen_results(db, week_id):
    doc = db.client.collection(RESULTS_COLLECTION).document(week_id).get()
    return (doc.to_dict() or None) if doc.exists else None


def status_line(db, user_id, civ, now=None):
    """Cheap .status line: ONE snapshot doc read, no standings stream.
    None when the player has no snapshot yet this week (they join the
    season on first .season)."""
    week_id = current_week_id(now)
    doc = db.client.collection(SEASONS_COLLECTION).document(
        _doc_id(week_id, str(user_id))).get()
    if not doc.exists:
        return None
    snap = doc.to_dict() or {}
    delta = civilization_power(civ) - _baseline_power(snap, 0)
    sign = "+" if delta >= 0 else ""
    return (f"🏁 Season {week_id}: {sign}{delta:,} power gained "
            f"(standings: `.season`)")


def season_standings(db, now=None, week_id=None, limit=None):
    """Standings for a week (default: current, live).

    Current week: snapshots are ensured for every existing civ (first
    sight), then ranked by power gained. Ended week: returns the
    frozen results if finalized, otherwise a live-computed preview
    over snapshot-holders only (final=False) without creating
    snapshots retroactively.
    Returns a JSON-serializable dict.
    """
    now = _as_datetime(now)
    week_id = week_id or current_week_id(now)
    start, end = week_bounds(week_id)
    frozen = _frozen_results(db, week_id)
    if frozen:
        rows = [dict(r, current_power=r.get("final_power", 0))
                for r in frozen.get("rows") or []]
        return {"week_id": week_id, "week_start": start.isoformat(),
                "week_end": end.isoformat(), "final": True,
                "participants": frozen.get("participants", len(rows)),
                "standings": rows[:limit] if limit else rows}
    civs = [c for c in (db.get_all_civilizations() or [])
            if not c.get("is_bot")]  # bots never take season prizes
    civs_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}
    if week_id == current_week_id(now):
        snapshots = ensure_snapshots(db, week_id, civs, now)
    else:
        snapshots = _season_docs(db, week_id)
    rows = _rank_rows(civs_by_id, snapshots)
    return {"week_id": week_id, "week_start": start.isoformat(),
            "week_end": end.isoformat(), "final": False,
            "participants": len(rows),
            "standings": rows[:limit] if limit else rows}


def finalize_week(db, week_id, now=None, force=False):
    """Freeze an ended week's standings (idempotent, first freeze wins).

    Returns the results dict, or None if the week hasn't ended yet
    (unless force=True, for a coordinator-run boundary job / tests).
    """
    now = _as_datetime(now)
    existing = _frozen_results(db, week_id)
    if existing:
        return existing
    if not force and not is_week_ended(week_id, now):
        return None
    # Bypass the 12s bulk cache: the freeze should use fresh power.
    try:
        db.invalidate_bulk_cache("civilizations")
    except Exception:
        pass
    civs = [c for c in (db.get_all_civilizations() or [])
            if not c.get("is_bot")]
    civs_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}
    snapshots = _season_docs(db, week_id)
    rows = _rank_rows(civs_by_id, snapshots)
    start, end = week_bounds(week_id)
    results = {
        "week_id": week_id,
        "week_start": start.isoformat(),
        "week_end": end.isoformat(),
        "finalized_at": now.isoformat(),
        "participants": len(rows),
        "rows": [{k: r[k] for k in
                  ("rank", "user_id", "name", "snapshot_power",
                   "final_power", "delta", "claimed", "reward",
                   "title", "tier")}
                 for r in rows[:ROWS_KEPT]],
    }

    def _txn(txn):
        ref = db.client.collection(RESULTS_COLLECTION).document(week_id)
        snap = ref.get(transaction=txn)
        if snap.exists:  # someone froze first; theirs stands
            return snap.to_dict()
        txn.set(ref, results)
        return results

    return _run_transaction(db, _txn)


def claim_season_reward(db, user_id, now=None, week_id=None):
    """Claim a placement/participation reward for an ended week
    (default: previous week).

    Every ranked player with positive gain can claim: podium (1-3),
    placement (4-10) and participation (11-50, the frozen rows kept)
    tiers, with ranks 1-10 scaled by the frozen field size.
    Idempotent and transactional: the frozen rank/reward, the
    per-player claimed flag, the resource grant, the title record and
    the current-week baseline adjustment are checked/written in one
    transaction, so double-clicks and .seasonclaim races pay once.
    Returns {status, week_id, rank, delta, reward, title, tier,
    participants, multiplier} where status is one of claimed /
    already_claimed / not_rewarded / no_positive_gain /
    week_not_ended / no_civilization.
    """
    now = _as_datetime(now)
    user_id = str(user_id)
    week_id = week_id or previous_week_id(now)
    base = {"week_id": week_id, "rank": None, "delta": None, "reward": {},
            "title": None, "tier": None, "participants": 0,
            "multiplier": 1.0}
    if not is_week_ended(week_id, now):
        return {**base, "status": "week_not_ended"}
    results = finalize_week(db, week_id, now)
    participants = int((results or {}).get("participants") or 0)
    row = next((r for r in (results or {}).get("rows") or []
                if str(r.get("user_id")) == user_id), None)
    if row is None:
        # Never ranked that week, or ranked below the frozen rows.
        return {**base, "status": "not_rewarded",
                "participants": participants}
    rank, delta = int(row["rank"]), int(row.get("delta", 0))
    info = {**base, "rank": rank, "delta": delta,
            "title": row.get("title") or season_title_for(rank),
            "tier": row.get("tier") or season_tier(rank),
            "participants": participants,
            "multiplier": (field_multiplier(participants)
                           if rank <= REWARD_RANKS else 1.0)}
    if delta <= 0:
        return {**info, "status": "no_positive_gain"}
    # Frozen reward wins (immune to later table changes); old frozen
    # docs without one fall back to computing from rank + field size.
    reward = dict(row.get("reward") or
                  season_reward_for(rank, participants, delta))
    title = info["title"]
    current_week = current_week_id(now)

    def _txn(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        season_ref = db.client.collection(SEASONS_COLLECTION).document(
            _doc_id(week_id, user_id))
        results_ref = db.client.collection(RESULTS_COLLECTION).document(week_id)
        current_ref = db.client.collection(SEASONS_COLLECTION).document(
            _doc_id(current_week, user_id))
        civ_doc = civ_ref.get(transaction=txn)
        season_doc = season_ref.get(transaction=txn)
        results_doc = results_ref.get(transaction=txn)
        current_doc = (current_ref.get(transaction=txn)
                       if current_week != week_id else None)
        if not civ_doc.exists:
            return {**info, "status": "no_civilization"}
        season_data = (season_doc.to_dict() or {}) if season_doc.exists else {}
        if season_data.get("claimed"):
            return {**info, "status": "already_claimed",
                    "rank": season_data.get("claimed_rank", rank),
                    "reward": season_data.get("claimed_reward") or {},
                    "title": season_data.get("claimed_title", title),
                    "tier": season_data.get("claimed_tier", info["tier"])}
        # Re-verify rank/reward against the frozen doc in-transaction.
        frozen = (results_doc.to_dict() or {}) if results_doc.exists else {}
        frozen_rows = frozen.get("rows") or []
        frozen_row = next((r for r in frozen_rows
                           if str(r.get("user_id")) == user_id), None)
        if frozen_row is None or int(frozen_row.get("delta", 0)) <= 0:
            return {**info, "status": "not_rewarded"}
        frozen_participants = int(frozen.get("participants") or participants)
        frozen_reward = dict(
            frozen_row.get("reward") or season_reward_for(
                int(frozen_row["rank"]), frozen_participants,
                int(frozen_row["delta"])))
        civ_data = civ_doc.to_dict() or {}
        resources = dict(civ_data.get("resources") or {})
        for resource, amount in frozen_reward.items():
            resources[resource] = resources.get(resource, 0) + amount
        civ_updates = {"resources": resources,
                       "last_active": now.isoformat()}
        if title:
            titles = [t for t in (civ_data.get("season_titles") or [])
                      if isinstance(t, dict)
                      and t.get("week_id") != week_id]
            titles.append({"week_id": week_id, "rank": rank,
                           "title": title})
            civ_updates["season_titles"] = titles[-MAX_SEASON_TITLES_KEPT:]
            civ_updates["season_title"] = f"{title} ({week_id})"
        txn.update(civ_ref, civ_updates)
        # Anti-loop: the prize is resources, i.e. power. Raise an
        # existing current-week baseline by the power it granted so
        # claiming last week never counts as growing this week.
        if current_doc is not None and current_doc.exists:
            power_gain = (civilization_power({**civ_data,
                                              "resources": resources})
                          - civilization_power(civ_data))
            if power_gain > 0:
                current_data = current_doc.to_dict() or {}
                from bot.power import POWER_SCALE as _PS
                txn.set(current_ref, {
                    "snapshot_power": _baseline_power(
                        current_data, 0) + power_gain,
                    "snapshot_power_scale": _PS,
                }, merge=True)
        txn.set(season_ref, {
            "week_id": week_id, "user_id": user_id,
            "name": civ_data.get("name", row.get("name", "Unknown")),
            "snapshot_power": row.get("snapshot_power", 0),
            "claimed": True, "claimed_rank": rank,
            "claimed_reward": frozen_reward, "claimed_title": title,
            "claimed_tier": info["tier"],
            "claimed_at": now.isoformat(),
        }, merge=True)
        for r in frozen_rows:
            if str(r.get("user_id")) == user_id:
                r["claimed"] = True
                r["claimed_reward"] = frozen_reward
                r["claimed_title"] = title
        txn.update(results_ref, {"rows": frozen_rows})
        return {**info, "status": "claimed", "reward": frozen_reward,
                "participants": frozen_participants}

    result = _run_transaction(db, _txn)
    if result.get("status") == "claimed":
        try:
            db.invalidate_bulk_cache("civilizations")
        except Exception:
            pass
        try:
            db.log_event(user_id, "season_reward",
                         f"Season {week_id} rank #{result['rank']}",
                         f"Claimed season reward: {result['reward']}")
        except Exception:
            pass
    return result


def hall_of_fame(db, limit=10):
    """Past champions for the dashboard / .season history.

    Returns a JSON-serializable list, most recent week first:
    [{week_id, week_start, week_end, finalized_at, participants,
      champions: [{rank, user_id, name, delta, final_power,
                   snapshot_power, claimed, reward, title, tier},
                  ...top 3]}]
    Only finalized (ended + frozen) weeks appear. `reward` is the
    field-scaled amount the champion can/could claim (the stored
    claimed_reward once claimed), not the unscaled base table.
    """
    weeks = []
    for doc in db.client.collection(RESULTS_COLLECTION).stream():
        data = doc.to_dict() or {}
        participants = int(data.get("participants") or 0)
        champions = []
        for row in sorted(data.get("rows") or [],
                          key=lambda r: r.get("rank", 99))[:PODIUM_N]:
            champions.append({
                "rank": row.get("rank"),
                "user_id": str(row.get("user_id")),
                "name": row.get("name", "Unknown"),
                "delta": row.get("delta", 0),
                "final_power": row.get("final_power", 0),
                "snapshot_power": row.get("snapshot_power", 0),
                "claimed": bool(row.get("claimed")),
                "reward": dict(row.get("claimed_reward")
                               or row.get("reward")
                               or season_reward_for(
                                   row.get("rank"), participants,
                                   row.get("delta", 0))),
                "title": row.get("claimed_title") or row.get("title")
                         or season_title_for(row.get("rank")),
                "tier": row.get("tier") or season_tier(row.get("rank")),
            })
        weeks.append({
            "week_id": data.get("week_id", doc.id),
            "week_start": data.get("week_start"),
            "week_end": data.get("week_end"),
            "finalized_at": data.get("finalized_at"),
            "participants": data.get("participants", 0),
            "champions": champions,
        })
    weeks.sort(key=lambda w: w["week_id"], reverse=True)
    return weeks[:limit] if limit else weeks
