"""Weekly seasons: power-gained standings, top-3 rewards, hall of fame.

A season is one ISO week (Mon 00:00 UTC -> next Mon 00:00 UTC). Each
player's score is *power gained during the week*: current power minus a
snapshot taken the first time they are sighted that week. That makes
the race about growth, not about who has played longest — a brand-new
civilization snapshots at starting power and competes on equal footing.

Persistence (new collections only, nothing existing is reshaped):
  seasons/{week_id}_{user_id}   one snapshot/claim doc per player-week
      {week_id, user_id, name, snapshot_power, snapshot_at,
       claimed, claimed_rank, claimed_reward, claimed_at}
  season_results/{week_id}      frozen final standings for an ended week
      {week_id, week_start, week_end, finalized_at, participants,
       rows: [{rank, user_id, name, snapshot_power, final_power,
               delta, claimed}, ...]}   (top 10 rows kept)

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

Rewards (top 3, positive gain required) are sized against the existing
economy: a full day of daily quests pays ~750-1,250 gold-equivalent,
achievements pay 250-2,500 gold once. A weekly podium at
3,000/2,000/1,250 gold + food is a real prize without dwarfing a week
of normal play.

All functions take an injectable `now` (datetime or date) so tests are
deterministic. Sync/blocking (Firestore) — callers run them via
asyncio.to_thread, same as the rest of Database.
"""
import logging
from datetime import date, datetime, timedelta, timezone

logger = logging.getLogger(__name__)

SEASONS_COLLECTION = "seasons"
RESULTS_COLLECTION = "season_results"
TOP_N = 3
ROWS_KEPT = 10
SEASON_REWARDS = {
    1: {"gold": 3000, "food": 1000},
    2: {"gold": 2000, "food": 750},
    3: {"gold": 1250, "food": 500},
}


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
    """Power of a civilization dict.

    Same formula as CivilizationManager.get_civilization_power (the one
    .leaderboard uses), but computed from an already-fetched dict so
    standings don't re-read every civ through the manager's cache.
    Missing sections count as zero instead of raising, so one malformed
    civ can't zero the whole table.
    """
    civ = civ or {}
    resources = civ.get("resources") or {}
    population = civ.get("population") or {}
    military = civ.get("military") or {}
    territory = civ.get("territory") or {}
    bonuses = civ.get("bonuses") or {}
    total = (
        sum(v for v in resources.values() if isinstance(v, (int, float))) // 25
        + population.get("citizens", 0)
        + military.get("soldiers", 0) * 3
        + military.get("spies", 0) * 5
        + military.get("tech_level", 0) * 50
        + territory.get("land_size", 0) // 500
        + max(0, population.get("happiness", 0))
    )
    return int(total * (1 + bonuses.get("defense_strength", 0) / 100))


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
        baseline = int(snap.get("snapshot_power", current))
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
    # positions (no shared ranks) so top-3 is always exactly 3 people.
    rows.sort(key=lambda r: (-r["delta"], -r["current_power"], r["user_id"]))
    for i, row in enumerate(rows, start=1):
        row["rank"] = i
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
    delta = civilization_power(civ) - int(snap.get("snapshot_power", 0))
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
                   "final_power", "delta", "claimed")}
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
    """Claim a top-3 reward for an ended week (default: previous week).

    Idempotent and transactional: the frozen rank, the per-player
    claimed flag and the resource grant are checked/written in one
    transaction, so double-clicks and .seasonclaim races pay once.
    Returns {status, week_id, rank, delta, reward} where status is one
    of claimed / already_claimed / not_top_3 / no_positive_gain /
    week_not_ended / no_civilization.
    """
    now = _as_datetime(now)
    user_id = str(user_id)
    week_id = week_id or previous_week_id(now)
    base = {"week_id": week_id, "rank": None, "delta": None, "reward": {}}
    if not is_week_ended(week_id, now):
        return {**base, "status": "week_not_ended"}
    results = finalize_week(db, week_id, now)
    row = next((r for r in (results or {}).get("rows") or []
                if str(r.get("user_id")) == user_id), None)
    if row is None or int(row.get("rank", 99)) > TOP_N:
        return {**base, "status": "not_top_3",
                "rank": row.get("rank") if row else None,
                "delta": row.get("delta") if row else None}
    if int(row.get("delta", 0)) <= 0:
        return {**base, "status": "no_positive_gain",
                "rank": row["rank"], "delta": row["delta"]}
    reward = dict(SEASON_REWARDS[int(row["rank"])])

    def _txn(txn):
        civ_ref = db.client.collection("civilizations").document(user_id)
        season_ref = db.client.collection(SEASONS_COLLECTION).document(
            _doc_id(week_id, user_id))
        results_ref = db.client.collection(RESULTS_COLLECTION).document(week_id)
        civ_doc = civ_ref.get(transaction=txn)
        season_doc = season_ref.get(transaction=txn)
        results_doc = results_ref.get(transaction=txn)
        if not civ_doc.exists:
            return {**base, "status": "no_civilization"}
        season_data = (season_doc.to_dict() or {}) if season_doc.exists else {}
        if season_data.get("claimed"):
            return {**base, "status": "already_claimed",
                    "rank": season_data.get("claimed_rank", row["rank"]),
                    "delta": row["delta"],
                    "reward": season_data.get("claimed_reward") or {}}
        # Re-verify rank against the frozen doc inside the transaction.
        frozen_rows = ((results_doc.to_dict() or {}).get("rows") or []
                       ) if results_doc.exists else []
        frozen_row = next((r for r in frozen_rows
                           if str(r.get("user_id")) == user_id), None)
        if (frozen_row is None or int(frozen_row.get("rank", 99)) > TOP_N
                or int(frozen_row.get("delta", 0)) <= 0):
            return {**base, "status": "not_top_3"}
        civ_data = civ_doc.to_dict() or {}
        resources = dict(civ_data.get("resources") or {})
        for resource, amount in reward.items():
            resources[resource] = resources.get(resource, 0) + amount
        txn.update(civ_ref, {"resources": resources,
                             "last_active": now.isoformat()})
        txn.set(season_ref, {
            "week_id": week_id, "user_id": user_id,
            "name": civ_data.get("name", row.get("name", "Unknown")),
            "snapshot_power": row.get("snapshot_power", 0),
            "claimed": True, "claimed_rank": int(row["rank"]),
            "claimed_reward": reward, "claimed_at": now.isoformat(),
        }, merge=True)
        for r in frozen_rows:
            if str(r.get("user_id")) == user_id:
                r["claimed"] = True
        txn.update(results_ref, {"rows": frozen_rows})
        return {**base, "status": "claimed", "rank": int(row["rank"]),
                "delta": row["delta"], "reward": reward}

    result = _run_transaction(db, _txn)
    if result.get("status") == "claimed":
        try:
            db.invalidate_bulk_cache("civilizations")
        except Exception:
            pass
        try:
            db.log_event(user_id, "season_reward",
                         f"Season {week_id} rank #{result['rank']}",
                         f"Claimed season reward: {reward}")
        except Exception:
            pass
    return result


def hall_of_fame(db, limit=10):
    """Past champions for the dashboard / .season history.

    Returns a JSON-serializable list, most recent week first:
    [{week_id, week_start, week_end, finalized_at, participants,
      champions: [{rank, user_id, name, delta, final_power,
                   snapshot_power, claimed, reward}, ...top 3]}]
    Only finalized (ended + frozen) weeks appear.
    """
    weeks = []
    for doc in db.client.collection(RESULTS_COLLECTION).stream():
        data = doc.to_dict() or {}
        champions = []
        for row in sorted(data.get("rows") or [],
                          key=lambda r: r.get("rank", 99))[:TOP_N]:
            champions.append({
                "rank": row.get("rank"),
                "user_id": str(row.get("user_id")),
                "name": row.get("name", "Unknown"),
                "delta": row.get("delta", 0),
                "final_power": row.get("final_power", 0),
                "snapshot_power": row.get("snapshot_power", 0),
                "claimed": bool(row.get("claimed")),
                "reward": dict(SEASON_REWARDS.get(row.get("rank"), {})),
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
