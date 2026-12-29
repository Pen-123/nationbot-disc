"""Living-world events: droughts, floods, booms, plagues, gold rushes.

``maybe_world_event(db, rng, now)`` is the tick entry point (parent
wires it into the periodic loop; safe to call often):

* Bounded frequency: at most one event per ``MIN_GAP_SECONDS``
  (6h), and only ``EVENT_CHANCE`` per eligible tick, so a world
  event lands roughly every 9-24h of ticking — never a spam hose.
* One subregion (from bot.regions.PROVINCES) that actually has
  nations in it is picked; nations holding land there take the
  hit/bonus: happiness points + a capped %-of-stockpile resource
  change (Granaries soften food losses — capital_buildings).
* Commodity shock hook: a ``{resource, multiplier, reason, at}``
  entry is appended to ``pending_shocks`` on the
  ``economy_state/commodity_market`` doc IF that doc exists
  (the commodity-market module owns/consumes it); otherwise the
  shock is queued on ``world_events/state`` for it to pick up.
  Either way the shock is also recorded in the event history.
* State/history: ``world_events/state``
  ``{last_event_at, history: [event, ...] (newest last, cap 20),
  pending_shocks: [...]}``.
* Everything (affected civs + state + economy doc) is written in
  ONE transact_documents call; the cooldown is re-checked inside
  the transaction so two ticks racing cannot double-fire.
* Returns an announcement dict, or None when nothing happened
  (not due / chance missed / empty world).
"""
import logging
import random
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

COLLECTION = "world_events"
STATE_DOC = "state"
ECONOMY_COLLECTION = "economy_state"
ECONOMY_DOC = "commodity_market"
MIN_GAP_SECONDS = 6 * 3600
EVENT_CHANCE = 0.25
HISTORY_CAP = 20
MAX_AFFECTED = 30  # biggest landholders in the region first

# resource_pct: {resource: (pct_of_stockpile, absolute_cap)}
# shock: (resource, price multiplier) queued for the commodity market.
EVENTS = [
    {"id": "drought", "name": "Drought", "emoji": "🏜️",
     "happiness": -6, "resource_pct": {"food": (-0.08, 800)},
     "shock": ("food", 1.35),
     "text": "A brutal drought scorches {region}. Crops fail, "
             "granaries empty, and food prices spike."},
    {"id": "flood", "name": "Flood", "emoji": "🌊",
     "happiness": -5,
     "resource_pct": {"food": (-0.05, 600), "wood": (-0.04, 500)},
     "shock": ("food", 1.20),
     "text": "Rivers burst their banks across {region}. Fields "
             "and timber yards wash away."},
    {"id": "boom", "name": "Trade Boom", "emoji": "📈",
     "happiness": 5, "resource_pct": {"gold": (0.05, 1000)},
     "shock": ("stone", 1.15),
     "text": "Merchants flood into {region} — a trade boom fills "
             "coffers and builders scramble for stone."},
    {"id": "plague", "name": "Plague", "emoji": "🦠",
     "happiness": -8, "resource_pct": {"food": (-0.05, 600)},
     "shock": ("food", 1.25),
     "text": "Sickness spreads through {region}. Markets close, "
             "food grows scarce, and spirits sink."},
    {"id": "gold_rush", "name": "Gold Rush", "emoji": "⛏️",
     "happiness": 3, "resource_pct": {"gold": (0.08, 1500)},
     "shock": ("gold", 0.85),
     "text": "Gold is struck in {region}! Prospectors pour in and "
             "local treasuries swell."},
]
BY_ID = {e["id"]: e for e in EVENTS}


def _now(now=None):
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _region_of(province):
    """Subregion for a province, tolerating subdivided parents
    ('France' -> its states' subregion) and legacy names."""
    try:
        from bot.regions import (PROVINCE_TO_SUBREGION, states_of,
                                 translate_province)
        name = str(province)
        region = PROVINCE_TO_SUBREGION.get(name)
        if region:
            return region
        for state in states_of(name):
            region = PROVINCE_TO_SUBREGION.get(state)
            if region:
                return region
        translated = translate_province(name)
        if translated != name:
            return _region_of(translated)
    except Exception:
        return None
    return None


def _candidates(db):
    """{region: [civ, ...]} for regions with at least one nation
    holding land there (civ = get_all_civilizations row)."""
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        logger.exception("living_world: civ read failed")
        return {}
    by_region = {}
    for civ in civs:
        if not isinstance(civ, dict) or not civ.get("user_id"):
            continue
        regions = {_region_of(p)
                   for p in civ.get("owned_territories") or []}
        for region in regions - {None}:
            by_region.setdefault(region, []).append(civ)
    return by_region


def _apply_to_civ(civ, event):
    """(updates, applied_deltas) for one affected civ. Pure."""
    from bot import capital_buildings as _cb
    resources = dict(civ.get("resources") or {})
    deltas = {}
    for resource, (pct, cap) in event["resource_pct"].items():
        have = resources.get(resource, 0) or 0
        delta = int(max(-cap, min(cap, have * pct)))
        if delta < 0 and resource == "food":
            # Granaries soften drought/plague/flood food losses.
            delta = int(delta * _cb.food_loss_multiplier(civ))
        delta = max(delta, -int(have))  # never below zero
        if delta:
            resources[resource] = have + delta
            deltas[resource] = delta
    population = dict(civ.get("population") or {})
    try:
        happiness = int(population.get("happiness", 50))
    except (TypeError, ValueError):
        happiness = 50
    population["happiness"] = max(
        0, min(100, happiness + event["happiness"]))
    return {"resources": resources, "population": population}, deltas


def maybe_world_event(db, rng=None, now=None, force=False,
                      chance=EVENT_CHANCE,
                      min_gap=MIN_GAP_SECONDS):
    """Roll for a world event. Returns the event dict (with
    ``announcement`` text) or None. ``force=True`` skips the
    chance roll and the cooldown (admin/tests)."""
    rng = rng or random
    now = _now(now)
    # Chance rolled BEFORE the transaction: Firestore may retry the
    # mutator, and a re-roll inside could flip the outcome.
    if not force and rng.random() >= chance:
        return None
    by_region = _candidates(db)
    if not by_region:
        return None
    region = rng.choice(sorted(by_region))
    affected = sorted(
        by_region[region],
        key=lambda c: -len(c.get("owned_territories") or []),
    )[:MAX_AFFECTED]
    event = rng.choice(EVENTS)
    shock_resource, shock_mult = event["shock"]
    shock = {"resource": shock_resource, "multiplier": shock_mult,
             "reason": f"{event['name']} in {region}",
             "event_id": event["id"], "at": now.isoformat()}
    specs = ([("civilizations", str(c["user_id"])) for c in affected]
             + [(COLLECTION, STATE_DOC),
                (ECONOMY_COLLECTION, ECONOMY_DOC)])
    outcome = {}

    def _mutate(docs):
        state = docs.get((COLLECTION, STATE_DOC)) or {}
        last = _parse(state.get("last_event_at"))
        if not force:
            if last and (now - last).total_seconds() < min_gap:
                return (None, [])
        writes, hit = [], []
        for civ_row in affected:
            uid = str(civ_row["user_id"])
            civ = docs.get(("civilizations", uid))
            if civ is None:
                continue
            updates, deltas = _apply_to_civ(civ, event)
            writes.append(("update", "civilizations", uid, updates))
            hit.append({"user_id": uid,
                        "name": civ.get("name") or uid[:6],
                        "deltas": deltas,
                        "happiness": event["happiness"]})
        if not hit:
            return (None, [])
        record = {"id": event["id"], "name": event["name"],
                  "emoji": event["emoji"], "region": region,
                  "at": now.isoformat(),
                  "affected": [h["name"] for h in hit],
                  "shock": shock,
                  "text": event["text"].format(region=region)}
        history = [h for h in (state.get("history") or [])
                   if isinstance(h, dict)]
        history = (history + [record])[-HISTORY_CAP:]
        new_state = dict(state)
        new_state.update({"last_event_at": now.isoformat(),
                          "history": history})
        economy = docs.get((ECONOMY_COLLECTION, ECONOMY_DOC))
        if economy is not None:
            # Commodity market owns this doc: queue the shock
            # there for it to consume on its next tick.
            pending = [s for s in (economy.get("pending_shocks")
                                   or []) if isinstance(s, dict)]
            writes.append(("update", ECONOMY_COLLECTION,
                           ECONOMY_DOC,
                           {"pending_shocks": pending + [shock]}))
            shock_queued_in = f"{ECONOMY_COLLECTION}/{ECONOMY_DOC}"
        else:
            pending = [s for s in (state.get("pending_shocks")
                                   or []) if isinstance(s, dict)]
            new_state["pending_shocks"] = pending + [shock]
            shock_queued_in = f"{COLLECTION}/{STATE_DOC}"
        writes.append(("set", COLLECTION, STATE_DOC, new_state))
        record = dict(record, affected_detail=hit,
                      shock_queued_in=shock_queued_in)
        outcome["record"] = record
        return (record, writes)

    ok, result = db.transact_documents(specs, _mutate)
    if not ok or not result:
        return None
    names = ", ".join(result["affected"][:6])
    if len(result["affected"]) > 6:
        names += f" +{len(result['affected']) - 6} more"
    result["announcement"] = (
        f"{event['emoji']} **World event — {event['name']} in "
        f"{region}!** {result['text']} Affected: {names}. "
        f"({shock_resource} prices ×{shock_mult} on the commodity "
        f"market.)")
    return result


def recent_events(db, limit=5):
    """Newest-first event records from world_events/state."""
    try:
        doc = db.client.collection(COLLECTION).document(
            STATE_DOC).get()
        state = (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        logger.exception("living_world: state read failed")
        return []
    history = [h for h in (state.get("history") or [])
               if isinstance(h, dict)]
    return list(reversed(history))[:max(0, int(limit))]


def pending_shocks(db):
    """Queued commodity shocks, wherever they were queued
    (economy_state/commodity_market first, else world_events)."""
    shocks = []
    for collection, doc_id in ((ECONOMY_COLLECTION, ECONOMY_DOC),
                               (COLLECTION, STATE_DOC)):
        try:
            doc = db.client.collection(collection).document(
                doc_id).get()
            data = (doc.to_dict() or {}) if doc.exists else {}
        except Exception:
            continue
        shocks.extend(s for s in (data.get("pending_shocks") or [])
                      if isinstance(s, dict))
    return shocks
