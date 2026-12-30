"""Era crises (roadmap loop round 1).

Each era (the admin `.era` roster era) has its own crisis events:
ancient plague, medieval famine, colonial revolt, modern crash...
A crisis lands on one nation with 3 choices (buttons in `.crisis`);
choices cost gold/food and move happiness, citizens, a temporary
income modifier, and queue a real commodity-market shock through
living_economy's pending_shocks. Unanswered crises auto-resolve
with the "do nothing" choice after 24h.

State on the civ doc:
  civ["crisis"] = {id, era, started_at, expires_at} | None
  civ["crisis_effect"] = {income_pct, until, label} | None
  civ["crisis_next_at"] = iso (cooldown after a crisis resolves)

Triggers: `.crisis` lazy roll for the caller, bot tick roll for
bots (auto-choice). combined_income_mult() is the single income
multiplier .tax/.work/bot-tick apply: tech income + refugee
workforce + active crisis effect.
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone

from bot import refugees as _refugees
from bot import tech_branches as _tech

logger = logging.getLogger(__name__)

CRISIS_TTL_HOURS = 24
COOLDOWN_DAYS = 3
ROLL_CHANCE = 0.5          # per .crisis check once cooldown passed
BOT_ROLL_CHANCE = 0.02     # per due bot tick

# choice: label, gold, food, happiness, citizens_pct, income_pct,
#         income_days, shock (resource, multiplier) | None, refugees
CRISES = {
    "ancient": [
        {"id": "ancient_plague", "emoji": "🦠",
         "title": "Plague in the Capital",
         "text": "A fever spreads through the markets and temples. "
                 "The priests demand action; the merchants demand "
                 "the roads stay open.",
         "choices": [
             {"label": "Quarantine the cities", "gold": 1500,
              "happiness": -4, "citizens_pct": -1,
              "income_pct": -15, "income_days": 3,
              "shock": ("food", 1.35)},
             {"label": "Fund healers & temples", "gold": 3000,
              "happiness": 3, "citizens_pct": -2,
              "income_pct": -5, "income_days": 2,
              "shock": None},
             {"label": "Do nothing", "gold": 0, "happiness": -12,
              "citizens_pct": -6, "income_pct": -20,
              "income_days": 3, "shock": ("food", 1.5),
              "refugees": True},
         ]},
        {"id": "ancient_omen", "emoji": "☄️",
         "title": "A Comet Over the Empire",
         "text": "A burning star crosses the sky. Omens are read, "
                 "mobs gather, and every cult in the capital has "
                 "an explanation.",
         "choices": [
             {"label": "State sacrifices & festivals", "gold": 1200,
              "food": 400, "happiness": 6, "income_pct": -5,
              "income_days": 2, "shock": None},
             {"label": "Arrest the doomsayers", "gold": 0,
              "happiness": -6, "income_pct": 5, "income_days": 2,
              "shock": ("wood", 0.85)},
             {"label": "Do nothing", "gold": 0, "happiness": -10,
              "citizens_pct": -2, "income_pct": -10,
              "income_days": 2, "shock": None, "refugees": True},
         ]},
    ],
    "medieval": [
        {"id": "medieval_famine", "emoji": "🌾",
         "title": "The Harvest Fails",
         "text": "Rain drowned the fields and the granaries echo. "
                 "Bread prices double by the week; villages look "
                 "to the crown.",
         "choices": [
             {"label": "Open the royal granaries", "food": 1500,
              "happiness": 5, "income_pct": -5, "income_days": 2,
              "shock": ("food", 0.75)},
             {"label": "Buy grain abroad", "gold": 3500,
              "happiness": 2, "income_pct": -10, "income_days": 3,
              "shock": ("food", 1.3)},
             {"label": "Do nothing", "gold": 0, "happiness": -14,
              "citizens_pct": -5, "income_pct": -15,
              "income_days": 3, "shock": ("food", 1.6),
              "refugees": True},
         ]},
        {"id": "medieval_revolt", "emoji": "🔥",
         "title": "Peasants Rise",
         "text": "Tax collectors were hanged in three villages. "
                 "A peasant host marches on the capital demanding "
                 "the old dues be restored.",
         "choices": [
             {"label": "Lower the dues", "gold": 0, "happiness": 8,
              "income_pct": -20, "income_days": 4, "shock": None},
             {"label": "Send the knights", "gold": 2000,
              "happiness": -8, "citizens_pct": -3,
              "income_pct": 5, "income_days": 2,
              "shock": ("stone", 1.2)},
             {"label": "Do nothing", "gold": 0, "happiness": -12,
              "citizens_pct": -4, "income_pct": -25,
              "income_days": 3, "shock": ("wood", 1.3),
              "refugees": True},
         ]},
    ],
    "colonial": [
        {"id": "colonial_revolt", "emoji": "🗽",
         "title": "Colonial Revolt",
         "text": "The colonies refuse the new tax and dump cargo "
                 "in the harbour. Pamphleteers talk of independence.",
         "choices": [
             {"label": "Repeal the tax", "gold": 0, "happiness": 6,
              "income_pct": -15, "income_days": 4,
              "shock": ("wood", 0.85)},
             {"label": "Send troops & warships", "gold": 4000,
              "happiness": -6, "citizens_pct": -2,
              "income_pct": -5, "income_days": 3,
              "shock": ("wood", 1.35)},
             {"label": "Do nothing", "gold": 0, "happiness": -12,
              "citizens_pct": -5, "income_pct": -30,
              "income_days": 4, "shock": ("food", 1.3),
              "refugees": True},
         ]},
        {"id": "colonial_piracy", "emoji": "🏴‍☠️",
         "title": "Pirates Rule the Trade Routes",
         "text": "Pirate fleets pick off merchantmen weekly. "
                 "Insurers triple their rates and captains refuse "
                 "to sail.",
         "choices": [
             {"label": "Fund a pirate-hunting fleet", "gold": 3000,
              "happiness": 4, "income_pct": 5, "income_days": 3,
              "shock": ("wood", 0.9)},
             {"label": "Pay the pirates off", "gold": 1800,
              "happiness": -3, "income_pct": -10,
              "income_days": 3, "shock": None},
             {"label": "Do nothing", "gold": 0, "happiness": -8,
              "income_pct": -25, "income_days": 4,
              "shock": ("stone", 1.25), "refugees": False},
         ]},
    ],
    "modern": [
        {"id": "modern_crash", "emoji": "📉",
         "title": "Market Crash",
         "text": "The exchange opens 18% down. Banks wobble, "
                 "pension funds bleed, and every screen in the "
                 "capital is red.",
         "choices": [
             {"label": "Bail out the banks", "gold": 6000,
              "happiness": -2, "income_pct": -5, "income_days": 3,
              "shock": ("stone", 0.8)},
             {"label": "Stimulus for households", "gold": 4000,
              "happiness": 6, "income_pct": -10, "income_days": 3,
              "shock": ("food", 1.15)},
             {"label": "Do nothing", "gold": 0, "happiness": -15,
              "citizens_pct": -3, "income_pct": -35,
              "income_days": 4, "shock": ("food", 1.4),
              "refugees": True},
         ]},
        {"id": "modern_energy", "emoji": "⛽",
         "title": "Energy Crisis",
         "text": "Fuel imports are cut and prices spike. Queues "
                 "at pumps, cold homes, factories idling.",
         "choices": [
             {"label": "Subsidise fuel", "gold": 4500,
              "happiness": 4, "income_pct": -10, "income_days": 3,
              "shock": ("wood", 1.3)},
             {"label": "Ration & invest in renewables", "gold": 2500,
              "happiness": -4, "income_pct": 5, "income_days": 4,
              "shock": ("wood", 1.15)},
             {"label": "Do nothing", "gold": 0, "happiness": -13,
              "citizens_pct": -2, "income_pct": -25,
              "income_days": 4, "shock": ("wood", 1.5),
              "refugees": True},
         ]},
    ],
}
BY_ID = {c["id"]: dict(c, era=era)
         for era, crises in CRISES.items() for c in crises}
ERAS = tuple(CRISES)


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


def _parse(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def normalize_era(era):
    return era if era in CRISES else "modern"


def active_crisis(civ):
    state = (civ or {}).get("crisis") or {}
    crisis = BY_ID.get(state.get("id"))
    if crisis is None:
        return None
    return dict(crisis, state=state)


def income_pct(civ, now=None):
    now = _now(now)
    effect = (civ or {}).get("crisis_effect") or {}
    until = _parse(effect.get("until"))
    if until and until > now:
        return effect.get("income_pct") or 0
    return 0


def combined_income_mult(civ, now=None, work=False):
    """Single multiplier for .tax (work=False) / .work (work=True):
    tech branch income/work + refugee workforce + crisis effect."""
    now = _now(now)
    fx = _tech.effects(civ)
    pct = fx["work" if work else "income"]
    mult = 1 + pct / 100.0
    mult *= 1 + _refugees.workforce_bonus(civ, now)
    mult *= 1 + income_pct(civ, now) / 100.0
    # Printed-money inflation taxes real income too (up to
    # -25% at 50%+ inflation), not just market trades.
    try:
        from bot.living_economy import inflation_of
        mult *= 1 - min(inflation_of(civ, now), 50.0) / 200.0
    except Exception:
        pass
    return max(0.1, mult)


def _apply_choice(civ, crisis, choice, now):
    """Pure dict mutation applying a choice to a civ copy.
    Returns (summary dict, market shock or None). Caller checks
    affordability first."""
    resources = dict(civ.get("resources") or {})
    gold_cost = choice.get("gold") or 0
    food_cost = choice.get("food") or 0
    resources["gold"] = (resources.get("gold") or 0) - gold_cost
    resources["food"] = (resources.get("food") or 0) - food_cost
    civ["resources"] = resources
    population = dict(civ.get("population") or {})
    citizens = population.get("citizens") or 0
    lost = int(citizens * abs(choice.get("citizens_pct") or 0) / 100)
    population["citizens"] = max(50, citizens - lost)
    population["happiness"] = max(0, min(
        100, (population.get("happiness") or 0)
        + (choice.get("happiness") or 0)))
    civ["population"] = population
    if choice.get("income_pct"):
        civ["crisis_effect"] = {
            "income_pct": choice["income_pct"],
            "until": _iso(now + timedelta(
                days=choice.get("income_days") or 2)),
            "label": crisis["title"]}
    civ["crisis"] = None
    civ["crisis_next_at"] = _iso(now + timedelta(days=COOLDOWN_DAYS))
    shock = None
    if choice.get("shock"):
        resource, multiplier = choice["shock"]
        shock = {"resource": resource, "multiplier": multiplier,
                 "reason": f"{crisis['title']} ({civ.get('name')})"}
    summary = {"gold_cost": gold_cost, "food_cost": food_cost,
               "citizens_lost": lost,
               "happiness": choice.get("happiness") or 0,
               "income_pct": choice.get("income_pct") or 0,
               "income_days": choice.get("income_days") or 0,
               "refugees": bool(choice.get("refugees"))}
    return summary, shock


def _queue_shock(db, shock):
    if not shock:
        return
    from bot.living_economy import MARKET_COLLECTION, MARKET_DOC

    def mutator(docs):
        market = dict(docs[(MARKET_COLLECTION, MARKET_DOC)] or {})
        pending = list(market.get("pending_shocks") or [])
        pending.append(shock)
        market["pending_shocks"] = pending[-10:]
        return ({"status": "ok"},
                [("set", MARKET_COLLECTION, MARKET_DOC, market)])

    try:
        db.transact_documents([(MARKET_COLLECTION, MARKET_DOC)],
                              mutator)
    except Exception:
        logger.exception("crisis market shock queue failed")


def roll_crisis(db, uid, era, rng, now=None, force=False):
    """Lazy roll: resolve an expired crisis (do-nothing), else
    maybe start a new one for this era. Returns
    {status: active|started|quiet|resolved, crisis?, summary?}."""
    now = _now(now)
    uid = str(uid)
    era = normalize_era(era)
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    active = active_crisis(civ)
    if active:
        expires = _parse(active["state"].get("expires_at"))
        if expires and expires <= now:
            result = choose(db, uid, len(active["choices"]) - 1,
                            now=now, auto=True)
            result["status"] = "resolved"
            result["crisis"] = active
            return result
        return {"status": "active", "crisis": active}
    next_at = _parse(civ.get("crisis_next_at"))
    if not force:
        if next_at and next_at > now:
            return {"status": "quiet", "next_at": _iso(next_at)}
        if rng.random() >= ROLL_CHANCE:
            # Short re-check cooldown so .crisis spam can't fish.
            until = now + timedelta(hours=6)
            db.client.collection("civilizations").document(uid) \
                .update({"crisis_next_at": _iso(until)})
            return {"status": "quiet", "next_at": _iso(until)}
    crisis = CRISES[era][rng.randrange(len(CRISES[era]))] \
        if hasattr(rng, "randrange") else CRISES[era][0]
    state = {"id": crisis["id"], "era": era, "token": uuid.uuid4().hex[:8],
             "started_at": _iso(now),
             "expires_at": _iso(now + timedelta(
                 hours=CRISIS_TTL_HOURS))}

    def mutator(docs):
        doc = docs[("civilizations", uid)]
        if not doc:
            return ({"status": "error", "reason": "gone"}, [])
        if (doc.get("crisis") or {}).get("id"):
            return ({"status": "active"}, [])
        return ({"status": "started"},
                [("update", "civilizations", uid,
                  {"crisis": state})])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    if not ok or not result:
        return {"status": "error", "reason": "failed"}
    if result["status"] == "active":
        return {"status": "active",
                "crisis": active_crisis(db.get_civilization(uid))}
    return {"status": "started",
            "crisis": dict(crisis, era=era, state=state)}


def choose(db, uid, choice_index, now=None, auto=False):
    """Apply a crisis choice atomically (civ doc), then queue the
    market shock. Refugee spawning is left to the caller via
    summary["refugees"] (needs the civ list)."""
    now = _now(now)
    uid = str(uid)
    box = {}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return ({"status": "error", "reason": "no_civilization"},
                    [])
        active = active_crisis(civ)
        if not active:
            return ({"status": "error", "reason": "no_crisis"}, [])
        if not 0 <= choice_index < len(active["choices"]):
            return ({"status": "error", "reason": "bad_choice"}, [])
        choice = active["choices"][choice_index]
        resources = civ.get("resources") or {}
        if not auto:
            if (resources.get("gold") or 0) < (choice.get("gold")
                                               or 0):
                return ({"status": "error",
                         "reason": "insufficient_gold"}, [])
            if (resources.get("food") or 0) < (choice.get("food")
                                               or 0):
                return ({"status": "error",
                         "reason": "insufficient_food"}, [])
        civ = dict(civ)
        summary, shock = _apply_choice(civ, active, choice, now)
        box["shock"] = shock
        updates = {k: civ[k] for k in
                   ("resources", "population", "crisis",
                    "crisis_next_at")}
        if "crisis_effect" in civ:
            updates["crisis_effect"] = civ["crisis_effect"]
        return ({"status": "ok", "crisis": active, "choice": choice,
                 "summary": summary, "auto": auto},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    if result.get("status") == "ok":
        _queue_shock(db, box.get("shock"))
        result["shock"] = box.get("shock")
    return result


def bot_crisis_tick(db, bot, era, rng, now=None):
    """Bot tick: small chance to start+auto-resolve a crisis for a
    bot (pure dict mutation; market shock queued via db). Bots
    pick the cheapest affordable non-do-nothing choice usually."""
    now = _now(now)
    if (bot.get("crisis") or {}).get("id"):
        active = active_crisis(bot)
        expires = _parse((bot.get("crisis") or {}).get("expires_at"))
        if active and expires and expires <= now:
            summary, shock = _apply_choice(
                bot, active, active["choices"][-1], now)
            _queue_shock(db, shock)
            return (f"{active['emoji']} {bot.get('name')} let "
                    f"**{active['title']}** run its course")
        return None
    next_at = _parse(bot.get("crisis_next_at"))
    if next_at and next_at > now:
        return None
    # Deterministic hash gate (uid+hour): consuming rng here would
    # reshuffle every downstream bot-tick random outcome.
    import hashlib
    _seed = f"{bot.get('user_id')}:{now:%Y%m%d%H}".encode()
    _seed_int = int(hashlib.md5(_seed).hexdigest(), 16)
    if _seed_int % 1000 >= BOT_ROLL_CHANCE * 1000:
        return None
    era = normalize_era(era)
    crisis = CRISES[era][_seed_int % len(CRISES[era])]
    gold = (bot.get("resources") or {}).get("gold") or 0
    # Same war-chest reserve as bot research: never drain a bot
    # below a 12,000-gold war chest on a crisis response.
    affordable = [c for c in crisis["choices"][:-1]
                  if gold >= (c.get("gold") or 0) + 12000]
    choice = affordable[0] if affordable and _seed_int % 100 < 80 \
        else crisis["choices"][-1]
    summary, shock = _apply_choice(bot, dict(crisis, era=era),
                                   choice, now)
    _queue_shock(db, shock)
    return (f"{crisis['emoji']} **{crisis['title']}** hits "
            f"{bot.get('name')} — they chose: {choice['label']}")
