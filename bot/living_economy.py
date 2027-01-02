"""Living economy: commodity exchange, money printing, forgery,
appraisers, and company shares.

One module, five interlocking systems (dot-first, HOI4-simple):

1. **Commodity exchange** (``.stocks``) — food/wood/stone trade
   against a global price that random-walks (mean-reverting, with
   named shock events: drought, war demand, bumper harvest...)
   every 10 minutes, lazily, whenever anyone looks. 2% spread
   each way, big trades move the price, portfolio avg-cost/P&L
   tracked per civ.
2. **Print gold** (``.printgold``) — mint 100–2,000 gold every
   6h, but inflation rises 1% per 100 printed and decays ~1%/hour.
   Inflation makes exchange buys cost more and sells pay less,
   and big prints anger your people.
3. **Forge** (``.forge``) — counterfeit resource stockpiles at
   45% of market value (1h cooldown), sold to the exchange or to a named
   nation. Detection risk scales with size; caught = 2x fine (unpaid part
   becomes fraud debt, garnished from later gold gains),
   half to the victim, grievance + anger recorded.
4. **Appraiser** (``.appraiser`` / ``.appraise``) — 500 gold
   hire; auto-checks incoming forged sales at 90% detection and
   audits pending fraud claims against you.
5. **Company shares** (``.stocks ipo``) — list a trade company
   (bot/companies.py) on the exchange: sell a public float,
   price walks around a level-based fundamental, holders claim
   dividends (25% of company income/day, pro-rata per share).

Storage (all backwards-compatible, no migration):
  * ``economy_state/commodity_market`` — prices + history.
  * ``company_listings/<owner>:<province-slug>`` — one per IPO.
  * civ fields: ``portfolio``, ``portfolio_realized``,
    ``inflation``, ``inflation_updated_at``, ``printed_total``,
    ``last_print_at``, ``forged``, ``last_forge_at``,
    ``fraud_debt``, ``fraud_claims``,
    ``fraud_anger``, ``fraud_grievance``, ``fraud_caught``,
    ``appraiser``, ``last_appraise_at``, ``shares``.

Every mutation is ONE ``transact_documents`` call spanning all
docs it touches (civ + price doc, seller + buyer, trader +
listing + owner), so balances can never double-spend. Union
shared-pool copies are NOT synced (bonds/companies precedent:
per-civ fields live on the acting civ's doc).

All functions take injectable ``now``/``rng`` for tests and
return result dicts: ``{"status": "ok", ...}`` or
``{"status": "error", "reason": ...}``; errors change nothing
(except a lazy price tick / inflation decay, which is the
clock, not the trade).
"""
import io
import math
import random
import re
import uuid
from datetime import datetime, timedelta, timezone

# ------------------------------------------------------------------
# Balance
# ------------------------------------------------------------------
RESOURCES = ("food", "wood", "stone")
EMOJI = {"food": "🌾", "wood": "🪵", "stone": "🪨",
         "gold": "🪙"}
# Store upgrades bundle 100-500 wood/stone into 500-3,000 gold
# (implied ~1-3 gold/unit) and a fresh civ starts 500g/300f/
# 100w/100s, so bases sit just above store-implied value:
# selling your starting stockpile is tempting, not free money.
BASE_PRICES = {"food": 2.0, "wood": 3.0, "stone": 4.0}
PRICE_FLOOR_X, PRICE_CAP_X = 0.2, 5.0      # clamp vs base
TICK_MINUTES = 10                          # one price step
MAX_STEPS = 48                             # lazy catch-up cap
HISTORY_MAX = 288                          # points kept (~2 days)
VOLATILITY = 0.04                          # per-step log vol
MEAN_REVERSION = 0.08                      # pull toward base
SHOCK_CHANCE = 0.02                        # per resource per step
SPREAD = 0.02                              # 2% each way
MIN_TRADE, MAX_TRADE = 10, 100_000

PRINT_MIN, PRINT_MAX = 100, 2_000
PRINT_COOLDOWN_HOURS = 6
INFLATION_CAP = 100.0                      # percent
INFLATION_DECAY_PER_HOUR = 0.01            # 1%/hour toward 0

FORGE_COST_RATE = 0.45                     # of market value
FORGE_MIN, FORGE_MAX = 10, 50_000
DETECT_EXCHANGE, DETECT_NATION = 0.30, 0.25
FORGE_COOLDOWN_MINUTES = 60
DETECT_SIZE_BONUS_CAP = 0.25               # +amount/40k, capped
FINE_MULTIPLE = 2                          # 2x proceeds
GRIEVANCE_DAYS = 30
ANGER_PER_FRAUD = 25

APPRAISER_COST = 500
APPRAISER_DETECT = 0.90
APPRAISE_COOLDOWN_MINUTES = 60

SHARES_TOTAL = 1_000
IPO_FLOAT_DEFAULT, IPO_FLOAT_MIN, IPO_FLOAT_MAX = 30, 10, 60
SHARE_BASE_PER_LEVEL = 5.0                 # gold/share at level 1
DIVIDEND_SHARE = 0.25                      # of income/day
DIVIDEND_CAP_DAYS = 7
SHARE_VOLATILITY = 0.05

MARKET_COLLECTION, MARKET_DOC = "economy_state", "commodity_market"
LISTINGS_COLLECTION = "company_listings"

# Named shocks: (resource, direction) -> headlines. Direction
# +1 = price jumps (scarcity), -1 = price drops (glut).
SHOCKS = {
    ("food", 1): ["drought scorches the fields",
                  "locusts strip the harvest",
                  "war demand empties the granaries"],
    ("food", -1): ["bumper harvest floods the markets",
                   "record grain imports arrive"],
    ("wood", 1): ["forest fires rage",
                  "construction boom devours timber",
                  "shipyards scramble for lumber"],
    ("wood", -1): ["lumber glut from new sawmills",
                   "timber convoys arrive in force"],
    ("stone", 1): ["war demand: fortifications everywhere",
                   "a great quarry collapses",
                   "monument mania grips the nations"],
    ("stone", -1): ["a vast new quarry opens",
                    "stone imports undercut local prices"],
}
SHARE_SHOCKS = {
    1: ["earnings beat expectations", "a rich new charter lands",
        "analysts upgrade the company"],
    -1: ["earnings miss expectations", "cargo losses reported",
         "analysts downgrade the company"],
}
# Chart range pills -> history window (points are 10-min ticks;
# game-compressed: 1D/1W/1M = last 36/144/all points).
RANGES = {"1D": 36, "1W": 144, "1M": HISTORY_MAX}


# ------------------------------------------------------------------
# Small helpers
# ------------------------------------------------------------------
def _now(now):
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(
        tzinfo=None).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _num(value, default=0.0):
    try:
        if isinstance(value, bool):
            return float(default)
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _int(value, default=0):
    return int(_num(value, default))


def _rng(rng):
    return rng if rng is not None else random.Random()


def normalize_resource(resource):
    if not resource:
        return None
    resource = str(resource).strip().lower()
    aliases = {"foods": "food", "lumber": "wood",
               "timber": "wood", "rocks": "stone", "rock": "stone"}
    resource = aliases.get(resource, resource)
    return resource if resource in RESOURCES else None


def _resources(civ):
    """Resources dict with all four keys as ints (extras kept)."""
    resources = dict((civ or {}).get("resources") or {})
    for key in ("gold",) + RESOURCES:
        resources[key] = _int(resources.get(key))
    return resources


def _clamp_price(resource, price):
    base = BASE_PRICES[resource]
    return round(min(base * PRICE_CAP_X,
                     max(base * PRICE_FLOOR_X, price)), 4)


def sparkline(history, width=24):
    """Unicode sparkline from the last ``width`` points."""
    points = [float(p) for p in (history or [])
              if isinstance(p, (int, float))
              and not isinstance(p, bool)][-width:]
    if not points:
        return "─" * 4
    if len(points) == 1:
        points = points * 2
    blocks = "▁▂▃▄▅▆▇█"
    lo, hi = min(points), max(points)
    span = (hi - lo) or 1.0
    return "".join(
        blocks[min(7, int((p - lo) / span * 8))] for p in points)


def change_pct(history, window=None):
    """% change across a history window (None-safe)."""
    points = [float(p) for p in (history or [])
              if isinstance(p, (int, float))
              and not isinstance(p, bool)]
    if window:
        points = points[-window:]
    if len(points) < 2 or not points[0]:
        return 0.0
    return round((points[-1] / points[0] - 1.0) * 100.0, 4)


# ------------------------------------------------------------------
# Inflation (lazy decay; applied inside every civ transaction)
# ------------------------------------------------------------------
def inflation_of(civ, now=None):
    """Decayed inflation % right now (read-only view)."""
    now = _now(now)
    value = min(INFLATION_CAP, max(0.0, _num(
        (civ or {}).get("inflation"))))
    since = _parse((civ or {}).get("inflation_updated_at"))
    if since and value > 0:
        hours = max(0.0, (now - since).total_seconds() / 3600)
        value *= (1.0 - INFLATION_DECAY_PER_HOUR) ** hours
    return round(value, 4) if value >= 0.01 else 0.0


def _inflation_updates(civ, now):
    """(decayed_value, updates_dict) to persist the decay."""
    value = inflation_of(civ, now)
    return value, {"inflation": value,
                   "inflation_updated_at": _iso(now)}


def buy_cost(amount, price, inflation=0.0):
    """Gold to buy: spread + inflation surcharge, rounded up."""
    return math.ceil(amount * price * (1 + SPREAD)
                     * (1 + inflation / 100.0))


def sell_proceeds(amount, price, inflation=0.0):
    """Gold from selling: spread + inflation tax (infl/2 %)."""
    return math.floor(amount * price * (1 - SPREAD)
                      * (1 - min(inflation, INFLATION_CAP) / 200.0))


def settle_inflation(db, uid, now=None):
    """Persist lazy decay for one civ; returns its status."""
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        value, updates = _inflation_updates(civ, now)
        return ({"status": "ok", "uid": uid,
                 "name": civ.get("name") or "Unknown",
                 "inflation": value,
                 "printed_total": _int(civ.get("printed_total")),
                 "last_print_at": civ.get("last_print_at")},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def inflation_board(db, now=None, limit=10):
    """Worst inflators right now (decayed view, no writes)."""
    now = _now(now)
    rows = []
    for civ in db.get_all_civilizations() or []:
        value = inflation_of(civ, now)
        if value >= 0.1:
            rows.append({
                "uid": str(civ.get("user_id")),
                "name": civ.get("name") or "Unknown",
                "inflation": value,
                "printed_total": _int(civ.get("printed_total")),
                "is_bot": bool(civ.get("is_bot"))})
    rows.sort(key=lambda r: -r["inflation"])
    return rows[:limit]


def print_gold(db, uid, amount, now=None):
    """Mint gold; inflation += amount/100 (cap 100%)."""
    now, uid = _now(now), str(uid)
    if isinstance(amount, bool) or not isinstance(amount, int):
        try:
            amount = int(amount)
        except (TypeError, ValueError):
            return {"status": "error", "reason": "bad_amount"}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        if not (PRINT_MIN <= amount <= PRINT_MAX):
            return ({"status": "error", "reason": "range",
                     "min": PRINT_MIN, "max": PRINT_MAX}, [])
        last = _parse(civ.get("last_print_at"))
        if last:
            wait = (last + timedelta(
                hours=PRINT_COOLDOWN_HOURS) - now).total_seconds()
            if wait > 0:
                return ({"status": "error", "reason": "cooldown",
                         "wait_seconds": int(wait) + 1,
                         "inflation": inflation_of(civ, now)}, [])
        before, updates = _inflation_updates(civ, now)
        inflation = min(INFLATION_CAP, before + amount / 100.0)
        resources = _resources(civ)
        resources["gold"] += amount
        debt_work = dict(civ)
        debt_paid = _repay_fraud_debt(debt_work, resources)
        # Big prints / runaway inflation anger the people.
        penalty = (5 if amount >= 2000 else 0) \
            + (5 if inflation > 25 else 0)
        population = dict(civ.get("population") or {})
        if penalty:
            population["happiness"] = max(0, min(100, _int(
                population.get("happiness"), 50) - penalty))
        updates.update({
            "resources": resources, "population": population,
            "inflation": round(inflation, 4),
            "printed_total": _int(civ.get("printed_total"))
            + amount,
            "fraud_debt": fraud_debt_of(debt_work),
            "last_print_at": _iso(now)})
        return ({"status": "ok", "amount": amount,
                 "gold": resources["gold"],
                 "inflation": round(inflation, 4),
                 "inflation_before": before,
                 "happiness_penalty": penalty,
                 "debt_paid": debt_paid,
                 "fraud_debt": fraud_debt_of(debt_work),
                 "printed_total": updates["printed_total"]},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


# ------------------------------------------------------------------
# Commodity market doc: lazy tick
# ------------------------------------------------------------------
def _fresh_market(now):
    return {
        "prices": dict(BASE_PRICES),
        "history": {r: [BASE_PRICES[r]] for r in RESOURCES},
        "updated_at": _iso(now),
        "last_event": None,
    }


def _advance_market(market, now, rng):
    """Advance price steps in-place on a copy.

    Returns (market, steps, events). Mean-reverting log random
    walk + occasional named shocks; clamped 0.2x-5x base."""
    market = {
        "prices": {r: _clamp_price(r, _num(
            (market.get("prices") or {}).get(r), BASE_PRICES[r]))
            for r in RESOURCES},
        "history": {r: [float(p) for p in
                        ((market.get("history") or {}).get(r)
                         or [BASE_PRICES[r]])]
                    for r in RESOURCES},
        "updated_at": market.get("updated_at"),
        "last_event": market.get("last_event"),
        # Sibling systems (living_world) queue shocks here;
        # preserve the field on every whole-doc write and
        # consume it on the next price tick.
        "pending_shocks": [dict(shock) for shock in
                           (market.get("pending_shocks") or [])
                           if isinstance(shock, dict)],
    }
    updated = _parse(market["updated_at"]) or now
    elapsed = (now - updated).total_seconds()
    steps = int(elapsed // (TICK_MINUTES * 60))
    if steps <= 0:
        return market, 0, []
    capped = steps > MAX_STEPS
    steps = min(steps, MAX_STEPS)
    events = []
    # Consume queued external shocks (living_world): applied
    # once, on this tick, then cleared.
    for shock in market["pending_shocks"]:
        resource = normalize_resource(shock.get("resource"))
        multiplier = _num(shock.get("multiplier"), 1.0)
        if resource is None or not (0.1 <= multiplier <= 10):
            continue
        # Cap queued shocks at +-10%: a crisis choice is public
        # news, not a 50% price lever to pre-position against.
        multiplier = min(1.10, max(0.90, multiplier))
        market["prices"][resource] = _clamp_price(
            resource, market["prices"][resource] * multiplier)
        events.append({
            "resource": resource,
            "reason": str(shock.get("reason")
                          or "market shock"),
            "pct": round((multiplier - 1) * 100, 1),
            "at": _iso(now), "external": True})
    market["pending_shocks"] = []
    for _ in range(steps):
        for resource in RESOURCES:
            price = market["prices"][resource]
            drift = MEAN_REVERSION * math.log(
                BASE_PRICES[resource] / price)
            shock = 0.0
            if rng.random() < SHOCK_CHANCE:
                direction = 1 if rng.random() < 0.5 else -1
                shock = direction * rng.uniform(0.15, 0.45)
                events.append({
                    "resource": resource,
                    "reason": rng.choice(
                        SHOCKS[(resource, direction)]),
                    "pct": round((math.exp(shock) - 1) * 100, 1),
                    "at": _iso(now)})
            price *= math.exp(drift + shock
                              + rng.gauss(0, VOLATILITY))
            price = _clamp_price(resource, price)
            market["prices"][resource] = price
            history = market["history"][resource]
            history.append(price)
            del history[:-HISTORY_MAX]
    market["updated_at"] = _iso(
        now if capped else updated + timedelta(
            minutes=TICK_MINUTES * steps))
    if events:
        market["last_event"] = events[-1]
    return market, steps, events


def get_market(db, now=None, rng=None):
    """Current market (lazy-ticking first). Always ok."""
    now, rng = _now(now), _rng(rng)

    def mutator(docs):
        doc = docs[(MARKET_COLLECTION, MARKET_DOC)]
        market, steps, events = _advance_market(
            doc or _fresh_market(now), now, rng)
        writes = ([("set", MARKET_COLLECTION, MARKET_DOC, market)]
                  if doc is None or steps else [])
        return ({"status": "ok", "market": market,
                 "steps": steps, "events": events}, writes)

    ok, result = db.transact_documents(
        [(MARKET_COLLECTION, MARKET_DOC)], mutator)
    if not ok or not result:      # never leave the cog empty
        return {"status": "ok", "market": _fresh_market(now),
                "steps": 0, "events": []}
    return result


def _impact(price, resource, amount, buying):
    """Large trades nudge the price (max 5%)."""
    move = min(0.05, amount * 0.000002)
    return _clamp_price(
        resource, price * (1 + move if buying else 1 - move))


# ------------------------------------------------------------------
# Portfolio + commodity trading
# ------------------------------------------------------------------
def portfolio_of(civ):
    portfolio = {}
    for resource in RESOURCES:
        entry = ((civ or {}).get("portfolio") or {}).get(resource)
        if isinstance(entry, dict):
            portfolio[resource] = {
                "amount": max(0, _int(entry.get("amount"))),
                "avg_cost": max(0.0, _num(entry.get("avg_cost")))}
    return portfolio


def portfolio_rows(civ, prices):
    """[{resource, amount, avg_cost, price, value, pl, pl_pct}]"""
    rows = []
    for resource, entry in portfolio_of(civ).items():
        if entry["amount"] <= 0:
            continue
        price = _num((prices or {}).get(resource),
                     BASE_PRICES[resource])
        value = entry["amount"] * price
        cost = entry["amount"] * entry["avg_cost"]
        rows.append({
            "resource": resource, "amount": entry["amount"],
            "avg_cost": round(entry["avg_cost"], 4),
            "price": price, "value": round(value, 2),
            "pl": round(value - cost, 2),
            "pl_pct": round((value / cost - 1) * 100, 2)
            if cost else 0.0})
    return rows


def _valid_amount(amount, lo, hi):
    if isinstance(amount, bool):
        return None
    try:
        amount = int(amount)
    except (TypeError, ValueError):
        return None
    return amount if lo <= amount <= hi else None


def _trade(db, uid, resource, amount, buying, now, rng):
    now, uid, rng = _now(now), str(uid), _rng(rng)
    resource = normalize_resource(resource)
    if resource is None:
        return {"status": "error", "reason": "bad_resource"}
    amount = _valid_amount(amount, MIN_TRADE, MAX_TRADE)
    if amount is None:
        return {"status": "error", "reason": "bad_amount",
                "min": MIN_TRADE, "max": MAX_TRADE}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        market, steps, events = _advance_market(
            docs[(MARKET_COLLECTION, MARKET_DOC)]
            or _fresh_market(now), now, rng)
        price = market["prices"][resource]
        # Execution slippage: half the price impact is paid by
        # the trader, so buy->sell round trips cannot harvest
        # the impact move itself (was +0.9%/trip at max size).
        _move = min(0.05, amount * 0.000002)
        exec_price = price * (1 + _move / 2 if buying
                              else 1 - _move / 2)
        inflation, updates = _inflation_updates(civ, now)
        resources = _resources(civ)
        portfolio = portfolio_of(civ)
        entry = portfolio.get(resource,
                              {"amount": 0, "avg_cost": 0.0})
        realized = _num(civ.get("portfolio_realized"))
        if buying:
            gold_moved = buy_cost(amount, exec_price, inflation)
            if resources["gold"] < gold_moved:
                return ({"status": "error",
                         "reason": "insufficient_gold",
                         "resource": resource, "price": price,
                         "cost": gold_moved,
                         "gold": resources["gold"]}, [])
            resources["gold"] -= gold_moved
            resources[resource] += amount
            unit = gold_moved / amount
            total = entry["amount"] + amount
            entry = {"amount": total, "avg_cost": round(
                (entry["amount"] * entry["avg_cost"]
                 + amount * unit) / total, 4)}
        else:
            if resources[resource] < amount:
                return ({"status": "error",
                         "reason": "insufficient_goods",
                         "resource": resource, "price": price,
                         "have": resources[resource],
                         "amount": amount}, [])
            gold_moved = sell_proceeds(amount, exec_price, inflation)
            resources["gold"] += gold_moved
            _debt_work = dict(civ)
            _repay_fraud_debt(_debt_work, resources)
            updates["fraud_debt"] = fraud_debt_of(_debt_work)
            resources[resource] -= amount
            portion = min(amount, entry["amount"])
            if portion:
                realized += (gold_moved / amount
                             - entry["avg_cost"]) * portion
            entry = {"amount": entry["amount"] - portion,
                     "avg_cost": entry["avg_cost"]
                     if entry["amount"] > portion else 0.0}
        portfolio[resource] = entry
        market["prices"][resource] = _impact(
            price, resource, amount, buying)
        updates.update({
            "resources": resources, "portfolio": portfolio,
            "portfolio_realized": round(realized, 2)})
        return ({"status": "ok",
                 "action": "buy" if buying else "sell",
                 "resource": resource, "amount": amount,
                 "price": price, "gold": gold_moved,
                 "gold_balance": resources["gold"],
                 "stock": resources[resource],
                 "inflation": inflation,
                 "portfolio": entry,
                 "realized": round(realized, 2),
                 "new_price": market["prices"][resource],
                 "events": events},
                [("update", "civilizations", uid, updates),
                 ("set", MARKET_COLLECTION, MARKET_DOC, market)])

    ok, result = db.transact_documents(
        [("civilizations", uid),
         (MARKET_COLLECTION, MARKET_DOC)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def buy_commodity(db, uid, resource, amount, now=None, rng=None):
    return _trade(db, uid, resource, amount, True, now, rng)


def sell_commodity(db, uid, resource, amount, now=None, rng=None):
    return _trade(db, uid, resource, amount, False, now, rng)


def market_overview(db, uid=None, now=None, rng=None):
    """Everything .stocks shows: prices, sparklines, portfolio,
    listings watchlist, inflation. Ticks the market first."""
    now = _now(now)
    result = get_market(db, now=now, rng=rng)
    market = result["market"]
    rows = []
    for resource in RESOURCES:
        history = market["history"][resource]
        rows.append({
            "kind": "commodity", "id": resource,
            "name": resource.title(), "ticker": resource.upper(),
            "resource": resource,
            "price": market["prices"][resource],
            "base": BASE_PRICES[resource],
            "change_pct": round(change_pct(history, 36), 2),
            "history": history,
            "sparkline": sparkline(history)})
    listings = list_listings(db, now=now, rng=rng)
    for listing in listings:
        rows.append({
            "kind": "company", "id": listing["id"],
            "name": listing.get("name") or "Company",
            "ticker": listing.get("ticker") or "????",
            "owner_name": listing.get("owner_name"),
            "price": _num(listing.get("price")),
            "change_pct": round(change_pct(
                listing.get("history"), 36), 2),
            "history": listing.get("history") or [],
            "sparkline": sparkline(listing.get("history")),
            "dormant": bool(listing.get("dormant"))})
    overview = {"status": "ok", "market": market,
                "events": result["events"], "rows": rows,
                "listings": listings,
                "last_event": market.get("last_event")}
    if uid is not None:
        civ = db.get_civilization(str(uid)) or {}
        overview["portfolio"] = portfolio_rows(
            civ, market["prices"])
        overview["realized"] = round(
            _num(civ.get("portfolio_realized")), 2)
        overview["inflation"] = inflation_of(civ, now)
        overview["shares"] = share_rows(db, civ, listings)
        overview["gold"] = _resources(civ)["gold"]
    return overview


# ------------------------------------------------------------------
# Forgery + appraiser
# ------------------------------------------------------------------
def forged_of(civ):
    forged = (civ or {}).get("forged") or {}
    return {r: max(0, _int(forged.get(r))) for r in RESOURCES}


def fraud_debt_of(civ):
    return max(0, _int((civ or {}).get("fraud_debt")))


def _repay_fraud_debt(civ, resources):
    """Garnish gold on hand against fraud debt; returns paid.
    Mutates civ["fraud_debt"] and resources["gold"]."""
    debt = fraud_debt_of(civ)
    paid = min(debt, max(0, resources.get("gold", 0)))
    if paid:
        resources["gold"] -= paid
        civ["fraud_debt"] = debt - paid
    return paid


def appraiser_of(civ):
    appraiser = (civ or {}).get("appraiser")
    return dict(appraiser) if isinstance(appraiser, dict) \
        and appraiser.get("hired_at") else None


def detection_chance(amount, buyer_civ=None, exchange=False):
    """Sale-time detection odds. An auto-appraiser on the
    buyer's side makes it 90% flat."""
    if not exchange:
        appraiser = appraiser_of(buyer_civ)
        if appraiser and appraiser.get("auto", True):
            return APPRAISER_DETECT
    base = DETECT_EXCHANGE if exchange else DETECT_NATION
    return min(0.95, base + min(
        DETECT_SIZE_BONUS_CAP, amount / 40_000))


def has_fraud_grievance(civ, seller_id, now=None):
    """True while a fraud grievance vs seller is live (parent
    can wire this into .justify as a revenge discount)."""
    expiry = _parse(((civ or {}).get("fraud_grievance") or {})
                    .get(str(seller_id)))
    return expiry is not None and expiry > _now(now)


def _settle_fraud(seller, buyer, proceeds, now):
    """Fine the seller 2x proceeds. Gold on hand pays first;
    the rest becomes fraud_debt (garnished from later gold
    gains, so spending first cannot dodge it). Half the fine
    due goes to the victim nation (for a completed sale
    that's exactly their refund), half burns. Mutates the
    working copies; returns (fine_due, fine_paid, comp)."""
    seller_res = _resources(seller)
    fine_due = FINE_MULTIPLE * proceeds
    fine_paid = min(seller_res["gold"], fine_due)
    seller_res["gold"] -= fine_paid
    seller["resources"] = seller_res
    seller["fraud_debt"] = fraud_debt_of(seller) + (
        fine_due - fine_paid)
    seller["fraud_caught"] = _int(seller.get("fraud_caught")) + 1
    compensation = 0
    if buyer is not None:
        compensation = fine_due // 2
        buyer_res = _resources(buyer)
        buyer_res["gold"] += compensation
        buyer["resources"] = buyer_res
        buyer["fraud_anger"] = min(100, _int(
            buyer.get("fraud_anger")) + ANGER_PER_FRAUD)
        grievance = dict(buyer.get("fraud_grievance") or {})
        grievance[str(seller.get("user_id"))] = _iso(
            now + timedelta(days=GRIEVANCE_DAYS))
        buyer["fraud_grievance"] = grievance
    return fine_due, fine_paid, compensation


def forge_create(db, uid, resource, amount, now=None, rng=None):
    """Print counterfeit stock: cost 45% of market value,
    1h cooldown (balanced: small batches are -EV)."""
    now, uid, rng = _now(now), str(uid), _rng(rng)
    resource = normalize_resource(resource)
    if resource is None:
        return {"status": "error", "reason": "bad_resource"}
    amount = _valid_amount(amount, FORGE_MIN, FORGE_MAX)
    if amount is None:
        return {"status": "error", "reason": "bad_amount",
                "min": FORGE_MIN, "max": FORGE_MAX}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        if fraud_debt_of(civ) > 0:
            # Unpaid forgery fines block new forging: otherwise
            # the fine is evadable forever by spending proceeds
            # and never touching a garnished gold gain.
            return ({"status": "error", "reason": "fraud_debt",
                     "fraud_debt": fraud_debt_of(civ)}, [])
        last = _parse(civ.get("last_forge_at"))
        if last:
            wait = (last + timedelta(
                minutes=FORGE_COOLDOWN_MINUTES)
                - now).total_seconds()
            if wait > 0:
                return ({"status": "error",
                         "reason": "cooldown",
                         "wait_seconds": int(wait) + 1}, [])
        market, _steps, _events = _advance_market(
            docs[(MARKET_COLLECTION, MARKET_DOC)]
            or _fresh_market(now), now, rng)
        price = market["prices"][resource]
        cost = math.ceil(amount * price * FORGE_COST_RATE)
        resources = _resources(civ)
        if resources["gold"] < cost:
            return ({"status": "error", "reason": "insufficient",
                     "cost": cost, "gold": resources["gold"],
                     "price": price}, [])
        resources["gold"] -= cost
        forged = forged_of(civ)
        forged[resource] += amount
        _infl, updates = _inflation_updates(civ, now)
        updates.update({"resources": resources, "forged": forged,
                        "last_forge_at": _iso(now)})
        return ({"status": "ok", "resource": resource,
                 "amount": amount, "cost": cost, "price": price,
                 "gold": resources["gold"], "forged": forged,
                 "detect_exchange": detection_chance(
                     amount, exchange=True),
                 "detect_nation": detection_chance(amount)},
                [("update", "civilizations", uid, updates),
                 ("set", MARKET_COLLECTION, MARKET_DOC, market)])

    ok, result = db.transact_documents(
        [("civilizations", uid),
         (MARKET_COLLECTION, MARKET_DOC)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def forge_sell(db, uid, resource, amount, buyer_id=None,
               now=None, rng=None):
    """Sell forged stock to the exchange (buyer_id None) or a
    named nation. Undetected nation sales land in the buyer's
    real stockpile with a pending fraud claim on their civ;
    detected sales seize the goods and fine the seller."""
    now, uid, rng = _now(now), str(uid), _rng(rng)
    resource = normalize_resource(resource)
    if resource is None:
        return {"status": "error", "reason": "bad_resource"}
    amount = _valid_amount(amount, FORGE_MIN, FORGE_MAX)
    if amount is None:
        return {"status": "error", "reason": "bad_amount",
                "min": FORGE_MIN, "max": FORGE_MAX}
    buyer_id = str(buyer_id) if buyer_id else None
    if buyer_id == uid:
        return {"status": "error", "reason": "self_sale"}
    specs = [("civilizations", uid),
             (MARKET_COLLECTION, MARKET_DOC)]
    if buyer_id:
        specs.append(("civilizations", buyer_id))

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        buyer = docs.get(("civilizations", buyer_id)) \
            if buyer_id else None
        if buyer_id and not buyer:
            return {"status": "error", "reason": "no_buyer"}, []
        forged = forged_of(civ)
        if forged[resource] < amount:
            return ({"status": "error",
                     "reason": "insufficient_forged",
                     "resource": resource,
                     "have": forged[resource],
                     "amount": amount}, [])
        market, _s, _e = _advance_market(
            docs[(MARKET_COLLECTION, MARKET_DOC)]
            or _fresh_market(now), now, rng)
        price = market["prices"][resource]
        inflation, updates = _inflation_updates(civ, now)
        # Exchange pays market price minus inflation tax;
        # a nation pays full market price.
        proceeds = math.floor(amount * price) if buyer_id else \
            math.floor(amount * price
                       * (1 - min(inflation, INFLATION_CAP) / 200))
        if buyer is not None and \
                _resources(buyer)["gold"] < proceeds:
            return ({"status": "error",
                     "reason": "buyer_insufficient",
                     "buyer_name": buyer.get("name"),
                     "price": proceeds,
                     "buyer_gold": _resources(buyer)["gold"]}, [])
        chance = detection_chance(amount, buyer,
                                  exchange=buyer_id is None)
        caught = rng.random() < chance
        seller = dict(civ)
        seller["user_id"] = uid
        forged[resource] -= amount
        seller["forged"] = forged
        resources = _resources(civ)
        seller["resources"] = resources
        writes = [("set", MARKET_COLLECTION, MARKET_DOC, market)]
        result = {"status": "ok", "resource": resource,
                  "amount": amount, "price": price,
                  "proceeds": proceeds, "caught": caught,
                  "chance": round(chance, 4),
                  "seller_name": civ.get("name") or "Unknown",
                  "buyer_name": (buyer or {}).get("name"),
                  "exchange": buyer_id is None}
        if caught:
            buyer_work = dict(buyer) if buyer else None
            if buyer_work is not None:
                buyer_work["user_id"] = buyer_id
            fine_due, fine_paid, comp = _settle_fraud(
                seller, buyer_work, proceeds, now)
            result.update({
                "fine_due": fine_due, "fine_paid": fine_paid,
                "fraud_debt": fraud_debt_of(seller),
                "compensation": comp,
                "gold": _resources(seller)["gold"],
                "announcement":
                    f"🚨 **FORGERY EXPOSED!** "
                    f"{result['seller_name']} tried to pass "
                    f"{amount:,} counterfeit {resource} "
                    + ("to the exchange" if buyer_id is None
                       else f"to {result['buyer_name']}")
                    + f" — fined {fine_paid:,} gold"
                    + (f", {comp:,} paid to "
                       f"{result['buyer_name']} as compensation. "
                       f"Embargo them: `.embargo "
                       f"{result['seller_name']}`"
                       if buyer_id else ".")})
            if buyer_work is not None:
                writes.append(("update", "civilizations",
                               buyer_id, {
                                   "resources":
                                       buyer_work["resources"],
                                   "fraud_anger":
                                       buyer_work["fraud_anger"],
                                   "fraud_grievance":
                                       buyer_work["fraud_grievance"]}))
        elif buyer is not None:
            buyer_res = _resources(buyer)
            buyer_res["gold"] -= proceeds
            buyer_res[resource] += amount
            claims = [dict(c) for c in
                      (buyer.get("fraud_claims") or [])
                      if isinstance(c, dict)]
            claim = {"id": uuid.uuid4().hex[:10],
                     "seller_id": uid,
                     "seller_name": result["seller_name"],
                     "resource": resource, "amount": amount,
                     "price": proceeds,
                     "unit_price": price, "at": _iso(now),
                     "status": "pending"}
            claims.append(claim)
            resources["gold"] += proceeds
            result.update({"claim_id": claim["id"],
                           "gold": resources["gold"]})
            writes.append(("update", "civilizations", buyer_id, {
                "resources": buyer_res,
                "fraud_claims": claims[-20:]}))
        else:
            resources["gold"] += proceeds
            result["gold"] = resources["gold"]
        if not caught:
            _repay_fraud_debt(seller, seller["resources"])
            result["gold"] = seller["resources"]["gold"]
            result["fraud_debt"] = fraud_debt_of(seller)
        updates.update({
            "resources": seller["resources"], "forged": forged,
            "fraud_debt": fraud_debt_of(seller),
            "fraud_caught": _int(seller.get("fraud_caught"))})
        writes.insert(0, ("update", "civilizations", uid, updates))
        result["forged"] = forged
        return result, writes

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def hire_appraiser(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        if appraiser_of(civ):
            return ({"status": "error", "reason": "already",
                     "appraiser": appraiser_of(civ)}, [])
        resources = _resources(civ)
        if resources["gold"] < APPRAISER_COST:
            return ({"status": "error", "reason": "insufficient",
                     "cost": APPRAISER_COST,
                     "gold": resources["gold"]}, [])
        resources["gold"] -= APPRAISER_COST
        appraiser = {"hired_at": _iso(now), "auto": True}
        return ({"status": "ok", "appraiser": appraiser,
                 "cost": APPRAISER_COST,
                 "gold": resources["gold"]},
                [("update", "civilizations", uid, {
                    "resources": resources,
                    "appraiser": appraiser})])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def set_appraiser_auto(db, uid, auto, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        appraiser = appraiser_of(civ)
        if not appraiser:
            return {"status": "error",
                     "reason": "no_appraiser"}, []
        appraiser["auto"] = bool(auto)
        return ({"status": "ok", "appraiser": appraiser},
                [("update", "civilizations", uid,
                  {"appraiser": appraiser})])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def appraise(db, uid, resource=None, now=None, rng=None):
    """Audit pending fraud claims against you (90% detection
    each, 1h cooldown so it can't be re-rolled) and report
    your own forged-stockpile risk. Detected claims: fake
    goods removed, seller fined 2x, you get half back."""
    now, uid, rng = _now(now), str(uid), _rng(rng)
    resource = normalize_resource(resource) if resource else None
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    if not appraiser_of(civ):
        return {"status": "error", "reason": "no_appraiser",
                "cost": APPRAISER_COST}
    pending = [c for c in (civ.get("fraud_claims") or [])
               if isinstance(c, dict)
               and c.get("status") == "pending"
               and (resource is None
                    or c.get("resource") == resource)]
    seller_ids = list(dict.fromkeys(
        str(c.get("seller_id")) for c in pending
        if c.get("seller_id") and str(c.get("seller_id")) != uid))
    specs = [("civilizations", uid),
             (MARKET_COLLECTION, MARKET_DOC)] + [
        ("civilizations", sid) for sid in seller_ids]

    def mutator(docs):
        me = docs[("civilizations", uid)]
        if not me:
            return {"status": "error", "reason": "no_civ"}, []
        if not appraiser_of(me):
            return {"status": "error",
                     "reason": "no_appraiser"}, []
        claims = [dict(c) for c in (me.get("fraud_claims") or [])
                  if isinstance(c, dict)]
        to_check = [c for c in claims
                    if c.get("status") == "pending"
                    and (resource is None
                         or c.get("resource") == resource)]
        market, _s, _e = _advance_market(
            docs[(MARKET_COLLECTION, MARKET_DOC)]
            or _fresh_market(now), now, rng)
        forged = forged_of(me)
        risk = {r: {"amount": forged[r],
                    "value": round(forged[r]
                                   * market["prices"][r]),
                    "detect_exchange": round(detection_chance(
                        forged[r], exchange=True), 4)
                    if forged[r] else 0}
                for r in RESOURCES if forged[r]}
        if to_check:
            last = _parse(me.get("last_appraise_at"))
            if last:
                wait = (last + timedelta(
                    minutes=APPRAISE_COOLDOWN_MINUTES)
                    - now).total_seconds()
                if wait > 0:
                    return ({"status": "error",
                             "reason": "cooldown",
                             "wait_seconds": int(wait) + 1,
                             "pending": len(to_check),
                             "risk": risk}, [])
        buyer = dict(me)
        buyer["user_id"] = uid
        buyer["resources"] = _resources(me)
        sellers, writes, detected = {}, [], []
        refunded = fined = 0
        for claim in to_check:
            if rng.random() >= APPRAISER_DETECT:
                continue
            claim["status"] = "detected"
            claim["resolved_at"] = _iso(now)
            res, amount = claim.get("resource"), _int(
                claim.get("amount"))
            if res in RESOURCES:
                buyer["resources"][res] = max(
                    0, buyer["resources"][res] - amount)
            seller_id = str(claim.get("seller_id"))
            seller = sellers.get(seller_id)
            if seller is None:
                doc = docs.get(("civilizations", seller_id))
                seller = dict(doc) if doc else {
                    "name": claim.get("seller_name"),
                    "resources": {"gold": 0}}
                seller["user_id"] = seller_id
                sellers[seller_id] = seller
            _due, paid, comp = _settle_fraud(
                seller, buyer, _int(claim.get("price")), now)
            fined += paid
            refunded += comp
            detected.append({
                "seller_id": seller_id,
                "seller_name": claim.get("seller_name"),
                "resource": res, "amount": amount,
                "price": _int(claim.get("price")),
                "fine_paid": paid, "compensation": comp,
                "announcement":
                    f"🚨 **FORGERY EXPOSED!** "
                    f"{claim.get('seller_name')} sold "
                    f"{me.get('name') or 'a nation'} {amount:,} "
                    f"counterfeit {res} for "
                    f"{_int(claim.get('price')):,} gold — fined "
                    f"{paid:,}, {comp:,} refunded. Embargo "
                    f"them: `.embargo "
                    f"{claim.get('seller_name')}`"})
        updates = {"resources": buyer["resources"],
                   "fraud_claims": claims[-20:]}
        if to_check:
            updates["last_appraise_at"] = _iso(now)
        if buyer.get("fraud_anger") is not None:
            updates["fraud_anger"] = buyer["fraud_anger"]
        if buyer.get("fraud_grievance") is not None:
            updates["fraud_grievance"] = buyer["fraud_grievance"]
        writes.append(("update", "civilizations", uid, updates))
        for seller_id, seller in sellers.items():
            if docs.get(("civilizations", seller_id)):
                writes.append(("update", "civilizations",
                               seller_id, {
                                   "resources":
                                       seller["resources"],
                                   "fraud_debt":
                                       fraud_debt_of(seller),
                                   "fraud_caught": _int(
                                       seller.get(
                                           "fraud_caught"))}))
        writes.append(("set", MARKET_COLLECTION, MARKET_DOC,
                       market))
        return ({"status": "ok", "checked": len(to_check),
                 "detected": detected,
                 "still_pending": sum(
                     1 for c in claims
                     if c.get("status") == "pending"),
                 "refunded": refunded, "fined": fined,
                 "risk": risk,
                 "gold": buyer["resources"]["gold"]}, writes)

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


# ------------------------------------------------------------------
# Company shares (IPO / buy / sell / dividends)
# ------------------------------------------------------------------
def _slug(text):
    return re.sub(r"[^a-z0-9]+", "-",
                  str(text or "").lower()).strip("-") or "company"


def _ticker(name):
    letters = re.sub(r"[^A-Z]", "", str(name or "").upper())
    return (letters[:4] or "CO").ljust(2, "X")


def _company_of(civ, query):
    """Find one of a civ's trade companies by province/name."""
    from bot import companies as _companies
    owned = _companies.companies_of(civ)
    needle = (query or "").strip().lower()
    if not needle:
        return owned[0] if len(owned) == 1 else None
    for tier in (lambda c: str(c.get("province", "")).lower()
                 == needle,
                 lambda c: str(c.get("province", "")).lower()
                 .startswith(needle),
                 lambda c: needle in str(
                     c.get("province", "")).lower()
                 or needle in str(c.get("name", "")).lower()):
        for company in owned:
            if tier(company):
                return company
    return None


def _listed_company(owner_civ, listing):
    """(level, income/day, dormant) for a listing's underlying
    company — trade company or spy front (seized/closed front
    = dormant, dividends stop)."""
    from bot import companies as _companies
    if listing.get("kind") == "dropship":
        from bot import dropship as _ds
        comp = _ds.company_in(owner_civ, listing.get("niche")) \
            if owner_civ else None
        if comp is None:
            return 1, 0, True
        hourly = _ds.store_hourly(owner_civ)
        level = 1 + _int(_ds.store_of(owner_civ).get("tier")) \
            + _int(comp.get("factories"))
        return level, int(hourly * 24), False
    if listing.get("kind") == "front":
        front = next((c for c in front_companies_of(owner_civ)
                      if c.get("id") == listing.get("front_id")),
                     None)
        if front is None or front.get("status") != "active":
            return 1, 0, True
        income = _int(FRONT_TYPES.get(
            front.get("type"), {}).get("income"))
        return 1, income, False
    company = _company_of(owner_civ, listing.get("province")) \
        if owner_civ else None
    if company is None:
        return _int(listing.get("level"), 1), 0, True
    level = max(1, _int(company.get("level"), 1))
    dormant = company.get("province") not in (
        (owner_civ or {}).get("owned_territories") or [])
    return level, _companies.income_per_day(company), dormant


def share_fundamental(listing, owner_civ):
    """Fair price/share: 5 gold x company level, halved while
    the company is dormant (province lost / revoked / seized)."""
    level, _income, dormant = _listed_company(owner_civ, listing)
    if listing.get("kind") == "dropship" and not dormant:
        from bot import dropship as _ds
        comp = _ds.company_in(owner_civ, listing.get("niche")) or {}
        return max(2.0, 2 + _ds.store_hourly(owner_civ) / 4
                   + _int(comp.get("factories")) * 3), False
    return SHARE_BASE_PER_LEVEL * max(1, level) \
        * (0.5 if dormant else 1), dormant


def _advance_listing(listing, owner_civ, now, rng):
    """Lazy share-price tick (same 10-min clock as commodities).
    Returns (listing, steps, events)."""
    listing = dict(listing)
    fundamental, dormant = share_fundamental(listing, owner_civ)
    level, _income, _dormant = _listed_company(
        owner_civ, listing)
    listing["level"] = max(1, level)
    listing["dormant"] = dormant
    listing["fundamental"] = round(fundamental, 4)
    price = max(0.01, _num(listing.get("price"), fundamental))
    history = [float(p) for p in (listing.get("history") or
                                  [price])]
    updated = _parse(listing.get("updated_at")) or now
    steps = int((now - updated).total_seconds()
                // (TICK_MINUTES * 60))
    if steps <= 0:
        listing["price"] = round(price, 4)
        listing["history"] = history[-HISTORY_MAX:]
        return listing, 0, []
    capped = steps > MAX_STEPS
    steps = min(steps, MAX_STEPS)
    events = []
    for _ in range(steps):
        drift = MEAN_REVERSION * math.log(fundamental / price)
        shock = 0.0
        if rng.random() < SHOCK_CHANCE:
            direction = 1 if rng.random() < 0.5 else -1
            shock = direction * rng.uniform(0.1, 0.35)
            events.append({
                "ticker": listing.get("ticker"),
                "reason": rng.choice(SHARE_SHOCKS[direction]),
                "pct": round((math.exp(shock) - 1) * 100, 1),
                "at": _iso(now)})
        price *= math.exp(drift + shock
                          + rng.gauss(0, SHARE_VOLATILITY))
        price = min(fundamental * PRICE_CAP_X,
                    max(fundamental * PRICE_FLOOR_X, price))
        history.append(round(price, 4))
        del history[:-HISTORY_MAX]
    listing["price"] = round(price, 4)
    listing["history"] = history
    listing["updated_at"] = _iso(
        now if capped else updated + timedelta(
            minutes=TICK_MINUTES * steps))
    if events:
        listing["last_event"] = events[-1]
    return listing, steps, events


def ipo(db, uid, province_query, float_pct=IPO_FLOAT_DEFAULT,
        now=None, rng=None):
    """List one of your trade companies: ``float_pct``% of
    1,000 shares go public at 5 gold x level per share. You
    raise gold as the float sells (buys pay you; sell-backs
    are funded from your gold — keep a reserve!)."""
    now, uid = _now(now), str(uid)
    float_pct = _valid_amount(float_pct, IPO_FLOAT_MIN,
                              IPO_FLOAT_MAX)
    if float_pct is None:
        return {"status": "error", "reason": "bad_float",
                "min": IPO_FLOAT_MIN, "max": IPO_FLOAT_MAX}
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    company = _company_of(civ, province_query)
    if company is None:
        from bot import companies as _companies
        return {"status": "error", "reason": "no_company",
                "provinces": [c.get("province") for c in
                              _companies.companies_of(civ)]}
    listing_id = f"{uid}:{_slug(company.get('province'))}"

    def mutator(docs):
        owner = docs[("civilizations", uid)]
        if not owner:
            return {"status": "error", "reason": "no_civ"}, []
        if docs[(LISTINGS_COLLECTION, listing_id)]:
            return {"status": "error",
                    "reason": "already_listed",
                    "listing": docs[(LISTINGS_COLLECTION,
                                     listing_id)]}, []
        fresh = _company_of(owner, company.get("province"))
        if fresh is None:
            return {"status": "error",
                    "reason": "no_company"}, []
        level = max(1, _int(fresh.get("level"), 1))
        price = SHARE_BASE_PER_LEVEL * level
        float_total = SHARES_TOTAL * float_pct // 100
        listing = {
            "id": listing_id, "owner_id": uid,
            "owner_name": owner.get("name") or "Unknown",
            "kind": "company",
            "province": fresh.get("province"),
            "name": fresh.get("name")
            or f"{fresh.get('province')} Trading Company",
            "ticker": _ticker(fresh.get("province")),
            "level": level, "price": price,
            "fundamental": price, "dormant": False,
            "total_shares": SHARES_TOTAL,
            "float_total": float_total,
            "float_remaining": float_total,
            "holders": {}, "history": [price],
            "listed_at": _iso(now), "updated_at": _iso(now),
            "last_event": None}
        return ({"status": "ok", "listing": listing,
                 "max_raise": int(float_total * price)},
                [("set", LISTINGS_COLLECTION, listing_id,
                  listing)])

    ok, result = db.transact_documents(
        [("civilizations", uid),
         (LISTINGS_COLLECTION, listing_id)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def _read_listing(db, listing_id):
    doc = db.client.collection(LISTINGS_COLLECTION) \
        .document(str(listing_id)).get()
    if not doc.exists:
        return None
    data = doc.to_dict() or {}
    data.setdefault("id", str(listing_id))
    return data


def get_listing(db, listing_id, now=None, rng=None):
    """One listing, price-ticked. None if it doesn't exist."""
    now, rng = _now(now), _rng(rng)
    listing = _read_listing(db, listing_id)
    if listing is None:
        return None
    owner_id = str(listing.get("owner_id"))

    def mutator(docs):
        current = docs[(LISTINGS_COLLECTION, str(listing_id))]
        if not current:
            return None, []
        advanced, steps, events = _advance_listing(
            current, docs.get(("civilizations", owner_id)),
            now, rng)
        writes = [("set", LISTINGS_COLLECTION,
                   str(listing_id), advanced)] if steps else []
        return {**advanced, "events": events}, writes

    ok, result = db.transact_documents(
        [(LISTINGS_COLLECTION, str(listing_id)),
         ("civilizations", owner_id)], mutator)
    return result if ok else listing


def list_listings(db, now=None, rng=None):
    """All listed companies, price-ticked, biggest first."""
    now, rng = _now(now), _rng(rng)
    ids = []
    for doc in db.client.collection(LISTINGS_COLLECTION).stream():
        ids.append(doc.id)
    listings = [get_listing(db, lid, now=now, rng=rng)
                for lid in ids]
    listings = [l for l in listings if l]
    listings.sort(key=lambda l: -_num(l.get("price"))
                  * _int(l.get("total_shares"), SHARES_TOTAL))
    return listings


def resolve_listing(db, query, now=None, rng=None):
    """Ticker / company-name / province -> ticked listing."""
    needle = (query or "").strip().lower()
    if not needle:
        return None
    listings = list_listings(db, now=now, rng=rng)
    for tier in (lambda l: str(l.get("ticker", "")).lower()
                 == needle,
                 lambda l: str(l.get("name", "")).lower()
                 == needle,
                 lambda l: needle in str(
                     l.get("name", "")).lower()
                 or needle in str(l.get("province", "")).lower()
                 or needle in str(
                     l.get("owner_name", "")).lower()):
        for listing in listings:
            if tier(listing):
                return listing
    return None


def shares_of(civ):
    shares = {}
    for listing_id, entry in ((civ or {}).get("shares")
                              or {}).items():
        if isinstance(entry, dict) and _int(
                entry.get("shares")) > 0:
            shares[str(listing_id)] = {
                "shares": _int(entry.get("shares")),
                "avg_cost": max(0.0, _num(entry.get("avg_cost"))),
                "last_dividend_at":
                    entry.get("last_dividend_at")}
    return shares


def share_rows(db, civ, listings=None, now=None, rng=None):
    """Your holdings valued at current prices."""
    if listings is None:
        listings = list_listings(db, now=now, rng=rng)
    by_id = {l["id"]: l for l in listings}
    rows = []
    for listing_id, entry in shares_of(civ).items():
        listing = by_id.get(listing_id) or {}
        price = _num(listing.get("price"))
        value = entry["shares"] * price
        cost = entry["shares"] * entry["avg_cost"]
        rows.append({
            "id": listing_id,
            "ticker": listing.get("ticker") or "????",
            "name": listing.get("name") or listing_id,
            "shares": entry["shares"],
            "avg_cost": round(entry["avg_cost"], 4),
            "price": price, "value": round(value, 2),
            "pl": round(value - cost, 2),
            "pl_pct": round((value / cost - 1) * 100, 2)
            if cost else 0.0})
    return rows


def _share_trade(db, uid, listing_id, amount, buying, now, rng):
    now, uid, rng = _now(now), str(uid), _rng(rng)
    amount = _valid_amount(amount, 1, SHARES_TOTAL)
    if amount is None:
        return {"status": "error", "reason": "bad_amount",
                "min": 1, "max": SHARES_TOTAL}
    listing = _read_listing(db, listing_id)
    if listing is None:
        return {"status": "error", "reason": "not_listed"}
    owner_id = str(listing.get("owner_id"))
    if owner_id == uid:
        return {"status": "error", "reason": "own_company"}
    specs = [(LISTINGS_COLLECTION, str(listing_id)),
             ("civilizations", uid),
             ("civilizations", owner_id)]

    def mutator(docs):
        current = docs[(LISTINGS_COLLECTION, str(listing_id))]
        trader = docs[("civilizations", uid)]
        owner = docs.get(("civilizations", owner_id))
        if not current:
            return {"status": "error",
                    "reason": "not_listed"}, []
        if not trader:
            return {"status": "error", "reason": "no_civ"}, []
        if not owner:
            return {"status": "error",
                    "reason": "owner_gone"}, []
        listing, _steps, events = _advance_listing(
            current, owner, now, rng)
        price = listing["price"]
        _move = min(0.05, amount * 0.0001)
        exec_price = price * (1 + _move / 2 if buying
                              else 1 - _move / 2)
        inflation, updates = _inflation_updates(trader, now)
        trader_res, owner_res = _resources(trader), \
            _resources(owner)
        shares = shares_of(trader)
        entry = shares.get(str(listing_id),
                           {"shares": 0, "avg_cost": 0.0,
                            "last_dividend_at": None})
        holders = {str(k): _int(v) for k, v in
                   (listing.get("holders") or {}).items()
                   if _int(v) > 0}
        if buying:
            if amount > _int(listing.get("float_remaining")):
                return ({"status": "error",
                         "reason": "float_exhausted",
                         "float_remaining": _int(
                             listing.get("float_remaining")),
                         "ticker": listing.get("ticker")}, [])
            gold_moved = buy_cost(amount, exec_price, inflation)
            if trader_res["gold"] < gold_moved:
                return ({"status": "error",
                         "reason": "insufficient_gold",
                         "cost": gold_moved,
                         "gold": trader_res["gold"],
                         "price": price}, [])
            trader_res["gold"] -= gold_moved
            # Owner raises the float value; spread/surcharge burn.
            owner_res["gold"] += math.floor(amount * exec_price)
            listing["float_remaining"] = _int(
                listing.get("float_remaining")) - amount
            unit = gold_moved / amount
            total = entry["shares"] + amount
            entry = {"shares": total, "avg_cost": round(
                (entry["shares"] * entry["avg_cost"]
                 + amount * unit) / total, 4),
                # Dividend clock resets on every buy: topping up
                # must not backdate dividends on new shares
                # (claim first, then buy more).
                "last_dividend_at": _iso(now)}
            holders[uid] = holders.get(uid, 0) + amount
        else:
            if amount > entry["shares"]:
                return ({"status": "error",
                         "reason": "insufficient_shares",
                         "have": entry["shares"],
                         "amount": amount}, [])
            gold_moved = sell_proceeds(amount, exec_price, inflation)
            if owner_res["gold"] < gold_moved:
                return ({"status": "error",
                         "reason": "owner_illiquid",
                         "owner_name": listing.get("owner_name"),
                         "owner_gold": owner_res["gold"],
                         "proceeds": gold_moved}, [])
            owner_res["gold"] -= gold_moved
            trader_res["gold"] += gold_moved
            listing["float_remaining"] = min(
                _int(listing.get("float_total")),
                _int(listing.get("float_remaining")) + amount)
            entry = {"shares": entry["shares"] - amount,
                     "avg_cost": entry["avg_cost"]
                     if entry["shares"] > amount else 0.0,
                     "last_dividend_at":
                         entry.get("last_dividend_at")}
            holders[uid] = holders.get(uid, 0) - amount
            if holders[uid] <= 0:
                holders[uid] = 0
        shares[str(listing_id)] = entry
        listing["holders"] = holders
        move = _move
        fundamental = _num(listing.get("fundamental"), price)
        listing["price"] = round(min(
            fundamental * PRICE_CAP_X,
            max(fundamental * PRICE_FLOOR_X,
                price * (1 + move if buying else 1 - move))), 4)
        updates.update({"resources": trader_res,
                        "shares": shares})
        return ({"status": "ok",
                 "action": "buy" if buying else "sell",
                 "ticker": listing.get("ticker"),
                 "name": listing.get("name"),
                 "amount": amount, "price": price,
                 "gold": gold_moved,
                 "gold_balance": trader_res["gold"],
                 "holding": entry, "inflation": inflation,
                 "float_remaining":
                     listing["float_remaining"],
                 "events": events},
                [("update", "civilizations", uid, updates),
                 ("update", "civilizations", owner_id,
                  {"resources": owner_res}),
                 ("set", LISTINGS_COLLECTION,
                  str(listing_id), listing)])

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def buy_shares(db, uid, listing_id, amount, now=None, rng=None):
    return _share_trade(db, uid, listing_id, amount, True,
                        now, rng)


def sell_shares(db, uid, listing_id, amount, now=None, rng=None):
    return _share_trade(db, uid, listing_id, amount, False,
                        now, rng)


def dividend_per_share_day(listing, owner_civ):
    """Gold/share/day: 25% of company income over all shares.
    Zero while dormant. (Minted like company claim income;
    the owner's own .company claim is untouched.)"""
    _level, income, dormant = _listed_company(
        owner_civ, listing)
    if dormant:
        return 0.0
    return income * DIVIDEND_SHARE / SHARES_TOTAL


def claim_dividends(db, uid, now=None, rng=None):
    """Lazy dividend claim across all your holdings (accrues
    per share since purchase/last claim, capped 7 days)."""
    now, uid = _now(now), str(uid)
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    holdings = shares_of(civ)
    if not holdings:
        return {"status": "error", "reason": "no_shares"}
    listings = {l["id"]: l for l in
                list_listings(db, now=now, rng=rng)}
    owner_ids = list(dict.fromkeys(
        str(l.get("owner_id")) for l in listings.values()
        if l["id"] in holdings))
    specs = [("civilizations", uid)] + [
        ("civilizations", oid) for oid in owner_ids]

    def mutator(docs):
        me = docs[("civilizations", uid)]
        if not me:
            return {"status": "error", "reason": "no_civ"}, []
        shares = shares_of(me)
        resources = _resources(me)
        payouts, total = [], 0
        for listing_id, entry in shares.items():
            listing = listings.get(listing_id)
            if not listing:
                continue
            owner = docs.get(("civilizations",
                              str(listing.get("owner_id"))))
            per_share = dividend_per_share_day(listing, owner)
            since = _parse(entry.get("last_dividend_at")) or now
            days = min(DIVIDEND_CAP_DAYS, max(
                0.0, (now - since).total_seconds() / 86400))
            payout = int(per_share * entry["shares"] * days)
            entry["last_dividend_at"] = _iso(now)
            shares[listing_id] = entry
            if payout > 0:
                total += payout
                payouts.append({
                    "ticker": listing.get("ticker"),
                    "name": listing.get("name"),
                    "shares": entry["shares"],
                    "days": round(days, 2), "payout": payout})
        if total <= 0:
            return ({"status": "error", "reason": "nothing",
                     "payouts": payouts}, [])
        resources["gold"] += total
        _debt_work = dict(me)
        _repay_fraud_debt(_debt_work, resources)
        return ({"status": "ok", "total": total,
                 "payouts": payouts,
                 "gold": resources["gold"]},
                [("update", "civilizations", uid,
                  {"resources": resources, "shares": shares,
                   "fraud_debt": fraud_debt_of(_debt_work)})])

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


# ------------------------------------------------------------------
# Bot trading (parent wires into the tick; bounded, silent)
# ------------------------------------------------------------------
def bot_market_tick(db, now=None, rng=None, max_bots=12):
    """Bot nations keep the market alive: up to 12 traders a
    tick buy cheap / sell dear commodities (both sides, bigger
    size) and trade company shares, so prices/liquidity move
    even with no humans online. Returns trades for logging."""
    now, rng = _now(now), _rng(rng)
    max_bots = max(0, min(16, _int(max_bots, 12)))
    market = get_market(db, now=now, rng=rng)["market"]
    prices = market["prices"]
    bots = [c for c in (db.get_all_civilizations() or [])
            if c.get("is_bot")
            or str(c.get("user_id", "")).startswith("bot:")]
    rng.shuffle(bots)
    try:
        listings = [l for l in list_listings(db, now=now, rng=rng)
                    if not l.get("dormant")]
    except Exception:
        listings = []
    trades = []
    for bot in bots[:max_bots]:
        if rng.random() >= 0.85:
            continue
        uid = str(bot.get("user_id"))
        resources = _resources(bot)
        cheap = min(RESOURCES,
                    key=lambda r: prices[r] / BASE_PRICES[r])
        dear = max(RESOURCES,
                   key=lambda r: prices[r] / BASE_PRICES[r])
        # Sell dear AND buy cheap in the same tick (liquidity
        # both ways); thresholds near base so bots trade often.
        if prices[dear] > BASE_PRICES[dear] * 1.05 \
                and resources[dear] > 200:
            amount = max(MIN_TRADE,
                         min(2000, resources[dear] // 4))
            result = sell_commodity(db, uid, dear, amount,
                                    now=now, rng=rng)
            if result and result.get("status") == "ok":
                trades.append({
                    "bot_id": uid, "name": bot.get("name"),
                    "action": "sell", "resource": dear,
                    "amount": result["amount"],
                    "gold": result["gold"],
                    "price": result["price"]})
                resources = dict(resources)
                resources["gold"] += result["gold"]
        if prices[cheap] < BASE_PRICES[cheap] * 0.98 \
                and resources["gold"] >= 300:
            spend = min(resources["gold"] // 6, 4000)
            amount = max(MIN_TRADE, min(
                2000, int(spend / max(prices[cheap], 0.01))))
            result = buy_commodity(db, uid, cheap, amount,
                                   now=now, rng=rng)
            if result and result.get("status") == "ok":
                trades.append({
                    "bot_id": uid, "name": bot.get("name"),
                    "action": "buy", "resource": cheap,
                    "amount": result["amount"],
                    "gold": result["gold"],
                    "price": result["price"]})
        # Company shares: buy undervalued float, sell holdings
        # that ran up — bots move share prices too.
        if listings and rng.random() < 0.5:
            listing = rng.choice(listings)
            if str(listing.get("owner_id")) != uid:
                holding = shares_of(bot).get(
                    str(listing.get("id")), {}).get("shares", 0)
                price = max(0.01, _num(listing.get("price")))
                if holding >= 5 and rng.random() < 0.4:
                    result = sell_shares(
                        db, uid, listing["id"],
                        min(holding, 50), now=now, rng=rng)
                    action = "sell_shares"
                elif resources["gold"] >= 1000:
                    amount = max(1, min(
                        100, int(min(resources["gold"] // 10,
                                     3000) / price)))
                    result = buy_shares(
                        db, uid, listing["id"], amount,
                        now=now, rng=rng)
                    action = "buy_shares"
                else:
                    result = None
                if result and result.get("status") == "ok":
                    trades.append({
                        "bot_id": uid, "name": bot.get("name"),
                        "action": action,
                        "resource": result.get("ticker"),
                        "amount": result["amount"],
                        "gold": result["gold"],
                        "price": result["price"]})
    return trades

# ------------------------------------------------------------------
# Apple-Stocks-style chart PNG (pure PIL, emoji-free)
# ------------------------------------------------------------------
_CHART_W = 1200
_BG = (0, 0, 0)
_PANEL = (28, 28, 30)
_TEXT = (255, 255, 255)
_MUTED = (152, 152, 157)
_GREEN = (48, 209, 88)
_RED = (255, 69, 58)
_PILL_BG = (58, 58, 60)
_DIVIDER = (44, 44, 46)


def _font(size):
    from PIL import ImageFont
    try:
        return ImageFont.load_default(size=size)
    except TypeError:               # very old Pillow
        return ImageFont.load_default()


def _smooth_points(points, samples_per=8):
    """Catmull-Rom spline through (x, y) points."""
    if len(points) < 3:
        return points
    padded = [points[0]] + list(points) + [points[-1]]
    out = []
    for i in range(1, len(padded) - 2):
        p0, p1, p2, p3 = padded[i - 1:i + 3]
        for j in range(samples_per):
            t = j / samples_per
            t2, t3 = t * t, t * t * t
            out.append(tuple(
                0.5 * ((2 * p1[k])
                       + (-p0[k] + p2[k]) * t
                       + (2 * p0[k] - 5 * p1[k] + 4 * p2[k]
                          - p3[k]) * t2
                       + (-p0[k] + 3 * p1[k] - 3 * p2[k]
                          + p3[k]) * t3)
                for k in (0, 1)))
    out.append(points[-1])
    return out


def _series_points(history, x0, y0, x1, y1):
    points = [float(p) for p in (history or [])
              if isinstance(p, (int, float))
              and not isinstance(p, bool)]
    if not points:
        points = [0.0, 0.0]
    if len(points) == 1:
        points = points * 2
    lo, hi = min(points), max(points)
    pad = (hi - lo) * 0.12 or max(hi * 0.05, 0.1)
    lo, hi = lo - pad, hi + pad
    return [(x0 + (x1 - x0) * i / (len(points) - 1),
             y1 - (y1 - y0) * (p - lo) / (hi - lo))
            for i, p in enumerate(points)], points


def _truncate(draw, text, font, max_width):
    text = str(text or "")
    while text and draw.textlength(text, font=font) > max_width:
        text = text[:-1]
    return text


def _pct_pill(draw, x_right, y_center, pct, ss):
    """Green/red % pill, right-aligned at x_right. Returns x0."""
    label = f"{pct:+.2f}%"
    font = _font(30 * ss)
    width = max(132 * ss,
                int(draw.textlength(label, font=font)) + 36 * ss)
    height = 46 * ss
    x0 = x_right - width
    draw.rounded_rectangle(
        [x0, y_center - height // 2, x_right,
         y_center + height // 2],
        radius=height // 2,
        fill=_GREEN if pct >= 0 else _RED)
    draw.text(((x0 + x_right) / 2, y_center), label, font=font,
              fill=_TEXT, anchor="mm")
    return x0


def render_stock_chart(title, ticker, history, price=None,
                       range_label="1D", watchlist=None,
                       subtitle=None):
    """Dark Stocks-app chart PNG (bytes): big price, green/red
    change, smooth line + gradient fill, 1D/1W/1M pills, and
    watchlist rows with mini sparklines + % pills."""
    from PIL import Image, ImageDraw
    ss = 2                                  # supersample
    watchlist = list(watchlist or [])[:5]
    width = _CHART_W
    height = 780 + (84 + len(watchlist) * 84 if watchlist else 0)
    img = Image.new("RGB", (width * ss, height * ss), _BG)
    draw = ImageDraw.Draw(img, "RGBA")
    margin = 56 * ss
    right = (width - 56) * ss

    window = RANGES.get(str(range_label).upper(), RANGES["1D"])
    series = [float(p) for p in (history or [])
              if isinstance(p, (int, float))
              and not isinstance(p, bool)][-window:]
    if not series:
        series = [0.0, 0.0]
    if len(series) == 1:
        series = series * 2
    price = _num(price, series[-1]) if price is not None \
        else series[-1]
    pct = change_pct(series)
    delta = price - series[0]
    color = _GREEN if pct >= 0 else _RED

    # Header: ticker, name, big price, change.
    y = 48 * ss
    draw.text((margin, y), str(ticker or "").upper(),
              font=_font(30 * ss), fill=_MUTED)
    if subtitle:
        text = _truncate(draw, subtitle, _font(28 * ss),
                         560 * ss)
        draw.text((right, y), text, font=_font(28 * ss),
                  fill=_MUTED, anchor="ra")
    y += 44 * ss
    draw.text((margin, y),
              _truncate(draw, title, _font(46 * ss),
                        (width - 112) * ss),
              font=_font(46 * ss), fill=_TEXT)
    y += 66 * ss
    draw.text((margin, y), f"{price:,.2f}",
              font=_font(104 * ss), fill=_TEXT)
    y += 128 * ss
    tri = 13 * ss
    cy = y + 22 * ss
    if pct >= 0:
        draw.polygon([(margin, cy + tri), (margin + 2 * tri,
                      cy + tri), (margin + tri, cy - tri)],
                     fill=color)
    else:
        draw.polygon([(margin, cy - tri), (margin + 2 * tri,
                      cy - tri), (margin + tri, cy + tri)],
                     fill=color)
    draw.text((margin + 2 * tri + 14 * ss, y),
              f"{delta:+,.2f}  ({pct:+.2f}%)  {range_label}",
              font=_font(40 * ss), fill=color)
    y += 74 * ss

    # Chart: gradient fill under a smooth line.
    chart_top, chart_bottom = y, y + 300 * ss
    points, _raw = _series_points(
        series, margin, chart_top, right - 14 * ss, chart_bottom)
    smooth = _smooth_points(points)
    # Dotted baseline at the window's first price.
    base_y = points[0][1]
    dash, gap, x = 8 * ss, 8 * ss, margin
    while x < right:
        draw.line([(x, base_y), (min(x + dash, right), base_y)],
                  fill=(120, 120, 128, 160), width=2 * ss)
        x += dash + gap
    # Gradient: colour at top fading to transparent.
    grad_h = int(chart_bottom - chart_top)
    gradient = Image.new("RGBA", (1, grad_h))
    for i in range(grad_h):
        alpha = int(110 * (1 - i / max(1, grad_h)))
        gradient.putpixel((0, i), color + (alpha,))
    gradient = gradient.resize(
        (int(right - 14 * ss - margin), grad_h))
    mask = Image.new("L", gradient.size, 0)
    mask_draw = ImageDraw.Draw(mask)
    polygon = [(px - margin, py - chart_top) for px, py in smooth]
    polygon += [(right - 14 * ss - margin, grad_h), (0, grad_h)]
    mask_draw.polygon(polygon, fill=255)
    from PIL import ImageChops
    gradient.putalpha(ImageChops.multiply(
        gradient.getchannel("A"), mask))
    img.paste(gradient, (int(margin), int(chart_top)),
              gradient)
    draw = ImageDraw.Draw(img, "RGBA")
    draw.line(smooth, fill=color, width=5 * ss, joint="curve")
    ex, ey = smooth[-1]
    draw.ellipse([ex - 16 * ss, ey - 16 * ss,
                  ex + 16 * ss, ey + 16 * ss],
                 fill=color + (70,))
    draw.ellipse([ex - 8 * ss, ey - 8 * ss,
                  ex + 8 * ss, ey + 8 * ss], fill=color)
    y = chart_bottom + 28 * ss

    # Range pills.
    pill_font = _font(30 * ss)
    x = margin
    for label in ("1D", "1W", "1M"):
        pill_w = 104 * ss
        selected = label == str(range_label).upper()
        if selected:
            draw.rounded_rectangle(
                [x, y, x + pill_w, y + 52 * ss],
                radius=14 * ss, fill=_PILL_BG)
        draw.text((x + pill_w / 2, y + 26 * ss), label,
                  font=pill_font,
                  fill=_TEXT if selected else _MUTED,
                  anchor="mm")
        x += pill_w + 16 * ss
    note = "1D/1W/1M = last 36/144/288 ticks"
    draw.text((right, y + 26 * ss), note, font=_font(24 * ss),
              fill=_MUTED, anchor="rm")
    y += 84 * ss

    # Watchlist.
    if watchlist:
        draw.line([(margin, y), (right, y)], fill=_DIVIDER,
                  width=2 * ss)
        y += 24 * ss
        draw.text((margin, y), "Watchlist",
                  font=_font(40 * ss), fill=_TEXT)
        y += 64 * ss
        for row in watchlist:
            row_pct = _num(row.get("change_pct"))
            row_color = _GREEN if row_pct >= 0 else _RED
            center = y + 30 * ss
            draw.text((margin, y),
                      _truncate(draw, row.get("ticker") or "?",
                                _font(34 * ss), 300 * ss),
                      font=_font(34 * ss), fill=_TEXT)
            draw.text((margin, y + 42 * ss),
                      _truncate(draw, row.get("name") or "",
                                _font(26 * ss), 340 * ss),
                      font=_font(26 * ss), fill=_MUTED)
            spark_x0, spark_x1 = 430 * ss, 660 * ss
            spark_points, _ = _series_points(
                (row.get("history") or [])[-36:],
                spark_x0, y + 6 * ss, spark_x1, y + 66 * ss)
            draw.line(_smooth_points(spark_points, 4),
                      fill=row_color, width=3 * ss, joint="curve")
            pill_x0 = _pct_pill(draw, right, center, row_pct, ss)
            draw.text((pill_x0 - 24 * ss, center),
                      f"{_num(row.get('price')):,.2f}",
                      font=_font(34 * ss), fill=_TEXT,
                      anchor="rm")
            y += 84 * ss
            if row is not watchlist[-1]:
                draw.line([(margin, y - 6 * ss), (right, y - 6 * ss)],
                          fill=_DIVIDER, width=1 * ss)

    img = img.resize((width, height), Image.LANCZOS)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


# ------------------------------------------------------------------
# Migration: refund old .market listings escrow exactly once
# ------------------------------------------------------------------
def refund_active_listings(db, now=None, limit=500):
    """Parent migration helper for retiring the old listings
    market: every still-active ``market_listings`` doc flips to
    ``refunded`` and its escrowed goods return to the seller
    (all union copies, matching how escrow was taken), in one
    transaction per listing. Idempotent — the status flip is
    the guard, a second run refunds nothing. Listings whose
    seller civ is gone are flipped and the goods burn."""
    now = _now(now)
    ids = []
    for doc in db.client.collection("market_listings") \
            .where("status", "==", "active").stream():
        ids.append(doc.id)
    refunded, burned, details = 0, 0, []
    for listing_id in ids[:max(0, _int(limit, 500))]:
        snap = db.client.collection("market_listings") \
            .document(str(listing_id)).get()
        listing = (snap.to_dict() or {}) if snap.exists else {}
        seller_id = str(listing.get("seller_id") or "")
        seller = db.get_civilization(seller_id) if seller_id \
            else None
        members = [str(m) for m in
                   ((seller or {}).get("union") or {})
                   .get("members") or []]
        member_ids = members if len(members) >= 2 \
            and seller_id in members else (
                [seller_id] if seller_id else [])
        specs = [("market_listings", str(listing_id)),
                 ("market_sellers", seller_id)] + [
            ("civilizations", m) for m in member_ids]

        def mutator(docs, listing_id=listing_id,
                    seller_id=seller_id, member_ids=member_ids):
            current = docs[("market_listings", str(listing_id))]
            if not current or current.get("status") != "active":
                return {"action": "skipped"}, []
            resource = normalize_resource(
                current.get("resource"))
            amount = max(0, _int(current.get("amount")))
            writes = []
            touched = []
            if resource and amount:
                for member in member_ids:
                    civ = docs.get(("civilizations", member))
                    if not civ:
                        continue
                    resources = _resources(civ)
                    resources[resource] += amount
                    writes.append(("update", "civilizations",
                                   member,
                                   {"resources": resources}))
                    touched.append(member)
            closed = dict(current)
            closed.update({"status": "refunded",
                           "closed_at": _iso(now),
                           "refund_reason": "market_migration"})
            writes.append(("set", "market_listings",
                           str(listing_id), closed))
            counter = docs.get(("market_sellers", seller_id))
            if counter is not None:
                writes.append(("set", "market_sellers", seller_id,
                               {"active_count": max(0, _int(
                                   counter.get("active_count"))
                                   - 1)}))
            return {"action": "refunded" if touched else "burned",
                    "id": str(listing_id),
                    "seller_id": seller_id,
                    "resource": resource, "amount": amount,
                    "touched": touched}, writes

        ok, result = db.transact_documents(specs, mutator)
        if ok and result and result.get("action") in (
                "refunded", "burned"):
            if result["action"] == "refunded":
                refunded += 1
            else:
                burned += 1
            details.append(result)
    return {"status": "ok", "refunded": refunded,
            "burned": burned, "details": details,
            "remaining_active": max(0, len(ids) - refunded
                                    - burned)}


# ------------------------------------------------------------------
# Spy front companies
# ------------------------------------------------------------------
FRONT_TYPES = {
    # cost to found, cover income/day, upkeep/day, intel rate
    # multiplier, extra daily exposure, cover-name suffixes
    "weapons": {"cost": 2000, "income": 120, "upkeep": 50,
                "intel_rate": 1.2, "exposure": 0.015,
                "label": "Defense Industries",
                "aliases": ("arms", "defense", "military")},
    "shipping": {"cost": 1500, "income": 100, "upkeep": 40,
                 "intel_rate": 1.0, "exposure": 0.0,
                 "label": "Shipping Lines",
                 "aliases": ("trade", "logistics", "cargo")},
    "tech": {"cost": 2500, "income": 80, "upkeep": 45,
             "intel_rate": 1.5, "exposure": -0.01,
             "label": "Advanced Systems",
             "aliases": ("research", "technology", "software")},
}
MAX_FRONT_COMPANIES = 3
FRONT_BASE_EXPOSURE_DAY = 0.03     # 3%/day before defences
FRONT_APPRAISER_EXPOSURE_DAY = 0.05
FRONT_SEIZURE_VALUE = 1000         # host seizes this in assets
HUNT_BASE_CHANCE = 0.5             # appraiser hunt per front
HUNT_COUNTERINTEL_BONUS = 0.25
HUNT_COOLDOWN_MINUTES = 60


def normalize_front_type(value):
    needle = str(value or "").strip().lower()
    for kind, spec in FRONT_TYPES.items():
        if needle == kind or needle in spec["aliases"]:
            return kind
    return None


def front_companies_of(civ):
    return [dict(c) for c in
            ((civ or {}).get("front_companies") or [])
            if isinstance(c, dict)]


def _counterintel_active(civ, now):
    until = _parse((civ or {}).get("counter_intel_until"))
    return until is not None and until > now


def exposure_chance(company, host_civ, days, now=None):
    """Discovery odds over ``days``: base + type profile, host
    auto-appraiser adds, counter-intel shield doubles."""
    now = _now(now)
    spec = FRONT_TYPES.get(company.get("type"), {})
    daily = FRONT_BASE_EXPOSURE_DAY + _num(spec.get("exposure"))
    appraiser = appraiser_of(host_civ)
    if appraiser and appraiser.get("auto", True):
        daily += FRONT_APPRAISER_EXPOSURE_DAY
    if _counterintel_active(host_civ, now):
        daily *= 2
    daily = max(0.005, daily)
    return min(0.9, 1 - (1 - daily) ** max(0.0, days))


def _expose_front(owner, host, company, now):
    """Seize a discovered front: host takes assets, records
    grievance/anger (justify-discount flags), company dies.
    Mutates working copies; returns announcement."""
    company["status"] = "seized"
    company["exposed_at"] = _iso(now)
    # Seizure is taken from the owner's gold, never minted:
    # a colluding host+owner pair cannot print it on a cycle.
    owner_res = _resources(owner)
    seized = min(FRONT_SEIZURE_VALUE, max(0, owner_res["gold"]))
    owner_res["gold"] -= seized
    owner["resources"] = owner_res
    host_res = _resources(host)
    host_res["gold"] += seized
    host["resources"] = host_res
    host["fraud_anger"] = min(100, _int(
        host.get("fraud_anger")) + 40)
    for field in ("fraud_grievance", "spy_grievance"):
        grievance = dict(host.get(field) or {})
        grievance[str(owner.get("user_id"))] = _iso(
            now + timedelta(days=GRIEVANCE_DAYS))
        host[field] = grievance
    return (f"🕵️🚨 **SPY FRONT EXPOSED!** "
            f"{company.get('cover_name')} in "
            f"{host.get('name') or 'the host nation'} was a "
            f"front for **{owner.get('name') or 'a foreign power'}"
            f"** — seized, {seized:,} gold in "
            f"assets confiscated. Embargo them: `.embargo "
            f"{owner.get('name') or ''}`")


def found_front_company(db, uid, kind, host_id, now=None,
                        rng=None):
    """Secretly found a front company inside a host nation."""
    now, uid, host_id = _now(now), str(uid), str(host_id)
    kind = normalize_front_type(kind)
    if kind is None:
        return {"status": "error", "reason": "bad_type",
                "types": sorted(FRONT_TYPES)}
    if host_id == uid:
        return {"status": "error", "reason": "own_nation"}
    spec = FRONT_TYPES[kind]

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        host = docs.get(("civilizations", host_id))
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        if not host:
            return {"status": "error", "reason": "no_host"}, []
        fronts = front_companies_of(civ)
        active = [c for c in fronts
                  if c.get("status") == "active"]
        if len(active) >= MAX_FRONT_COMPANIES:
            return ({"status": "error", "reason": "too_many",
                     "max": MAX_FRONT_COMPANIES}, [])
        if any(str(c.get("host_id")) == host_id for c in active):
            return {"status": "error",
                    "reason": "already_there",
                    "host_name": host.get("name")}, []
        resources = _resources(civ)
        if resources["gold"] < spec["cost"]:
            return ({"status": "error", "reason": "insufficient",
                     "cost": spec["cost"],
                     "gold": resources["gold"]}, [])
        resources["gold"] -= spec["cost"]
        host_name = host.get("name") or "Foreign"
        company = {
            "id": uuid.uuid4().hex[:10], "type": kind,
            "host_id": host_id, "host_name": host_name,
            "cover_name": f"{host_name} {spec['label']}",
            "status": "active", "level": 1,
            "founded_at": _iso(now), "last_tick_at": _iso(now),
            "intel": 0.0, "profit_total": 0, "listed": False}
        fronts.append(company)
        return ({"status": "ok", "company": company,
                 "cost": spec["cost"],
                 "gold": resources["gold"],
                 "income": spec["income"],
                 "upkeep": spec["upkeep"]},
                [("update", "civilizations", uid,
                  {"resources": resources,
                   "front_companies": fronts})])

    ok, result = db.transact_documents(
        [("civilizations", uid), ("civilizations", host_id)],
        mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def tick_front_companies(db, uid, now=None, rng=None):
    """Lazy tick for your fronts: intel accrues (2/hour x type
    rate, cap 100), cover profit (income - upkeep, cap 7 days)
    lands in your gold, exposure is rolled against host
    defences. Returns companies + exposure events."""
    now, uid, rng = _now(now), str(uid), _rng(rng)
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    host_ids = list(dict.fromkeys(
        str(c.get("host_id")) for c in front_companies_of(civ)
        if c.get("status") == "active" and c.get("host_id")))
    specs = [("civilizations", uid)] + [
        ("civilizations", h) for h in host_ids]

    def mutator(docs):
        me = docs[("civilizations", uid)]
        if not me:
            return {"status": "error", "reason": "no_civ"}, []
        owner = dict(me)
        owner["user_id"] = uid
        owner["resources"] = _resources(me)
        fronts = front_companies_of(me)
        hosts, events, profit_total = {}, [], 0
        for company in fronts:
            if company.get("status") != "active":
                continue
            host_id = str(company.get("host_id"))
            host_doc = docs.get(("civilizations", host_id))
            last = _parse(company.get("last_tick_at")) or now
            hours = max(0.0, (now - last).total_seconds() / 3600)
            days = min(7.0, hours / 24)
            spec = FRONT_TYPES.get(company.get("type"), {})
            net = int((_int(spec.get("income"))
                       - _int(spec.get("upkeep"))) * days)
            if net < 0:
                net = -min(owner["resources"]["gold"], -net)
            owner["resources"]["gold"] += net
            profit_total += net
            company["profit_total"] = _int(
                company.get("profit_total")) + net
            company["intel"] = round(min(100.0, _num(
                company.get("intel")) + hours * 2
                * _num(spec.get("intel_rate"), 1.0)), 2)
            company["last_tick_at"] = _iso(now)
            if host_doc and hours >= 1:
                chance = exposure_chance(
                    company, host_doc, hours / 24, now)
                if rng.random() < chance:
                    host = hosts.get(host_id)
                    if host is None:
                        host = dict(host_doc)
                        host["user_id"] = host_id
                        hosts[host_id] = host
                    events.append({
                        "company": dict(company),
                        "host_name": host_doc.get("name"),
                        "announcement": _expose_front(
                            owner, host, company, now)})
        writes = [("update", "civilizations", uid,
                   {"resources": owner["resources"],
                    "front_companies": fronts})]
        for host_id, host in hosts.items():
            writes.append(("update", "civilizations", host_id, {
                "resources": host["resources"],
                "fraud_anger": host["fraud_anger"],
                "fraud_grievance": host["fraud_grievance"],
                "spy_grievance": host["spy_grievance"]}))
        return ({"status": "ok", "companies": fronts,
                 "events": events, "profit": profit_total,
                 "gold": owner["resources"]["gold"]}, writes)

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def _intel_range(value, intel):
    err = max(0.0, 40.0 - _num(intel) * 0.4) / 100.0
    value = max(0, _int(value))
    return (int(value * (1 - err)),
            math.ceil(value * (1 + err)))


def front_reports(db, uid, now=None, rng=None):
    """Tick, then intel reports on each active front's host.
    Accuracy grows with intel: error ±40% at 0, exact at 100;
    war plans (justifications) reveal at intel >= 40."""
    now, uid = _now(now), str(uid)
    ticked = tick_front_companies(db, uid, now=now, rng=rng)
    if ticked.get("status") != "ok":
        return ticked
    civs = {str(c.get("user_id")): c
            for c in db.get_all_civilizations() or []}
    reports = []
    for company in ticked["companies"]:
        if company.get("status") != "active":
            continue
        host = civs.get(str(company.get("host_id"))) or {}
        intel = _num(company.get("intel"))
        military = host.get("military") or {}
        plans = None
        if intel >= 40:
            plans = [{"target_id": str(target),
                      "target_name": (civs.get(str(target))
                                      or {}).get("name"),
                      "goal": (entry or {}).get("goal")
                      if isinstance(entry, dict) else None}
                     for target, entry in
                     (host.get("war_justifications")
                      or {}).items()]
        reports.append({
            "company": company,
            "host_name": host.get("name")
            or company.get("host_name"),
            "intel": intel,
            "accuracy": round(60 + intel * 0.4, 1),
            "soldiers": _intel_range(
                military.get("soldiers"), intel),
            "spies": _intel_range(military.get("spies"), intel),
            "gold": _intel_range(
                _resources(host)["gold"], intel),
            "tech_level": max(1, _int(
                military.get("tech_level"), 1)),
            "provinces": len(host.get("owned_territories")
                             or []),
            "happiness": _intel_range(
                (host.get("population") or {}).get("happiness"),
                intel),
            "war_plans": plans})
    return {"status": "ok", "reports": reports,
            "events": ticked["events"],
            "profit": ticked["profit"],
            "companies": ticked["companies"]}


def close_front_company(db, uid, query, now=None):
    """Withdraw a front quietly (no refund)."""
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        fronts = front_companies_of(civ)
        needle = str(query or "").strip().lower()
        for company in fronts:
            if company.get("status") == "active" and needle and (
                    needle in str(company.get("cover_name", ""))
                    .lower()
                    or needle in str(company.get("host_name", ""))
                    .lower()
                    or needle == company.get("type")
                    or str(company.get("id", "")).startswith(
                        needle)):
                company["status"] = "closed"
                company["closed_at"] = _iso(now)
                return ({"status": "ok", "company": company},
                        [("update", "civilizations", uid,
                          {"front_companies": fronts})])
        return {"status": "error", "reason": "not_found"}, []

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def hunt_fronts(db, uid, target_id=None, now=None, rng=None):
    """Appraiser/counter-intel hunt for foreign fronts operating
    in YOUR nation (optionally only one suspect nation's).
    50% per front with an appraiser, +25% with counter-intel
    up; 1h cooldown. Found fronts are seized."""
    now, uid, rng = _now(now), str(uid), _rng(rng)
    me = db.get_civilization(uid)
    if not me:
        return {"status": "error", "reason": "no_civ"}
    has_appraiser = appraiser_of(me) is not None
    counterintel = _counterintel_active(me, now)
    if not has_appraiser and not counterintel:
        return {"status": "error", "reason": "no_defence",
                "cost": APPRAISER_COST}
    suspects = []
    for civ in db.get_all_civilizations() or []:
        owner_id = str(civ.get("user_id"))
        if owner_id == uid:
            continue
        if target_id and owner_id != str(target_id):
            continue
        if any(c.get("status") == "active"
               and str(c.get("host_id")) == uid
               for c in front_companies_of(civ)):
            suspects.append(owner_id)
    specs = [("civilizations", uid)] + [
        ("civilizations", s) for s in suspects]

    def mutator(docs):
        hunter_doc = docs[("civilizations", uid)]
        if not hunter_doc:
            return {"status": "error", "reason": "no_civ"}, []
        last = _parse(hunter_doc.get("last_hunt_at"))
        if last and suspects:
            wait = (last + timedelta(
                minutes=HUNT_COOLDOWN_MINUTES)
                - now).total_seconds()
            if wait > 0:
                return ({"status": "error",
                         "reason": "cooldown",
                         "wait_seconds": int(wait) + 1}, [])
        chance = (HUNT_BASE_CHANCE if has_appraiser else 0.25) \
            + (HUNT_COUNTERINTEL_BONUS if counterintel else 0)
        hunter = dict(hunter_doc)
        hunter["user_id"] = uid
        hunter["resources"] = _resources(hunter_doc)
        found, writes = [], []
        for owner_id in suspects:
            owner_doc = docs.get(("civilizations", owner_id))
            if not owner_doc:
                continue
            owner = dict(owner_doc)
            owner["user_id"] = owner_id
            fronts = front_companies_of(owner_doc)
            changed = False
            for company in fronts:
                if company.get("status") == "active" \
                        and str(company.get("host_id")) == uid \
                        and rng.random() < chance:
                    announcement = _expose_front(
                        owner, hunter, company, now)
                    found.append({
                        "company": dict(company),
                        "owner_id": owner_id,
                        "owner_name": owner_doc.get("name"),
                        "announcement": announcement})
                    changed = True
            if changed:
                writes.append(("update", "civilizations",
                               owner_id,
                               {"front_companies": fronts,
                                "resources": owner["resources"]}))
        updates = {"resources": hunter["resources"]}
        if suspects:
            updates["last_hunt_at"] = _iso(now)
        for field in ("fraud_anger", "fraud_grievance",
                      "spy_grievance"):
            if hunter.get(field) is not None:
                updates[field] = hunter[field]
        writes.insert(0, ("update", "civilizations", uid,
                          updates))
        return ({"status": "ok", "found": found,
                 "suspects": len(suspects),
                 "chance": round(chance, 4),
                 "gold": hunter["resources"]["gold"]}, writes)

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def ipo_front(db, uid, query, float_pct=IPO_FLOAT_DEFAULT,
              now=None, rng=None):
    """List a front company under its cover name (owner stays
    secret in the listing). Cover profits fund the intel op:
    dividends pay from cover income like trade companies."""
    now, uid = _now(now), str(uid)
    float_pct = _valid_amount(float_pct, IPO_FLOAT_MIN,
                              IPO_FLOAT_MAX)
    if float_pct is None:
        return {"status": "error", "reason": "bad_float",
                "min": IPO_FLOAT_MIN, "max": IPO_FLOAT_MAX}
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    needle = str(query or "").strip().lower()
    company = None
    for entry in front_companies_of(civ):
        if entry.get("status") == "active" and (
                not needle
                or needle in str(entry.get("cover_name", ""))
                .lower()
                or needle in str(entry.get("host_name", ""))
                .lower()
                or needle == entry.get("type")
                or str(entry.get("id", "")).startswith(needle)):
            company = entry
            break
    if company is None:
        return {"status": "error", "reason": "no_front"}
    listing_id = f"{uid}:front-{company['id']}"

    def mutator(docs):
        owner = docs[("civilizations", uid)]
        if not owner:
            return {"status": "error", "reason": "no_civ"}, []
        if docs[(LISTINGS_COLLECTION, listing_id)]:
            return {"status": "error",
                    "reason": "already_listed"}, []
        fronts = front_companies_of(owner)
        fresh = next((c for c in fronts
                      if c.get("id") == company["id"]
                      and c.get("status") == "active"), None)
        if fresh is None:
            return {"status": "error", "reason": "no_front"}, []
        price = SHARE_BASE_PER_LEVEL
        float_total = SHARES_TOTAL * float_pct // 100
        listing = {
            "id": listing_id, "owner_id": uid,
            "owner_name": fresh.get("cover_name"),
            "kind": "front", "front_id": fresh["id"],
            "province": fresh.get("host_name"),
            "name": fresh.get("cover_name"),
            "ticker": _ticker(fresh.get("cover_name")),
            "level": 1, "price": price,
            "fundamental": price, "dormant": False,
            "total_shares": SHARES_TOTAL,
            "float_total": float_total,
            "float_remaining": float_total,
            "holders": {}, "history": [price],
            "listed_at": _iso(now), "updated_at": _iso(now),
            "last_event": None}
        fresh["listed"] = True
        return ({"status": "ok", "listing": listing,
                 "max_raise": int(float_total * price)},
                [("set", LISTINGS_COLLECTION, listing_id,
                  listing),
                 ("update", "civilizations", uid,
                  {"front_companies": fronts})])

    ok, result = db.transact_documents(
        [("civilizations", uid),
         (LISTINGS_COLLECTION, listing_id)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}
