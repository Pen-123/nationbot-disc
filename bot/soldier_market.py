"""Shared soldier market: finite supply, hourly restock.

Buying soldiers used to mint them from gold alone, so war spoils
converted straight into a 20k army. Now every buyer — human,
bot nation, AI agent — draws from one pool: supply restocks
+HOURLY_SUPPLY/hour up to MAX_SUPPLY, price rises as it drains.
"""
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

COLLECTION = "soldier_market"
DOC = "global"
BASE_PRICE = 20
START_SUPPLY = 10000
HOURLY_SUPPLY = 4000
MAX_SUPPLY = 30000
TRADE_LOG_CAP = 20


def price_for(supply):
    supply = max(0, int(supply or 0))
    # 20g at >=10k supply, up to 45g empty.
    scarcity = max(0.0, (10000 - supply) / 10000)
    return int(round(BASE_PRICE * (1 + 1.25 * scarcity)))


def fresh(now):
    return {"supply": START_SUPPLY, "updated_at": iso_utc(now),
            "trades": [], "total_sold": 0}


def advance(doc, now):
    """Restock whole elapsed hours; returns (doc, changed)."""
    doc = dict(doc or fresh(now))
    updated = parse_iso_utc(doc.get("updated_at") or "") or now
    hours = int((now - updated).total_seconds() // 3600)
    supply = max(0, min(MAX_SUPPLY, int(doc.get("supply")
                                        or 0)))
    changed = doc.get("supply") != supply
    if hours > 0:
        supply = min(MAX_SUPPLY,
                     supply + hours * HOURLY_SUPPLY)
        doc["updated_at"] = iso_utc(
            updated + timedelta(hours=hours))
        changed = True
    doc["supply"] = supply
    doc.setdefault("trades", [])
    doc.setdefault("total_sold", 0)
    return doc, changed


def status_of(doc, now=None):
    now = now or utcnow()
    doc, _ = advance(doc, now)
    updated = parse_iso_utc(doc.get("updated_at") or "") or now
    next_at = updated + timedelta(hours=1)
    return {"supply": doc["supply"],
            "price": price_for(doc["supply"]),
            "hourly_supply": HOURLY_SUPPLY,
            "max_supply": MAX_SUPPLY,
            "next_restock_at": iso_utc(next_at),
            "next_restock_minutes": max(
                0, int((next_at - now).total_seconds() // 60)),
            "trades": list(doc.get("trades") or [])[-5:],
            "total_sold": int(doc.get("total_sold") or 0)}


def get_status(db, now=None):
    now = now or utcnow()

    def mutator(docs):
        doc, changed = advance(docs[(COLLECTION, DOC)], now)
        writes = ([("set", COLLECTION, DOC, doc)]
                  if changed else [])
        return status_of(doc, now), writes

    ok, result = db.transact_documents([(COLLECTION, DOC)],
                                       mutator)
    return result if ok and result else status_of(None, now)


def buy(db, uid, amount, now=None, buyer_name=None):
    """Atomic buy: gold + soldiers + supply in one transaction."""
    now = now or utcnow()
    uid = str(uid)
    try:
        amount = int(amount)
    except (TypeError, ValueError):
        amount = 0
    if amount < 1:
        return {"status": "error", "reason": "bad_amount"}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        market, _ = advance(docs[(COLLECTION, DOC)], now)
        price = price_for(market["supply"])
        if amount > market["supply"]:
            return ({"status": "error", "reason": "supply",
                     "supply": market["supply"], "price": price,
                     **status_of(market, now)}, [])
        cost = amount * price
        resources = dict(civ.get("resources") or {})
        gold = int(resources.get("gold") or 0)
        if gold < cost:
            return ({"status": "error", "reason": "gold",
                     "cost": cost, "gold": gold, "price": price,
                     "supply": market["supply"],
                     "max_affordable": gold // price}, [])
        military = dict(civ.get("military") or {})
        soldiers = int(military.get("soldiers") or 0)
        resources["gold"] = gold - cost
        military["soldiers"] = soldiers + amount
        market["supply"] -= amount
        market["total_sold"] = int(
            market.get("total_sold") or 0) + amount
        market["trades"] = (list(market.get("trades") or [])
                            + [{"buyer": buyer_name
                                or civ.get("name"),
                                "buyer_id": uid,
                                "amount": amount, "price": price,
                                "at": iso_utc(now)}]
                            )[-TRADE_LOG_CAP:]
        return ({"status": "ok", "amount": amount, "cost": cost,
                 "price": price, "gold": resources["gold"],
                 "soldiers": military["soldiers"],
                 **status_of(market, now)},
                [("update", "civilizations", uid,
                  {"resources": resources,
                   "military": military}),
                 ("set", COLLECTION, DOC, market)])

    ok, result = db.transact_documents(
        [("civilizations", uid), (COLLECTION, DOC)], mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def reserve_in_memory(market, amount):
    """For bot tick (civs already in memory): draw supply from a
    loaded market doc dict. Returns (bought, cost, price)."""
    price = price_for(market.get("supply"))
    bought = max(0, min(int(amount or 0),
                        int(market.get("supply") or 0)))
    if bought:
        market["supply"] -= bought
        market["total_sold"] = int(
            market.get("total_sold") or 0) + bought
    return bought, bought * price, price
