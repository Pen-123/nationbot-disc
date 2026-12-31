"""Dropshipping storefront + niche company system.

Storage (all on the civ doc, backwards-compatible):
  dropship_store {slots, tier, logistics, products[], marketing,
                  sponsor_offer, sponsor, last_collect_at,
                  sabotaged_until, lifetime_earned}
  corp_companies [{niche, name, kind(llc|corp), host_id,
                   host_name, factories, staff{}, ipo_listing_id,
                   registered_at}]   -- one per niche per owner
  corp_policy {tax_rate, tariff_rate, trade_wars[target_id...]}
                  -- set by that nation's leader (human or bot)

Income is lazy: products earn gold/hour while their trend lives,
then 10% (-90%). Collect integrates the trend/decay piecewise,
caps banked time at 72h, deducts refunds (logistics tier),
corporate tax (host nation treasury) and import tariff (source
nation != host; trade-war surcharge on top). IPO listings reuse
living_economy's company_listings + share trading (kind=
"dropship"); share fundamental/dividends read store revenue.

LLM: env-gated like ai_agents (GROQ_API_KEY / OPENROUTER /
OPENAI_API_KEY, DROPSHIP_LLM=0 disables). Structured JSON only,
validated/clamped; deterministic fallback always works offline.
The LLM never moves gold directly -- numbers are clamped here.
"""
import hashlib
import json
import logging
import math
import os
import random
import re
import urllib.request
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

NICHES = {
    "tech": ("💻 Tech", 1.15, "gadget phone laptop earbud charger drone "
             "keyboard mouse smart watch speaker console gaming pc"),
    "fashion": ("👗 Fashion", 1.10, "shirt hoodie dress shoes sneakers "
                "jacket bag sunglasses jewellery watch hat"),
    "food": ("🍔 Food & Drink", 1.05, "snack coffee tea chocolate sauce "
             "candy drink protein spice honey"),
    "military": ("🪖 Military Surplus", 1.10, "tactical boots backpack "
                 "vest helmet camo survival gear"),
    "luxury": ("💎 Luxury", 1.25, "gold diamond perfume luxury leather "
               "silk crystal premium"),
    "home": ("🏠 Home", 1.05, "lamp chair pillow kitchen blanket candle "
             "organizer decor"),
    "fitness": ("🏋️ Fitness", 1.10, "dumbbell yoga resistance protein "
                "gym workout bottle"),
    "beauty": ("💄 Beauty", 1.15, "skincare makeup lipstick serum hair "
               "nails perfume"),
    "toys": ("🧸 Toys", 1.05, "toy plush lego puzzle board game doll"),
    "pets": ("🐾 Pets", 1.10, "dog cat pet leash toy food collar"),
    "auto": ("🚗 Auto", 1.10, "car tyre seat cover dashcam motor"),
    "health": ("🩺 Health", 1.05, "vitamin posture massage sleep "
               "thermometer"),
}
STORE_TIERS = [("Basic Template", 1.0, 0), ("Custom Domain", 1.4, 2000),
               ("Viral Brand", 2.0, 8000),
               ("Global E-Commerce Giant", 3.0, 25000)]
LOGISTICS = [("Standard Sea Mail", 1.0, 0.12, 0, 0),
             ("Express Air Freight", 1.25, 0.06, 3000, 0),
             ("Regional Warehouse Fulfillment", 1.5, 0.03, 10000, 1),
             ("Autonomous Drone Delivery", 2.0, 0.0, 30000, 2)]
MAX_SLOTS = 10
SLOT_COST = lambda slots: 1000 * slots  # 1->2:1000 ... 9->10:9000
BANK_CAP_HOURS = 72
STORE_HOURLY_CAP = 300
MARKETING = {"ads": ("📣 Ads blast", 500, 1.3, 12),
             "viral": ("🔥 Viral campaign", 2000, 1.8, 24),
             "superbowl": ("🏟️ Superbowl spot", 10000, 2.5, 48)}
STAFF_ROLES = {"cmo": ("📣 CMO", 3000, "marketing +25%"),
               "coo": ("⚙️ COO", 3000, "income +15%"),
               "logistics": ("🚚 Head of Logistics", 3000,
                             "refund risk halved"),
               "cfo": ("🧾 CFO", 4000, "tax/tariff -30% (optimization)")}
FACTORY_COST, FACTORY_MAX = 8000, 5
REGISTER_COST = {"llc": 1000, "corp": 5000}
SABOTAGE = {"ddos": ("💥 DDoS storefront", 1500, 0.60),
            "steal": ("🕵️ Steal supplier contacts", 2000, 0.50),
            "smear": ("🗞️ Smear campaign", 1200, 0.65)}
DEFAULT_TAX, DEFAULT_TARIFF = 10, 15  # percent
TRADE_WAR_SURCHARGE = 25

_REJECT_WORDS = (
    "nuclear", "warhead", "missile", "bomb", "weapon", "gun",
    "rifle", "explosive", "drug", "cocaine", "heroin", "meth",
    "slave", "human organ", "kidney", "soul", "air", "cloud",
    "nothing", "invisible", "love", "happiness", "time itself",
    "the moon", "a planet", "a country", "a nation", "a person",
    "a literal", "anti-matter", "antimatter", "black hole",
    "free money", "money printer", "counterfeit", "stolen")
_ROASTS = (
    "who is buying that, the void?",
    "shipping that costs more than the product. Forever.",
    "customs would frame that rejection letter.",
    "your conversion rate would be a rounding error.",
    "that's not a product, that's a cry for help.",
    "the supplier just blocked your number.")


def _now(now=None):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def _iso(dt):
    return _now(dt).astimezone(timezone.utc).replace(
        tzinfo=None).isoformat()


def _parse(v):
    try:
        dt = datetime.fromisoformat(str(v))
    except (TypeError, ValueError):
        return None
    return _now(dt)


def _num(v, d=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(d)


def _int(v, d=0):
    return int(_num(v, d))


def gold_of(civ):
    return _int(((civ or {}).get("resources") or {}).get("gold"))


def _with_gold(civ, gold):
    r = dict((civ or {}).get("resources") or {})
    r["gold"] = max(0, int(gold))
    return r


def store_of(civ):
    s = dict((civ or {}).get("dropship_store") or {})
    s.setdefault("slots", 1)
    s.setdefault("tier", 0)
    s.setdefault("logistics", 0)
    s.setdefault("products", [])
    s["products"] = [dict(p) for p in s["products"]
                     if isinstance(p, dict)][:MAX_SLOTS]
    return s


def companies_of(civ):
    return [dict(c) for c in ((civ or {}).get("corp_companies") or [])
            if isinstance(c, dict) and c.get("niche") in NICHES]


def company_in(civ, niche):
    return next((c for c in companies_of(civ)
                 if c["niche"] == niche), None)


def policy_of(civ):
    p = dict((civ or {}).get("corp_policy") or {})
    return {"tax_rate": max(0, min(50, _int(p.get("tax_rate"),
                                            DEFAULT_TAX))),
            "tariff_rate": max(0, min(60, _int(p.get("tariff_rate"),
                                               DEFAULT_TARIFF))),
            "trade_wars": [str(x) for x in p.get("trade_wars") or []]}


def niche_of_text(text):
    words = set(re.findall(r"[a-z]+", str(text).lower()))
    best, score = "home", 0
    for niche, (_label, _b, keys) in NICHES.items():
        hits = len(words & set(keys.split()))
        if hits > score:
            best, score = niche, hits
    return best


# ---- LLM (env-gated, JSON, clamped) + deterministic fallback ----
def _llm_json(prompt, llm_fn=None, max_tokens=220):
    if os.getenv("DROPSHIP_LLM", "1").strip() == "0" and not llm_fn:
        return None
    text = None
    try:
        if llm_fn is not None:
            text = llm_fn(prompt)
        else:
            for env, url, model in (
                    ("GROQ_API_KEY",
                     "https://api.groq.com/openai/v1/chat/completions",
                     "qwen/qwen3-32b"),
                    ("OPENROUTER",
                     "https://openrouter.ai/api/v1/chat/completions",
                     "meta-llama/llama-3.3-70b-instruct"),
                    ("OPENAI_API_KEY",
                     "https://api.openai.com/v1/chat/completions",
                     "gpt-4o-mini")):
                key = os.getenv(env)
                if not key:
                    continue
                body = json.dumps({
                    "model": model, "max_tokens": max_tokens,
                    "temperature": 0.8,
                    "messages": [{"role": "user",
                                  "content": prompt}]}).encode()
                req = urllib.request.Request(
                    url, data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "Authorization": f"Bearer {key}"})
                with urllib.request.urlopen(req, timeout=8) as r:
                    text = json.loads(r.read().decode())[
                        "choices"][0]["message"]["content"]
                break
    except Exception:
        logger.exception("dropship LLM failed; fallback")
        return None
    if not text:
        return None
    m = re.search(r"\{.*\}", str(text), re.S)
    if not m:
        return None
    try:
        data = json.loads(m.group(0))
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


def evaluate_product(name, pitch, llm_fn=None):
    """{approved, hype, margin, lifespan_h, niche, verdict}."""
    name = " ".join(str(name or "").split())[:80]
    pitch = " ".join(str(pitch or "").split())[:400]
    low = f"{name} {pitch}".lower()
    hard_reject = (len(name) < 3 or any(
        re.search(rf"\b{re.escape(w)}\b", low)
        for w in _REJECT_WORDS))
    data = None if hard_reject else _llm_json(
        "You gatekeep a game dropshipping store. Reply ONLY JSON: "
        '{"approved":bool,"hype":1-100,"margin":5-70,'
        '"lifespan_h":24-72,"niche":"one of '
        + ",".join(NICHES) + '","verdict":"one funny sentence; '
        'if rejecting start with HELL NAH"}. Reject nonsensical, '
        "non-physical, illegal or troll products. Product: "
        f"{name!r} Pitch: {pitch!r}", llm_fn)
    if data is not None and "approved" in data:
        if not data.get("approved"):
            verdict = str(data.get("verdict") or "")[:240]
            if not verdict.upper().startswith("HELL NAH"):
                verdict = "HELL NAH — " + (verdict or "that won't sell.")
            return {"approved": False, "verdict": verdict,
                    "name": name, "niche": niche_of_text(low)}
        niche = data.get("niche") if data.get("niche") in NICHES \
            else niche_of_text(low)
        return {"approved": True, "name": name, "niche": niche,
                "hype": max(1, min(100, _int(data.get("hype"), 50))),
                "margin": max(5, min(70, _int(data.get("margin"), 30))),
                "lifespan_h": max(24, min(72, _int(
                    data.get("lifespan_h"), 48))),
                "verdict": str(data.get("verdict") or
                               "Certified sellable.")[:240]}
    # deterministic fallback (seeded by product text)
    if hard_reject:
        roast = _ROASTS[int(hashlib.md5(low.encode()).hexdigest(), 16)
                        % len(_ROASTS)]
        return {"approved": False, "name": name,
                "niche": niche_of_text(low),
                "verdict": f"HELL NAH — {name or 'that'}? {roast}"}
    seed = int(hashlib.md5(low.encode()).hexdigest()[:8], 16)
    rng = random.Random(seed)
    pitch_bonus = min(25, len(pitch.split()))
    hype = max(5, min(100, 30 + pitch_bonus + rng.randint(0, 40)))
    return {"approved": True, "name": name,
            "niche": niche_of_text(low), "hype": hype,
            "margin": rng.randint(15, 55),
            "lifespan_h": rng.choice((24, 36, 48, 60, 72)),
            "verdict": "The algorithm smells money. Approved."}


def source_cost(ev, civ):
    cost = 250 + ev["hype"] * 5
    comp = company_in(civ, ev["niche"])
    if comp:  # factories cut sourcing cost
        cost = int(cost * max(0.4, 1 - 0.12 * _int(comp.get("factories"))))
    return cost


def _transact(db, specs, mutator):
    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def add_product(db, uid, ev, source_id=None, source_name=None,
                now=None):
    now, uid = _now(now), str(uid)
    if not ev.get("approved"):
        return {"status": "rejected", "verdict": ev.get("verdict")}

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(civ)
        if len(store["products"]) >= _int(store["slots"], 1):
            return {"status": "error", "reason": "slots_full",
                    "slots": store["slots"]}, []
        cost = source_cost(ev, civ)
        if gold_of(civ) < cost:
            return {"status": "error", "reason": "insufficient",
                    "cost": cost, "gold": gold_of(civ)}, []
        product = {"name": ev["name"], "niche": ev["niche"],
                   "hype": ev["hype"], "margin": ev["margin"],
                   "lifespan_h": ev["lifespan_h"],
                   "sourced_at": _iso(now),
                   "source_id": str(source_id or uid),
                   "source_name": source_name or civ.get("name")}
        store["products"].append(product)
        store.setdefault("last_collect_at", _iso(now))
        return ({"status": "ok", "product": product, "cost": cost,
                 "hourly": product_hourly(civ, store, product, now)},
                [("update", "civilizations", uid, {
                    "dropship_store": store,
                    "resources": _with_gold(civ, gold_of(civ) - cost)})])
    return _transact(db, [("civilizations", uid)], mut)


def remove_product(db, uid, query):
    uid = str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(civ)
        needle = str(query or "").lower()
        kept = [p for p in store["products"]
                if needle not in str(p.get("name", "")).lower()]
        if len(kept) == len(store["products"]):
            return {"status": "error", "reason": "unknown"}, []
        store["products"] = kept
        return {"status": "ok"}, [("update", "civilizations", uid,
                                   {"dropship_store": store})]
    return _transact(db, [("civilizations", uid)], mut)


# ---- income math ----
def _staff(civ):
    staff = {}
    for comp in companies_of(civ):
        for role in (comp.get("staff") or {}):
            staff[role] = staff.get(role, 0) + 1
    return staff


def product_hourly(civ, store, product, now=None, at=None):
    """Gold/hour at moment `at` (trend full, then 10%)."""
    now = _now(at or now)
    sourced = _parse(product.get("sourced_at")) or now
    age_h = max(0.0, (now - sourced).total_seconds() / 3600)
    trend = 1.0 if age_h <= _num(product.get("lifespan_h"), 48) else 0.1
    base = _num(product.get("hype")) * _num(product.get("margin")) / 100
    tier_mult = STORE_TIERS[max(0, min(3, _int(store.get("tier"))))][1]
    log_mult = LOGISTICS[max(0, min(3, _int(store.get("logistics"))))][1]
    niche_mult = NICHES.get(product.get("niche"), ("", 1.0))[1]
    if company_in(civ, product.get("niche")):
        niche_mult *= 1.2  # own niche company synergy
    staff = _staff(civ)
    mult = tier_mult * log_mult * niche_mult
    if staff.get("coo"):
        mult *= 1.15
    marketing = store.get("marketing") or {}
    if _parse(marketing.get("until")) and \
            _parse(marketing["until"]) > now:
        m = _num(marketing.get("mult"), 1)
        if staff.get("cmo"):
            m = 1 + (m - 1) * 1.25
        mult *= m
    sponsor = store.get("sponsor") or {}
    if _parse(sponsor.get("until")) and _parse(sponsor["until"]) > now:
        mult *= _num(sponsor.get("mult"), 1)
    return round(base * mult * trend, 2)


def store_hourly(civ, now=None):
    store = store_of(civ)
    if _parse(store.get("sabotaged_until")) and \
            _parse(store["sabotaged_until"]) > _now(now):
        return 0.0
    total = sum(product_hourly(civ, store, p, now)
                for p in store["products"])
    # B2B factory contracts
    total += sum(4 * _int(c.get("factories"))
                 for c in companies_of(civ))
    return round(min(STORE_HOURLY_CAP, total), 2)


def _accrued(civ, store, since, now):
    """Piecewise integral since->now (trend expiry per product)."""
    total = 0.0
    for p in store["products"]:
        sourced = _parse(p.get("sourced_at")) or since
        start = max(since, sourced)
        if start >= now:
            continue
        expiry = sourced + timedelta(
            hours=_num(p.get("lifespan_h"), 48))
        full_end = min(now, expiry)
        if full_end > start:
            total += product_hourly(civ, store, p, at=start) \
                * (full_end - start).total_seconds() / 3600 \
                if start < expiry else 0
            # product_hourly(at=start) already trend-aware; if start
            # pre-expiry it is full rate. Correct segment:
        if now > max(start, expiry):
            total += product_hourly(civ, store, p, at=now) \
                * (now - max(start, expiry)).total_seconds() / 3600
    total += sum(4 * _int(c.get("factories"))
                 for c in companies_of(civ)) \
        * (now - since).total_seconds() / 3600
    return min(total, STORE_HOURLY_CAP * BANK_CAP_HOURS)


def collect(db, uid, now=None):
    """Collect banked income; tax->host treasury, tariff->host."""
    now, uid = _now(now), str(uid)
    civ0 = db.get_civilization(uid)
    if not civ0:
        return {"status": "error", "reason": "no_civ"}
    comps = companies_of(civ0)
    host_id = str(comps[0]["host_id"]) if comps else uid
    specs = [("civilizations", uid)]
    if host_id != uid:
        specs.append(("civilizations", host_id))

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(civ)
        since = _parse(store.get("last_collect_at")) or now
        since = max(since, now - timedelta(hours=BANK_CAP_HOURS))
        gross = _accrued(civ, store, since, now)
        if _parse(store.get("sabotaged_until")) and \
                _parse(store["sabotaged_until"]) > since:
            gross *= 0.5  # DDoS downtime eats half the window
        refund_rate = LOGISTICS[max(0, min(
            3, _int(store.get("logistics"))))][2]
        if _staff(civ).get("logistics"):
            refund_rate /= 2
        refunds = gross * refund_rate
        host = docs.get(("civilizations", host_id)) or civ
        policy = policy_of(host)
        cfo = 0.7 if _staff(civ).get("cfo") else 1.0
        tax = gross * policy["tax_rate"] / 100 * cfo if comps else 0
        # tariff: share of products sourced outside host nation
        foreign = [p for p in store["products"]
                   if str(p.get("source_id")) != host_id]
        tariff = 0.0
        if foreign and store["products"]:
            rate = policy["tariff_rate"]
            if any(str(p.get("source_id")) in policy["trade_wars"]
                   for p in foreign):
                rate += TRADE_WAR_SURCHARGE
            tariff = gross * len(foreign) / len(store["products"]) \
                * rate / 100 * cfo
        net = max(0, int(gross - refunds - tax - tariff))
        store["last_collect_at"] = _iso(now)
        store["lifetime_earned"] = _int(store.get("lifetime_earned")) + net
        writes = [("update", "civilizations", uid, {
            "dropship_store": store,
            "resources": _with_gold(civ, gold_of(civ) + net)})]
        treasury = int(tax + tariff)
        if treasury and host_id != uid and host:
            writes.append(("update", "civilizations", host_id, {
                "resources": _with_gold(host, gold_of(host) + treasury)}))
        elif treasury:  # own nation: tax funds own treasury (wash,
            pass          # recorded in result, not minted twice)
        return ({"status": "ok", "gross": int(gross), "net": net,
                 "refunds": int(refunds), "tax": int(tax),
                 "tariff": int(tariff), "treasury": treasury,
                 "host_name": host.get("name"),
                 "hourly": store_hourly(civ, now)}, writes)
    return _transact(db, specs, mut)


def upgrade(db, uid, what, now=None):
    """what: slot|store|logistics|marketing:<key>"""
    now, uid = _now(now), str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(civ)
        if what == "slot":
            if _int(store["slots"]) >= MAX_SLOTS:
                return {"status": "error", "reason": "max"}, []
            cost = SLOT_COST(_int(store["slots"]))
            apply = lambda: store.update(slots=_int(store["slots"]) + 1)
            label = f"Product slot {store['slots'] + 1}/{MAX_SLOTS}"
        elif what == "store":
            tier = _int(store["tier"])
            if tier >= 3:
                return {"status": "error", "reason": "max"}, []
            cost = STORE_TIERS[tier + 1][2]
            apply = lambda: store.update(tier=tier + 1)
            label = STORE_TIERS[tier + 1][0]
        elif what == "logistics":
            lvl = _int(store["logistics"])
            if lvl >= 3:
                return {"status": "error", "reason": "max"}, []
            name, _m, _r, cost, need_tier = LOGISTICS[lvl + 1]
            if _int(store["tier"]) < need_tier:
                return {"status": "error", "reason": "need_tier",
                        "need": STORE_TIERS[need_tier][0]}, []
            apply = lambda: store.update(logistics=lvl + 1)
            label = name
        elif what.startswith("marketing:"):
            key = what.split(":", 1)[1]
            if key not in MARKETING:
                return {"status": "error", "reason": "unknown"}, []
            label, cost, mult, hours = MARKETING[key]
            apply = lambda: store.update(marketing={
                "key": key, "mult": mult,
                "until": _iso(now + timedelta(hours=hours))})
        else:
            return {"status": "error", "reason": "unknown"}, []
        if gold_of(civ) < cost:
            return {"status": "error", "reason": "insufficient",
                    "cost": cost, "gold": gold_of(civ)}, []
        apply()
        return ({"status": "ok", "label": label, "cost": cost,
                 "store": store},
                [("update", "civilizations", uid, {
                    "dropship_store": store,
                    "resources": _with_gold(civ, gold_of(civ) - cost)})])
    return _transact(db, [("civilizations", uid)], mut)


# ---- sponsors ----
_SPONSOR_NAMES = ("Kai 'NoScope' Rivers", "DJ Spreadsheet",
                  "Princess Pixel", "Big Lad Larry", "NovaNails",
                  "Captain Coupon", "Zara Zoom", "The Masked Miner",
                  "GlitterGoblin", "Professor Pump")
_SPONSOR_KINDS = ("streamer", "fitness influencer", "beauty guru",
                  "podcast host", "esports star", "news outlet",
                  "meme page", "celebrity chef")


def make_sponsor_offer(civ, llm_fn=None, rng=None):
    rng = rng or random.Random()
    store = store_of(civ)
    products = ", ".join(p["name"] for p in store["products"]) or "nothing"
    data = _llm_json(
        "Invent a fictional sponsor for a game dropshipping store. "
        "Reply ONLY JSON: {\"name\":str,\"kind\":str,\"cost\":200-5000,"
        "\"mult\":1.2-3.0,\"hours\":12-72,\"risk\":0-60,"
        "\"pitch\":\"one funny sentence\"}. Store sells: "
        f"{products}. Nation: {civ.get('name')}.", llm_fn)
    if data and data.get("name"):
        return {"name": str(data["name"])[:60],
                "kind": str(data.get("kind") or "influencer")[:40],
                "cost": max(200, min(5000, _int(data.get("cost"), 1000))),
                "mult": max(1.2, min(3.0, _num(data.get("mult"), 1.5))),
                "hours": max(12, min(72, _int(data.get("hours"), 24))),
                "risk": max(0, min(60, _int(data.get("risk"), 20))),
                "pitch": str(data.get("pitch") or "")[:240]}
    mult = round(rng.uniform(1.3, 2.6), 2)
    return {"name": rng.choice(_SPONSOR_NAMES),
            "kind": rng.choice(_SPONSOR_KINDS),
            "cost": int(400 * mult * rng.uniform(0.8, 1.6)),
            "mult": mult, "hours": rng.choice((12, 24, 48, 72)),
            "risk": rng.randint(5, 45),
            "pitch": "My followers buy anything I point at."}


def sponsor_offer(db, uid, llm_fn=None, rng=None):
    uid = str(uid)
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    offer = make_sponsor_offer(civ, llm_fn, rng)

    def mut(docs):
        c = docs[("civilizations", uid)]
        if not c:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(c)
        store["sponsor_offer"] = offer
        return {"status": "ok", "offer": offer}, [
            ("update", "civilizations", uid,
             {"dropship_store": store})]
    return _transact(db, [("civilizations", uid)], mut)


def accept_sponsor(db, uid, now=None, rng=None):
    now, uid, rng = _now(now), str(uid), rng or random.Random()

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        store = store_of(civ)
        offer = store.get("sponsor_offer")
        if not offer:
            return {"status": "error", "reason": "no_offer"}, []
        if gold_of(civ) < _int(offer["cost"]):
            return {"status": "error", "reason": "insufficient",
                    "cost": offer["cost"], "gold": gold_of(civ)}, []
        roll = rng.random() * 100
        event, mult = "smooth", _num(offer["mult"], 1.5)
        if roll < _num(offer.get("risk")) / 2:
            event, mult = "controversy", max(0.5, mult * 0.4)
        elif roll > 100 - _num(offer.get("risk")) / 2:
            event, mult = "viral_boom", mult * 1.8
        store["sponsor"] = {**offer, "mult": round(mult, 2),
                            "until": _iso(now + timedelta(
                                hours=_int(offer["hours"], 24)))}
        store["sponsor_offer"] = None
        return ({"status": "ok", "offer": offer, "event": event,
                 "mult": round(mult, 2)},
                [("update", "civilizations", uid, {
                    "dropship_store": store,
                    "resources": _with_gold(
                        civ, gold_of(civ) - _int(offer["cost"]))})])
    return _transact(db, [("civilizations", uid)], mut)


# ---- companies (one per niche) ----
def register_company(db, uid, niche, kind="llc", name=None,
                     host_id=None, host_name=None, now=None):
    now, uid = _now(now), str(uid)
    niche = str(niche or "").lower()
    kind = kind if kind in REGISTER_COST else "llc"
    if niche not in NICHES:
        return {"status": "error", "reason": "bad_niche",
                "niches": list(NICHES)}
    host_id = str(host_id or uid)
    specs = [("civilizations", uid)]
    if host_id != uid:
        specs.append(("civilizations", host_id))

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        comps = companies_of(civ)
        if any(c["niche"] == niche for c in comps):
            return {"status": "error", "reason": "niche_taken",
                    "niche": niche}, []
        cost = REGISTER_COST[kind]
        if gold_of(civ) < cost:
            return {"status": "error", "reason": "insufficient",
                    "cost": cost, "gold": gold_of(civ)}, []
        host = docs.get(("civilizations", host_id)) or civ
        comp = {"niche": niche, "kind": kind,
                "name": (name or f"{civ.get('name')} "
                         f"{NICHES[niche][0].split(' ', 1)[-1]} "
                         f"{kind.upper()}")[:60],
                "host_id": host_id,
                "host_name": host_name or host.get("name"),
                "factories": 0, "staff": {},
                "ipo_listing_id": None,
                "registered_at": _iso(now)}
        writes = [("update", "civilizations", uid, {
            "corp_companies": comps + [comp],
            "resources": _with_gold(civ, gold_of(civ) - cost)})]
        if host_id != uid and host:  # registration fee -> host
            writes.append(("update", "civilizations", host_id, {
                "resources": _with_gold(host, gold_of(host) + cost)}))
        return {"status": "ok", "company": comp, "cost": cost}, writes
    return _transact(db, specs, mut)


def build_factory(db, uid, niche):
    uid = str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        comps = companies_of(civ)
        comp = next((c for c in comps if c["niche"] == niche), None)
        if not comp:
            return {"status": "error", "reason": "no_company"}, []
        if _int(comp.get("factories")) >= FACTORY_MAX:
            return {"status": "error", "reason": "max"}, []
        if gold_of(civ) < FACTORY_COST:
            return {"status": "error", "reason": "insufficient",
                    "cost": FACTORY_COST, "gold": gold_of(civ)}, []
        comp["factories"] = _int(comp.get("factories")) + 1
        return ({"status": "ok", "company": comp,
                 "cost": FACTORY_COST},
                [("update", "civilizations", uid, {
                    "corp_companies": comps,
                    "resources": _with_gold(
                        civ, gold_of(civ) - FACTORY_COST)})])
    return _transact(db, [("civilizations", uid)], mut)


_EXEC_NAMES = ("Alex Ledger", "Maya Metrics", "Omar Ops",
               "Priya Pipeline", "Leo Logistics", "Sofia Sales",
               "Kenji Kaizen", "Nora Numbers")


def hire_staff(db, uid, niche, role, name=None, rng=None):
    uid, rng = str(uid), rng or random.Random()
    role = str(role or "").lower()
    if role not in STAFF_ROLES:
        return {"status": "error", "reason": "bad_role",
                "roles": list(STAFF_ROLES)}

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        comps = companies_of(civ)
        comp = next((c for c in comps if c["niche"] == niche), None)
        if not comp:
            return {"status": "error", "reason": "no_company"}, []
        staff = dict(comp.get("staff") or {})
        if role in staff:
            return {"status": "error", "reason": "filled"}, []
        cost = STAFF_ROLES[role][1]
        if gold_of(civ) < cost:
            return {"status": "error", "reason": "insufficient",
                    "cost": cost, "gold": gold_of(civ)}, []
        staff[role] = {"name": (name or rng.choice(_EXEC_NAMES))[:40],
                       "hired_at": _iso(_now())}
        comp["staff"] = staff
        return ({"status": "ok", "company": comp, "role": role,
                 "exec": staff[role], "cost": cost},
                [("update", "civilizations", uid, {
                    "corp_companies": comps,
                    "resources": _with_gold(civ, gold_of(civ) - cost)})])
    return _transact(db, [("civilizations", uid)], mut)


def set_policy(db, uid, tax=None, tariff=None):
    uid = str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        policy = policy_of(civ)
        if tax is not None:
            policy["tax_rate"] = max(0, min(50, _int(tax)))
        if tariff is not None:
            policy["tariff_rate"] = max(0, min(60, _int(tariff)))
        return {"status": "ok", "policy": policy}, [
            ("update", "civilizations", uid, {"corp_policy": policy})]
    return _transact(db, [("civilizations", uid)], mut)


def declare_trade_war(db, uid, target_id, target_name=None,
                      end=False):
    uid, target_id = str(uid), str(target_id)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        policy = policy_of(civ)
        wars = policy["trade_wars"]
        if end:
            wars = [w for w in wars if w != target_id]
        elif target_id not in wars:
            wars.append(target_id)
        policy["trade_wars"] = wars
        return ({"status": "ok", "policy": policy,
                 "target_name": target_name, "ended": end},
                [("update", "civilizations", uid,
                  {"corp_policy": policy})])
    return _transact(db, [("civilizations", uid)], mut)


def sabotage(db, uid, target_id, kind="ddos", now=None, rng=None):
    now, uid = _now(now), str(uid)
    target_id, rng = str(target_id), rng or random.Random()
    if kind not in SABOTAGE:
        return {"status": "error", "reason": "bad_kind",
                "kinds": list(SABOTAGE)}
    _label, cost, chance = SABOTAGE[kind]

    def mut(docs):
        civ = docs[("civilizations", uid)]
        target = docs.get(("civilizations", target_id))
        if not civ or not target:
            return {"status": "error", "reason": "no_civ"}, []
        if gold_of(civ) < cost:
            return {"status": "error", "reason": "insufficient",
                    "cost": cost, "gold": gold_of(civ)}, []
        success = rng.random() < chance
        caught = not success and rng.random() < 0.6
        fine = 2000 if caught else 0
        writes = []
        my_store, t_store = store_of(civ), store_of(target)
        effect = "failed quietly"
        if success and kind == "ddos":
            t_store["sabotaged_until"] = _iso(
                now + timedelta(hours=6))
            effect = "storefront down 6h"
        elif success and kind == "smear":
            for p in t_store["products"]:
                p["hype"] = max(1, _int(p.get("hype")) - 20)
            effect = "rival hype -20 on all products"
        elif success and kind == "steal":
            best = max(t_store["products"],
                       key=lambda p: _int(p.get("hype")), default=None)
            if best and len(my_store["products"]) < _int(
                    my_store["slots"], 1):
                my_store["products"].append(
                    {**best, "sourced_at": _iso(now)})
                effect = f"stole supplier for {best['name']}"
            else:
                effect = "supplier list stolen (no free slot)"
        writes.append(("update", "civilizations", uid, {
            "dropship_store": my_store,
            "resources": _with_gold(
                civ, gold_of(civ) - cost - fine)}))
        t_updates = {"dropship_store": t_store}
        if fine:
            t_updates["resources"] = _with_gold(
                target, gold_of(target) + fine)
        writes.append(("update", "civilizations", target_id,
                       t_updates))
        return ({"status": "ok", "kind": kind, "success": success,
                 "caught": caught, "fine": fine, "cost": cost,
                 "effect": effect,
                 "target_name": target.get("name")}, writes)
    return _transact(db, [("civilizations", uid),
                          ("civilizations", target_id)], mut)


def ipo(db, uid, niche, float_pct=30, now=None):
    """List a niche company on existing company_listings market."""
    from bot import living_economy as le
    now, uid = _now(now), str(uid)
    civ = db.get_civilization(uid)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    comp = company_in(civ, niche)
    if not comp:
        return {"status": "error", "reason": "no_company"}
    if _int(store_of(civ).get("tier")) < 1 and not comp.get("factories"):
        return {"status": "error", "reason": "too_small",
                "need": "Custom Domain store or a factory"}
    listing_id = f"{uid}:corp-{niche}"
    price = round(max(2.0, 2 + store_hourly(civ, now) / 4
                      + _int(comp.get("factories")) * 3), 2)
    float_pct = max(10, min(60, _int(float_pct, 30)))
    float_total = le.SHARES_TOTAL * float_pct // 100
    listing = {"id": listing_id, "owner_id": uid,
               "owner_name": civ.get("name"), "kind": "dropship",
               "niche": niche, "province": niche,
               "name": comp["name"],
               "ticker": le._ticker(comp["name"]),
               "level": 1 + _int(store_of(civ).get("tier")),
               "price": price, "fundamental": price,
               "dormant": False, "total_shares": le.SHARES_TOTAL,
               "float_total": float_total,
               "float_remaining": float_total, "holders": {},
               "history": [price], "listed_at": _iso(now),
               "updated_at": _iso(now), "last_event": None}

    def mut(docs):
        owner = docs[("civilizations", uid)]
        if not owner:
            return {"status": "error", "reason": "no_civ"}, []
        if docs[(le.LISTINGS_COLLECTION, listing_id)]:
            return {"status": "error", "reason": "already_listed"}, []
        comps = companies_of(owner)
        for c in comps:
            if c["niche"] == niche:
                c["ipo_listing_id"] = listing_id
        return ({"status": "ok", "listing": listing,
                 "max_raise": int(float_total * price)},
                [("set", le.LISTINGS_COLLECTION, listing_id, listing),
                 ("update", "civilizations", uid,
                  {"corp_companies": comps})])
    return _transact(db, [("civilizations", uid),
                          (le.LISTINGS_COLLECTION, listing_id)], mut)


# ---- bot participation ----
_BOT_PRODUCTS = {
    "tech": "Wireless Earbuds Pro", "fashion": "Oversized Hoodie",
    "food": "Spicy Honey Sauce", "military": "Tactical Backpack",
    "luxury": "Gold-Plated Watch", "home": "Sunset Lamp",
    "fitness": "Resistance Band Set", "beauty": "Glow Serum",
    "toys": "Plush Axolotl", "pets": "Cat Window Hammock",
    "auto": "Dashcam Mini", "health": "Posture Corrector"}


def bot_tick(db, civs, due_ids, rng=None, now=None):
    """Due bots: policy, niche company, dropship, sponsor,
    trade war, sabotage, IPO. Returns announcement strings.
    Bounded: at most one action per due bot, cheap checks first."""
    now, rng = _now(now), rng or random.Random()
    by_id = {str(c.get("user_id")): c for c in civs or []}
    events = []
    humans = [c for c in civs or [] if not c.get("is_bot")]
    for uid in list(due_ids or [])[:6]:
        bot = by_id.get(str(uid))
        if not bot or not bot.get("is_bot"):
            continue
        uid = str(uid)
        tier = str(bot.get("bot_tier") or "medium").lower()
        gold = gold_of(bot)
        policy = policy_of(bot)
        # 1) set tariffs/taxes (ideology-flavoured, once in a while)
        if "corp_policy" not in bot or rng.random() < 0.08:
            ideology = str(bot.get("ideology") or "")
            tax = {"capitalism": 5, "communism": 35}.get(
                ideology, rng.randint(5, 25))
            tariff = rng.randint(5, 50 if tier == "hard" else 35)
            set_policy(db, uid, tax=tax, tariff=tariff)
            events.append(f"🧾 **{bot.get('name')}** sets corporate "
                          f"tax {tax}% / import tariff {tariff}%.")
            continue
        comps = companies_of(bot)
        store = store_of(bot)
        # 2) register a niche company (one per niche, expand over time)
        free = [n for n in NICHES
                if n not in {c["niche"] for c in comps}]
        if free and gold > 4000 and rng.random() < 0.7:
            niche = rng.choice(free)
            r = register_company(db, uid, niche, kind="corp"
                                 if tier == "hard" else "llc", now=now)
            if r.get("status") == "ok":
                events.append(f"🏢 **{bot.get('name')}** registers "
                              f"{NICHES[niche][0]} company "
                              f"**{r['company']['name']}**.")
                continue
        # 3) source a product / collect
        if len(store["products"]) < _int(store["slots"], 1) \
                and gold > 1200:
            niche = rng.choice(list(NICHES))
            ev = evaluate_product(
                _BOT_PRODUCTS[niche],
                "viral trending must-have gadget everyone wants",
                llm_fn=lambda p: None)
            r = add_product(db, uid, ev, now=now)
            if r.get("status") == "ok":
                events.append(f"🛒 **{bot.get('name')}** dropships "
                              f"**{ev['name']}** (hype {ev['hype']}).")
                continue
        if store["products"] and rng.random() < 0.8:
            r = collect(db, uid, now=now)
            if r.get("status") == "ok" and r["net"] > 0:
                continue
        # 4) sponsor / upgrade / factory / IPO
        if store["products"] and not store.get("sponsor") \
                and gold > 2500 and rng.random() < 0.45:
            sponsor_offer(db, uid, llm_fn=lambda p: None, rng=rng)
            r = accept_sponsor(db, uid, now=now, rng=rng)
            if r.get("status") == "ok":
                events.append(f"📣 **{bot.get('name')}** signs "
                              f"sponsor {r['offer']['name']} "
                              f"(x{r['mult']}).")
                continue
        if comps and gold > 8000 and rng.random() < 0.45:
            comp = rng.choice(comps)
            if not comp.get("ipo_listing_id"):
                r = ipo(db, uid, comp["niche"], now=now)
                if r.get("status") == "ok":
                    events.append(
                        f"📈 **{comp['name']}** IPOs at "
                        f"{r['listing']['price']}g/share "
                        f"({r['listing']['ticker']}) — `.corp buy "
                        f"{r['listing']['ticker']} 10`.")
                    continue
            r = build_factory(db, uid, comp["niche"])
            if r.get("status") == "ok":
                events.append(f"🏭 **{comp['name']}** builds a "
                              f"factory (#{r['company']['factories']}).")
                continue
        # 5) trade war / sabotage vs richest human or rival bot
        rivals = [c for c in (humans or list(by_id.values()))
                  if str(c.get("user_id")) != uid
                  and store_of(c)["products"]]
        if rivals and gold > 3000 and rng.random() < 0.4:
            target = max(rivals, key=gold_of)
            tid = str(target.get("user_id"))
            if tid not in policy["trade_wars"] and rng.random() < 0.5:
                declare_trade_war(db, uid, tid, target.get("name"))
                events.append(f"⚔️🧾 **{bot.get('name')}** declares "
                              f"a TRADE WAR on **{target.get('name')}** "
                              f"(+{TRADE_WAR_SURCHARGE}% tariffs).")
            else:
                r = sabotage(db, uid, tid,
                             rng.choice(list(SABOTAGE)),
                             now=now, rng=rng)
                if r.get("status") == "ok" and r["success"]:
                    events.append(f"🕵️ **{bot.get('name')}** sabotages "
                                  f"**{target.get('name')}**'s store: "
                                  f"{r['effect']}.")
    return events
