"""Passive hourly tax (president model).

Citizens pay every hour into the nation's treasury (resources.gold).
No manual mega-collect and no advisor taxing: `.tax` shows the rate,
hourly estimate and last payout, `.tax <0-30>` sets the rate.
Payouts settle lazily/hourly for humans AND bots, catch-up capped
at 24h so downtime cannot mint a fortune.
"""
from datetime import datetime, timedelta, timezone

DEFAULT_RATE = 10
MAX_RATE = 30
HOURLY_CAP = 25_000
MAX_CATCHUP_HOURS = 24
RATE_CHANGE_COOLDOWN_H = 6


def _num(v, d=0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(d)


def _now(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def policy(civ):
    p = dict((civ or {}).get("tax_policy") or {})
    p["rate_pct"] = max(0, min(MAX_RATE, int(_num(
        p.get("rate_pct"), DEFAULT_RATE))))
    return p


def hourly_amount(civ):
    """Gold/hour at the current rate. Citizens are the tax base;
    happiness (compliance), tech (collection) and provinces help.
    Ideology/wonder multipliers are applied by callers that already
    compute them via ``multiplier`` below to avoid import cycles."""
    rate = policy(civ)["rate_pct"]
    if rate <= 0:
        return 0
    pop = (civ or {}).get("population") or {}
    mil = (civ or {}).get("military") or {}
    citizens = max(0, int(_num(pop.get("citizens"))))
    happiness = max(0, min(100, _num(pop.get("happiness"), 50)))
    tech = max(0, min(10, _num(mil.get("tech_level"))))
    provinces = len((civ or {}).get("owned_territories") or [])
    base = citizens * (rate / 100.0) * (0.4 + happiness / 100.0)
    base *= (1 + tech * 0.05)
    base += provinces * rate  # 10 provinces @10% = +100/h land tax
    ideology = str((civ or {}).get("ideology") or "")
    if ideology == "democracy":
        base *= 1.05
    elif ideology == "fascism":
        base *= 1.10
    elif ideology == "communism":
        base *= 0.80
    try:
        from bot.cities import city_tax_bonus
        # City VP bonus was per manual collect; hourly = /24.
        base += city_tax_bonus((civ or {}).get("owned_territories")) / 24
    except Exception:
        pass
    try:
        from bot.wonders import wonder_buffs
        base *= 1 + wonder_buffs(civ).get("tax_pct", 0) / 100.0
    except Exception:
        pass
    return max(0, min(HOURLY_CAP, int(base)))


def _parse(ts):
    try:
        dt = datetime.fromisoformat(str(ts))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
    except (TypeError, ValueError):
        return None


def due_hours(civ, now=None):
    now = _now(now)
    last = _parse(policy(civ).get("last_collected_at"))
    if last is None:
        return 0  # first sight: clock starts, no back-pay windfall
    hours = int((now - last).total_seconds() // 3600)
    return max(0, min(MAX_CATCHUP_HOURS, hours))


def happiness_cost_per_day(rate):
    """High rates anger citizens slowly, low rates please them."""
    if rate <= 5:
        return -1  # +1/day
    if rate <= 10:
        return 0
    if rate <= 20:
        return 1
    return 3


def collect_one(db, uid, now=None, force_hours=None):
    """Settle due hourly tax for one nation (human or bot)."""
    now, uid = _now(now), str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        p = policy(civ)
        last = _parse(p.get("last_collected_at"))
        if last is None and force_hours is None:
            if civ.get("is_bot") and "rate_pct" not in (
                    civ.get("tax_policy") or {}):
                ideo = str(civ.get("ideology") or "")
                p["rate_pct"] = {"capitalism": 8, "communism": 18,
                                 "fascism": 16, "democracy": 10,
                                 "theocracy": 12}.get(ideo, DEFAULT_RATE)
            p["last_collected_at"] = now.isoformat()
            return ({"status": "ok", "hours": 0, "amount": 0,
                     "rate_pct": p["rate_pct"],
                     "hourly": hourly_amount(civ),
                     "next_at": (now + timedelta(hours=1)).isoformat()},
                    [("update", "civilizations", uid,
                      {"tax_policy": p})])
        hours = (force_hours if force_hours is not None
                 else due_hours(civ, now))
        hours = max(0, min(MAX_CATCHUP_HOURS, int(hours)))
        hourly = hourly_amount(civ)
        amount = hourly * hours
        # Fraud debt garnishes tax first (existing rule).
        debt = max(0, int(_num(civ.get("fraud_debt"))))
        garnished = min(debt, amount)
        amount -= garnished
        res = dict(civ.get("resources") or {})
        pop = dict(civ.get("population") or {})
        res["gold"] = int(_num(res.get("gold"))) + amount
        # Fractional happiness drift, applied in whole points.
        drift = _num(p.get("happiness_drift")) - (
            happiness_cost_per_day(p["rate_pct"]) * hours / 24.0)
        whole = int(drift) if drift >= 0 else -int(-drift)
        if whole:
            pop["happiness"] = max(0, min(100, int(_num(
                pop.get("happiness"), 50)) + whole))
            drift -= whole
        p["happiness_drift"] = round(drift, 4)
        if hours:
            # Advance by whole hours only; remainder keeps accruing.
            base = last or now
            p["last_collected_at"] = (
                base + timedelta(hours=hours)).isoformat()
            if force_hours is not None:
                p["last_collected_at"] = now.isoformat()
        p["last_amount"] = amount
        p["last_hours"] = hours
        p["total_collected"] = int(_num(p.get("total_collected"))) + amount
        updates = {"resources": res, "population": pop,
                   "tax_policy": p}
        if garnished:
            updates["fraud_debt"] = debt - garnished
        nxt = (_parse(p["last_collected_at"]) or now) + timedelta(hours=1)
        return ({"status": "ok", "hours": hours, "amount": amount,
                 "garnished": garnished, "rate_pct": p["rate_pct"],
                 "hourly": hourly, "next_at": nxt.isoformat(),
                 "total_collected": p["total_collected"]},
                [("update", "civilizations", uid, updates)])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def collect_all(db, now=None, civs=None, limit=1000):
    """Hourly settlement for every nation, bots included."""
    now = _now(now)
    out = []
    for civ in (civs if civs is not None
                else db.get_all_civilizations() or [])[:limit]:
        uid = str(civ.get("user_id") or "")
        if not uid:
            continue
        if _parse(policy(civ).get("last_collected_at")) is None \
                or due_hours(civ, now) > 0:
            out.append((uid, collect_one(db, uid, now=now)))
    return out


def set_rate(db, uid, rate, now=None):
    now, uid = _now(now), str(uid)
    rate = max(0, min(MAX_RATE, int(_num(rate, DEFAULT_RATE))))
    # Settle at the old rate first so a hike cannot back-date.
    collect_one(db, uid, now=now)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        p = policy(civ)
        changed = _parse(p.get("rate_changed_at"))
        if changed and rate != p["rate_pct"] and now < changed + timedelta(
                hours=RATE_CHANGE_COOLDOWN_H):
            ready = changed + timedelta(hours=RATE_CHANGE_COOLDOWN_H)
            return {"status": "error", "reason": "cooldown",
                    "ready_at": ready.isoformat(),
                    "rate_pct": p["rate_pct"]}, []
        p["rate_pct"] = rate
        p["rate_changed_at"] = now.isoformat()
        if not p.get("last_collected_at"):
            p["last_collected_at"] = now.isoformat()
        return ({"status": "ok", "rate_pct": rate,
                 "hourly": hourly_amount({**civ, "tax_policy": p})},
                [("update", "civilizations", uid, {"tax_policy": p})])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def summary(civ, now=None):
    now = _now(now)
    p = policy(civ)
    last = _parse(p.get("last_collected_at"))
    nxt = (last + timedelta(hours=1)) if last else now + timedelta(hours=1)
    return {"rate_pct": p["rate_pct"], "hourly": hourly_amount(civ),
            "due_hours": due_hours(civ, now),
            "last_amount": int(_num(p.get("last_amount"))),
            "total_collected": int(_num(p.get("total_collected"))),
            "next_at": nxt.isoformat(),
            "happiness_per_day": -happiness_cost_per_day(p["rate_pct"])}
