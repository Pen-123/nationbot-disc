"""Trade companies (Round 6, deck item).

Charter a company in one of your far provinces — East India
Company style: ``.company charter <province>`` costs gold, the
company pays steady gold per day, and the locals resent being run
by a boardroom (happiness −3 per charter, the control cost).
Income accrues lazily and is collected with ``.company claim``
(capped at 7 days banked, like trade routes ticking hourly but
HOI4-simple). ``.company upgrade <province>`` raises a company's
level (more gold/day); ``.company revoke <province>`` dissolves
it for a partial refund and +2 happiness.

Rules: max 3 companies, one per province, never in your capital
(the capital is yours to rule directly), province must be yours.
Lose the province and the company goes dormant — no income until
you hold it again or revoke it free.

Storage: civ field ``companies`` [{province, name, level,
chartered_at, last_claim_at}]. One transaction per mutation;
player land is never touched.
"""
from datetime import datetime, timezone

MAX_COMPANIES = 3
CHARTER_BASE = 1500
CHARTER_STEP = 500
CHARTER_HAPPINESS = -3
REVOKE_HAPPINESS = 2
REVOKE_REFUND_SHARE = 0.25
INCOME_PER_LEVEL_DAY = 100
MAX_LEVEL = 5
UPGRADE_BASE = 1000
CLAIM_CAP_DAYS = 7


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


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


def _now(now):
    now = now or datetime.now(timezone.utc)
    return (now.replace(tzinfo=timezone.utc)
            if now.tzinfo is None else now)


def companies_of(civ):
    return [dict(c) for c in ((civ or {}).get("companies") or [])
            if isinstance(c, dict)]


def company_name(province):
    short = str(province).split(" (")[0]
    return f"{short} Trading Company"


def charter_cost(civ):
    return CHARTER_BASE + CHARTER_STEP * len(companies_of(civ))


def income_per_day(company):
    return INCOME_PER_LEVEL_DAY * int(_num(
        (company or {}).get("level"), 1))


def accrued(civ, company, now=None):
    """Gold banked by one company (0 while its province is lost)."""
    now = _now(now)
    if company.get("province") not in (
            (civ or {}).get("owned_territories") or []):
        return 0
    since = _parse(company.get("last_claim_at")) \
        or _parse(company.get("chartered_at")) or now
    days = min(CLAIM_CAP_DAYS,
               max(0.0, (now - since).total_seconds() / 86400))
    return int(income_per_day(company) * days)


def total_accrued(civ, now=None):
    return sum(accrued(civ, c, now) for c in companies_of(civ))


def total_income_per_day(civ):
    owned = set((civ or {}).get("owned_territories") or [])
    return sum(income_per_day(c) for c in companies_of(civ)
               if c.get("province") in owned)


def _resolve_province(civ, query):
    owned = list((civ or {}).get("owned_territories") or [])
    needle = (query or "").strip().lower()
    if not needle:
        return None
    for tier in (lambda p: p.lower() == needle,
                 lambda p: p.lower().startswith(needle),
                 lambda p: needle in p.lower()):
        for province in owned:
            if tier(province):
                return province
    return None


def _gold(civ):
    return int(_num(((civ or {}).get("resources") or {}).get("gold")))


def _with_gold(civ, gold):
    resources = dict((civ or {}).get("resources") or {})
    resources["gold"] = gold
    return resources


def _happiness(civ, delta):
    population = dict((civ or {}).get("population") or {})
    population["happiness"] = max(
        0, min(100, int(_num(population.get("happiness"), 50))
               + delta))
    return population


def _transact(db, uid, mutator):
    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def charter(db, uid, province_query, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        companies = companies_of(civ)
        if len(companies) >= MAX_COMPANIES:
            return ({"status": "error", "reason": "too_many",
                     "max": MAX_COMPANIES}, [])
        province = _resolve_province(civ, province_query)
        if not province:
            return ({"status": "error", "reason": "not_yours",
                     "owned": list(
                         civ.get("owned_territories") or [])[:10]},
                    [])
        if province == civ.get("capital_province"):
            return {"status": "error", "reason": "capital"}, []
        if any(c.get("province") == province for c in companies):
            return {"status": "error", "reason": "already"}, []
        cost = charter_cost(civ)
        if _gold(civ) < cost:
            return ({"status": "error", "reason": "insufficient",
                     "cost": cost, "gold": _gold(civ)}, [])
        company = {"province": province,
                   "name": company_name(province), "level": 1,
                   "chartered_at": _iso(now),
                   "last_claim_at": _iso(now)}
        return ({"status": "ok", "company": company, "cost": cost,
                 "gold": _gold(civ) - cost,
                 "income": income_per_day(company)},
                [("update", "civilizations", uid, {
                    "companies": companies + [company],
                    "resources": _with_gold(civ, _gold(civ) - cost),
                    "population": _happiness(
                        civ, CHARTER_HAPPINESS)})])

    return _transact(db, uid, mutator)


def claim(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        companies = companies_of(civ)
        if not companies:
            return {"status": "error", "reason": "none"}, []
        amount = total_accrued(civ, now)
        if amount <= 0:
            return ({"status": "error", "reason": "nothing",
                     "income": total_income_per_day(civ)}, [])
        for company in companies:
            if accrued(civ, company, now) > 0:
                company["last_claim_at"] = _iso(now)
        return ({"status": "ok", "amount": amount,
                 "gold": _gold(civ) + amount},
                [("update", "civilizations", uid, {
                    "companies": companies,
                    "resources": _with_gold(civ,
                                            _gold(civ) + amount)})])

    return _transact(db, uid, mutator)


def _find_company(civ, query):
    companies = companies_of(civ)
    needle = (query or "").strip().lower()
    if not needle:
        return companies[0] if len(companies) == 1 else None
    for company in companies:
        if needle in str(company.get("province", "")).lower() \
                or needle in str(company.get("name", "")).lower():
            return company
    return None


def upgrade(db, uid, query, now=None):
    uid = str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        companies = companies_of(civ)
        if not companies:
            return {"status": "error", "reason": "none"}, []
        company = _find_company(civ, query)
        if not company:
            return ({"status": "error", "reason": "unknown",
                     "provinces": [c.get("province")
                                   for c in companies]}, [])
        level = int(_num(company.get("level"), 1))
        if level >= MAX_LEVEL:
            return ({"status": "error", "reason": "max_level",
                     "company": company}, [])
        cost = UPGRADE_BASE * level
        if _gold(civ) < cost:
            return ({"status": "error", "reason": "insufficient",
                     "cost": cost, "gold": _gold(civ)}, [])
        # Bank what's accrued before the rate changes.
        banked = accrued(civ, company, now)
        for entry in companies:
            if entry.get("province") == company.get("province"):
                entry["level"] = level + 1
                entry["last_claim_at"] = _iso(_now(now))
                company = entry
        return ({"status": "ok", "company": company, "cost": cost,
                 "banked": banked,
                 "gold": _gold(civ) - cost + banked,
                 "income": income_per_day(company)},
                [("update", "civilizations", uid, {
                    "companies": companies,
                    "resources": _with_gold(
                        civ, _gold(civ) - cost + banked)})])

    return _transact(db, uid, mutator)


def revoke(db, uid, query, now=None):
    uid = str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        companies = companies_of(civ)
        if not companies:
            return {"status": "error", "reason": "none"}, []
        company = _find_company(civ, query)
        if not company:
            return ({"status": "error", "reason": "unknown",
                     "provinces": [c.get("province")
                                   for c in companies]}, [])
        banked = accrued(civ, company, now)
        refund = int(CHARTER_BASE * REVOKE_REFUND_SHARE)
        kept = [c for c in companies
                if c.get("province") != company.get("province")]
        return ({"status": "ok", "company": company,
                 "refund": refund, "banked": banked,
                 "gold": _gold(civ) + refund + banked},
                [("update", "civilizations", uid, {
                    "companies": kept,
                    "resources": _with_gold(
                        civ, _gold(civ) + refund + banked),
                    "population": _happiness(
                        civ, REVOKE_HAPPINESS)})])

    return _transact(db, uid, mutator)


def companies_line(civ, now=None):
    companies = companies_of(civ)
    if not companies:
        return (f"🏢 No trade companies — `.company charter "
                f"<province>` ({CHARTER_BASE:,} gold, "
                f"{INCOME_PER_LEVEL_DAY} gold/day, "
                f"happiness {CHARTER_HAPPINESS})")
    banked = total_accrued(civ, now)
    line = (f"🏢 {len(companies)} trade "
            f"compan{'y' if len(companies) == 1 else 'ies'}: "
            f"**{total_income_per_day(civ):,} gold/day**")
    if banked:
        line += f", **{banked:,} banked** — `.company claim`"
    return line
