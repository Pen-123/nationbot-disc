"""War bonds & loans (Round 5, deck item).

``.bonds issue <amount>`` — borrow gold now against future tax:
you receive the principal, owe principal + 25% in 7 days.
``.bonds repay [amount]`` pays the oldest bond down. Miss the
deadline and the bond defaults (lazily, on next ``.bonds`` /
``.status`` check): happiness −15, no new bonds until repaid,
and the amount owed grows 10% per overdue week. Credit limit
scales with empire size so a 3-province start can't print a
fortune: 2,000 + 500/province principal outstanding, max 2 bonds.

Storage: civ field ``bonds`` (list of bond dicts) + ``bonds_defaulted``
count for the credit record. One transaction per mutation; player
land is never touched, default never seizes provinces.
"""
from datetime import datetime, timedelta, timezone

MIN_ISSUE = 500
MAX_ISSUE = 10000
MAX_BONDS = 2
INTEREST_PCT = 25
TERM_DAYS = 7
DEFAULT_HAPPINESS = -15
OVERDUE_WEEK_PCT = 10


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(tzinfo=None).isoformat()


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
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def credit_limit(civ):
    provinces = len((civ or {}).get("owned_territories") or [])
    return 2000 + 500 * provinces


def bonds_of(civ):
    return [dict(b) for b in ((civ or {}).get("bonds") or [])
            if isinstance(b, dict)]


def outstanding_principal(civ):
    return sum(int(_num(b.get("principal"))) for b in bonds_of(civ))


def total_owed(civ, now=None):
    return sum(owed(b, now) for b in bonds_of(civ))


def owed(bond, now=None):
    """Amount owed on one bond, incl. overdue weekly growth."""
    now = _now(now)
    due_amount = int(_num(bond.get("due_amount")))
    due_at = _parse(bond.get("due_at"))
    if due_at is None or now <= due_at:
        return due_amount
    weeks = int((now - due_at).total_seconds() // (7 * 86400)) + 1
    return int(due_amount * (1 + OVERDUE_WEEK_PCT / 100) ** weeks)


def has_default(civ, now=None):
    now = _now(now)
    return any(b.get("defaulted")
               or (_parse(b.get("due_at")) or now) < now
               for b in bonds_of(civ))


def _settle_defaults(civ, now):
    """Mark newly-overdue bonds defaulted. (newly, updates)."""
    bonds = bonds_of(civ)
    newly = []
    for bond in bonds:
        due_at = _parse(bond.get("due_at"))
        if due_at and due_at < now and not bond.get("defaulted"):
            bond["defaulted"] = True
            newly.append(bond)
    if not newly:
        return [], None
    population = dict(civ.get("population") or {})
    population["happiness"] = max(
        0, min(100, int(_num(population.get("happiness"), 50))
               + DEFAULT_HAPPINESS * len(newly)))
    return newly, {
        "bonds": bonds, "population": population,
        "bonds_defaulted": int(_num(civ.get("bonds_defaulted")))
        + len(newly)}


def settle_defaults(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        newly, updates = _settle_defaults(civ, now)
        if not newly:
            return {"status": "none"}, []
        return ({"status": "ok", "defaulted": len(newly),
                 "owed": total_owed({**civ, **updates}, now)},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def issue_bond(db, uid, amount, now=None):
    now, uid = _now(now), str(uid)
    try:
        amount = int(amount)
    except (TypeError, ValueError):
        return {"status": "error", "reason": "bad_amount"}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        newly, updates = _settle_defaults(civ, now)
        if updates:
            civ = {**civ, **updates}
        writes = ([("update", "civilizations", uid, updates)]
                  if updates else [])

        def refuse(reason, **extra):
            return ({"status": "error", "reason": reason,
                     "defaulted_now": len(newly), **extra}, writes)

        if amount < MIN_ISSUE or amount > MAX_ISSUE:
            return refuse("range", min=MIN_ISSUE, max=MAX_ISSUE)
        bonds = bonds_of(civ)
        if has_default(civ, now):
            return refuse("in_default",
                          owed=total_owed(civ, now))
        if len(bonds) >= MAX_BONDS:
            return refuse("too_many", max=MAX_BONDS)
        limit = credit_limit(civ)
        used = outstanding_principal(civ)
        if used + amount > limit:
            return refuse("over_limit", limit=limit, used=used,
                          room=max(0, limit - used))
        due_amount = int(amount * (100 + INTEREST_PCT) / 100)
        due_at = now + timedelta(days=TERM_DAYS)
        bond = {"principal": amount, "due_amount": due_amount,
                "issued_at": _iso(now), "due_at": _iso(due_at),
                "defaulted": False}
        resources = dict(civ.get("resources") or {})
        resources["gold"] = int(_num(resources.get("gold"))) + amount
        merged = dict(updates or {})
        merged["bonds"] = bonds + [bond]
        merged["resources"] = resources
        return ({"status": "ok", "principal": amount,
                 "due_amount": due_amount, "due_at": _iso(due_at),
                 "gold": resources["gold"],
                 "defaulted_now": len(newly)},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def repay_bond(db, uid, amount=None, now=None):
    """Pay toward the oldest bond (default: as much as possible /
    full oldest). Overpay rolls into the next bond."""
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        newly, updates = _settle_defaults(civ, now)
        if updates:
            civ = {**civ, **updates}
        bonds = bonds_of(civ)
        if not bonds:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "none",
                    "defaulted_now": len(newly)}, writes
        gold = int(_num((civ.get("resources") or {}).get("gold")))
        total = total_owed(civ, now)
        if amount is None:
            pay = min(gold, total)
        else:
            try:
                pay = int(amount)
            except (TypeError, ValueError):
                return {"status": "error", "reason": "bad_amount"}, []
        if pay <= 0:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "no_gold",
                    "gold": gold, "owed": total,
                    "defaulted_now": len(newly)}, writes
        if pay > gold:
            return {"status": "error", "reason": "insufficient",
                    "gold": gold, "owed": total}, []
        pay = min(pay, total)
        remaining, cleared = pay, 0
        kept = []
        for bond in bonds:
            due = owed(bond, now)
            if remaining >= due:
                remaining -= due
                cleared += 1
            elif remaining > 0:
                # Partial: shrink what's owed; principal shrinks
                # proportionally so the credit limit frees up too.
                left = due - remaining
                ratio = left / due if due else 0
                bond["due_amount"] = left
                bond["principal"] = int(
                    _num(bond.get("principal")) * ratio)
                # Reset the overdue clock base: store the reduced
                # due amount as of now so growth restarts from it.
                if bond.get("defaulted"):
                    bond["due_at"] = _iso(now)
                remaining = 0
                kept.append(bond)
            else:
                kept.append(bond)
        resources = dict(civ.get("resources") or {})
        resources["gold"] = gold - pay
        merged = dict(updates or {})
        merged["bonds"] = kept
        merged["resources"] = resources
        return ({"status": "ok", "paid": pay, "cleared": cleared,
                 "owed": total_owed({**civ, "bonds": kept}, now),
                 "gold": resources["gold"],
                 "defaulted_now": len(newly)},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def bonds_line(civ, now=None):
    bonds = bonds_of(civ)
    if not bonds:
        return (f"💸 No bonds — `.bonds issue 1000` borrows gold "
                f"(+{INTEREST_PCT}% due in {TERM_DAYS} days, "
                f"limit {credit_limit(civ):,})")
    now = _now(now)
    total = total_owed(civ, now)
    if has_default(civ, now):
        return (f"💸 **DEFAULTED** — owe **{total:,} gold**, "
                "no new bonds until repaid: `.bonds repay`")
    soonest = min((_parse(b.get("due_at")) for b in bonds
                   if _parse(b.get("due_at"))), default=None)
    days = max(0, (soonest - now).days) if soonest else TERM_DAYS
    return (f"💸 Bonds: owe **{total:,} gold** "
            f"({len(bonds)} bond(s), next due in {days}d) — "
            "`.bonds repay`")
