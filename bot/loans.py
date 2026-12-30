"""Loan system (2026-12-29): player loans + UN (United Nationbots).

Player: ``.loan offer <nation> <amount> [days] [interest%]`` ->
borrower Accept/Reject buttons; gold moves on accept.
``.loan repay [amount]`` partial repayments, oldest first.
Default (past due): lender grievance (justify discount flag
``loan_grievance``), borrower credit hit, interest spikes.
Declaring war on your lender = debt betrayal: interest spike,
happiness hit, ``loan_betrayal`` flag (congress/relations).

UN: ``.loan un <amount> [days]`` up to 500,000, term up to
3 real days, interest scales with amount/term/credit score.
ONE active UN loan at a time (500k total outstanding cap).
Default: garnish gold on hand + bank balance, happiness + inflation hit,
sanctions flag, no new UN loan until repaid.

Storage: borrower civ ``loans`` + lender civ ``loans_out``
(mirrored by id), offers on borrower ``loan_offers``,
``loan_credit`` {repaid, defaulted, betrayals}.
"""
import uuid
from datetime import datetime, timedelta, timezone

UN_MAX = 500_000
UN_MAX_DAYS = 3
PLAYER_MAX = 500_000
PLAYER_MAX_DAYS = 30
DEFAULT_INTEREST = 10
MAX_INTEREST = 100
BETRAYAL_INTEREST_SPIKE = 25  # % added to owed


def _num(v, d=0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(d)


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


def _parse(v):
    try:
        dt = datetime.fromisoformat(str(v))
    except (TypeError, ValueError):
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _now(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def loans_of(civ):
    return [dict(x) for x in ((civ or {}).get("loans") or [])
            if isinstance(x, dict)]


def loans_out_of(civ):
    return [dict(x) for x in ((civ or {}).get("loans_out") or [])
            if isinstance(x, dict)]


def offers_of(civ):
    return [dict(x) for x in ((civ or {}).get("loan_offers") or [])
            if isinstance(x, dict)]


def credit_points_for(amount):
    """Repaid-loan credit scaled by size: tiny loans barely count
    (100g -> +2), 10k+ earns the full +25. Stops credit farming."""
    return max(2, min(25, int(_num(amount)) // 400))


CREDIT_GAIN_COOLDOWN_H = 24


def award_credit(civ, amount, now=None):
    """loan_credit dict after a repaid obligation of `amount`:
    size-scaled points, at most one gain per 24h across loans
    AND card payoffs (passing the same gold back and forth, or
    spend/pay card cycles, cannot farm the score)."""
    now = _now(now)
    c = _credit(civ, repaid=1)
    if "repaid_points" not in c:
        c["repaid_points"] = 25 * int(_num(
            (civ.get("loan_credit") or {}).get("repaid")))
    last = _parse(c.get("last_credit_gain_at"))
    if last is None or now - last >= timedelta(
            hours=CREDIT_GAIN_COOLDOWN_H):
        c["repaid_points"] = int(_num(c.get("repaid_points"))) \
            + credit_points_for(amount)
        c["last_credit_gain_at"] = _iso(now)
    return c


def credit_score(civ):
    c = (civ or {}).get("loan_credit") or {}
    # repaid_points (size-scaled) supersedes legacy repaid count;
    # legacy civs without it keep 25/repaid until their next repay
    # seeds repaid_points from the old count (see repay()).
    points = int(_num(c.get("repaid_points"))) \
        if "repaid_points" in c else 25 * int(_num(c.get("repaid")))
    score = 600 + points \
        - 100 * int(_num(c.get("defaulted"))) \
        - 75 * int(_num(c.get("betrayals")))
    return max(300, min(850, score))


def un_interest_pct(civ, amount, days):
    """5% base + amount/term load - credit discount, 2..40%."""
    pct = 5 + (amount / UN_MAX) * 15 + days * 2 \
        - max(0, credit_score(civ) - 600) / 25
    return round(max(2.0, min(40.0, pct)), 1)


def total_owed(civ, now=None):
    return sum(int(_num(x.get("owed"))) for x in loans_of(civ))


def has_un_default(civ, now=None):
    now = _now(now)
    return any(x.get("lender") == "UN" and x.get("defaulted")
               for x in loans_of(civ))


def due_soon(civ, now=None, hours=24):
    now = _now(now)
    out = []
    for x in loans_of(civ):
        due = _parse(x.get("due_at"))
        if due and now < due <= now + timedelta(hours=hours):
            out.append(x)
    return out


def _gold(civ):
    return int(_num((civ.get("resources") or {}).get("gold")))


def _with_gold(civ, gold):
    res = dict(civ.get("resources") or {})
    res["gold"] = gold
    return res


def _credit(civ, **delta):
    c = dict((civ or {}).get("loan_credit") or {})
    for k, v in delta.items():
        c[k] = int(_num(c.get(k))) + v
    return c


def offer_loan(db, lender_id, borrower_id, amount, days=7,
               interest=DEFAULT_INTEREST, now=None):
    now = _now(now)
    lender_id, borrower_id = str(lender_id), str(borrower_id)
    try:
        amount, days, interest = int(amount), int(days), int(interest)
    except (TypeError, ValueError):
        return {"status": "error", "reason": "bad_amount"}
    if lender_id == borrower_id:
        return {"status": "error", "reason": "self"}
    if not (100 <= amount <= PLAYER_MAX):
        return {"status": "error", "reason": "range", "max": PLAYER_MAX}
    if not (1 <= days <= PLAYER_MAX_DAYS):
        return {"status": "error", "reason": "days", "max": PLAYER_MAX_DAYS}
    if not (0 <= interest <= MAX_INTEREST):
        return {"status": "error", "reason": "interest"}

    def mut(docs):
        lender = docs[("civilizations", lender_id)]
        borrower = docs[("civilizations", borrower_id)]
        if not lender or not borrower:
            return {"status": "error", "reason": "no_civ"}, []
        if _gold(lender) < amount:
            return {"status": "error", "reason": "insufficient",
                    "gold": _gold(lender)}, []
        offer = {"id": uuid.uuid4().hex[:8], "lender": lender_id,
                 "lender_name": lender.get("name"),
                 "borrower": borrower_id, "amount": amount,
                 "days": days, "interest": interest,
                 "owed": int(amount * (100 + interest) / 100),
                 "offered_at": _iso(now),
                 "expires_at": _iso(now + timedelta(days=1))}
        offers = [o for o in offers_of(borrower)
                  if o.get("lender") != lender_id] + [offer]
        return ({"status": "ok", "offer": offer},
                [("update", "civilizations", borrower_id,
                  {"loan_offers": offers})])

    ok, r = db.transact_documents(
        [("civilizations", lender_id),
         ("civilizations", borrower_id)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def respond_offer(db, borrower_id, offer_id, accept, now=None):
    now = _now(now)
    borrower_id = str(borrower_id)
    # Peek to find lender for the transaction spec.
    civ = db.get_civilization(borrower_id) or {}
    offer = next((o for o in offers_of(civ)
                  if o.get("id") == offer_id), None)
    if not offer:
        return {"status": "error", "reason": "no_offer"}
    lender_id = str(offer["lender"])

    def mut(docs):
        lender = docs[("civilizations", lender_id)]
        borrower = docs[("civilizations", borrower_id)]
        if not lender or not borrower:
            return {"status": "error", "reason": "no_civ"}, []
        offers = offers_of(borrower)
        cur = next((o for o in offers if o.get("id") == offer_id), None)
        if not cur:
            return {"status": "error", "reason": "no_offer"}, []
        offers = [o for o in offers if o.get("id") != offer_id]
        if not accept:
            return ({"status": "rejected", "offer": cur},
                    [("update", "civilizations", borrower_id,
                      {"loan_offers": offers})])
        if _gold(lender) < cur["amount"]:
            return {"status": "error", "reason": "insufficient",
                    "gold": _gold(lender)}, []
        loan = {**cur, "due_at": _iso(now + timedelta(days=cur["days"])),
                "defaulted": False, "kind": "player"}
        loan.pop("expires_at", None)
        return ({"status": "ok", "loan": loan},
                [("update", "civilizations", lender_id, {
                    "resources": _with_gold(lender, _gold(lender) - cur["amount"]),
                    "loans_out": loans_out_of(lender) + [loan]}),
                 ("update", "civilizations", borrower_id, {
                     "resources": _with_gold(borrower, _gold(borrower) + cur["amount"]),
                     "loan_offers": offers,
                     "loans": loans_of(borrower) + [loan]})])

    ok, r = db.transact_documents(
        [("civilizations", lender_id),
         ("civilizations", borrower_id)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def un_loan(db, uid, amount, days=3, now=None):
    now, uid = _now(now), str(uid)
    try:
        amount, days = int(amount), int(days)
    except (TypeError, ValueError):
        return {"status": "error", "reason": "bad_amount"}
    if not (100 <= amount <= UN_MAX):
        return {"status": "error", "reason": "range", "max": UN_MAX}
    if not (1 <= days <= UN_MAX_DAYS):
        return {"status": "error", "reason": "days", "max": UN_MAX_DAYS}

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        settle = _settle(civ, now)
        if settle:
            civ = {**civ, **settle}
        if has_un_default(civ, now):
            return ({"status": "error", "reason": "in_default",
                     "owed": total_owed(civ)},
                    [("update", "civilizations", uid, settle)] if settle else [])
        active_un = [x for x in loans_of(civ) if x.get("lender") == "UN"]
        un_outstanding = sum(int(_num(x.get("owed"))) for x in active_un)
        if active_un or un_outstanding + amount > UN_MAX:
            return ({"status": "error", "reason": "un_active",
                     "owed": un_outstanding, "max": UN_MAX},
                    [("update", "civilizations", uid, settle)] if settle else [])
        pct = un_interest_pct(civ, amount, days)
        loan = {"id": uuid.uuid4().hex[:8], "lender": "UN",
                "lender_name": "United Nationbots", "borrower": uid,
                "amount": amount, "days": days, "interest": pct,
                "owed": int(amount * (100 + pct) / 100),
                "due_at": _iso(now + timedelta(days=days)),
                "defaulted": False, "kind": "un"}
        updates = dict(settle or {})
        updates["resources"] = _with_gold(civ, _gold(civ) + amount)
        updates["loans"] = loans_of(civ) + [loan]
        return ({"status": "ok", "loan": loan,
                 "credit": credit_score(civ)},
                [("update", "civilizations", uid, updates)])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def _settle(civ, now):
    """Mark overdue loans defaulted; UN garnish+happiness. Updates or None."""
    loans = loans_of(civ)
    newly = []
    for x in loans:
        due = _parse(x.get("due_at"))
        if due and due < now and not x.get("defaulted"):
            x["defaulted"] = True
            x["owed"] = int(_num(x.get("owed")) * 1.10)  # late spike
            newly.append(x)
    if not newly:
        return None
    updates = {"loans": loans,
               "loan_credit": _credit(civ, defaulted=len(newly))}
    pop = dict(civ.get("population") or {})
    pop["happiness"] = max(0, int(_num(pop.get("happiness"), 50))
                           - 10 * len(newly))
    updates["population"] = pop
    if any(x.get("lender") == "UN" for x in newly):
        updates["un_sanctions"] = True
        updates["inflation"] = min(100, _num(civ.get("inflation")) + 5)
        # Garnish up to half of gold on hand + bank balance toward
        # UN debt (depositing borrowed gold no longer shields it).
        gold = _gold(civ)
        bank = dict(civ.get("bank") or {})
        bank_balance = max(0, int(_num(bank.get("balance"))))
        budget = min((gold + bank_balance) // 2,
                     sum(int(_num(x["owed"]))
                         for x in newly if x.get("lender") == "UN"))
        garnished = 0
        for x in loans:
            if garnished >= budget:
                break
            if x.get("lender") == "UN" and x.get("defaulted"):
                pay = min(budget - garnished, int(_num(x["owed"])))
                x["owed"] -= pay
                garnished += pay
        if garnished:
            updates["loans"] = [x for x in loans if int(_num(x["owed"])) > 0]
            from_gold = min(gold, garnished)
            updates["resources"] = _with_gold(civ, gold - from_gold)
            from_bank = garnished - from_gold
            if from_bank:
                bank["balance"] = bank_balance - from_bank
                updates["bank"] = bank
    # Player-lender grievance flags live on lender; borrower marked here.
    updates["loan_defaulted_at"] = _iso(now)
    return updates


def settle_defaults(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        updates = _settle(civ, now)
        if not updates:
            return {"status": "none"}, []
        return ({"status": "ok"},
                [("update", "civilizations", uid, updates)])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def repay(db, uid, amount=None, now=None):
    """Partial/full repay oldest first; player lenders get gold."""
    now, uid = _now(now), str(uid)
    civ = db.get_civilization(uid) or {}
    lender_ids = sorted({str(x["lender"]) for x in loans_of(civ)
                         if x.get("lender") != "UN"})
    specs = [("civilizations", uid)] + \
        [("civilizations", lid) for lid in lender_ids]

    def mut(docs):
        borrower = docs[("civilizations", uid)]
        if not borrower:
            return {"status": "error", "reason": "no_civ"}, []
        settle = _settle(borrower, now)
        if settle:
            borrower = {**borrower, **settle}
        loans = loans_of(borrower)
        if not loans:
            return {"status": "error", "reason": "none"}, \
                ([("update", "civilizations", uid, settle)] if settle else [])
        gold, total = _gold(borrower), total_owed(borrower)
        pay = min(gold, total) if amount is None else int(amount)
        if pay <= 0:
            return {"status": "error", "reason": "no_gold",
                    "gold": gold, "owed": total}, []
        if pay > gold:
            return {"status": "error", "reason": "insufficient",
                    "gold": gold, "owed": total}, []
        pay = min(pay, total)
        remaining, cleared, kept, cleared_points = pay, 0, [], 0
        lender_gains = {}
        for x in loans:
            owed = int(_num(x.get("owed")))
            if remaining >= owed:
                remaining -= owed
                cleared += 1
                cleared_points += credit_points_for(
                    x.get("amount", owed))
                if x.get("lender") != "UN":
                    lender_gains[str(x["lender"])] = \
                        lender_gains.get(str(x["lender"]), 0) + owed
            elif remaining > 0:
                x["owed"] = owed - remaining
                if x.get("lender") != "UN":
                    lender_gains[str(x["lender"])] = \
                        lender_gains.get(str(x["lender"]), 0) + remaining
                remaining = 0
                kept.append(x)
            else:
                kept.append(x)
        updates = dict(settle or {})
        updates["loans"] = kept
        updates["resources"] = _with_gold(borrower, gold - pay)
        if cleared:
            # One gated credit gain per repay event (points for
            # the total cleared principal, capped by the gate).
            updates["loan_credit"] = award_credit(
                borrower, pay, now)
            if not any(x.get("lender") == "UN" and x.get("defaulted")
                       for x in kept):
                updates["un_sanctions"] = False
        writes = [("update", "civilizations", uid, updates)]
        kept_ids = {x["id"] for x in kept}
        for lid, gain in lender_gains.items():
            lender = docs.get(("civilizations", lid))
            if lender:
                out = []
                for x in loans_out_of(lender):
                    match = next((k for k in kept if k["id"] == x["id"]), None)
                    if match:
                        out.append(match)
                    elif x["id"] in {l["id"] for l in loans}:
                        pass  # cleared
                    else:
                        out.append(x)
                writes.append(("update", "civilizations", lid, {
                    "resources": _with_gold(lender, _gold(lender) + gain),
                    "loans_out": out}))
        return ({"status": "ok", "paid": pay, "cleared": cleared,
                 "owed": sum(int(_num(x["owed"])) for x in kept),
                 "gold": gold - pay}, writes)

    ok, r = db.transact_documents(specs, mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def war_on_lender(db, borrower_id, lender_id, now=None):
    """Debt betrayal if borrower declares on a player lender."""
    now = _now(now)
    borrower_id, lender_id = str(borrower_id), str(lender_id)
    civ = db.get_civilization(borrower_id) or {}
    hit = [x for x in loans_of(civ) if str(x.get("lender")) == lender_id]
    if not hit:
        return {"status": "none"}

    def mut(docs):
        borrower = docs[("civilizations", borrower_id)]
        lender = docs[("civilizations", lender_id)]
        if not borrower:
            return {"status": "none"}, []
        loans = loans_of(borrower)
        spiked = 0
        for x in loans:
            if str(x.get("lender")) == lender_id:
                x["owed"] = int(_num(x["owed"]) *
                                (100 + BETRAYAL_INTEREST_SPIKE) / 100)
                x["betrayed"] = True
                spiked += x["owed"]
        pop = dict(borrower.get("population") or {})
        pop["happiness"] = max(0, int(_num(pop.get("happiness"), 50)) - 10)
        writes = [("update", "civilizations", borrower_id, {
            "loans": loans, "population": pop,
            "loan_credit": _credit(borrower, betrayals=1),
            "loan_betrayal": _iso(now)})]
        if lender:
            grievance = dict(lender.get("loan_grievance") or {})
            grievance[borrower_id] = _iso(now + timedelta(days=30))
            writes.append(("update", "civilizations", lender_id,
                           {"loan_grievance": grievance}))
        return {"status": "betrayal", "owed": spiked}, writes

    ok, r = db.transact_documents(
        [("civilizations", borrower_id),
         ("civilizations", lender_id)], mut)
    return r if ok and r else {"status": "error"}


def has_loan_grievance(civ, borrower_id, now=None):
    now = _now(now)
    exp = _parse(((civ or {}).get("loan_grievance") or {})
                 .get(str(borrower_id)))
    return bool(exp and exp > now)


def loans_line(civ, now=None):
    loans = loans_of(civ)
    if not loans:
        return ("🏦 No loans — `.loan un 10000 3` borrows from the "
                "United Nationbots (max 500k, 3 days)")
    soon = due_soon(civ, now)
    warn = f" ⚠️ {len(soon)} due <24h!" if soon else ""
    return (f"🏦 Owe {total_owed(civ):,}g on {len(loans)} loan(s), "
            f"credit {credit_score(civ)}{warn} — `.loan repay`")
