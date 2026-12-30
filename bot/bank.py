"""Nationsbank (2026-12-29): bank account + credit cards.

Tiers are by NET wealth (gold + bank - loans/card/fraud debt,
borrowed gold does not count) with a
credit-score gate (shared with bot.loans credit_score):
  Normal  0-15k wealth,      limit 15k,   1% gold-back, fee 100,   score 500
  Gold    15k-75k,           limit 75k,   2%,           fee 500,   score 600
  Premium 75k-500k,          limit 500k,  3%,           fee 2,500, score 680
  Max     500k-1m,           limit 1m,    5%,           fee 10k,   score 740
  Black   1m+,               limit 2.5m,  8%,           fee 50k,   score 800

Card spend buys supplies (food at 2.2g/unit — a credit premium
above the 2g market base, so cashback cannot beat resale) on credit; gold-back
(cashback) is credited to the bank balance, capped per statement
period at 1% of the limit so buy/sell loops cannot print money
(market spread alone eats low-tier cashback). Statement every
7 days, due 3 days later; late = 10% interest, credit hit,
card frozen until paid. Bank deposits earn 0.2%/day, capped.
Storage: civ["bank"] {balance, card{...}, last_interest_at}.
"""
import uuid
from datetime import datetime, timedelta, timezone

from bot.loans import award_credit, credit_score, total_owed

TIERS = [
    # key, label, wealth_min, limit, cashback%, fee, min_score, colours
    ("normal", "Nationsbank Normal", 0, 15_000, 1, 100, 500,
     ((70, 90, 140), (40, 55, 95))),
    ("gold", "Nationsbank Gold", 15_000, 75_000, 2, 500, 600,
     ((212, 160, 32), (150, 105, 10))),
    ("premium", "Nationsbank Premium", 75_000, 500_000, 3, 2_500, 680,
     ((120, 70, 200), (70, 35, 140))),
    ("max", "Nationsbank Max", 500_000, 1_000_000, 5, 10_000, 740,
     ((30, 160, 170), (10, 95, 110))),
    ("black", "Nationsbank Black", 1_000_000, 2_500_000, 8, 50_000, 800,
     ((28, 28, 32), (0, 0, 0))),
]
STATEMENT_DAYS = 7
DUE_DAYS = 3
LATE_PCT = 10
INTEREST_PER_DAY = 0.002
INTEREST_CAP_DAY = 5_000
FOOD_PRICE = 2.2  # > market base 2.0: kills cashback resale loop


def _num(v, d=0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(d)


def _now(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def _parse(v):
    try:
        dt = datetime.fromisoformat(str(v))
    except (TypeError, ValueError):
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def tier(key):
    return next((t for t in TIERS if t[0] == key), TIERS[0])


def bank_of(civ):
    b = dict((civ or {}).get("bank") or {})
    b.setdefault("balance", 0)
    return b


def card_of(civ):
    return dict(bank_of(civ).get("card") or {}) or None


def _gold(civ):
    return int(_num((civ.get("resources") or {}).get("gold")))


def debt(civ):
    card = card_of(civ) or {}
    return (total_owed(civ) + int(_num(card.get("balance")))
            + max(0, int(_num((civ or {}).get("fraud_debt")))))


def wealth(civ):
    """Net wealth for tier eligibility: liquid minus all debt,
    floored at 0 — borrowed gold can't buy a Black card."""
    liquid = _gold(civ) + int(_num(bank_of(civ).get("balance")))
    return max(0, liquid - debt(civ))


def eligible_tier(civ):
    """Highest tier wealth + credit score qualify for."""
    w, score, best = wealth(civ), credit_score(civ), TIERS[0]
    for t in TIERS:
        if w >= t[2] and score >= t[6]:
            best = t
    return best


def cashback_cap(t):
    return int(t[3] * 0.01)


def _settle(civ, now):
    """Interest + statement/late processing. Returns bank dict."""
    b = bank_of(civ)
    last = _parse(b.get("last_interest_at")) or now
    days = max(0.0, (now - last).total_seconds() / 86400)
    if days >= 0.01 and b["balance"] > 0:
        gain = min(int(b["balance"] * INTEREST_PER_DAY * days),
                   int(INTEREST_CAP_DAY * days) or 1)
        b["balance"] = int(b["balance"]) + gain
        b["interest_earned"] = int(_num(b.get("interest_earned"))) + gain
    b["last_interest_at"] = now.isoformat()
    card = dict(b.get("card") or {})
    if card:
        stmt = _parse(card.get("statement_at"))
        if stmt and now >= stmt and not card.get("statement_due_at"):
            # Periodic card fee (tier fee/10 per statement): big
            # cashback tiers cost real money — net benefit only
            # if you actually spend.
            fee = tier(card.get("tier"))[5] // 10
            card["balance"] = int(_num(card.get("balance"))) + fee
            card["fees_paid"] = int(_num(card.get("fees_paid"))) + fee
            card["last_fee"] = fee
            card["statement_balance"] = int(_num(card.get("balance")))
            card["statement_due_at"] = (
                now + timedelta(days=DUE_DAYS)).isoformat()
            card["statement_at"] = (
                now + timedelta(days=STATEMENT_DAYS)).isoformat()
            card["cashback_period"] = 0
        due = _parse(card.get("statement_due_at"))
        if (due and now > due and int(_num(card.get("statement_balance"))) > 0
                and not card.get("late_applied_for") == card.get("statement_due_at")):
            owed = int(_num(card.get("balance")))
            penalty = int(owed * LATE_PCT / 100)
            card["balance"] = owed + penalty
            card["frozen"] = True
            card["late_applied_for"] = card.get("statement_due_at")
            card["late_penalty"] = penalty
            b["_late"] = True
        b["card"] = card
    return b


def _credit_delta(civ, **delta):
    c = dict((civ or {}).get("loan_credit") or {})
    for k, v in delta.items():
        c[k] = int(_num(c.get(k))) + v
    return c


def _run(db, uid, fn, now):
    now, uid = _now(now), str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        b = _settle(civ, now)
        late = b.pop("_late", False)
        civ = {**civ, "bank": b}
        result, updates = fn(civ, b)
        updates = dict(updates or {})
        updates.setdefault("bank", b)
        if late:
            updates["loan_credit"] = _credit_delta(
                civ, defaulted=1)
            result = {**result, "late": True}
        return result, [("update", "civilizations", uid, updates)]

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def _res(civ, **kw):
    res = dict(civ.get("resources") or {})
    res.update(kw)
    return res


def deposit(db, uid, amount, now=None):
    def fn(civ, b):
        amt = _gold(civ) if amount is None else int(amount)
        if amt <= 0 or amt > _gold(civ):
            return {"status": "error", "reason": "insufficient",
                    "gold": _gold(civ)}, {}
        b["balance"] = int(b["balance"]) + amt
        return ({"status": "ok", "deposited": amt,
                 "balance": b["balance"]},
                {"resources": _res(civ, gold=_gold(civ) - amt)})
    return _run(db, uid, fn, now)


def withdraw(db, uid, amount, now=None):
    def fn(civ, b):
        amt = int(b["balance"]) if amount is None else int(amount)
        if amt <= 0 or amt > int(b["balance"]):
            return {"status": "error", "reason": "insufficient",
                    "balance": int(b["balance"])}, {}
        b["balance"] = int(b["balance"]) - amt
        return ({"status": "ok", "withdrew": amt,
                 "balance": b["balance"]},
                {"resources": _res(civ, gold=_gold(civ) + amt)})
    return _run(db, uid, fn, now)


def breakeven_spend(t):
    """Spend/statement where cashback covers the periodic fee."""
    return int((t[5] // 10) * 100 / t[4])


def apply_card(db, uid, tier_key=None, now=None):
    """Buy/upgrade/downgrade card. tier_key=None -> highest
    eligible; players may pick a LOWER tier to dodge big fees.
    Downgrade anytime, free, no fee refund."""
    now = _now(now)

    def fn(civ, b):
        elig = eligible_tier(civ)
        t = tier(tier_key) if tier_key else elig
        if TIERS.index(t) > TIERS.index(elig):
            return {"status": "error", "reason": "not_eligible",
                    "tier": t[1], "eligible": elig[1],
                    "needs_wealth": t[2], "needs_score": t[6],
                    "score": credit_score(civ),
                    "wealth": wealth(civ)}, {}
        card = dict(b.get("card") or {})
        cur = tier(card.get("tier")) if card else None
        if card and t[0] == cur[0]:
            return {"status": "error", "reason": "already_tier",
                    "tier": cur[1]}, {}
        fee = max(0, t[5] - (cur[5] if cur else 0))
        if _gold(civ) < fee:
            return {"status": "error", "reason": "insufficient",
                    "fee": fee, "gold": _gold(civ)}, {}
        new = {"tier": t[0], "number": card.get("number")
               or uuid.uuid4().hex[:4].upper(),
               "balance": int(_num(card.get("balance"))),
               "cashback_period": int(_num(card.get("cashback_period"))),
               "cashback_total": int(_num(card.get("cashback_total"))),
               "statement_at": card.get("statement_at") or (
                   now + timedelta(days=STATEMENT_DAYS)).isoformat(),
               "statement_balance": int(_num(card.get("statement_balance"))),
               "statement_due_at": card.get("statement_due_at"),
               "frozen": bool(card.get("frozen")),
               "since": card.get("since") or now.date().isoformat()}
        b["card"] = new
        return ({"status": "ok", "tier": t[1], "fee": fee,
                 "limit": t[3], "cashback_pct": t[4],
                 "upgraded": bool(card),
                 "downgraded": bool(card and TIERS.index(t) < TIERS.index(cur)),
                 "breakeven": breakeven_spend(t)},
                {"resources": _res(civ, gold=_gold(civ) - fee)})
    return _run(db, uid, fn, now)


def card_spend(db, uid, amount, now=None):
    """Charge supplies (food) to card; cashback to bank, capped."""
    def fn(civ, b):
        card = dict(b.get("card") or {})
        if not card:
            return {"status": "error", "reason": "no_card"}, {}
        amt = int(amount)
        t = tier(card.get("tier"))
        owed = int(_num(card.get("balance")))
        if card.get("frozen"):
            return {"status": "error", "reason": "frozen",
                    "owed": owed}, {}
        if amt <= 0 or owed + amt > t[3]:
            return {"status": "error", "reason": "limit",
                    "limit": t[3], "owed": owed}, {}
        cashback = min(int(amt * t[4] / 100),
                       max(0, cashback_cap(t)
                           - int(_num(card.get("cashback_period")))))
        card["balance"] = owed + amt
        card["cashback_period"] = int(
            _num(card.get("cashback_period"))) + cashback
        card["cashback_total"] = int(
            _num(card.get("cashback_total"))) + cashback
        b["card"] = card
        b["balance"] = int(b["balance"]) + cashback
        food = int(_num((civ.get("resources") or {}).get("food")))
        return ({"status": "ok", "spent": amt, "food": amt // FOOD_PRICE,
                 "cashback": cashback, "owed": card["balance"],
                 "limit": t[3]},
                {"resources": _res(civ, food=food + amt // FOOD_PRICE)})
    return _run(db, uid, fn, now)


def pay_card(db, uid, amount=None, now=None):
    """Pay card from gold on hand, then bank balance."""
    def fn(civ, b):
        card = dict(b.get("card") or {})
        if not card:
            return {"status": "error", "reason": "no_card"}, {}
        owed = int(_num(card.get("balance")))
        if owed <= 0:
            return {"status": "error", "reason": "nothing_owed"}, {}
        amt = owed if amount is None else min(int(amount), owed)
        funds = _gold(civ) + int(b["balance"])
        amt = min(amt, funds)
        if amt <= 0:
            return {"status": "error", "reason": "insufficient",
                    "owed": owed}, {}
        from_gold = min(amt, _gold(civ))
        b["balance"] = int(b["balance"]) - (amt - from_gold)
        card["balance"] = owed - amt
        if card["balance"] <= int(_num(card.get("statement_balance"))):
            pass
        if card["balance"] == 0:
            card["statement_balance"] = 0
            card["statement_due_at"] = None
            card["frozen"] = False
        elif amt >= int(_num(card.get("statement_balance"))):
            card["statement_balance"] = 0
            card["statement_due_at"] = None
            card["frozen"] = False
        b["card"] = card
        updates = {"resources": _res(civ, gold=_gold(civ) - from_gold)}
        if card["balance"] == 0:
            # Size-scaled + once-a-day credit (shared gate with
            # loans): spend 100/pay/repeat must not farm score.
            updates["loan_credit"] = award_credit(
                civ, amt, _now(now))
        return ({"status": "ok", "paid": amt,
                 "owed": card["balance"]}, updates)
    return _run(db, uid, fn, now)


def settle(db, uid, now=None):
    return _run(db, uid, lambda civ, b: ({"status": "ok"}, {}), now)


def bank_line(civ):
    b, card = bank_of(civ), card_of(civ)
    line = (f"🏦 Nationsbank **{int(b['balance']):,}g** · "
            f"credit **{credit_score(civ)}**")
    if card:
        t = tier(card.get("tier"))
        line += (f" · 💳 {t[1]} owe {int(_num(card.get('balance'))):,}"
                 f"/{t[3]:,}g ({t[4]}% gold-back)")
    return line


def render_card_png(civ):
    """Credit card visual, tier colours (Black = matte black/gold)."""
    import io
    from PIL import Image, ImageDraw, ImageFont
    card = card_of(civ) or {}
    t = tier(card.get("tier"))
    W, H = 1000, 630
    img = Image.new("RGB", (W, H), t[7][1])
    d = ImageDraw.Draw(img)
    for y in range(H):  # vertical gradient
        f = y / H
        d.line([(0, y), (W, y)], fill=tuple(
            int(t[7][0][i] + (t[7][1][i] - t[7][0][i]) * f)
            for i in range(3)))
    gold = (232, 184, 75)
    white = (245, 246, 250)
    muted = (200, 205, 220) if t[0] != "black" else (160, 160, 170)

    def font(size):
        try:
            return ImageFont.load_default(size=size)
        except TypeError:
            return ImageFont.load_default()
    d.rounded_rectangle([60, 150, 190, 245], 18, outline=gold, width=5)
    d.line([(60, 198), (190, 198)], fill=gold, width=3)
    d.text((60, 55), "NATIONSBANK", font=font(44), fill=white)
    d.text((60, 290), t[1].replace("Nationsbank ", "").upper(),
           font=font(64), fill=gold if t[0] == "black" else white)
    num = str(card.get("number") or "0000")
    d.text((60, 400), f"**** **** **** {num}", font=font(52), fill=white)
    name = str((civ or {}).get("name") or "Nation")[:28].upper()
    d.text((60, 500), name, font=font(38), fill=white)
    d.text((60, 552), f"LIMIT {t[3]:,}g · {t[4]}% GOLD-BACK · "
           f"SINCE {card.get('since', '')}", font=font(30), fill=muted)
    buf = io.BytesIO()
    img.save(buf, "PNG")
    return buf.getvalue()
