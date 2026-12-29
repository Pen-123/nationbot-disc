"""Persisted .invest payouts.

Bug: payout was an in-memory asyncio.sleep(7200) task — a
restart/deploy inside 2h silently ate the principal. Now the
investment is a doc in ``pending_investments`` and a settle
loop pays due ones; restarts just delay, never destroy.
"""
import logging
import random
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)
COLLECTION = "pending_investments"
DURATION = timedelta(hours=2)


def create_investment(db, user_id, amount, now=None):
    now = now or utcnow()
    return db.create_document(COLLECTION, {
        "user_id": str(user_id), "amount": int(amount),
        "created_at": iso_utc(now),
        "due_at": iso_utc(now + DURATION)})


def settle_due(db, civ_manager, now=None, rng=None):
    """Pay every due investment. Returns [(user_id, returns)].
    Claim = delete doc first so a double settle can't double-pay;
    if the payout write fails the doc is restored for retry."""
    now = now or utcnow()
    rng = rng or random
    paid = []
    try:
        docs = list(db.client.collection(COLLECTION).stream())
    except Exception:
        logger.exception("investment settle scan failed")
        return paid
    for doc in docs:
        data = doc.to_dict() or {}
        due = parse_iso_utc(data.get("due_at") or "")
        if due is None or due > now:
            continue
        user_id = str(data.get("user_id"))
        amount = int(data.get("amount") or 0)
        if amount <= 0:
            doc.reference.delete()
            continue
        if rng.random() < 0.8:
            returns = min(int(amount * rng.uniform(1.2, 1.8)),
                          10_000_000)
        else:
            returns = int(amount * rng.uniform(0.3, 0.7))
        doc.reference.delete()
        ok = civ_manager.update_resources(user_id, {"gold": returns})
        if not ok:
            db.client.collection(COLLECTION).document(doc.id).set(data)
            logger.warning("investment payout failed for %s, "
                           "restored for retry", user_id)
            continue
        paid.append((user_id, returns))
    return paid


def refund_all(db, civ_manager):
    """`.invest` removed 2026-12-29 (stock market replaces it):
    refund every pending principal in full, exactly once
    (claim = delete doc first; restore on payout failure).
    Idempotent — safe every boot. Returns [(user_id, amount)]."""
    refunded = []
    try:
        docs = list(db.client.collection(COLLECTION).stream())
    except Exception:
        logger.exception("investment refund scan failed")
        return refunded
    for doc in docs:
        data = doc.to_dict() or {}
        user_id = str(data.get("user_id"))
        amount = int(data.get("amount") or 0)
        doc.reference.delete()
        if amount <= 0:
            continue
        if not civ_manager.update_resources(user_id, {"gold": amount}):
            db.client.collection(COLLECTION).document(doc.id).set(data)
            logger.warning("investment refund failed for %s, "
                           "restored for retry", user_id)
            continue
        refunded.append((user_id, amount))
    return refunded
