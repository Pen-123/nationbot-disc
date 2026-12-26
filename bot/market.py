"""Player marketplace (Round 4): escrowed resource listings priced in gold.

Distinct from the pre-existing systems, which are left untouched:
  * ``.store`` / ``.blackmarket`` (store cog) — NPC upgrades / HyperItems.
    NOTE: the store cog currently owns the ``.market`` command name for
    Black Market *info*; the coordinator must rename/remove that before
    registering the market cog (see bot/commands/market.py docstring).
  * ``.trade`` (diplomacy cog) — one-to-one negotiated proposals.
  * ExtraEconomy ``.darkweb`` / ``.extrastore`` — separate item economy.

``.market`` is a public order book for the three stockpile resources
(``food`` / ``stone`` / ``wood`` — the only non-gold keys in the civ
``resources`` dict; gold is the currency, so it is not listable).

Mechanics
---------
* Listing escrows the goods: they are deducted from the seller in the
  SAME Firestore transaction that creates the listing, so escrow can
  never be spent twice or listed twice.
* Buying is ONE transaction spanning listing + buyer civ + seller civ
  (+ union copies, see below): buyer pays the full price in gold,
  seller receives price minus the 5% market tax (burned — a gold sink),
  escrowed goods land in the buyer's stockpile, listing closes. The
  status flip inside the transaction makes double-buy impossible: the
  second transaction re-reads ``status != "active"`` and rejects with
  no charge.
* Cancel / expiry refund the escrow in one transaction, guarded by the
  same status flip, so a refund happens exactly once no matter how
  many browses/buys race to lazy-expire the listing.
* Expiry is lazy (7 days): browse/mine sweep stale listings, and a buy
  attempt on a stale listing expires+refunds it instead of selling.

Union shared state: union members' civ docs each hold a copy of the
shared ``resources`` total (unions cog ``_write_union``). Following the
espionage precedent, every resource delta here is applied to EVERY
member copy of the acting player's union, so copies stay in sync
instead of the market bypassing the shared pool. Buying from your own
union is blocked (it would be a wash trade against the shared pool,
minus tax). The per-player listing cap counts listings per seller_id;
union members could each list shared goods up to their own cap — the
escrow still comes out of the shared pool, so no goods are created.

New collections only (backwards-compatible):
  * ``market_listings`` — one doc per listing (kept after close as
    sold/cancelled/expired history).
  * ``market_sellers``  — ``{seller_id: {"active_count": n}}`` counter
    doc, updated in the same transaction as every listing create/close
    so the active-listing cap is enforced atomically (a collection
    query inside a transaction is not portable to the test fake).
    All transitions go through this module, so the counter cannot
    drift unless listing docs are edited by hand.
"""
import math
import uuid
from datetime import datetime, timedelta, timezone

COLLECTION = "market_listings"
SELLERS_COLLECTION = "market_sellers"

# The civ resources dict is exactly {gold, food, stone, wood}
# (bot/database.py create_civilization); gold is the currency.
SELLABLE = {
    "food": "🌾",
    "wood": "🪵",
    "stone": "🪨",
}
ALIASES = {"foods": "food", "lumber": "wood", "timber": "wood",
            "rocks": "stone", "rock": "stone"}

# ---- balance -------------------------------------------------------
# Store upgrades cost 500–3,000 gold and bundle 100–500 wood/stone, so
# implied NPC value is ~1–3 gold/unit; daily quest income is ~750–1,250
# gold. Bounds below are generous for scarcity pricing but stop the
# market being a pure gold-transfer/laundering pipe (tiny lot, huge
# price) or a spam board (1-unit listings).
TAX_RATE = 0.05                 # 5% of price, burned
EXPIRY_DAYS = 7
MAX_ACTIVE_LISTINGS = 5         # per seller
MIN_AMOUNT = 10                 # units per lot
MAX_AMOUNT = 100_000
MIN_TOTAL_PRICE = 10            # gold for the whole lot
MAX_TOTAL_PRICE = 1_000_000
MIN_UNIT_PRICE = 0.01           # gold/unit (total >= ceil(amount/100))
MAX_UNIT_PRICE = 50.0           # gold/unit


def normalize_resource(resource):
    if not resource:
        return None
    resource = str(resource).strip().lower()
    resource = ALIASES.get(resource, resource)
    return resource if resource in SELLABLE else None


def tax_for(price):
    """5% market tax, floored (a 10-gold lot pays 0 tax)."""
    return (int(price) * 5) // 100


def validate_listing(resource, amount, price):
    """Pure bounds check. Returns (resource, amount, price) normalized,
    or a reason string: bad_resource/bad_amount/bad_price."""
    resource = normalize_resource(resource)
    if resource is None:
        return "bad_resource"
    for value in (amount, price):
        if isinstance(value, bool) or not isinstance(value, int):
            return "bad_amount" if value is amount else "bad_price"
    if not (MIN_AMOUNT <= amount <= MAX_AMOUNT):
        return "bad_amount"
    if not (MIN_TOTAL_PRICE <= price <= MAX_TOTAL_PRICE):
        return "bad_price"
    unit = price / amount
    if unit < MIN_UNIT_PRICE or unit > MAX_UNIT_PRICE:
        return "bad_price"
    return (resource, amount, price)


def _now(now):
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(tzinfo=None).isoformat()


def _parse_iso(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def is_expired(listing, now):
    expires = _parse_iso((listing or {}).get("expires_at"))
    return expires is not None and expires <= _now(now)


def _num(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _union_members(civ, own_id):
    """Espionage precedent: member ids if in a real union, else [self]."""
    members = ((civ or {}).get("union") or {}).get("members") or []
    members = [str(m) for m in members]
    return members if len(members) >= 2 and str(own_id) in members \
        else [str(own_id)]


class _TxnReads:
    """Read every civ doc a transaction may write, before any write
    (Firestore rule; the fake client is lenient but real isn't)."""

    def __init__(self, db, txn):
        self.db = db
        self.txn = txn
        self.refs = {}
        self.docs = {}          # uid -> dict or None (missing)

    def civ(self, uid):
        uid = str(uid)
        if uid not in self.docs:
            ref = self.db.client.collection("civilizations").document(uid)
            doc = ref.get(transaction=self.txn)
            self.refs[uid] = ref
            self.docs[uid] = (doc.to_dict() or {}) if doc.exists else None
        return self.docs[uid]

    def civ_and_union(self, uid):
        """(civ_or_None, [member uids with existing docs])."""
        civ = self.civ(uid)
        if civ is None:
            return None, []
        members = [uid for uid in _union_members(civ, uid)
                   if self.civ(uid) is not None]
        return civ, members

    def apply_deltas(self, member_uids, deltas, now_iso):
        """Apply resource deltas to every union copy (clamped >= 0;
        callers validate sufficiency against the primary doc first,
        and copies hold the same shared total)."""
        for uid in member_uids:
            resources = dict((self.docs[uid] or {}).get("resources") or {})
            for key, delta in deltas.items():
                resources[key] = max(0, _num(resources.get(key)) + delta)
            # Keep the snapshot in sync so a second apply_deltas on the
            # same doc in one transaction accumulates instead of
            # overwriting the first delta (auction buyout path).
            if self.docs.get(uid) is not None:
                self.docs[uid]["resources"] = dict(resources)
            self.txn.update(self.refs[uid], {
                "resources": resources, "last_active": now_iso})


def _listing_ref(db, listing_id):
    return db.client.collection(COLLECTION).document(str(listing_id))


def _seller_ref(db, seller_id):
    return db.client.collection(SELLERS_COLLECTION).document(str(seller_id))


def _bump_counter(txn, ref, doc, delta):
    current = _num((doc.to_dict() or {}).get("active_count")) \
        if doc.exists else 0
    txn.set(ref, {"active_count": max(0, current + delta)})


def _close_listing(txn, ref, listing, status, now_iso, extra=None):
    updates = dict(listing)
    updates.update({"status": status, "closed_at": now_iso})
    if extra:
        updates.update(extra)
    txn.set(ref, updates)
    return updates


def _refund_escrow(reads, listing, now_iso):
    """Return escrowed goods to the seller (union copies). If the
    seller's civ was deleted, the goods burn with the listing.
    Returns touched user ids."""
    seller_id = str(listing.get("seller_id"))
    _civ, members = reads.civ_and_union(seller_id)
    if members:
        reads.apply_deltas(
            members, {listing["resource"]: _num(listing.get("amount"))},
            now_iso)
    return members


def create_listing(db, seller_id, resource, amount, price, now=None):
    """Escrow + create in one transaction.

    Returns {"status": "ok", "listing": {...}, "touched_user_ids": [...]}
    or {"status": "error", "reason": bad_resource|bad_amount|bad_price|
    no_civ|insufficient_goods|listing_cap, ...}. Errors change nothing.
    """
    now = _now(now)
    checked = validate_listing(resource, amount, price)
    if isinstance(checked, str):
        return {"status": "error", "reason": checked}
    resource, amount, price = checked
    seller_id = str(seller_id)

    for _attempt in range(3):       # listing-id collision retry
        listing_id = uuid.uuid4().hex[:10]

        def _txn(txn):
            reads = _TxnReads(db, txn)
            seller, members = reads.civ_and_union(seller_id)
            if seller is None:
                return {"status": "error", "reason": "no_civ"}
            counter_ref = _seller_ref(db, seller_id)
            counter_doc = counter_ref.get(transaction=txn)
            active = _num((counter_doc.to_dict() or {})
                          .get("active_count")) if counter_doc.exists else 0
            listing_ref = _listing_ref(db, listing_id)
            if listing_ref.get(transaction=txn).exists:
                return {"status": "error", "reason": "_id_collision"}
            if active >= MAX_ACTIVE_LISTINGS:
                return {"status": "error", "reason": "listing_cap",
                        "active": active, "cap": MAX_ACTIVE_LISTINGS}
            have = _num((seller.get("resources") or {}).get(resource))
            if have < amount:
                return {"status": "error", "reason": "insufficient_goods",
                        "resource": resource, "have": have,
                        "amount": amount}
            now_iso = _iso(now)
            listing = {
                "id": listing_id,
                "seller_id": seller_id,
                "seller_name": seller.get("name", "Unknown"),
                "resource": resource,
                "amount": amount,
                "price": price,                 # total gold for the lot
                "status": "active",
                "created_at": now_iso,
                "expires_at": _iso(now + timedelta(days=EXPIRY_DAYS)),
            }
            reads.apply_deltas(members, {resource: -amount}, now_iso)
            txn.set(listing_ref, listing)
            _bump_counter(txn, counter_ref, counter_doc, +1)
            return {"status": "ok", "listing": listing,
                    "touched_user_ids": members}

        result = db._run_transaction(_txn)
        if result.get("reason") != "_id_collision":
            if result.get("status") == "ok":
                db.invalidate_bulk_cache("civilizations")
            return result
    return {"status": "error", "reason": "failed"}


def buy_listing(db, buyer_id, listing_id, now=None):
    """Atomic buy: gold buyer->seller (minus 5% tax, burned), goods
    escrow->buyer, listing closes — all in one transaction.

    Reasons: not_found|already_closed|expired|self_buy|same_union|
    no_civ|insufficient_gold. Every rejection leaves balances untouched
    (an expired listing is refunded to its seller as a side effect of
    the rejection — that is the lazy-expiry path, exactly once).
    """
    now = _now(now)
    buyer_id, listing_id = str(buyer_id), str(listing_id)

    def _txn(txn):
        listing_ref = _listing_ref(db, listing_id)
        listing_doc = listing_ref.get(transaction=txn)
        if not listing_doc.exists:
            return {"status": "error", "reason": "not_found"}
        listing = listing_doc.to_dict() or {}
        listing.setdefault("id", listing_id)
        if listing.get("status") != "active":
            return {"status": "error", "reason": "already_closed",
                    "listing": listing}

        reads = _TxnReads(db, txn)
        seller_id = str(listing.get("seller_id"))
        # Read everything before writing anything.
        buyer, buyer_members = reads.civ_and_union(buyer_id)
        seller, seller_members = reads.civ_and_union(seller_id)
        counter_ref = _seller_ref(db, seller_id)
        counter_doc = counter_ref.get(transaction=txn)
        now_iso = _iso(now)

        if is_expired(listing, now):
            touched = _refund_escrow(reads, listing, now_iso)
            _close_listing(txn, listing_ref, listing, "expired", now_iso)
            _bump_counter(txn, counter_ref, counter_doc, -1)
            return {"status": "error", "reason": "expired",
                    "listing": listing, "touched_user_ids": touched}
        if buyer is None:
            return {"status": "error", "reason": "no_civ",
                    "listing": listing}
        if buyer_id == seller_id:
            return {"status": "error", "reason": "self_buy",
                    "listing": listing}
        if set(buyer_members) & set(seller_members):
            return {"status": "error", "reason": "same_union",
                    "listing": listing}
        price = _num(listing.get("price"))
        gold = _num((buyer.get("resources") or {}).get("gold"))
        if gold < price:
            return {"status": "error", "reason": "insufficient_gold",
                    "listing": listing, "gold": gold, "price": price}

        tax = tax_for(price)
        payout = price - tax
        reads.apply_deltas(buyer_members, {
            "gold": -price,
            listing["resource"]: _num(listing.get("amount")),
        }, now_iso)
        if seller_members:      # deleted seller civ: payout burns
            reads.apply_deltas(seller_members, {"gold": payout}, now_iso)
        closed = _close_listing(txn, listing_ref, listing, "sold",
                                now_iso, {
                                    "buyer_id": buyer_id,
                                    "buyer_name": buyer.get("name",
                                                            "Unknown"),
                                    "tax": tax, "payout": payout,
                                })
        _bump_counter(txn, counter_ref, counter_doc, -1)
        return {"status": "ok", "listing": closed, "price": price,
                "tax": tax, "payout": payout,
                "touched_user_ids": list(dict.fromkeys(
                    buyer_members + seller_members))}

    result = db._run_transaction(_txn)
    if result.get("status") == "ok" or result.get("touched_user_ids"):
        db.invalidate_bulk_cache("civilizations")
    return result


def cancel_listing(db, user_id, listing_id, now=None):
    """Owner-only cancel; escrow refunded in the same transaction.
    Cancelling an already-stale listing expires it (same refund)."""
    now = _now(now)
    user_id, listing_id = str(user_id), str(listing_id)

    def _txn(txn):
        listing_ref = _listing_ref(db, listing_id)
        listing_doc = listing_ref.get(transaction=txn)
        if not listing_doc.exists:
            return {"status": "error", "reason": "not_found"}
        listing = listing_doc.to_dict() or {}
        listing.setdefault("id", listing_id)
        if str(listing.get("seller_id")) != user_id:
            return {"status": "error", "reason": "not_owner",
                    "listing": listing}
        if listing.get("status") != "active":
            return {"status": "error", "reason": "already_closed",
                    "listing": listing}
        reads = _TxnReads(db, txn)
        _seller, members = reads.civ_and_union(user_id)
        counter_ref = _seller_ref(db, user_id)
        counter_doc = counter_ref.get(transaction=txn)
        now_iso = _iso(now)
        touched = _refund_escrow(reads, listing, now_iso)
        status = "expired" if is_expired(listing, now) else "cancelled"
        closed = _close_listing(txn, listing_ref, listing, status, now_iso)
        _bump_counter(txn, counter_ref, counter_doc, -1)
        return {"status": "ok", "action": status, "listing": closed,
                "touched_user_ids": touched or members}

    result = db._run_transaction(_txn)
    if result.get("status") == "ok":
        db.invalidate_bulk_cache("civilizations")
    return result


def expire_listing(db, listing_id, now=None):
    """Idempotent lazy expiry: refund escrow exactly once. Safe to call
    from every browse/buy race — later calls see a closed status."""
    now = _now(now)
    listing_id = str(listing_id)

    def _txn(txn):
        listing_ref = _listing_ref(db, listing_id)
        listing_doc = listing_ref.get(transaction=txn)
        if not listing_doc.exists:
            return {"status": "error", "reason": "not_found"}
        listing = listing_doc.to_dict() or {}
        listing.setdefault("id", listing_id)
        if listing.get("status") != "active" or not is_expired(listing, now):
            return {"status": "ok", "action": "noop", "listing": listing}
        reads = _TxnReads(db, txn)
        seller_id = str(listing.get("seller_id"))
        reads.civ_and_union(seller_id)
        counter_ref = _seller_ref(db, seller_id)
        counter_doc = counter_ref.get(transaction=txn)
        now_iso = _iso(now)
        touched = _refund_escrow(reads, listing, now_iso)
        closed = _close_listing(txn, listing_ref, listing, "expired",
                                now_iso)
        _bump_counter(txn, counter_ref, counter_doc, -1)
        return {"status": "ok", "action": "expired", "listing": closed,
                "touched_user_ids": touched}

    result = db._run_transaction(_txn)
    if result.get("action") == "expired":
        db.invalidate_bulk_cache("civilizations")
    return result


def _active_docs(db):
    docs = []
    for doc in db.client.collection(COLLECTION) \
            .where("status", "==", "active").stream():
        data = doc.to_dict() or {}
        data.setdefault("id", doc.id)
        docs.append(data)
    return docs


def expire_stale(db, now=None, limit=50, docs=None):
    """Sweep up to ``limit`` stale active listings (one txn each).
    Returns how many were expired by this call. docs: optional
    pre-fetched _active_docs list (list_active/list_mine pass theirs
    so a browse streams the collection once, not twice)."""
    now = _now(now)
    expired = 0
    for listing in (_active_docs(db) if docs is None else docs):
        if expired >= limit:
            break
        if is_expired(listing, now):
            result = expire_listing(db, listing["id"], now=now)
            if result.get("action") == "expired":
                expired += 1
    return expired


def list_active(db, now=None, expire=True):
    """Active, unexpired listings, cheapest unit price first per
    resource. With expire=True (Discord browse) stale listings are
    refunded first; expire=False (dashboard GET) is read-only and just
    hides stale ones."""
    now = _now(now)
    docs = _active_docs(db)
    if expire:
        expire_stale(db, now=now, docs=docs)
    listings = [l for l in docs if not is_expired(l, now)]
    listings.sort(key=lambda l: (
        l.get("resource", ""),
        _num(l.get("price")) / max(1, _num(l.get("amount"))),
        l.get("created_at", "")))
    return listings


def list_mine(db, seller_id, now=None, expire=True):
    now = _now(now)
    docs = _active_docs(db)
    if expire:
        expire_stale(db, now=now, docs=docs)
    return [l for l in docs
            if str(l.get("seller_id")) == str(seller_id)
            and not is_expired(l, now)]


def get_listing(db, listing_id):
    doc = _listing_ref(db, listing_id).get()
    if not doc.exists:
        return None
    data = doc.to_dict() or {}
    data.setdefault("id", str(listing_id))
    return data


def min_price_for(amount):
    """Smallest legal total price for a lot (for help text)."""
    return max(MIN_TOTAL_PRICE, math.ceil(amount * MIN_UNIT_PRICE))


def max_price_for(amount):
    return min(MAX_TOTAL_PRICE, int(amount * MAX_UNIT_PRICE))
