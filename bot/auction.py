"""Timed resource auctions: the bidding sibling of the marketplace.

Mechanics (mirroring bot/market.py's escrow/transaction patterns):
* Creating escrows the seller's goods in the same transaction that
  creates the auction and bumps the seller's active-auction counter
  (cap enforced atomically).
* Bidding escrows the bidder's gold in one transaction spanning the
  auction + bidder + previous high bidder + seller (for union checks):
  the previous high bidder is refunded in that same transaction, and
  raising your own bid only escrows the difference. Minimum increment
  is max(10 gold, 5% of the current bid, rounded up); the first bid
  must meet the starting price. A bid at/above the buyout price is
  charged at exactly the buyout and settles immediately.
* Anti-snipe: a bid landing in the final 2 minutes extends the end by
  2 minutes, capped at +30 minutes total extension per auction.
* Settlement is exactly-once via the status flip inside a transaction:
  winner receives the goods, seller receives the winning bid minus the
  5% tax (burned, same as market), no-bid auctions refund the seller's
  escrow. Lazy settlement (browse/bid/cancel/mine) and the cog's 60s
  loop can race safely — the loser re-reads a closed status.
* Cancel: seller only, and only before any bid (escrow refunded).
* Seller bidding on their own auction and same-union bidding are
  blocked (market precedent: shared pool wash trades).

Union shared state follows the market/espionage precedent: resource
deltas apply to every member copy of the acting player's union.

New collections only: ``auctions`` (kept after close as history) and
``auction_sellers`` (active-count counter docs).
"""
import math
import uuid
from datetime import timedelta

from bot.market import (MAX_AMOUNT, MAX_TOTAL_PRICE, MAX_UNIT_PRICE,
                        MIN_AMOUNT, MIN_TOTAL_PRICE, MIN_UNIT_PRICE,
                        _TxnReads, _iso, _now, _num, _parse_iso,
                        normalize_resource, tax_for)

COLLECTION = "auctions"
SELLERS_COLLECTION = "auction_sellers"

TAX_RATE = 0.05                 # 5% of winning bid, burned (as market)
MAX_ACTIVE_AUCTIONS = 3         # per seller
DEFAULT_HOURS = 6
MIN_HOURS = 1
MAX_HOURS = 48
ANTI_SNIPE_WINDOW_SECONDS = 120
ANTI_SNIPE_EXTENSION_SECONDS = 120
MAX_EXTENSION_SECONDS = 30 * 60
MIN_INCREMENT_FLAT = 10
MIN_INCREMENT_RATE = 0.05


def validate_auction(resource, amount, starting_price, hours=DEFAULT_HOURS,
                     buyout=None):
    """Pure bounds check, market-style. Returns normalized tuple
    (resource, amount, starting_price, hours, buyout) or a reason:
    bad_resource/bad_amount/bad_price/bad_hours/bad_buyout."""
    resource = normalize_resource(resource)
    if resource is None:
        return "bad_resource"
    if isinstance(amount, bool) or not isinstance(amount, int) \
            or not (MIN_AMOUNT <= amount <= MAX_AMOUNT):
        return "bad_amount"
    if isinstance(starting_price, bool) \
            or not isinstance(starting_price, int) \
            or not (MIN_TOTAL_PRICE <= starting_price <= MAX_TOTAL_PRICE) \
            or not (MIN_UNIT_PRICE <= starting_price / amount
                    <= MAX_UNIT_PRICE):
        return "bad_price"
    if isinstance(hours, bool) or not isinstance(hours, (int, float)) \
            or not (MIN_HOURS <= hours <= MAX_HOURS):
        return "bad_hours"
    if buyout is not None:
        if isinstance(buyout, bool) or not isinstance(buyout, int) \
                or buyout <= starting_price \
                or buyout > MAX_TOTAL_PRICE \
                or buyout / amount > MAX_UNIT_PRICE:
            return "bad_buyout"
    return (resource, amount, starting_price, hours, buyout)


def min_increment(current_bid):
    """max(10, 5% of current bid rounded up)."""
    return max(MIN_INCREMENT_FLAT,
               math.ceil(_num(current_bid) * MIN_INCREMENT_RATE))


def next_min_bid(auction):
    """Smallest legal next bid: starting price if no bids yet, else
    current bid + minimum increment."""
    current = _num((auction or {}).get("current_bid"))
    if not current or not (auction or {}).get("high_bidder_id"):
        return _num((auction or {}).get("starting_price"))
    return current + min_increment(current)


def is_ended(auction, now):
    ends = _parse_iso((auction or {}).get("ends_at"))
    return ends is not None and ends <= _now(now)


def _auction_ref(db, auction_id):
    return db.client.collection(COLLECTION).document(str(auction_id))


def _seller_ref(db, seller_id):
    return db.client.collection(SELLERS_COLLECTION).document(str(seller_id))


def _bump_counter(txn, ref, doc, delta):
    current = _num((doc.to_dict() or {}).get("active_count")) \
        if doc.exists else 0
    txn.set(ref, {"active_count": max(0, current + delta)})


def _close(txn, ref, auction, status, now_iso, extra=None):
    updates = dict(auction)
    updates.update({"status": status, "settled_at": now_iso})
    if extra:
        updates.update(extra)
    txn.set(ref, updates)
    return updates


def create_auction(db, seller_id, resource, amount, starting_price,
                   hours=DEFAULT_HOURS, buyout=None, channel_id=None,
                   guild_id=None, now=None):
    """Escrow goods + create auction in one transaction.

    Reasons: bad_* (validate_auction) | no_civ | insufficient_goods |
    auction_cap. Errors change nothing."""
    now = _now(now)
    checked = validate_auction(resource, amount, starting_price, hours,
                               buyout)
    if isinstance(checked, str):
        return {"status": "error", "reason": checked}
    resource, amount, starting_price, hours, buyout = checked
    seller_id = str(seller_id)

    for _attempt in range(3):       # id collision retry (market style)
        auction_id = uuid.uuid4().hex[:10]

        def _txn(txn):
            reads = _TxnReads(db, txn)
            seller, members = reads.civ_and_union(seller_id)
            if seller is None:
                return {"status": "error", "reason": "no_civ"}
            counter_ref = _seller_ref(db, seller_id)
            counter_doc = counter_ref.get(transaction=txn)
            active = _num((counter_doc.to_dict() or {})
                          .get("active_count")) if counter_doc.exists else 0
            auction_ref = _auction_ref(db, auction_id)
            if auction_ref.get(transaction=txn).exists:
                return {"status": "error", "reason": "_id_collision"}
            if active >= MAX_ACTIVE_AUCTIONS:
                return {"status": "error", "reason": "auction_cap",
                        "active": active, "cap": MAX_ACTIVE_AUCTIONS}
            have = _num((seller.get("resources") or {}).get(resource))
            if have < amount:
                return {"status": "error", "reason": "insufficient_goods",
                        "resource": resource, "have": have,
                        "amount": amount}
            now_iso = _iso(now)
            ends_at = _iso(now + timedelta(hours=hours))
            auction = {
                "id": auction_id,
                "seller_id": seller_id,
                "seller_name": seller.get("name", "Unknown"),
                "resource": resource,
                "amount": amount,
                "starting_price": starting_price,
                "buyout_price": buyout,
                "current_bid": 0,
                "high_bidder_id": None,
                "high_bidder_name": None,
                "bid_count": 0,
                "status": "active",
                "created_at": now_iso,
                "ends_at": ends_at,
                "original_ends_at": ends_at,
                "extension_seconds": 0,
                "channel_id": str(channel_id) if channel_id else None,
                "guild_id": str(guild_id) if guild_id else None,
                "message_id": None,
            }
            reads.apply_deltas(members, {resource: -amount}, now_iso)
            txn.set(auction_ref, auction)
            _bump_counter(txn, counter_ref, counter_doc, +1)
            return {"status": "ok", "auction": auction,
                    "touched_user_ids": members}

        result = db._run_transaction(_txn)
        if result.get("reason") != "_id_collision":
            if result.get("status") == "ok":
                db.invalidate_bulk_cache("civilizations")
            return result
    return {"status": "error", "reason": "failed"}


def _settle_in_txn(db, txn, reads, auction_ref, auction, counter_ref,
                   counter_doc, now_iso):
    """Settle an active auction inside an open transaction. Caller must
    have already read seller/winner civs via ``reads`` (Firestore
    read-before-write). Winner's gold was escrowed at bid time, so
    settlement only moves goods + seller payout (minus tax)."""
    seller_id = str(auction.get("seller_id"))
    winner_id = auction.get("high_bidder_id")
    winning_bid = _num(auction.get("current_bid"))
    _seller, seller_members = reads.civ_and_union(seller_id)
    touched = list(seller_members)
    if winner_id and winning_bid > 0:
        _winner, winner_members = reads.civ_and_union(str(winner_id))
        tax = tax_for(winning_bid)
        payout = winning_bid - tax
        if winner_members:      # deleted winner civ: goods burn
            reads.apply_deltas(
                winner_members,
                {auction["resource"]: _num(auction.get("amount"))},
                now_iso)
        if seller_members:      # deleted seller civ: payout burns
            reads.apply_deltas(seller_members, {"gold": payout}, now_iso)
        closed = _close(txn, auction_ref, auction, "sold", now_iso, {
            "winner_id": str(winner_id),
            "winner_name": auction.get("high_bidder_name"),
            "winning_bid": winning_bid, "tax": tax, "payout": payout})
        touched += winner_members
        action = "sold"
    else:
        tax = payout = 0
        if seller_members:
            reads.apply_deltas(
                seller_members,
                {auction["resource"]: _num(auction.get("amount"))},
                now_iso)
        closed = _close(txn, auction_ref, auction, "unsold", now_iso,
                        {"winner_id": None, "winning_bid": 0,
                         "tax": 0, "payout": 0})
        action = "unsold"
    _bump_counter(txn, counter_ref, counter_doc, -1)
    return {"status": "ok", "action": action, "auction": closed,
            "winning_bid": winning_bid if action == "sold" else 0,
            "tax": tax, "payout": payout,
            "touched_user_ids": list(dict.fromkeys(touched))}


def settle_auction(db, auction_id, now=None):
    """Exactly-once settlement of an ended auction. Safe under lazy/loop
    races: later calls see a closed status and no-op."""
    now = _now(now)
    auction_id = str(auction_id)

    def _txn(txn):
        auction_ref = _auction_ref(db, auction_id)
        doc = auction_ref.get(transaction=txn)
        if not doc.exists:
            return {"status": "error", "reason": "not_found"}
        auction = doc.to_dict() or {}
        auction.setdefault("id", auction_id)
        if auction.get("status") != "active":
            return {"status": "ok", "action": "noop", "auction": auction}
        if not is_ended(auction, now):
            return {"status": "ok", "action": "not_ended",
                    "auction": auction}
        reads = _TxnReads(db, txn)
        reads.civ_and_union(str(auction.get("seller_id")))
        if auction.get("high_bidder_id"):
            reads.civ_and_union(str(auction["high_bidder_id"]))
        counter_ref = _seller_ref(db, auction.get("seller_id"))
        counter_doc = counter_ref.get(transaction=txn)
        return _settle_in_txn(db, txn, reads, auction_ref, auction,
                              counter_ref, counter_doc, _iso(now))

    result = db._run_transaction(_txn)
    if result.get("action") in ("sold", "unsold"):
        db.invalidate_bulk_cache("civilizations")
    return result


def place_bid(db, bidder_id, auction_id, amount, now=None):
    """Escrow a bid atomically; refund the outbid player in the same
    transaction. Buyout bids settle immediately at the buyout price.

    Reasons: not_found|already_closed|ended (settled as side effect)|
    bad_bid|no_civ|self_bid|same_union|below_minimum|
    insufficient_gold. Rejections change nothing (except the ended
    case, which performs the exactly-once settlement)."""
    now = _now(now)
    bidder_id, auction_id = str(bidder_id), str(auction_id)
    if isinstance(amount, bool) or not isinstance(amount, int) \
            or amount <= 0 or amount > MAX_TOTAL_PRICE:
        return {"status": "error", "reason": "bad_bid"}

    def _txn(txn):
        auction_ref = _auction_ref(db, auction_id)
        doc = auction_ref.get(transaction=txn)
        if not doc.exists:
            return {"status": "error", "reason": "not_found"}
        auction = doc.to_dict() or {}
        auction.setdefault("id", auction_id)
        if auction.get("status") != "active":
            return {"status": "error", "reason": "already_closed",
                    "auction": auction}

        reads = _TxnReads(db, txn)
        seller_id = str(auction.get("seller_id"))
        prev_bidder = auction.get("high_bidder_id")
        # Read everything before writing anything.
        bidder, bidder_members = reads.civ_and_union(bidder_id)
        _seller, seller_members = reads.civ_and_union(seller_id)
        prev_members = []
        if prev_bidder:
            _prev, prev_members = reads.civ_and_union(str(prev_bidder))
        counter_ref = _seller_ref(db, seller_id)
        counter_doc = counter_ref.get(transaction=txn)
        now_iso = _iso(now)

        if is_ended(auction, now):
            settlement = _settle_in_txn(
                db, txn, reads, auction_ref, auction, counter_ref,
                counter_doc, now_iso)
            return {"status": "error", "reason": "ended",
                    "auction": settlement["auction"],
                    "settlement": settlement,
                    "touched_user_ids": settlement["touched_user_ids"]}
        if bidder is None:
            return {"status": "error", "reason": "no_civ",
                    "auction": auction}
        if bidder_id == seller_id:
            return {"status": "error", "reason": "self_bid",
                    "auction": auction}
        if set(bidder_members) & set(seller_members):
            return {"status": "error", "reason": "same_union",
                    "auction": auction}

        buyout = auction.get("buyout_price")
        is_buyout = bool(buyout) and amount >= _num(buyout)
        effective = _num(buyout) if is_buyout else amount
        minimum = next_min_bid(auction)
        if effective < minimum:
            return {"status": "error", "reason": "below_minimum",
                    "auction": auction, "minimum": minimum,
                    "current_bid": _num(auction.get("current_bid"))}
        current = _num(auction.get("current_bid"))
        own_raise = prev_bidder is not None \
            and str(prev_bidder) == bidder_id
        additional = effective - current if own_raise else effective
        gold = _num((bidder.get("resources") or {}).get("gold"))
        if gold < additional:
            return {"status": "error", "reason": "insufficient_gold",
                    "auction": auction, "gold": gold,
                    "needed": additional, "bid": effective}

        # Escrow the new bid; refund the outbid player (not on own-raise,
        # where only the difference moves).
        reads.apply_deltas(bidder_members, {"gold": -additional}, now_iso)
        if prev_bidder and not own_raise and prev_members:
            reads.apply_deltas(prev_members, {"gold": current}, now_iso)

        updates = dict(auction)
        updates.update({
            "current_bid": effective,
            "high_bidder_id": bidder_id,
            "high_bidder_name": bidder.get("name", "Unknown"),
            "bid_count": _num(auction.get("bid_count")) + 1,
            "last_bid_at": now_iso,
        })
        extended = False
        if not is_buyout:
            ends = _parse_iso(auction.get("ends_at"))
            extension = _num(auction.get("extension_seconds"))
            if ends is not None and extension < MAX_EXTENSION_SECONDS:
                remaining = (ends - now).total_seconds()
                if remaining <= ANTI_SNIPE_WINDOW_SECONDS:
                    add = min(ANTI_SNIPE_EXTENSION_SECONDS,
                              MAX_EXTENSION_SECONDS - extension)
                    updates["ends_at"] = _iso(
                        ends + timedelta(seconds=add))
                    updates["extension_seconds"] = extension + add
                    extended = True
        touched = list(dict.fromkeys(
            bidder_members + prev_members + seller_members))
        if is_buyout:
            # Settle now: goods to winner, payout to seller, counter -1.
            settlement = _settle_in_txn(
                db, txn, reads, auction_ref, updates, counter_ref,
                counter_doc, now_iso)
            return {"status": "ok", "action": "buyout",
                    "auction": settlement["auction"], "bid": effective,
                    "previous_bidder_id": (str(prev_bidder)
                                           if prev_bidder
                                           and not own_raise else None),
                    "extended": False, "settlement": settlement,
                    "touched_user_ids": list(dict.fromkeys(
                        touched + settlement["touched_user_ids"]))}
        txn.set(auction_ref, updates)
        return {"status": "ok", "action": "bid", "auction": updates,
                "bid": effective,
                "previous_bidder_id": (str(prev_bidder)
                                       if prev_bidder
                                       and not own_raise else None),
                "extended": extended, "touched_user_ids": touched}

    result = db._run_transaction(_txn)
    if result.get("status") == "ok" or result.get("touched_user_ids"):
        db.invalidate_bulk_cache("civilizations")
    return result


def cancel_auction(db, user_id, auction_id, now=None):
    """Seller-only cancel before any bid; escrow refunded atomically.
    Cancelling an ended auction settles it instead."""
    now = _now(now)
    user_id, auction_id = str(user_id), str(auction_id)

    def _txn(txn):
        auction_ref = _auction_ref(db, auction_id)
        doc = auction_ref.get(transaction=txn)
        if not doc.exists:
            return {"status": "error", "reason": "not_found"}
        auction = doc.to_dict() or {}
        auction.setdefault("id", auction_id)
        if str(auction.get("seller_id")) != user_id:
            return {"status": "error", "reason": "not_owner",
                    "auction": auction}
        if auction.get("status") != "active":
            return {"status": "error", "reason": "already_closed",
                    "auction": auction}
        reads = _TxnReads(db, txn)
        _seller, members = reads.civ_and_union(user_id)
        if auction.get("high_bidder_id"):
            reads.civ_and_union(str(auction["high_bidder_id"]))
        counter_ref = _seller_ref(db, user_id)
        counter_doc = counter_ref.get(transaction=txn)
        now_iso = _iso(now)
        if is_ended(auction, now):
            settlement = _settle_in_txn(
                db, txn, reads, auction_ref, auction, counter_ref,
                counter_doc, now_iso)
            return {"status": "error", "reason": "ended",
                    "auction": settlement["auction"],
                    "settlement": settlement,
                    "touched_user_ids": settlement["touched_user_ids"]}
        if _num(auction.get("bid_count")) > 0 \
                or auction.get("high_bidder_id"):
            return {"status": "error", "reason": "has_bids",
                    "auction": auction}
        if members:
            reads.apply_deltas(
                members,
                {auction["resource"]: _num(auction.get("amount"))},
                now_iso)
        closed = _close(txn, auction_ref, auction, "cancelled", now_iso)
        _bump_counter(txn, counter_ref, counter_doc, -1)
        return {"status": "ok", "action": "cancelled",
                "auction": closed, "touched_user_ids": members}

    result = db._run_transaction(_txn)
    if result.get("status") == "ok" or result.get("touched_user_ids"):
        db.invalidate_bulk_cache("civilizations")
    return result


def attach_message(db, auction_id, channel_id, guild_id, message_id):
    """Best-effort: remember the announcement message so bids/settlement
    can edit/post around it. Never raises."""
    try:
        _auction_ref(db, auction_id).update({
            "channel_id": str(channel_id) if channel_id else None,
            "guild_id": str(guild_id) if guild_id else None,
            "message_id": str(message_id) if message_id else None,
        })
        return True
    except Exception:
        return False


def _active_docs(db):
    docs = []
    for doc in db.client.collection(COLLECTION) \
            .where("status", "==", "active").stream():
        data = doc.to_dict() or {}
        data.setdefault("id", doc.id)
        docs.append(data)
    return docs


def settle_expired(db, now=None, limit=50, docs=None):
    """Settle up to ``limit`` ended auctions (one txn each). Returns the
    settlement results that actually settled (sold/unsold). docs:
    optional pre-fetched _active_docs list so list_active/list_mine
    stream the collection once, not twice."""
    now = _now(now)
    settled = []
    for auction in (_active_docs(db) if docs is None else docs):
        if len(settled) >= limit:
            break
        if is_ended(auction, now):
            result = settle_auction(db, auction["id"], now=now)
            if result.get("action") in ("sold", "unsold"):
                settled.append(result)
    return settled


def settle_sweep(db, now=None, limit=50):
    """One active-docs stream: settle ended, return (settled, next_end).

    next_end is the earliest ends_at among still-active auctions (ISO
    str) or None. The cog's loop caches it and does ZERO queries until
    then (capped recheck), instead of streaming active auctions every
    60s forever — 1440 queries/day even with no auctions at all.
    """
    now = _now(now)
    docs = _active_docs(db)
    settled = settle_expired(db, now=now, limit=limit, docs=docs)
    settled_ids = {r.get("auction_id") or r.get("id") for r in settled}
    remaining = [a for a in docs
                 if a.get("id") not in settled_ids and not is_ended(a, now)]
    # Ended-but-over-limit auctions still need a prompt re-sweep.
    overdue = [a for a in docs if is_ended(a, now)
               and a.get("id") not in settled_ids]
    if overdue:
        return settled, now.isoformat()
    next_end = min((a.get("ends_at") for a in remaining
                    if a.get("ends_at")), default=None)
    return settled, next_end


def list_active(db, now=None, settle=True):
    """Active auctions, ending soonest first. settle=True (Discord)
    lazy-settles ended ones first; settle=False (dashboard GET) is
    read-only and hides ended ones."""
    now = _now(now)
    docs = _active_docs(db)
    if settle:
        settle_expired(db, now=now, docs=docs)
    auctions = [a for a in docs if not is_ended(a, now)]
    auctions.sort(key=lambda a: (a.get("ends_at", ""),
                                 a.get("created_at", "")))
    return auctions


def list_mine(db, user_id, now=None, settle=True):
    """{"selling": [...], "winning": [...]} for one player."""
    now = _now(now)
    docs = _active_docs(db)
    if settle:
        settle_expired(db, now=now, docs=docs)
    user_id = str(user_id)
    active = [a for a in docs if not is_ended(a, now)]
    active.sort(key=lambda a: a.get("ends_at", ""))
    return {
        "selling": [a for a in active
                    if str(a.get("seller_id")) == user_id],
        "winning": [a for a in active
                    if str(a.get("high_bidder_id")) == user_id],
    }


def get_auction(db, auction_id):
    doc = _auction_ref(db, auction_id).get()
    if not doc.exists:
        return None
    data = doc.to_dict() or {}
    data.setdefault("id", str(auction_id))
    return data
