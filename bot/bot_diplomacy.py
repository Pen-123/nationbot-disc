"""Bot diplomacy depth: bots negotiate, they don't just fight.

Three behaviours, all driven from the bot tick
(``bot_countries.tick`` -> :func:`diplomacy_pass`), all reusing the
existing player-facing systems so nothing new has to be learned:

  * Peace negotiation vs players. A losing bot offers peace plus a
    gold tribute (it pays); a winning bot demands tribute for peace
    (the player pays). Both are ordinary ``peace_offers`` docs with
    the ``war_depth`` block ``bot/war_score.py`` already understands,
    plus a ``bot_diplomacy`` block, a 24h ``expires_at`` and
    ``terms.tribute_from_offerer`` so ``.inbox``/``.peaceinfo`` show
    the money direction correctly. The player answers with the
    existing ``.acceptpeace`` / ``.rejectpeace`` (diplomacy.py
    delegates bot offers to :func:`accept_bot_peace_offer`, which
    runs the transactional war_score accept so tribute moves exactly
    once) or the ``.wars`` incoming-offer buttons.
  * Bot-vs-bot wars can end by negotiated peace: the loser pays
    tribute to the winner, the war doc ends as ``peace`` with
    ``peace_kind="negotiated_bot"`` instead of grinding to a wipe
    or the score-blowout auto-peace.
  * Trade offers to players: ordinary ``trade_proposals`` docs the
    player answers with ``.accepttrade`` / ``.rejecttrade``
    (transactional ``Database.execute_trade`` on accept).

Truces: every negotiated peace (and the tick's score-blowout peace,
and a normal accepted peace offer) records
``civ["truces"] = {other_id: truce_until_iso}`` on BOTH civ docs
plus a ``ceasefires`` doc, so the existing hostile guard blocks
declare/attack and the bot tick refuses to declare into a truce.
3h for every peace (was 48h/24h — too long).

Anti-spam (all stamps live on civ docs, Turso JSON, no new
collection):
  * per bot->player pair: peace offer at most every 12h, trade
    offer at most every 72h;
  * per player across all bots: a bot peace offer at most every 6h,
    a bot trade offer at most every 24h, and never while another
    bot offer of that kind is still pending;
  * at most ONE bot peace offer and ONE bot trade offer created per
    tick pass, however many bots are due;
  * bot-vs-bot negotiation is evaluated at most every 12h per war
    (``war["diplomacy_last_negotiation_at"]``).

Balance: tribute = (100 + 20 x war-score lead) x strength factor
(0.6-1.6, the weaker payer pays more) x tier factor (easy 0.7 /
medium 1.0 / hard 1.3), rounded to 10, capped at 2,500 gold and at
25% of the payer's gold (same caps as war_score tribute), never
below 50 — a payer who can't cover 50 offers white peace instead
(losing bot) or doesn't demand (winning bot).
"""
import logging
import math
import random
import re
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

# ---- balance -----------------------------------------------------------
TRUCE_HOURS_BOT = 3         # any peace involving a bot country
TRUCE_HOURS_PLAYER = 3      # player-vs-player peace
TRUCE_MAX_HOURS = 3         # existing truces capped to this on load
PEACE_OFFER_TTL_HOURS = 24
TRADE_OFFER_TTL_HOURS = 24

TRIBUTE_MIN = 50
TRIBUTE_MAX = 2500
TRIBUTE_GOLD_FRACTION = 0.25
TIER_TRIBUTE_FACTOR = {"easy": 0.7, "medium": 1.0, "hard": 1.3}

# Losing bot sues for peace / winning bot demands tribute.
LOSE_LEAD = -20             # bot war-score lead at/below this: losing
LOSE_LEAD_WEAK = -12        # ...or this while outmatched 2:1 in strength
WIN_LEAD = 30               # bot lead at/above this: may demand tribute
MIN_BATTLES = 2             # no negotiating over an unfought war
SURRENDER_CHANCE = {"easy": 0.50, "medium": 0.35, "hard": 0.20}
DEMAND_CHANCE = {"easy": 0.15, "medium": 0.25, "hard": 0.35}

# Bot-vs-bot negotiated peace.
BOT_BOT_LEAD = 35
BOT_BOT_BATTLES = 3
BOT_BOT_RUMP_LEAD = 15      # loser down to <=2 provinces
BOT_BOT_STALE_HOURS = 72    # old war, smaller lead still settles
BOT_BOT_STALE_LEAD = 20
BOT_BOT_PEACE_CHANCE = 0.30

# Cooldowns (hours).
PEACE_PAIR_COOLDOWN_H = 12
PEACE_PLAYER_COOLDOWN_H = 6
TRADE_PAIR_COOLDOWN_H = 72
TRADE_PLAYER_COOLDOWN_H = 24
BOT_BOT_NEGOTIATION_COOLDOWN_H = 12

# Trade offers: per due tick roll, base size by tier.
TRADE_CHANCE = {"easy": 0.04, "medium": 0.03, "hard": 0.02}
TRADE_BASE = {"easy": (150, 300), "medium": (300, 600),
              "hard": (600, 1200)}
RESOURCES = ("gold", "food", "wood", "stone")


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _is_bot(civ):
    return bool((civ or {}).get("is_bot"))


def _tier(civ):
    tier = (civ or {}).get("bot_tier") or "medium"
    return tier if tier in TIER_TRIBUTE_FACTOR else "medium"


def _label(civ):
    from bot import bot_countries as bc
    return bc.bot_label(civ) if _is_bot(civ) else (civ or {}).get(
        "name", "Unknown")


def strength(civ):
    """Same shape as bot_countries._strength (soldiers x shared
    ground-tech multiplier)."""
    from bot.battle_tactics import ground_tech_mult
    military = (civ or {}).get("military") or {}
    return max(1.0, (military.get("soldiers", 0) or 0)
               * ground_tech_mult(military.get("tech_level", 1)))


def _gold(civ):
    return _int(((civ or {}).get("resources") or {}).get("gold"))


def _provinces(civ):
    return len((civ or {}).get("owned_territories") or [])


# ---- tribute scaling (pure) ---------------------------------------------

def tribute_amount(lead, payer_civ, payee_civ):
    """Gold the payer hands over for peace, 0 = white peace only.

    ``lead`` is the payee's war-score lead over the payer (>0).
    Scales with the lead, with how outmatched the payer is, and
    with the bot tier involved; capped like war_score tribute.
    """
    payer_gold = _gold(payer_civ)
    cap = min(TRIBUTE_MAX,
              int(payer_gold * TRIBUTE_GOLD_FRACTION) // 10 * 10)
    if cap < TRIBUTE_MIN:
        return 0
    ratio = strength(payee_civ) / strength(payer_civ)
    strength_factor = max(0.6, min(1.6,
                                   0.75 + 0.25 * math.log2(max(ratio, 0.05))))
    bot = payer_civ if _is_bot(payer_civ) else payee_civ
    tier_factor = TIER_TRIBUTE_FACTOR[_tier(bot)] if _is_bot(bot) else 1.0
    amount = (100 + 20 * max(0, _int(lead))) \
        * strength_factor * tier_factor
    amount = int(round(amount / 10.0)) * 10
    return max(TRIBUTE_MIN, min(cap, amount))


# ---- peace plans (pure) ---------------------------------------------------

def _war_points(war):
    score = (war or {}).get("war_score") or {}
    points = {str(k): _int(v)
              for k, v in (score.get("points") or {}).items()}
    return points, _int(score.get("battles"))


def peace_offer_plan(bot_civ, opp_civ, war):
    """What this bot would offer/demand in this war, or None.

    Returns {"kind": "surrender"|"demand", "amount": gold,
    "lead": bot war-score lead, "chance": per-tick probability}.
    Cooldowns/pending checks are the caller's job.
    """
    if not _is_bot(bot_civ) or _is_bot(opp_civ):
        return None
    if (war or {}).get("result") != "ongoing" \
            or (war or {}).get("war_type") == "civil":
        return None
    bot_id, opp_id = str(bot_civ["user_id"]), str(opp_civ["user_id"])
    if {str(war.get("attacker_id")), str(war.get("defender_id"))} \
            != {bot_id, opp_id}:
        return None  # principals only; coalition members leave instead
    points, battles = _war_points(war)
    if battles < MIN_BATTLES:
        return None
    lead = points.get(bot_id, 0) - points.get(opp_id, 0)
    tier = _tier(bot_civ)
    losing = lead <= LOSE_LEAD or (
        lead <= LOSE_LEAD_WEAK
        and strength(opp_civ) >= 2 * strength(bot_civ)) or (
        lead < 0 and _provinces(bot_civ) <= 2)
    if losing:
        chance = min(0.85, SURRENDER_CHANCE[tier]
                     + min(0.30, abs(lead) / 200.0))
        return {"kind": "surrender", "lead": lead, "chance": chance,
                "amount": tribute_amount(-lead, bot_civ, opp_civ)}
    if lead >= WIN_LEAD and strength(bot_civ) >= 1.2 * strength(opp_civ):
        amount = tribute_amount(lead, opp_civ, bot_civ)
        if amount <= 0:
            return None  # player too broke to demand anything from
        return {"kind": "demand", "lead": lead,
                "chance": DEMAND_CHANCE[tier], "amount": amount}
    return None


def bot_bot_peace_plan(war, civ_a, civ_b, now=None):
    """Negotiated bot-vs-bot peace terms, or None.

    Returns {"loser": civ, "winner": civ, "amount": gold,
    "lead": winner's war-score lead}.
    """
    now = now or utcnow()
    if not (_is_bot(civ_a) and _is_bot(civ_b)):
        return None
    if (war or {}).get("result") != "ongoing" \
            or (war or {}).get("war_type") == "civil":
        return None
    _points, battles = _war_points(war)
    points = _points
    a_id, b_id = str(civ_a["user_id"]), str(civ_b["user_id"])
    lead_a = points.get(a_id, 0) - points.get(b_id, 0)
    winner, loser = (civ_a, civ_b) if lead_a >= 0 else (civ_b, civ_a)
    lead = abs(lead_a)
    declared = parse_iso_utc(war.get("declared_at") or "")
    stale = declared is not None \
        and now - declared >= timedelta(hours=BOT_BOT_STALE_HOURS)
    eligible = (
        (battles >= BOT_BOT_BATTLES and lead >= BOT_BOT_LEAD)
        or (lead >= BOT_BOT_RUMP_LEAD and _provinces(loser) <= 2
            and battles >= MIN_BATTLES)
        or (stale and lead >= BOT_BOT_STALE_LEAD
            and battles >= MIN_BATTLES))
    if not eligible:
        return None
    return {"loser": loser, "winner": winner, "lead": lead,
            "amount": tribute_amount(lead, loser, winner)}


# ---- trade plan (pure) ----------------------------------------------------

def trade_offer_plan(bot_civ, player_civ, rng=None):
    """Fair-ish swap terms bot -> player, or None if nothing sensible.

    The bot offers its most abundant resource and asks for its
    scarcest one the player actually holds; the player is asked for
    85-100% of the offered units, so accepting is never a rip-off.
    """
    rng = rng or random
    if not _is_bot(bot_civ) or _is_bot(player_civ):
        return None
    bot_res = (bot_civ.get("resources") or {})
    player_res = (player_civ.get("resources") or {})
    offer_resource = max(RESOURCES,
                         key=lambda r: _int(bot_res.get(r)))
    bot_stock = _int(bot_res.get(offer_resource))
    lo, hi = TRADE_BASE[_tier(bot_civ)]
    offer_amount = int(rng.uniform(lo, hi))
    offer_amount = min(offer_amount, int(bot_stock * 0.20) // 10 * 10)
    if offer_amount < 50:
        return None
    candidates = [r for r in RESOURCES if r != offer_resource
                  and _int(player_res.get(r)) >= 100]
    if not candidates:
        return None
    request_resource = min(candidates,
                           key=lambda r: _int(bot_res.get(r)))
    request_amount = int(round(
        offer_amount * rng.uniform(0.85, 1.0) / 10.0)) * 10
    request_amount = min(request_amount,
                         int(_int(player_res.get(request_resource))
                             * 0.5) // 10 * 10)
    if request_amount < 50:
        return None
    return {"offer_resource": offer_resource,
            "offer_amount": offer_amount,
            "request_resource": request_resource,
            "request_amount": request_amount}


# ---- cooldown stamps -------------------------------------------------------

def _diplomacy(civ):
    return civ.setdefault("diplomacy", {})


def _stamp(civ, field, other_id, now):
    stamps = _diplomacy(civ).setdefault(field, {})
    stamps[str(other_id)] = iso_utc(now)


def _stamp_global(civ, field, now):
    _diplomacy(civ)[field] = iso_utc(now)


def _cooldown_ok(civ, field, other_id, now, hours):
    raw = ((_diplomacy(civ).get(field) or {}).get(str(other_id))
           if other_id is not None
           else _diplomacy(civ).get(field))
    last = parse_iso_utc(raw or "")
    return last is None or now - last >= timedelta(hours=hours)


# ---- truces -----------------------------------------------------------------

def truce_hours_for(civ_a, civ_b):
    return TRUCE_HOURS_BOT if (_is_bot(civ_a) or _is_bot(civ_b)) \
        else TRUCE_HOURS_PLAYER


def truce_until(civ, other_id, now=None):
    """Active truce expiry (datetime) this civ holds vs other, or None.

    Existing long truces are capped on load: never more than
    TRUCE_MAX_HOURS remaining from now."""
    now = now or utcnow()
    raw = ((civ or {}).get("truces") or {}).get(str(other_id))
    until = parse_iso_utc(raw or "")
    if until is None or until <= now:
        return None
    return min(until, now + timedelta(hours=TRUCE_MAX_HOURS))


def format_truce_remaining(until, now=None):
    """'5h 12m' / '42m' — never days."""
    now = now or utcnow()
    seconds = max(0, int((until - now).total_seconds()))
    hours, minutes = seconds // 3600, (seconds % 3600) // 60
    return f"{hours}h {minutes}m" if hours else f"{minutes}m"


def truce_active(civ_a, civ_b, now=None):
    """Expiry datetime if either side's doc records a live truce."""
    now = now or utcnow()
    a_id = str((civ_a or {}).get("user_id") or "")
    b_id = str((civ_b or {}).get("user_id") or "")
    return truce_until(civ_a, b_id, now) or truce_until(civ_b, a_id, now)


def stamp_truce(civ_a, civ_b, now=None, hours=None):
    """Mutate both civ dicts in memory; returns (until_iso, hours)."""
    now = now or utcnow()
    hours = hours or truce_hours_for(civ_a, civ_b)
    until = now + timedelta(hours=hours)
    for civ, other in ((civ_a, civ_b), (civ_b, civ_a)):
        truces = {k: v for k, v in (civ.get("truces") or {}).items()
                  if (parse_iso_utc(v or "") or now) > now}
        truces[str(other["user_id"])] = iso_utc(until)
        civ["truces"] = truces
    return iso_utc(until), hours


def _ceasefire_doc(a_id, b_id, now, hours):
    doc_id = re.sub(r"[^A-Za-z0-9_-]", "-",
                    f"truce-{a_id}-{b_id}-{int(now.timestamp())}")
    return doc_id, {
        "civ_a": str(a_id), "civ_b": str(b_id),
        "created_at": iso_utc(now),
        "expires_at": iso_utc(now + timedelta(hours=hours)),
        "kind": "truce",
    }


def record_truce(db, a_id, b_id, now=None, hours=None, civs=None,
                 touch=None, sink=None):
    """Persist a truce between two civs; returns (until_iso, hours).

    ``civs`` ({uid: civ dict}) + ``touch`` mutate in-memory docs the
    caller is about to batch-write (bot tick); otherwise the civ
    docs are updated directly. ``sink`` collects the ceasefire doc
    for the caller's batch instead of writing it now. The ceasefire
    doc is what the existing hostile guard already honours; the
    ``truces`` stamps are what the bot tick and the truce message
    read.
    """
    now = now or utcnow()
    a_id, b_id = str(a_id), str(b_id)
    if civs is None:
        civs = {uid: dict(db.get_civilization(uid) or {},
                          user_id=uid) for uid in (a_id, b_id)}
        direct = True
    else:
        direct = False
    until_iso, hours = stamp_truce(civs[a_id], civs[b_id], now, hours)
    if direct:
        for uid in (a_id, b_id):
            db.client.collection("civilizations").document(uid).update(
                {"truces": civs[uid]["truces"]})
        try:
            db.invalidate_bulk_cache("civilizations")
        except Exception:
            pass
    elif touch is not None:
        touch(civs[a_id])
        touch(civs[b_id])
    doc_id, data = _ceasefire_doc(a_id, b_id, now, hours)
    if sink is not None:
        sink.append(("ceasefires", doc_id, data))
    else:
        try:
            if not db.get_active_ceasefire(a_id, b_id):
                db.client.collection("ceasefires").document(
                    doc_id).set(data)
        except Exception:
            logger.exception("truce ceasefire doc failed %s/%s",
                             a_id, b_id)
    return until_iso, hours


# ---- accepting a bot peace offer (diplomacy.py delegates here) -------------

def accept_bot_peace_offer(db, offer_id, receiver_id, now=None):
    """Transactional accept (war_score) + truce. Result dict."""
    from bot import war_score
    now = now or utcnow()
    offer_doc = db.client.collection("peace_offers").document(
        str(offer_id)).get()
    offer = offer_doc.to_dict() or {} if offer_doc.exists else {}
    # Capture any pact war BEFORE accepting ends the principal
    # war (afterwards it lazily reads as ended).
    _aw_doc = None
    if offer.get("offerer_id"):
        try:
            from bot import alliance_wars as _aw
            found = _aw.relation(
                db, offer["offerer_id"], receiver_id)
            _aw_doc = found[0] if found else None
        except Exception:
            logger.exception("alliance war pre-peace check failed")
    result = war_score.accept_peace_offer(db, offer_id, receiver_id)
    if result.get("status") == "accepted" and offer.get("offerer_id"):
        try:
            until_iso, hours = record_truce(
                db, offer["offerer_id"], receiver_id, now=now)
            result["truce_until"] = until_iso
            result["truce_hours"] = hours
        except Exception:
            logger.exception("truce record after bot peace failed")
        # Pact war peace (however it was offered): every member
        # pair was at war, so every pair gets the truce and the
        # alliance war ends — not just the leaders.
        try:
            from bot import alliance_wars as _aw
            aw = _aw_doc
            if aw is not None:
                result["truced_pairs"] = _aw.truce_all_pairs(
                    db, aw, now=now)
                db.client.collection(_aw.COLLECTION).document(
                    str(aw["war_id"])).update(
                        {"status": "ended",
                         "ended_at": _aw._now_iso()})
        except Exception:
            logger.exception("alliance peace truce-all failed")
    return result


def decline_bot_peace_offer(db, offer_id, receiver_id, now=None):
    """Decline + refresh the bot's per-pair offer cooldown."""
    from bot import war_score
    now = now or utcnow()
    offer_doc = db.client.collection("peace_offers").document(
        str(offer_id)).get()
    offer = offer_doc.to_dict() or {} if offer_doc.exists else {}
    result = war_score.decline_peace_offer(db, offer_id, receiver_id)
    offerer_id = offer.get("offerer_id")
    if result.get("status") == "declined" and offerer_id:
        try:
            civ = db.get_civilization(str(offerer_id)) or {}
            if _is_bot(civ):
                civ["user_id"] = str(offerer_id)
                _stamp(civ, "peace_offer_at", receiver_id, now)
                db.client.collection("civilizations").document(
                    str(offerer_id)).update(
                    {"diplomacy": civ["diplomacy"]})
                db.invalidate_bulk_cache("civilizations")
        except Exception:
            logger.exception("bot peace decline cooldown stamp failed")
    return result


# ---- offer creation ---------------------------------------------------------

def _slug_id(text):
    return re.sub(r"[^a-z0-9]+", "-", str(text).lower()).strip("-")


def _pending_pairs(db, collection, a_field, b_field, now=None):
    now = now or utcnow()
    pairs = set()
    ids = set()
    for doc in db.client.collection(collection).stream():
        data = doc.to_dict() or {}
        if collection == "peace_offers" \
                and data.get("status") != "pending":
            continue
        # Expired-but-unanswered docs must not block new offers
        # forever (nothing sweeps them until someone answers).
        expires = parse_iso_utc(
            data.get("expires_at") or data.get("expires") or "")
        if expires is None and collection == "peace_offers":
            offered = parse_iso_utc(data.get("offered_at") or "")
            expires = offered + timedelta(hours=PEACE_OFFER_TTL_HOURS) \
                if offered else None
        if expires is not None and expires <= now:
            continue
        ids.add(doc.id)
        pairs.add(frozenset((str(data.get(a_field)),
                             str(data.get(b_field)))))
    return pairs, ids


def _create_peace_offer_doc(bot_civ, player_civ, war, plan, now):
    bot_id, player_id = str(bot_civ["user_id"]), str(player_civ["user_id"])
    amount = plan["amount"]
    surrender = plan["kind"] == "surrender"
    # war_depth kind semantics (bot/war_score.py): "offer" = offerer
    # pays, "tribute" = receiver pays, "white" = nobody pays.
    kind = "white" if amount <= 0 else "offer" if surrender else "tribute"
    offer_id = (f"botpeace-{_slug_id(bot_id)}-{_slug_id(player_id)}"
                f"-{int(now.timestamp())}")
    data = {
        "offerer_id": bot_id,
        "receiver_id": player_id,
        "status": "pending",
        "type": "peace",
        "terms": {
            # Receiver-pays only, matching diplomacy acceptpeace;
            # a surrendering bot's tribute rides tribute_from_offerer
            # so no legacy path can reverse it.
            "gold": amount if kind == "tribute" else 0,
            "food": 0, "wood": 0, "stone": 0,
            "annex_territories": [], "ceasefire_hours": 0,
            "tribute_from_offerer": amount if kind == "offer" else 0,
        },
        "war_depth": {
            "kind": kind, "amount": amount,
            "payer_id": (bot_id if kind == "offer"
                         else player_id if kind == "tribute" else None),
            "payee_id": (player_id if kind == "offer"
                         else bot_id if kind == "tribute" else None),
            "war_id": war.get("id"),
        },
        "bot_diplomacy": {
            "kind": plan["kind"], "lead": plan["lead"],
            "war_name": war.get("war_name"),
            "truce_hours": TRUCE_HOURS_BOT,
        },
        "offered_at": iso_utc(now),
        "responded_at": None,
        "expires_at": iso_utc(
            now + timedelta(hours=PEACE_OFFER_TTL_HOURS)),
    }
    return offer_id, data


# ---- the tick pass ------------------------------------------------------------

def diplomacy_pass(db, *, bots, by_id, ongoing, war_pairs, ally_map,
                   due, by_province, rng, now, touch, dirty_wars,
                   events, sink):
    """One diplomacy pass inside bot_countries.tick.

    Mutates civ/war dicts in place (caller batch-writes them via
    ``touch``/``dirty_wars``) and appends new offer/ceasefire docs
    to ``sink`` as (collection, id, data). Appends human-readable
    events. Returns the number of diplomatic actions taken.
    """
    from bot import bot_countries as bc
    actions = 0
    due_bots = [b for b in bots if str(b["user_id"]) in due
                and (b.get("owned_territories") or [])]
    rng.shuffle(due_bots)
    due_ids = {str(b["user_id"]) for b in due_bots}

    # --- bot-vs-bot negotiated peace (max one per pass) ------------
    bot_bot_done = False
    for war in list(ongoing):
        if bot_bot_done:
            break
        if war.get("result") != "ongoing" \
                or war.get("war_type") == "civil":
            continue
        a_id, b_id = str(war.get("attacker_id")), str(war.get("defender_id"))
        civ_a, civ_b = by_id.get(a_id), by_id.get(b_id)
        if not civ_a or not civ_b \
                or not (_is_bot(civ_a) and _is_bot(civ_b)):
            continue
        if a_id not in due_ids and b_id not in due_ids:
            continue
        plan = bot_bot_peace_plan(war, civ_a, civ_b, now)
        if plan is None:
            continue
        last = parse_iso_utc(
            war.get("diplomacy_last_negotiation_at") or "")
        if last is not None and now - last < timedelta(
                hours=BOT_BOT_NEGOTIATION_COOLDOWN_H):
            continue
        war["diplomacy_last_negotiation_at"] = iso_utc(now)
        dirty_wars[war["id"]] = war
        if rng.random() >= BOT_BOT_PEACE_CHANCE:
            continue
        loser, winner = plan["loser"], plan["winner"]
        amount = min(plan["amount"], _gold(loser))
        if amount > 0:
            loser_res = loser.setdefault("resources", {})
            winner_res = winner.setdefault("resources", {})
            loser_res["gold"] = _gold(loser) - amount
            winner_res["gold"] = _gold(winner) + amount
        war["result"] = "peace"
        war["ended_at"] = iso_utc(now)
        war["peace_kind"] = "negotiated_bot"
        war["negotiated_peace"] = {
            "loser_id": str(loser["user_id"]),
            "winner_id": str(winner["user_id"]),
            "tribute": amount, "lead": plan["lead"],
            "at": iso_utc(now), "truce_hours": TRUCE_HOURS_BOT,
        }
        dirty_wars[war["id"]] = war
        war_pairs.discard(frozenset((a_id, b_id)))
        record_truce(db, a_id, b_id, now=now,
                     civs={a_id: civ_a, b_id: civ_b},
                     touch=touch, sink=sink)
        touch(loser)
        touch(winner)
        tribute_text = (f"pays **{amount:,} gold** tribute to"
                        if amount > 0 else "makes white peace with")
        bot_bot_done = True
        events.append(
            f"🕊️ {_label(loser)} sued for peace in "
            f"{war.get('war_name') or 'the war'} and {tribute_text} "
            f"{_label(winner)}. {TRUCE_HOURS_BOT}h truce.")
        actions += 1

    # --- bot -> player peace negotiation (max one per pass) --------
    peace_candidates = []
    for bot in due_bots:
        bot_id = str(bot["user_id"])
        for war in ongoing:
            if war.get("result") != "ongoing":
                continue
            a_id, b_id = (str(war.get("attacker_id")),
                          str(war.get("defender_id")))
            if bot_id not in (a_id, b_id):
                continue
            opp = by_id.get(b_id if bot_id == a_id else a_id)
            if not opp or _is_bot(opp):
                continue
            plan = peace_offer_plan(bot, opp, war)
            if plan is None:
                continue
            if not _cooldown_ok(bot, "peace_offer_at", opp["user_id"],
                                now, PEACE_PAIR_COOLDOWN_H):
                continue
            if not _cooldown_ok(opp, "last_bot_peace_offer_at", None,
                                now, PEACE_PLAYER_COOLDOWN_H):
                continue
            peace_candidates.append((bot, opp, war, plan))
    rng.shuffle(peace_candidates)
    pending_peace = None
    for bot, opp, war, plan in peace_candidates:
        if rng.random() >= plan["chance"]:
            continue
        if pending_peace is None:
            try:
                pending_peace, _ids = _pending_pairs(
                    db, "peace_offers", "offerer_id", "receiver_id", now)
            except Exception:
                logger.exception("bot diplomacy peace scan failed")
                break
        pending = pending_peace
        pair = frozenset((str(bot["user_id"]), str(opp["user_id"])))
        if pair in pending:
            continue
        offer_id, data = _create_peace_offer_doc(bot, opp, war, plan, now)
        sink.append(("peace_offers", offer_id, data))
        _stamp(bot, "peace_offer_at", opp["user_id"], now)
        _stamp_global(opp, "last_bot_peace_offer_at", now)
        touch(bot)
        touch(opp)
        points, _battles = _war_points(war)
        score_text = (f"{points.get(str(bot['user_id']), 0)}–"
                      f"{points.get(str(opp['user_id']), 0)}")
        war_name = war.get("war_name") or "the war"
        if plan["kind"] == "surrender":
            tribute_text = (f" plus **{plan['amount']:,} gold** tribute"
                            if plan["amount"] > 0 else "")
            events.append(
                f"🕊️ {bc.bot_label(bot)} is losing {war_name} "
                f"({score_text}) and offers peace{tribute_text} to "
                f"<@{opp['user_id']}> — accept with "
                f"`.acceptpeace {offer_id}` (expires in "
                f"{PEACE_OFFER_TTL_HOURS}h, then a "
                f"{TRUCE_HOURS_BOT}h truce), or reject it and keep "
                f"conquering.")
        else:
            events.append(
                f"📜 {bc.bot_label(bot)} is winning {war_name} "
                f"({score_text}) and demands **{plan['amount']:,} "
                f"gold** tribute for peace from <@{opp['user_id']}> "
                f"— `.acceptpeace {offer_id}` to pay and end the war "
                f"({TRUCE_HOURS_BOT}h truce), or reject it and fight "
                f"on. Expires in {PEACE_OFFER_TTL_HOURS}h.")
        actions += 1
        break  # one bot peace offer per pass, however many are due

    # --- bot -> player trade offers (max one per pass) -------------
    trade_candidates = []
    for bot in due_bots:
        bot_id = str(bot["user_id"])
        if rng.random() >= TRADE_CHANCE[_tier(bot)]:
            continue
        neighbours = bc._neighbours_of(bot, by_province)
        targets = [c for c in neighbours.values() if not _is_bot(c)]
        # Allies who aren't neighbours can trade too.
        for ally_id in ally_map.get(bot_id, ()):
            ally = by_id.get(ally_id)
            if ally and not _is_bot(ally) and ally not in targets:
                targets.append(ally)
        rng.shuffle(targets)
        for player in targets:
            player_id = str(player["user_id"])
            if frozenset((bot_id, player_id)) in war_pairs:
                continue
            from bot import trade_routes as _tr
            if _tr.embargo_between(bot, player):
                continue  # embargo blocks trade offers too
            if str(bot.get("grudge_target") or "") == player_id:
                continue
            if not (player.get("owned_territories") or []):
                continue
            last_active = parse_iso_utc(player.get("last_active") or "")
            if last_active is not None and now - last_active \
                    > timedelta(days=14):
                continue  # don't pitch trades to abandoned civs
            if not _cooldown_ok(bot, "trade_offer_at", player_id,
                                now, TRADE_PAIR_COOLDOWN_H):
                continue
            if not _cooldown_ok(player, "last_bot_trade_offer_at", None,
                                now, TRADE_PLAYER_COOLDOWN_H):
                continue
            plan = trade_offer_plan(bot, player, rng)
            if plan is None:
                continue
            trade_candidates.append((bot, player, plan))
            break
    rng.shuffle(trade_candidates)
    pending_trade = None
    for bot, player, plan in trade_candidates:
        if pending_trade is None:
            try:
                pending_trade = _pending_pairs(
                    db, "trade_proposals", "proposer_id", "target_id",
                    now)
            except Exception:
                logger.exception("bot diplomacy trade scan failed")
                break
        pending, trade_ids = pending_trade
        pair = frozenset((str(bot["user_id"]),
                          str(player["user_id"])))
        # Never stack a second bot trade on a player who still has
        # one pending (from any bot), and never duplicate a pair.
        bot_pending_to_player = any(
            str(player["user_id"]) in p
            and any(str(x).startswith("bot:") for x in p)
            for p in pending)
        if pair in pending or bot_pending_to_player:
            continue
        trade_id = str(rng.randint(100000, 999999))
        while trade_id in trade_ids:
            trade_id = str(rng.randint(100000, 999999))
        sink.append(("trade_proposals", trade_id, {
            "proposer_id": str(bot["user_id"]),
            "target_id": str(player["user_id"]),
            **plan,
            "expires": iso_utc(
                now + timedelta(hours=TRADE_OFFER_TTL_HOURS)),
            "created_at": iso_utc(now),
            "bot_diplomacy": True,
        }))
        _stamp(bot, "trade_offer_at", player["user_id"], now)
        _stamp_global(player, "last_bot_trade_offer_at", now)
        touch(bot)
        touch(player)
        events.append(
            f"💰 {bc.bot_label(bot)} offers <@{player['user_id']}> a "
            f"trade: **{plan['offer_amount']:,} "
            f"{plan['offer_resource']}** ⇄ "
            f"**{plan['request_amount']:,} "
            f"{plan['request_resource']}** — `.accepttrade "
            f"{trade_id}` (expires in {TRADE_OFFER_TTL_HOURS}h).")
        actions += 1
        break  # one bot trade offer per pass

    return actions
