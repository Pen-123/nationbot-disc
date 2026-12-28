"""Trade routes + embargoes: standing caravans between nations.

A route is a bilateral deal both sides profit from: once accepted,
BOTH nations earn gold every day (paid hourly, prorated, from the
bot tick) scaled by how big both economies are and how far the
caravans travel.  Routes are safe passage — the income is
guaranteed while the route stands — but war or an embargo between
the partners breaks the route on the next tick, and either side
can break it manually (``.traderoute break <nation>``).

Storage: mirrored entries on BOTH civ docs (``civ["trade_routes"]``,
``civ["embargoes"]``, ``civ["trade_route_cooldowns"]``) — no new
collection, so ``Database.full_reset`` / the Turso known-collections
registry need no change (routes die with the civ docs), and the bot
tick pays out from the civs it already loaded (zero extra reads).
Each mirror carries its own fractional ``carry`` so hourly prorated
payouts never lose gold to rounding.

Balance / anti-farm:
  * gold/day each = clamp(round((30 + 18*sqrt(effA*effB))
    * (1 + 0.08*min(hops, 8))), 25, 600), eff = diminishing
    effective provinces (same curve as bot income).  A 3-province
    starter trading with a 3-province neighbour: ~91/day each.
    A 41-province empire trading with a 5-province player: ~205.
  * Max 5 active routes per nation, max 3 pending proposals sent,
    proposals expire in 48h, proposing costs 150 gold (caravans).
  * Diminishing returns per nation: its 1st/2nd/3rd/4th/5th route
    pays x1.0 / x0.75 / x0.55 / x0.4 / x0.3 (ranked by accept time).
  * Reject = 12h pair cooldown; any break (war/embargo/manual)
    = 24h pair cooldown.  No routes inside one union (shared
    economy), at war, or under an embargo either way.
  * Payout settles at most hourly, prorated, with at most 24h of
    catch-up after downtime — no offline gold fountain.
  * Embargo: 250 gold to impose + 20 gold/day upkeep (lapsing if
    unpaid), max 5; breaks routes and blocks new routes AND
    one-off ``.trade`` deals with the target both ways.  The cost
    is the point: embargoing hurts the embargoer too.

Bots: accept fair routes instantly (tier chance, better when
allied/neighbouring, never at war/embargo/grudge), occasionally
propose routes of their own in the tick (max one bot proposal per
pass), and embargo war enemies.  All bot behaviour rides
``bot_countries.tick`` -> :func:`tick_pass`.
"""
import logging
import math
import random
import secrets
from datetime import timedelta

from bot import adjacency
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

MAX_ACTIVE_ROUTES = 5
MAX_PENDING_SENT = 3
MAX_EMBARGOES = 5
PROPOSE_COST = 150
EMBARGO_COST = 250
EMBARGO_UPKEEP_PER_DAY = 20
PROPOSAL_TTL_HOURS = 48
REJECT_COOLDOWN_HOURS = 12
BREAK_COOLDOWN_HOURS = 24
GOLD_PER_DAY_MIN = 25
GOLD_PER_DAY_MAX = 600
SETTLE_INTERVAL_HOURS = 1
MAX_CATCHUP_HOURS = 24
# Per-nation diminishing multiplier by route rank (1st..5th).
ROUTE_MULTIPLIERS = (1.0, 0.75, 0.55, 0.4, 0.3)
# Bot instant-accept base chance by tier (fair route, no grudge).
BOT_ACCEPT_CHANCE = {"easy": 0.85, "medium": 0.65, "hard": 0.45}
BOT_PROPOSE_CHANCE = 0.03     # per due bot per tick pass
BOT_EMBARGO_CHANCE = 0.25     # per due bot at war, per pass


# ------------------------------------------------------------------ utils
def _uid(civ_or_id):
    if isinstance(civ_or_id, dict):
        return str(civ_or_id.get("user_id") or "")
    return str(civ_or_id or "")


def _gold(civ):
    return int(((civ or {}).get("resources") or {}).get("gold", 0) or 0)


def _provinces(civ):
    return list((civ or {}).get("owned_territories") or [])


def _is_bot(civ):
    return bool((civ or {}).get("is_bot"))


def _tier(civ):
    tier = str((civ or {}).get("bot_tier") or "medium").lower()
    return tier if tier in BOT_ACCEPT_CHANCE else "medium"


def routes_of(civ):
    return [r for r in ((civ or {}).get("trade_routes") or [])
            if isinstance(r, dict) and r.get("id")]


def active_routes(civ):
    return [r for r in routes_of(civ) if r.get("status") == "active"]


def pending_incoming(civ, now=None):
    now = now or utcnow()
    return [r for r in routes_of(civ)
            if r.get("status") == "pending"
            and str(r.get("proposer_id")) != _uid(civ)
            and not _expired(r, now)]


def pending_outgoing(civ, now=None):
    now = now or utcnow()
    return [r for r in routes_of(civ)
            if r.get("status") == "pending"
            and str(r.get("proposer_id")) == _uid(civ)
            and not _expired(r, now)]


def _expired(route, now):
    exp = parse_iso_utc(route.get("expires_at") or "")
    return exp is not None and exp <= now


def route_with(civ, partner_id):
    for route in routes_of(civ):
        if str(route.get("partner_id")) == str(partner_id):
            return route
    return None


def embargoes_of(civ):
    """{target_id: {since, last_upkeep_at}}.

    Stored as a LIST of {target_id, ...} dicts, not a dict: civ
    updates merge nested dicts on some backends, which would make
    lifting/lapsing an embargo (deleting a key) silently not
    stick.  Lists replace wholesale everywhere."""
    raw = (civ or {}).get("embargoes") or []
    if isinstance(raw, dict):  # tolerate dict form
        return {str(k): (v or {}) for k, v in raw.items()}
    out = {}
    for entry in raw:
        if isinstance(entry, dict) and entry.get("target_id"):
            out[str(entry["target_id"])] = {
                k: v for k, v in entry.items() if k != "target_id"}
        elif entry:
            out[str(entry)] = {}
    return out


def _embargo_list(embargoes):
    return [dict(info, target_id=target_id)
            for target_id, info in embargoes.items()]


def embargoed(civ, target_id):
    return str(target_id) in embargoes_of(civ)


def embargo_between(civ_a, civ_b):
    return (embargoed(civ_a, _uid(civ_b))
            or embargoed(civ_b, _uid(civ_a)))


def _same_union(civ_a, civ_b):
    members_a = {str(m) for m in
                 ((civ_a or {}).get("union") or {}).get("members") or []}
    members_b = {str(m) for m in
                 ((civ_b or {}).get("union") or {}).get("members") or []}
    return len(members_a) >= 2 and bool(members_a & members_b)


def cooldown_until(civ, partner_id):
    raw = ((civ or {}).get("trade_route_cooldowns") or {}).get(
        str(partner_id))
    return parse_iso_utc(raw or "")


def at_war(db, a_id, b_id):
    """Ongoing war between the pair (principal or coalition)."""
    try:
        for war in db.get_wars(status="ongoing", resolve_names=False):
            pair = {str(war.get("attacker_id")),
                    str(war.get("defender_id"))}
            if pair == {str(a_id), str(b_id)}:
                return True
    except Exception:
        logger.exception("trade route war check failed")
    try:
        from bot import coalition as _coal
        return _coal.war_between(db, str(a_id), str(b_id)) is not None
    except Exception:
        logger.exception("trade route coalition war check failed")
        return False


# ------------------------------------------------------------------ pricing
def _effective_provinces(n_prov):
    # Same diminishing curve as bot_countries.effective_provinces
    # (duplicated to avoid a circular import; keep in sync).
    if n_prov <= 4:
        return float(n_prov)
    if n_prov <= 15:
        return 4 + (n_prov - 4) * 0.6
    return 4 + 11 * 0.6 + (n_prov - 15) * 0.25


def route_hops(civ_a, civ_b):
    """Province hops between the two nations' land (1 = bordering).
    None when no path exists (treated as far/exotic)."""
    return adjacency.hops(_provinces(civ_a), _provinces(civ_b),
                          max_hops=12)


def gold_per_day(civ_a, civ_b):
    """Gold/day EACH side earns from a route between the two civs
    (before per-nation diminishing returns)."""
    eff_a = _effective_provinces(len(_provinces(civ_a)))
    eff_b = _effective_provinces(len(_provinces(civ_b)))
    hops = route_hops(civ_a, civ_b)
    distance = 1 + 0.08 * min(hops if hops is not None else 8, 8)
    raw = (30 + 18 * math.sqrt(max(eff_a, 0) * max(eff_b, 0))) * distance
    return max(GOLD_PER_DAY_MIN,
               min(GOLD_PER_DAY_MAX, int(round(raw))))


def route_rank(civ, route):
    """0-based rank of an active route among the civ's active
    routes (oldest first) — drives diminishing returns."""
    ordered = sorted(
        active_routes(civ),
        key=lambda r: (str(r.get("accepted_at") or ""),
                       str(r.get("id"))))
    for index, entry in enumerate(ordered):
        if entry.get("id") == route.get("id"):
            return index
    return len(ordered)


def route_multiplier(civ, route):
    rank = min(route_rank(civ, route), len(ROUTE_MULTIPLIERS) - 1)
    return ROUTE_MULTIPLIERS[rank]


def daily_income(civ, partner_civ, route):
    """What `civ` earns per day from this route right now."""
    return int(round(gold_per_day(civ, partner_civ)
                     * route_multiplier(civ, route)))


# ------------------------------------------------------------------ guards
def proposal_error(civ_a, civ_b, *, war=False, now=None):
    """Why a route between the pair can't be proposed, or None.
    `civ_a` is the proposer."""
    now = now or utcnow()
    a_id, b_id = _uid(civ_a), _uid(civ_b)
    if not civ_a or not civ_b:
        return "One of you no longer has a civilization."
    if a_id == b_id:
        return "You can't open a trade route with yourself."
    if not _provinces(civ_a) or not _provinces(civ_b):
        return ("Both nations need at least one province — "
                "caravans need somewhere to go.")
    if _same_union(civ_a, civ_b):
        return ("You're in the same union — you already share one "
                "economy, so a trade route would just pay yourselves.")
    if war:
        return "You're at war — caravans don't cross a front line."
    if embargo_between(civ_a, civ_b):
        return ("An embargo blocks trade between you "
                "(`.embargo <nation>` lifts yours).")
    existing = route_with(civ_a, b_id)
    if existing and not _expired(existing, now):
        if existing.get("status") == "active":
            return "You already have an active trade route with them."
        return ("A route proposal between you two is already "
                "pending (`.acceptroute` / `.rejectroute`).")
    if len(active_routes(civ_a)) >= MAX_ACTIVE_ROUTES:
        return (f"You already run {MAX_ACTIVE_ROUTES} active routes "
                f"(the max) — break one first "
                f"(`.traderoute break <nation>`).")
    if len(active_routes(civ_b)) >= MAX_ACTIVE_ROUTES:
        return (f"They already run {MAX_ACTIVE_ROUTES} active "
                f"routes (the max).")
    if len(pending_outgoing(civ_a, now)) >= MAX_PENDING_SENT:
        return (f"You already have {MAX_PENDING_SENT} route "
                f"proposals waiting for an answer.")
    until = cooldown_until(civ_a, b_id) or cooldown_until(civ_b, a_id)
    if until is not None and until > now:
        hours = max(1, int((until - now).total_seconds() // 3600) + 1)
        return (f"Trade with them is cooling down for ~{hours}h "
                f"(recent rejection/break).")
    if _gold(civ_a) < PROPOSE_COST:
        return (f"Outfitting caravans costs {PROPOSE_COST} gold — "
                f"you have {_gold(civ_a):,}.")
    return None


def bot_accept_chance(bot_civ, proposer_civ, *, allied=False,
                      neighbouring=False):
    """P(bot accepts a fair route proposal). 0 = never."""
    if embargo_between(bot_civ, proposer_civ):
        return 0.0
    if str(bot_civ.get("grudge_target") or "") == _uid(proposer_civ):
        return 0.0
    if len(active_routes(bot_civ)) >= MAX_ACTIVE_ROUTES:
        return 0.0
    chance = BOT_ACCEPT_CHANCE[_tier(bot_civ)]
    if allied:
        chance += 0.15
    if neighbouring:
        chance += 0.10
    # A tiny proposer is still worth it (income is mutual), but a
    # HARD empire doesn't bother with a 1-province caravan stop.
    if _tier(bot_civ) == "hard" and len(_provinces(proposer_civ)) < 2:
        chance -= 0.25
    return max(0.0, min(0.97, chance))


# ------------------------------------------------------------- persistence
def _write_civ(db, civ, **fields):
    db.update_civilization(_uid(civ), fields)


def _mirror(route, partner_civ):
    entry = dict(route)
    entry["partner_id"] = _uid(partner_civ)
    entry["partner_name"] = partner_civ.get("name") or "Unknown"
    entry["carry"] = 0.0
    return entry


def _stamp_cooldown(civ, partner_id, now, hours):
    cooldowns = dict(civ.get("trade_route_cooldowns") or {})
    cooldowns[str(partner_id)] = iso_utc(now + timedelta(hours=hours))
    civ["trade_route_cooldowns"] = cooldowns
    return cooldowns


def _remove_route_in_place(civ, route_id):
    civ["trade_routes"] = [r for r in routes_of(civ)
                           if r.get("id") != route_id]


def propose(db, proposer_id, target_id, *, now=None, rng=None,
            allied=False, neighbouring=False):
    """Propose a route. Bot targets decide instantly.

    Returns (status, message, route) with status one of
    "pending" / "accepted" / "rejected" / "error"."""
    now = now or utcnow()
    rng = rng or random
    proposer = db.get_civilization(str(proposer_id))
    target = db.get_civilization(str(target_id))
    if not proposer or not target:
        return "error", "❌ One of you no longer has a civilization.", None
    proposer["user_id"] = str(proposer_id)
    target["user_id"] = str(target_id)
    error = proposal_error(
        proposer, target,
        war=at_war(db, proposer_id, target_id), now=now)
    if error:
        return "error", f"❌ {error}", None
    per_day = gold_per_day(proposer, target)
    route = {
        "id": "route-" + secrets.token_hex(3),
        "proposer_id": str(proposer_id),
        "status": "pending",
        "created_at": iso_utc(now),
        "expires_at": iso_utc(now + timedelta(hours=PROPOSAL_TTL_HOURS)),
        "accepted_at": None,
        "last_paid_at": None,
        "gold_per_day": per_day,
    }
    # Caravan setup cost, sunk either way (anti-spam).
    resources = dict(proposer.get("resources") or {})
    resources["gold"] = _gold(proposer) - PROPOSE_COST
    proposer["resources"] = resources

    if _is_bot(target):
        chance = bot_accept_chance(
            target, proposer, allied=allied,
            neighbouring=neighbouring)
        if rng.random() < chance:
            route["status"] = "active"
            route["accepted_at"] = iso_utc(now)
            route["last_paid_at"] = iso_utc(now)
            proposer["trade_routes"] = routes_of(proposer) + [
                _mirror(route, target)]
            target["trade_routes"] = routes_of(target) + [
                _mirror(route, proposer)]
            _write_civ(db, proposer, resources=resources,
                       trade_routes=proposer["trade_routes"])
            _write_civ(db, target,
                       trade_routes=target["trade_routes"])
            return ("accepted",
                    f"🤝 **Trade route open** with "
                    f"**{target.get('name')}**! Caravans roll both "
                    f"ways: ~**{per_day} gold/day each** (before "
                    f"diminishing returns), paid hourly. War or an "
                    f"embargo breaks it. `.traderoutes` lists yours.",
                    route)
        _stamp_cooldown(proposer, target_id, now,
                        REJECT_COOLDOWN_HOURS)
        _write_civ(db, proposer, resources=resources,
                   trade_route_cooldowns=proposer[
                       "trade_route_cooldowns"])
        return ("rejected",
                f"🚫 **{target.get('name')}** declined the trade "
                f"route (the {PROPOSE_COST} gold caravan setup is "
                f"spent; try again in {REJECT_COOLDOWN_HOURS}h, or "
                f"ally up first — allies say yes more).",
                route)

    proposer["trade_routes"] = routes_of(proposer) + [
        _mirror(route, target)]
    target["trade_routes"] = routes_of(target) + [
        _mirror(route, proposer)]
    _write_civ(db, proposer, resources=resources,
               trade_routes=proposer["trade_routes"])
    _write_civ(db, target, trade_routes=target["trade_routes"])
    return ("pending",
            f"🐪 **Trade route proposed** to **{target.get('name')}** "
            f"— ~**{per_day} gold/day each** if they accept "
            f"(`.acceptroute {route['id']}`, expires in "
            f"{PROPOSAL_TTL_HOURS}h). Setup cost {PROPOSE_COST} gold "
            f"paid.",
            route)


def _find_pending(civ, selector, now):
    """Pending incoming route by id / id-prefix / partner name,
    or the only one when selector is empty. (route, error)"""
    pending = pending_incoming(civ, now)
    if selector:
        wanted = str(selector).strip().lower()
        for route in pending:
            if (str(route.get("id")).lower() == wanted
                    or str(route.get("partner_name") or "").lower()
                    == wanted):
                return route, None
        for route in pending:
            if str(route.get("id")).lower().startswith(wanted):
                return route, None
        return None, ("That route proposal isn't waiting for you "
                      "(expired or already answered).")
    if not pending:
        return None, ("You have no pending trade-route proposal. "
                      "Propose one: `.traderoute <nation>`.")
    if len(pending) > 1:
        lines = "\n".join(
            f"• `{r['id']}` — from **{r.get('partner_name')}** "
            f"(~{r.get('gold_per_day', '?')} gold/day each)"
            for r in pending)
        return None, (f"You have {len(pending)} pending route "
                      f"proposals:\n{lines}\nAnswer with "
                      f"`.acceptroute <id>` / `.rejectroute <id>`.")
    return pending[0], None


def decide(db, user_id, selector=None, *, accept=True, now=None):
    """Accept/reject a pending incoming route. (ok, message)"""
    now = now or utcnow()
    civ = db.get_civilization(str(user_id))
    if not civ:
        return False, "❌ You need a civilization first (`.start <name>`)."
    civ["user_id"] = str(user_id)
    route, error = _find_pending(civ, selector, now)
    if route is None:
        return False, f"❌ {error}"
    partner_id = str(route.get("partner_id"))
    partner = db.get_civilization(partner_id)
    if not partner:
        _remove_route_in_place(civ, route["id"])
        _write_civ(db, civ, trade_routes=civ["trade_routes"])
        return False, "❌ That nation no longer exists — proposal void."
    partner["user_id"] = partner_id
    if not accept:
        _remove_route_in_place(civ, route["id"])
        _remove_route_in_place(partner, route["id"])
        _stamp_cooldown(partner, user_id, now, REJECT_COOLDOWN_HOURS)
        _write_civ(db, civ, trade_routes=civ["trade_routes"])
        _write_civ(db, partner, trade_routes=partner["trade_routes"],
                   trade_route_cooldowns=partner[
                       "trade_route_cooldowns"])
        return True, (f"🚫 Trade route from **{partner.get('name')}** "
                      f"declined. Nothing else moved.")
    # Re-check the world at accept time (war/embargo/caps may have
    # changed since the proposal).
    if at_war(db, user_id, partner_id):
        return False, "❌ You're at war with them now — no caravans."
    if embargo_between(civ, partner):
        return False, "❌ An embargo blocks trade between you now."
    if not _provinces(civ) or not _provinces(partner):
        return False, "❌ Both nations need a province for caravans."
    if len(active_routes(civ)) >= MAX_ACTIVE_ROUTES:
        return (False, f"❌ You already run {MAX_ACTIVE_ROUTES} "
                       f"active routes (the max).")
    if len(active_routes(partner)) >= MAX_ACTIVE_ROUTES:
        return (False, f"❌ They already run {MAX_ACTIVE_ROUTES} "
                       f"active routes (the max).")
    per_day = gold_per_day(civ, partner)
    for owner in (civ, partner):
        for entry in routes_of(owner):
            if entry.get("id") == route["id"]:
                entry["status"] = "active"
                entry["accepted_at"] = iso_utc(now)
                entry["last_paid_at"] = iso_utc(now)
                entry["gold_per_day"] = per_day
        owner["trade_routes"] = routes_of(owner)
    _write_civ(db, civ, trade_routes=civ["trade_routes"])
    _write_civ(db, partner, trade_routes=partner["trade_routes"])
    return True, (f"🤝 **Trade route open** with "
                  f"**{partner.get('name')}**! ~**{per_day} gold/day "
                  f"each** (before diminishing returns), paid hourly. "
                  f"War or an embargo breaks it.")


def break_route(db, user_id, partner_id, *, reason="broken",
                now=None):
    """Manually break/cancel the route with a partner. (ok, msg)"""
    now = now or utcnow()
    civ = db.get_civilization(str(user_id))
    partner = db.get_civilization(str(partner_id))
    if not civ or not partner:
        return False, "❌ One of you no longer has a civilization."
    civ["user_id"] = str(user_id)
    partner["user_id"] = str(partner_id)
    route = route_with(civ, partner_id)
    if route is None:
        return False, (f"❌ No trade route with "
                       f"**{partner.get('name')}** to break.")
    was_active = route.get("status") == "active"
    _remove_route_in_place(civ, route["id"])
    _remove_route_in_place(partner, route["id"])
    if was_active:
        _stamp_cooldown(civ, partner_id, now, BREAK_COOLDOWN_HOURS)
        _stamp_cooldown(partner, user_id, now, BREAK_COOLDOWN_HOURS)
    _write_civ(db, civ, trade_routes=civ["trade_routes"],
               trade_route_cooldowns=civ.get(
                   "trade_route_cooldowns") or {})
    _write_civ(db, partner, trade_routes=partner["trade_routes"],
               trade_route_cooldowns=partner.get(
                   "trade_route_cooldowns") or {})
    verb = "broken" if was_active else "cancelled"
    return True, (f"🐪 Trade route with **{partner.get('name')}** "
                  f"{verb} ({reason})."
                  + (f" New routes between you cool down for "
                     f"{BREAK_COOLDOWN_HOURS}h." if was_active else ""))


# ------------------------------------------------------------------ embargo
def impose_embargo(db, user_id, target_id, *, now=None):
    """Impose an embargo (or lift it if already imposed — toggle).
    Returns (status, message): "imposed" / "lifted" / "error"."""
    now = now or utcnow()
    civ = db.get_civilization(str(user_id))
    target = db.get_civilization(str(target_id))
    if not civ or not target:
        return "error", "❌ One of you no longer has a civilization."
    civ["user_id"] = str(user_id)
    target["user_id"] = str(target_id)
    if str(user_id) == str(target_id):
        return "error", "❌ You can't embargo yourself."
    embargoes = embargoes_of(civ)
    if str(target_id) in embargoes:
        del embargoes[str(target_id)]
        civ["embargoes"] = _embargo_list(embargoes)
        _write_civ(db, civ, embargoes=civ["embargoes"])
        return ("lifted",
                f"🕊️ Embargo on **{target.get('name')}** lifted. "
                f"Trade (`.traderoute` / `.trade`) is allowed again.")
    if len(embargoes) >= MAX_EMBARGOES:
        return ("error",
                f"❌ You already embargo {MAX_EMBARGOES} nations "
                f"(the max) — lift one first.")
    if _gold(civ) < EMBARGO_COST:
        return ("error",
                f"❌ Imposing an embargo costs {EMBARGO_COST} gold "
                f"(customs, patrols, lost goodwill) — you have "
                f"{_gold(civ):,}.")
    resources = dict(civ.get("resources") or {})
    resources["gold"] = _gold(civ) - EMBARGO_COST
    civ["resources"] = resources
    embargoes[str(target_id)] = {"since": iso_utc(now),
                                 "last_upkeep_at": iso_utc(now)}
    civ["embargoes"] = _embargo_list(embargoes)
    _write_civ(db, civ, resources=resources,
               embargoes=civ["embargoes"])
    # Any route between the pair breaks immediately.
    broke = ""
    if route_with(civ, target_id) is not None:
        ok, _msg = break_route(db, user_id, target_id,
                               reason="embargo", now=now)
        if ok:
            broke = " Your trade route with them is broken."
    return ("imposed",
            f"🚫 **Embargo imposed** on **{target.get('name')}** "
            f"({EMBARGO_COST} gold + {EMBARGO_UPKEEP_PER_DAY}/day "
            f"upkeep — it hurts you too). No trade routes or "
            f"`.trade` deals between you either way.{broke} "
            f"Lift it with `.embargo {target.get('name')}` again.")


# ------------------------------------------------------------- tick payout
def _break_pair_in_place(civ_a, civ_b, route_id, now, touch,
                         cooldown=True):
    for civ, partner in ((civ_a, civ_b), (civ_b, civ_a)):
        if civ is None:
            continue
        _remove_route_in_place(civ, route_id)
        if cooldown and partner is not None:
            _stamp_cooldown(civ, _uid(partner), now,
                            BREAK_COOLDOWN_HOURS)
        touch(civ)


def tick_pass(db, *, civs, by_id, bots, due, war_pairs, ally_map,
              rng, now, touch, events):
    """Route payout/breaks + bot route/embargo behaviour, inside
    bot_countries.tick.  Mutates civ dicts in place; caller
    batch-writes via `touch`.  Returns actions taken."""
    actions = 0
    seen = set()
    for civ in civs:
        civ_id = _uid(civ)
        for route in list(routes_of(civ)):
            route_id = route.get("id")
            if route_id in seen:
                continue
            seen.add(route_id)
            partner = by_id.get(str(route.get("partner_id")))
            if partner is None:
                # Partner deleted/reset: drop the stale mirror.
                _remove_route_in_place(civ, route_id)
                touch(civ)
                continue
            pair = frozenset((civ_id, str(route.get("partner_id"))))
            if route.get("status") == "pending":
                if _expired(route, now):
                    # Expiry is not a rejection: no cooldown.
                    _break_pair_in_place(civ, partner, route_id,
                                         now, touch, cooldown=False)
                continue
            if route.get("status") != "active":
                continue
            reason = None
            if pair in war_pairs:
                reason = "war"
            elif embargo_between(civ, partner):
                reason = "embargo"
            elif not _provinces(civ) or not _provinces(partner):
                reason = "a partner lost its last province"
            if reason:
                _break_pair_in_place(civ, partner, route_id, now,
                                     touch)
                events.append(
                    f"🐪💥 Trade route between **{civ.get('name')}** "
                    f"and **{partner.get('name')}** broken ({reason}).")
                actions += 1
                continue
            # Hourly prorated payout, both sides, own diminishing.
            mirrors = {}
            for owner in (civ, partner):
                for entry in routes_of(owner):
                    if entry.get("id") == route_id:
                        mirrors[_uid(owner)] = entry
            if len(mirrors) < 2:
                _break_pair_in_place(civ, partner, route_id, now,
                                     touch)
                continue
            last_paid = parse_iso_utc(route.get("last_paid_at") or "")
            if last_paid is None:
                for entry in mirrors.values():
                    entry["last_paid_at"] = iso_utc(now)
                touch(civ)
                touch(partner)
                continue
            elapsed_h = (now - last_paid).total_seconds() / 3600
            if elapsed_h < SETTLE_INTERVAL_HOURS:
                continue
            days = min(elapsed_h, MAX_CATCHUP_HOURS) / 24
            per_day = gold_per_day(civ, partner)
            for owner, other in ((civ, partner), (partner, civ)):
                entry = mirrors[_uid(owner)]
                due_gold = (per_day
                            * route_multiplier(owner, entry) * days
                            + float(entry.get("carry") or 0))
                paid = int(due_gold)
                entry["carry"] = round(due_gold - paid, 4)
                entry["last_paid_at"] = iso_utc(now)
                entry["gold_per_day"] = per_day
                if paid:
                    resources = owner.setdefault("resources", {})
                    resources["gold"] = _gold(owner) + paid
                    owner["trade_route_earned"] = int(
                        owner.get("trade_route_earned") or 0) + paid
                touch(owner)
            actions += 1

    # Embargo upkeep: 20/day, lapses when the embargoer can't pay.
    for civ in civs:
        embargoes = embargoes_of(civ)
        if not embargoes:
            continue
        changed = False
        for target_id, info in list(embargoes.items()):
            last = parse_iso_utc(info.get("last_upkeep_at") or "")
            if last is None:
                info["last_upkeep_at"] = iso_utc(now)
                changed = True
                continue
            days = (now - last).total_seconds() / 86400
            if days < 1:
                continue
            cost = int(EMBARGO_UPKEEP_PER_DAY * min(days, 7))
            if _gold(civ) < cost:
                del embargoes[target_id]
                target = by_id.get(target_id) or {}
                events.append(
                    f"🕊️ **{civ.get('name')}** couldn't pay embargo "
                    f"upkeep — its embargo on "
                    f"**{target.get('name', 'a nation')}** lapses.")
            else:
                resources = civ.setdefault("resources", {})
                resources["gold"] = _gold(civ) - cost
                info["last_upkeep_at"] = iso_utc(now)
            changed = True
        if changed:
            civ["embargoes"] = _embargo_list(embargoes)
            touch(civ)

    # --- bot behaviour: embargo war enemies, propose routes -----
    due_bots = [b for b in bots if _uid(b) in due
                and _provinces(b)]
    rng.shuffle(due_bots)
    by_province = {}
    for civ in civs:
        for province in _provinces(civ):
            by_province[province] = civ
    proposed = False
    for bot in due_bots:
        bot_id = _uid(bot)
        enemies = [pid for pair in war_pairs if bot_id in pair
                   for pid in pair if pid != bot_id]
        for enemy_id in enemies:
            if embargoed(bot, enemy_id):
                continue
            if len(embargoes_of(bot)) >= MAX_EMBARGOES:
                break
            if _gold(bot) < EMBARGO_COST:
                break
            if rng.random() >= BOT_EMBARGO_CHANCE:
                continue
            resources = bot.setdefault("resources", {})
            resources["gold"] = _gold(bot) - EMBARGO_COST
            embargoes = embargoes_of(bot)
            embargoes[enemy_id] = {"since": iso_utc(now),
                                   "last_upkeep_at": iso_utc(now)}
            bot["embargoes"] = _embargo_list(embargoes)
            touch(bot)
            enemy = by_id.get(enemy_id) or {}
            events.append(
                f"🚫 {bot.get('name')} embargoes "
                f"**{enemy.get('name', 'its enemy')}** — no trade "
                f"with the enemy while the war lasts.")
            actions += 1
            break
        if proposed or rng.random() >= BOT_PROPOSE_CHANCE:
            continue
        if len(active_routes(bot)) >= MAX_ACTIVE_ROUTES:
            continue
        if len(pending_outgoing(bot, now)) >= MAX_PENDING_SENT:
            continue
        if _gold(bot) < PROPOSE_COST + 500:
            continue  # keep a war chest; caravans are a luxury
        # Neighbours + allies, players first (bots already trade
        # with each other via diplomacy offers).
        from bot import bot_countries as _bc
        neighbours = _bc._neighbours_of(bot, by_province)
        candidates = [c for c in neighbours.values()
                      if not _is_bot(c)]
        for ally_id in ally_map.get(bot_id, ()):
            ally = by_id.get(ally_id)
            if ally and not _is_bot(ally) and ally not in candidates:
                candidates.append(ally)
        if not candidates:
            candidates = [c for c in neighbours.values()
                          if _is_bot(c)]
        rng.shuffle(candidates)
        for target in candidates:
            target_id = _uid(target)
            if frozenset((bot_id, target_id)) in war_pairs:
                continue
            if str(bot.get("grudge_target") or "") == target_id:
                continue
            if proposal_error(bot, target, now=now):
                continue
            # Write through the same path players use; the tick's
            # in-memory copies are refreshed from the result so the
            # batch write doesn't clobber the new mirrors.  NOTE:
            # propose() re-reads both civs from the DB — the tick
            # copies may hold unflushed changes, so merge the route
            # mirrors + cost back into them instead of trusting
            # either copy wholesale.
            status, _msg, route = propose(
                db, bot_id, target_id, now=now, rng=rng,
                allied=target_id in ally_map.get(bot_id, ()),
                neighbouring=target_id in neighbours)
            if status == "error":
                continue
            resources = bot.setdefault("resources", {})
            resources["gold"] = _gold(bot) - PROPOSE_COST
            if status == "rejected":
                # Bot target declined instantly: no mirrors, just
                # the setup cost + pair cooldown (already in DB).
                _stamp_cooldown(bot, target_id, now,
                                REJECT_COOLDOWN_HOURS)
                touch(bot)
                proposed = True
                actions += 1
                break
            per_day = gold_per_day(bot, target)
            entry = {
                "id": route["id"], "proposer_id": bot_id,
                "status": route["status"],
                "created_at": route["created_at"],
                "expires_at": route["expires_at"],
                "accepted_at": route.get("accepted_at"),
                "last_paid_at": route.get("last_paid_at"),
                "gold_per_day": per_day, "carry": 0.0,
            }
            bot["trade_routes"] = routes_of(bot) + [
                dict(entry, partner_id=target_id,
                     partner_name=target.get("name"))]
            target["trade_routes"] = routes_of(target) + [
                dict(entry, partner_id=bot_id,
                     partner_name=bot.get("name"))]
            touch(bot)
            touch(target)
            if status == "pending":
                events.append(
                    f"🐪 {bot.get('name')} proposes a trade route "
                    f"to <@{target_id}> (~**{per_day} gold/day "
                    f"each**) — `.acceptroute {route['id']}` "
                    f"(expires in {PROPOSAL_TTL_HOURS}h).")
            else:
                events.append(
                    f"🐪 Trade route open between "
                    f"**{bot.get('name')}** and "
                    f"**{target.get('name')}** "
                    f"(~{per_day} gold/day each).")
            proposed = True
            actions += 1
            break
    return actions


def describe_routes(civ, by_id=None, now=None):
    """Human lines for .traderoutes."""
    now = now or utcnow()
    by_id = by_id or {}
    lines = []
    for route in sorted(routes_of(civ),
                        key=lambda r: str(r.get("created_at") or "")):
        partner = by_id.get(str(route.get("partner_id"))) or {}
        name = partner.get("name") or route.get("partner_name") \
            or "Unknown"
        if route.get("status") == "active":
            per_day = (daily_income(civ, partner, route)
                       if partner else route.get("gold_per_day", 0))
            lines.append(
                f"🐪 **{name}** — active, ~**{per_day} gold/day** "
                f"to you (paid hourly; war/embargo breaks it)")
        elif route.get("status") == "pending" \
                and not _expired(route, now):
            if str(route.get("proposer_id")) == _uid(civ):
                lines.append(
                    f"⏳ **{name}** — proposal sent, waiting "
                    f"(~{route.get('gold_per_day', '?')} gold/day "
                    f"each if accepted)")
            else:
                lines.append(
                    f"📨 **{name}** — proposes a route "
                    f"(~{route.get('gold_per_day', '?')} gold/day "
                    f"each): `.acceptroute {route['id']}` / "
                    f"`.rejectroute {route['id']}`")
    embargoes = embargoes_of(civ)
    for target_id in embargoes:
        target = by_id.get(target_id) or {}
        lines.append(
            f"🚫 Embargoing **{target.get('name', target_id)}** "
            f"({EMBARGO_UPKEEP_PER_DAY} gold/day upkeep; "
            f"`.embargo <nation>` lifts)")
    return lines
