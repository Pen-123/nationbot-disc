import random
import asyncio
import logging
import uuid
from datetime import datetime, timedelta, timezone

import discord
from bot.utils import format_number, create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

# =====================================================================
# Interactive choice events (.event)
#
# A choice event offers one player 2-3 buttons: a safe option, a risky
# option (explicit odds, better upside, real downside) and a cautious
# default that is applied if the view times out. Balance anchors from
# the existing economy: gather/work pay a few hundred resources, a
# soldier costs 50 gold, a full day of quests pays ~750-1,250
# gold-equivalent. With a 6h persisted cooldown a player sees at most
# ~2-4 of these a day, so a risky win (~+600 gold) is exciting without
# out-paying actually playing, and the safe option (~+200) is never
# the EV-optimal pick — it's insurance. Defaults are deliberately the
# worst reasonable outcome (small gain or small loss): ignoring the
# event should never beat choosing.
#
# Persistence (new collection only): choice_events/{user_id}
#   {user_id, last_trigger_at, last_event_id, last_resolved_instance,
#    resolved_count,
#    pending: {instance_id, event_id, offered_at, expires_at,
#              chain: {...} | None} | None}
# Offering and resolving are single Firestore transactions that also
# write the civilization effects, so a double-click, a timeout racing
# a click, or a bot restart can never apply an outcome twice. A
# pending event that expires while the bot is down is resolved to its
# default outcome on the player's next .event (see start_choice_event).
#
# Chained events: some outcomes schedule a follow-up event ~24h later
# whose text references the original choice (see FOLLOW_UP_EVENTS;
# follow-ups are never in the random pool). Pending chains live on
# the civilization doc itself, so they survive restarts and are
# visible wherever the civ is read:
#   civilizations/{user_id}.event_chains_pending: [
#     {chain_id, follow_up_event_id, source_event_id, source_choice_id,
#      source_instance_id, context, scheduled_at, due_at}, ...]  (max 3)
# A due chain is offered by the next start_choice_event ahead of the
# cooldown check (it was earned yesterday), but offering it restarts
# the 6h cooldown — a follow-up replaces the player's next regular
# event instead of stacking on top of it, so chains can't farm extra
# event income. Follow-up outcomes never schedule further chains
# (depth 1, enforced in _resolve_pending_in_txn): no loops. Follow-up
# payoffs are modest trade-offs (~+150-250 gold-equivalent best case),
# in line with a regular safe choice.
# =====================================================================

CHOICE_EVENTS_COLLECTION = "choice_events"
CHOICE_EVENT_COOLDOWN_SECONDS = 6 * 3600
CHOICE_EVENT_TIMEOUT_SECONDS = 180
# Share of random local-event triggers that become a choice event
# instead of an instant effect + DM. The choice DM *replaces* the
# random-event DM the player would have received, so this adds no
# extra DM volume.
CHOICE_EVENT_LOCAL_SHARE = 0.15
# Chained follow-ups: due this long after the choice that caused them,
# at most this many waiting on one civilization doc at once.
CHAIN_DELAY_HOURS = 24
MAX_PENDING_CHAINS = 3


def _choice(choice_id, label, emoji, description, outcomes):
    return {"id": choice_id, "label": label, "emoji": emoji,
            "description": description, "outcomes": outcomes}


def _outcome(effects, text, weight=1, chain=None):
    """One outcome. `chain` optionally schedules a follow-up event:
    {chain_id, follow_up_event_id, context, delay_hours?} — context is
    shown with the follow-up and must reference the original choice."""
    outcome = {"effects": effects, "text": text, "weight": weight}
    if chain:
        outcome["chain"] = chain
    return outcome


def _chain(chain_id, follow_up_event_id, context):
    return {"chain_id": chain_id, "follow_up_event_id": follow_up_event_id,
            "context": context, "delay_hours": CHAIN_DELAY_HOURS}


CHOICE_EVENTS = [
    {
        "id": "mysterious_caravan",
        "name": "Mysterious Caravan",
        "emoji": "🐪",
        "description": "A silk-road caravan camps outside your capital. "
                       "Their goods are unmarked and their prices are… flexible.",
        "choices": [
            _choice("trade_fairly", "Trade fairly", "🤝",
                    "Honest prices, honest profit.",
                    [_outcome({"gold": 250, "happiness": 5},
                              "The merchants leave happy and your markets fuller.",
                              chain=_chain(
                                  "caravan_guild", "caravan_guild_returns",
                                  "Because you traded fairly with the "
                                  "mysterious caravan, their guild-master "
                                  "has sought you out in person."))]),
            _choice("haggle_hard", "Haggle hard", "🎲",
                    "60% they fold and you profit big; 40% they take offence.",
                    [_outcome({"gold": 600, "happiness": 5},
                              "You talk them down to half price. Masterful.", weight=60),
                     _outcome({"gold": -200, "happiness": -5},
                              "Insulted, they spread word your markets cheat strangers.",
                              weight=40)]),
            _choice("let_them_pass", "Let them pass", "🚪",
                    "No risk, no reward. (Default if you don't choose.)",
                    [_outcome({"food": 50},
                              "They leave a sack of dates as a courtesy and move on.")]),
        ],
        "default_choice": "let_them_pass",
    },
    {
        "id": "drought_warning",
        "name": "Drought Warning",
        "emoji": "☀️",
        "description": "Your scouts report the rains may fail this season. "
                       "The granaries are not full.",
        "choices": [
            _choice("buy_grain", "Buy grain now", "🌾",
                    "Pay 300 gold for 500 food before prices spike.",
                    [_outcome({"gold": -300, "food": 500},
                              "Your granaries fill while neighbours panic-buy.",
                              chain=_chain(
                                  "grain_surplus", "grain_surplus_market",
                                  "Because you bought grain before the "
                                  "drought prices spiked, you now hold a "
                                  "surplus while your neighbours go "
                                  "short."))]),
            _choice("gamble_on_rain", "Gamble on rain", "🎲",
                    "50% the rains come anyway; 50% crops wither.",
                    [_outcome({"food": 400, "happiness": 10},
                              "Storm clouds break over your fields. A bumper harvest!",
                              weight=50),
                     _outcome({"food": -400, "happiness": -10},
                              "The sky stays empty. Rationing begins.", weight=50)]),
            _choice("ration", "Ration supplies", "🍞",
                    "Stretch what you have. (Default if you don't choose.)",
                    [_outcome({"food": 100, "happiness": -5},
                              "Tight belts, but nobody starves.")]),
        ],
        "default_choice": "ration",
    },
    {
        "id": "bandit_envoy",
        "name": "The Bandit Envoy",
        "emoji": "🏴",
        "description": "A bandit chief sends an envoy: pay tribute, or his "
                       "riders will collect it themselves.",
        "choices": [
            _choice("pay_tribute", "Pay tribute", "🪙",
                    "300 gold buys a quiet season.",
                    [_outcome({"gold": -300, "happiness": 5},
                              "The riders melt away. Peace, at a price.",
                              chain=_chain(
                                  "bandit_tribute", "bandits_return",
                                  "Because you paid the bandit chief "
                                  "tribute, he has decided you are a "
                                  "reliable source of income."))]),
            _choice("fight_them", "Fight them", "⚔️",
                    "55% you rout them and seize their loot; "
                    "45% the ambush goes the other way.",
                    [_outcome({"gold": 450, "soldiers": -5, "happiness": 10},
                              "Your troops scatter the bandits and claim their hoard.",
                              weight=55),
                     _outcome({"gold": -300, "soldiers": -15, "happiness": -10},
                              "They knew the terrain better. A costly defeat.",
                              weight=45)]),
            _choice("negotiate", "Negotiate", "🕊️",
                    "Talk them down to a token payment. "
                    "(Default if you don't choose.)",
                    [_outcome({"gold": -150, "happiness": -5},
                              "A smaller tribute, and everyone saves face.")]),
        ],
        "default_choice": "negotiate",
    },
    {
        "id": "ancient_vault",
        "name": "The Ancient Vault",
        "emoji": "🏛️",
        "description": "Workers uncover a sealed vault beneath the old "
                       "quarter. Something glints through the crack.",
        "choices": [
            _choice("excavate_carefully", "Excavate carefully", "⛏️",
                    "Slow, safe, profitable.",
                    [_outcome({"gold": 200, "stone": 200},
                              "Artifacts and dressed stone, recovered intact.")]),
            _choice("blast_it_open", "Blast it open", "💥",
                    "50% a treasure hoard; 50% a collapse.",
                    [_outcome({"gold": 800, "stone": 300},
                              "Gold! The vault was a royal treasury.", weight=50),
                     _outcome({"wood": -200, "citizens": -20, "happiness": -10},
                              "The roof comes down on the work crew.", weight=50)]),
            _choice("seal_it", "Seal it up", "🔒",
                    "Some doors stay shut. (Default if you don't choose.)",
                    [_outcome({"happiness": 10},
                              "The priests bless the sealing. The city sleeps easier.")]),
        ],
        "default_choice": "seal_it",
    },
    {
        "id": "plague_rumors",
        "name": "Plague Rumors",
        "emoji": "🦠",
        "description": "Travellers speak of fever in the next valley. "
                       "Your markets are packed this week.",
        "choices": [
            _choice("quarantine", "Quarantine", "🏥",
                    "Close the gates: costs gold, keeps people safe.",
                    [_outcome({"gold": -250, "happiness": 5},
                              "The fever passes your sealed gates by.")]),
            _choice("keep_markets_open", "Keep markets open", "🎲",
                    "60% it was just a rumor and trade booms; "
                    "40% the fever arrives with the merchants.",
                    [_outcome({"gold": 500, "happiness": 5},
                              "Just a rumor — and your rivals' closed markets "
                              "sent their trade to you.", weight=60),
                     _outcome({"citizens": -40, "happiness": -15},
                              "The fever spreads through the market crowds.",
                              weight=40)]),
            _choice("half_measures", "Half measures", "😷",
                    "Inspect caravans, carry on. "
                    "(Default if you don't choose.)",
                    [_outcome({"gold": -100, "happiness": -5},
                              "Delays and grumbling, but no outbreak.")]),
        ],
        "default_choice": "half_measures",
    },
    {
        "id": "mercenary_company",
        "name": "A Mercenary Company",
        "emoji": "🛡️",
        "description": "Seasoned sellswords offer their blades — for a "
                       "season, or for good.",
        "choices": [
            _choice("hire_company", "Hire the company", "⚔️",
                    "500 gold for 15 veteran soldiers.",
                    [_outcome({"gold": -500, "soldiers": 15},
                              "Fifteen veterans take your colours.")]),
            _choice("hire_scouts", "Hire their scouts", "🕵️",
                    "200 gold for 4 spies who know every road.",
                    [_outcome({"gold": -200, "spies": 4},
                              "Their scouts vanish into your service.")]),
            _choice("send_away", "Send them away", "🚪",
                    "Your own troops will do. "
                    "(Default if you don't choose.)",
                    [_outcome({"happiness": 5},
                              "Your soldiers stand a little taller.")]),
        ],
        "default_choice": "send_away",
    },
    {
        "id": "comet_omen",
        "name": "Comet Omen",
        "emoji": "☄️",
        "description": "A comet streaks over the capital. Priests call "
                       "it an omen; your scholars call it an opportunity.",
        "choices": [
            _choice("fund_scholars", "Fund the scholars", "🔭",
                    "200 gold to chart the comet.",
                    [_outcome({"gold": -200, "happiness": 10, "spies": 2},
                              "Their charts double as excellent border maps.")]),
            _choice("hold_festival", "Hold a festival", "🎉",
                    "Spend food and gold, reap joy and new citizens.",
                    [_outcome({"gold": -150, "food": -200,
                               "happiness": 20, "citizens": 30},
                              "The comet festival draws crowds from miles around.")]),
            _choice("ignore_it", "Ignore it", "🌌",
                    "It's just a rock. (Default if you don't choose.)",
                    [_outcome({"happiness": -5},
                              "The priests mutter about ignored omens.")]),
        ],
        "default_choice": "ignore_it",
    },
    {
        "id": "refugee_column",
        "name": "A Column of Refugees",
        "emoji": "🧳",
        "description": "Families fleeing a distant war reach your border, "
                       "asking for shelter and work.",
        "choices": [
            _choice("welcome_them", "Welcome them", "🏠",
                    "Share food; gain citizens.",
                    [_outcome({"food": -250, "citizens": 60, "happiness": 10},
                              "New families, new hands, new songs in the streets.",
                              chain=_chain(
                                  "refugee_district", "refugees_settle",
                                  "Because you welcomed the refugee "
                                  "column, the new families have begun "
                                  "building a district of their own."))]),
            _choice("hire_as_labour", "Hire as labourers", "🎲",
                    "65% they rebuild your walls gladly; "
                    "35% resentment boils over.",
                    [_outcome({"stone": 300, "wood": 200, "citizens": 30},
                              "Grateful workers raise stone and timber fast.",
                              weight=65),
                     _outcome({"happiness": -15, "gold": -200},
                              "Harsh terms spark unrest you must pay to calm.",
                              weight=35)]),
            _choice("turn_away", "Turn them away", "🚪",
                    "Your stores come first. "
                    "(Default if you don't choose.)",
                    [_outcome({"happiness": -10, "food": 50},
                              "The column moves on. The city is quieter, and colder.")]),
        ],
        "default_choice": "turn_away",
    },
]

# Follow-up events: only ever offered via a due chain on the civ doc,
# never picked at random (their premise assumes the original choice).
# Their outcomes carry no `chain` — chains are exactly one deep.
FOLLOW_UP_EVENTS = [
    {
        "id": "caravan_guild_returns",
        "name": "The Guild-Master Returns",
        "emoji": "🐪",
        "description": "The caravan's guild-master offers you a stake in "
                       "a permanent trade route — if you fund the first "
                       "convoy.",
        "choices": [
            _choice("accept_gift", "Accept their gift", "🎁",
                    "A modest thank-you for honest dealing.",
                    [_outcome({"gold": 150, "happiness": 5},
                              "Silk, spice, and a standing invitation to "
                              "their markets.")]),
            _choice("invest_in_route", "Invest in the route", "🎲",
                    "400 gold funds the convoy: 70% it returns laden; "
                    "30% raiders take it.",
                    [_outcome({"gold": 500, "happiness": 5},
                              "The convoy returns laden — your stake "
                              "more than doubles.", weight=70),
                     _outcome({"gold": -400, "happiness": -5},
                              "Raiders took the convoy. The guild-master "
                              "sends condolences, not refunds.", weight=30)]),
            _choice("decline_politely", "Decline politely", "🚪",
                    "Keep it simple. (Default if you don't choose.)",
                    [_outcome({"food": 50},
                              "They leave dates and depart as friends.")]),
        ],
        "default_choice": "decline_politely",
    },
    {
        "id": "grain_surplus_market",
        "name": "The Surplus Granaries",
        "emoji": "🌾",
        "description": "Your granaries are full while neighbouring "
                       "towns queue for bread. Your stewards await "
                       "orders.",
        "choices": [
            _choice("sell_surplus", "Sell the surplus", "🪙",
                    "300 food at drought prices.",
                    [_outcome({"gold": 350, "food": -300},
                              "Your grain sells dear. The treasury "
                              "recovers what the drought cost it.")]),
            _choice("share_grain", "Share it freely", "🤝",
                    "Feed the neighbours; be remembered for it.",
                    [_outcome({"food": -200, "citizens": 30,
                               "happiness": 15},
                              "Grateful families settle under your "
                              "banner, and your name travels well.")]),
            _choice("store_it", "Store it carefully", "🏺",
                    "Keep the reserve. (Default if you don't choose.)",
                    [_outcome({"food": 50},
                              "Careful storage saves grain that would "
                              "have spoiled.")]),
        ],
        "default_choice": "store_it",
    },
    {
        "id": "bandits_return",
        "name": "The Bandits Return",
        "emoji": "🏴",
        "description": "The bandit chief rides back — with a bigger "
                       "demand, and a surprising alternative.",
        "choices": [
            _choice("hire_the_bandits", "Hire them as guards", "🛡️",
                    "300 gold turns raiders into road wardens: "
                    "10 soldiers join you.",
                    [_outcome({"gold": -300, "soldiers": 10,
                               "happiness": -5},
                              "Yesterday's bandits now patrol your "
                              "roads. The farmers are… adjusting.")]),
            _choice("refuse_and_fight", "Refuse and fight", "⚔️",
                    "55% you rout them for good and take their loot; "
                    "45% they burn the toll houses.",
                    [_outcome({"gold": 300, "happiness": 10},
                              "This time your troops were ready. The "
                              "chief's hoard is yours.", weight=55),
                     _outcome({"gold": -250, "soldiers": -10,
                               "happiness": -10},
                              "They knew you would refuse. The toll "
                              "houses burn.", weight=45)]),
            _choice("pay_again", "Pay again", "🪙",
                    "200 gold, and quiet — for now. "
                    "(Default if you don't choose.)",
                    [_outcome({"gold": -200, "happiness": -5},
                              "The chief pockets the tribute and "
                              "promises to 'visit' again.")]),
        ],
        "default_choice": "pay_again",
    },
    {
        "id": "refugees_settle",
        "name": "The New District",
        "emoji": "🏠",
        "description": "The refugee families are raising homes and "
                       "workshops. With help, the district could "
                       "thrive; without, it may still manage.",
        "choices": [
            _choice("fund_district", "Fund the district", "🏗️",
                    "300 gold for wells, a market and a school.",
                    [_outcome({"gold": -300, "citizens": 40,
                               "happiness": 10},
                              "The district blooms, and more families "
                              "arrive to join it.")]),
            _choice("tax_newcomers", "Tax the newcomers", "🪙",
                    "They owe you for shelter, after all.",
                    [_outcome({"gold": 250, "happiness": -10},
                              "The tax fills your coffers and cools "
                              "the welcome considerably.")]),
            _choice("leave_them_be", "Leave them be", "🌱",
                    "They have managed so far. "
                    "(Default if you don't choose.)",
                    [_outcome({"happiness": 5},
                              "The district grows slowly, on its own "
                              "terms.")]),
        ],
        "default_choice": "leave_them_be",
    },
]

FOLLOW_UP_EVENTS_BY_ID = {e["id"]: e for e in FOLLOW_UP_EVENTS}
CHOICE_EVENTS_BY_ID = {e["id"]: e for e in CHOICE_EVENTS}
ALL_CHOICE_EVENTS_BY_ID = {**CHOICE_EVENTS_BY_ID,
                           **FOLLOW_UP_EVENTS_BY_ID}


def choice_event_by_id(event_id):
    """Any choice event, including chain follow-ups."""
    return ALL_CHOICE_EVENTS_BY_ID.get(event_id)


def pending_chains(civ):
    """Sanitized pending-chain list from a civ dict (never raises)."""
    chains = (civ or {}).get("event_chains_pending") or []
    return [dict(c) for c in chains if isinstance(c, dict)
            and c.get("follow_up_event_id")]


def due_chain(civ, now=None):
    """Earliest due chain on a civ dict, or None. Pure/read-only."""
    now = _choice_now(now)
    due = [c for c in pending_chains(civ)
           if (_parse_iso(c.get("due_at")) or now) <= now]
    if not due:
        return None
    return min(due, key=lambda c: str(c.get("due_at") or ""))


def pick_choice_event(rng=None, exclude_id=None):
    """Random choice event, never repeating the player's last one."""
    rng = rng or random
    pool = [e for e in CHOICE_EVENTS if e["id"] != exclude_id] or CHOICE_EVENTS
    return rng.choice(pool)


def _choice_now(now):
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, datetime):
        return now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    raise TypeError(f"now must be datetime/None, got {type(now)!r}")


def _parse_iso(value):
    try:
        parsed = datetime.fromisoformat(str(value))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def apply_effects_to_civ(civ, effects):
    """Pure: civ dict + effect deltas -> civilization update dict.

    Clamping mirrors CivilizationManager.update_resources/population/
    military (resources >= 0, happiness -100..100, hunger 0..100,
    citizens/soldiers/spies >= 0, employed <= citizens, tech 1..10)
    so a choice outcome can never drive a stat out of range. Done as
    one update dict so the caller can write it in the same transaction
    as the idempotency guard — separate manager calls would each be
    their own transaction and could half-apply.
    """
    civ = civ or {}
    resources = dict(civ.get("resources") or {})
    population = dict(civ.get("population") or {})
    military = dict(civ.get("military") or {})
    territory = dict(civ.get("territory") or {})
    touched = set()
    for effect, value in (effects or {}).items():
        if effect in ("gold", "food", "wood", "stone"):
            resources[effect] = max(0, resources.get(effect, 0) + value)
            touched.add("resources")
        elif effect == "happiness":
            population[effect] = max(-100, min(
                100, population.get(effect, 0) + value))
            touched.add("population")
        elif effect == "hunger":
            population[effect] = max(0, min(
                100, population.get(effect, 0) + value))
            touched.add("population")
        elif effect == "citizens":
            population[effect] = max(0, population.get(effect, 0) + value)
            population["employed"] = min(
                population.get("employed", 0), population[effect])
            touched.add("population")
        elif effect == "tech_level":
            military[effect] = min(10, max(1, military.get(effect, 1) + value))
            touched.add("military")
        elif effect in ("soldiers", "spies"):
            military[effect] = max(0, military.get(effect, 0) + value)
            touched.add("military")
        elif effect == "land_size":
            territory[effect] = max(100, territory.get(effect, 1000) + value)
            touched.add("territory")
    sections = {"resources": resources, "population": population,
                "military": military, "territory": territory}
    return {name: sections[name] for name in touched}


def _roll_outcome(choice, rng=None):
    rng = rng or random
    outcomes = choice["outcomes"]
    if len(outcomes) == 1:
        return outcomes[0]
    return rng.choices(outcomes,
                       weights=[o.get("weight", 1) for o in outcomes])[0]


def _resolve_pending_in_txn(db, txn, user_id, state, choice_id, now, rng):
    """Resolve state['pending'] inside an open transaction.

    Caller must have read the civ doc in the same transaction and pass
    it via state['_civ'] / state['_civ_ref']. Returns the resolution
    dict; writes civ effects + cleared pending atomically.
    """
    pending = state.get("pending") or {}
    event = choice_event_by_id(pending.get("event_id"))
    if event is None:
        return {"status": "unknown_event", "event": None}
    choice = next((c for c in event["choices"] if c["id"] == choice_id), None)
    if choice is None:
        return {"status": "invalid_choice", "event": event}
    outcome = _roll_outcome(choice, rng)
    updates = apply_effects_to_civ(state["_civ"], outcome["effects"])
    updates["last_active"] = now.isoformat()
    # Chained follow-up: schedule on the civ doc in the same write as
    # the effects, so the consequence can neither be lost nor doubled.
    # Depth 1 only — a follow-up's own outcomes never chain further,
    # even if a future definition mistakenly gives them a chain.
    scheduled_chain = None
    chain_spec = outcome.get("chain")
    if chain_spec and not pending.get("chain"):
        chains = pending_chains(state["_civ"])
        if len(chains) < MAX_PENDING_CHAINS:
            scheduled_chain = {
                "chain_id": chain_spec.get("chain_id"),
                "follow_up_event_id": chain_spec["follow_up_event_id"],
                "source_event_id": event["id"],
                "source_choice_id": choice["id"],
                "source_instance_id": pending.get("instance_id"),
                "context": chain_spec.get("context", ""),
                "scheduled_at": now.isoformat(),
                "due_at": (now + timedelta(
                    hours=chain_spec.get("delay_hours",
                                         CHAIN_DELAY_HOURS))).isoformat(),
            }
            chains.append(scheduled_chain)
            updates["event_chains_pending"] = chains
            # Keep the caller's in-memory civ current: start_choice_event
            # may go on to pop a due chain in this same transaction and
            # must not overwrite the chain just scheduled here.
            if isinstance(state.get("_civ"), dict):
                state["_civ"]["event_chains_pending"] = chains
    txn.update(state["_civ_ref"], updates)
    new_state = {k: v for k, v in state.items() if not k.startswith("_")}
    new_state.update({
        "user_id": user_id,
        "pending": None,
        "last_event_id": event["id"],
        "last_resolved_instance": pending.get("instance_id"),
        "last_resolved_at": now.isoformat(),
        "resolved_count": int(state.get("resolved_count", 0)) + 1,
    })
    # Full-doc write: state was read in this transaction,
    # and a merge would deep-merge into pending=None.
    txn.set(state["_state_ref"], new_state)
    return {"status": "resolved", "event": event, "choice": choice,
            "outcome_text": outcome["text"], "effects": dict(outcome["effects"]),
            "instance_id": pending.get("instance_id"),
            "chain": pending.get("chain"),
            "scheduled_chain": scheduled_chain}


def _read_choice_state(db, txn, user_id):
    civ_ref = db.client.collection("civilizations").document(user_id)
    state_ref = db.client.collection(CHOICE_EVENTS_COLLECTION).document(user_id)
    civ_doc = civ_ref.get(transaction=txn)
    state_doc = state_ref.get(transaction=txn)
    state = (state_doc.to_dict() or {}) if state_doc.exists else {}
    state["_civ_ref"] = civ_ref
    state["_state_ref"] = state_ref
    state["_civ"] = (civ_doc.to_dict() or {}) if civ_doc.exists else None
    return state


def _event_with_chain(event, chain):
    """Event copy carrying its chain context for embed/text rendering.
    The shared definition dict is never mutated."""
    if not chain:
        return event
    return {**event, "chain_context": chain.get("context", ""),
            "chain": chain}


def start_choice_event(db, user_id, now=None, rng=None, event_id=None):
    """Offer (or resume) a choice event for one player.

    Returns {status, event, instance_id, expires_at,
    cooldown_remaining_seconds, expired_resolution, chain,
    is_follow_up} where status is:
      offered   — new pending event created, cooldown started. When a
                  chained follow-up is due on the civ doc it is
                  offered instead of a random event (ahead of the
                  cooldown check, but restarting the cooldown), with
                  is_follow_up=True and chain = the popped chain dict
      resumed   — an unexpired pending event already existed (e.g. the
                  bot restarted, or a random-event DM offered it);
                  re-present it, no new cooldown
      cooldown  — last trigger < CHOICE_EVENT_COOLDOWN_SECONDS ago
                  (and no follow-up due)
      no_civilization
    An expired pending event is first resolved to its default outcome
    (exactly once) and reported in expired_resolution, then the
    chain/cooldown/offer logic proceeds — so a timeout default is
    applied even if the view died with the bot. An explicit event_id
    (tests/admin) bypasses the due-chain offer and leaves chains
    untouched on the civ doc.
    """
    now = _choice_now(now)
    user_id = str(user_id)

    def _txn(txn):
        state = _read_choice_state(db, txn, user_id)
        if state["_civ"] is None:
            return {"status": "no_civilization", "event": None}
        expired_resolution = None
        pending = state.get("pending")
        if pending:
            expires = _parse_iso(pending.get("expires_at"))
            event = choice_event_by_id(pending.get("event_id"))
            if event is not None and expires is not None and now < expires:
                chain = pending.get("chain")
                return {"status": "resumed",
                        "event": _event_with_chain(event, chain),
                        "instance_id": pending.get("instance_id"),
                        "expires_at": pending.get("expires_at"),
                        "expired_resolution": None,
                        "chain": chain, "is_follow_up": bool(chain)}
            if event is not None:  # expired (or unparseable): default it
                expired_resolution = _resolve_pending_in_txn(
                    db, txn, user_id, state, event["default_choice"], now, rng)
                expired_resolution["timed_out"] = True
                # _resolve wrote cleared state; continue with a local
                # copy reflecting that (Firestore txns don't re-read
                # their own writes). _civ is preserved: _resolve kept
                # its event_chains_pending current, and the due-chain
                # check below reads it.
                civ = state.get("_civ")
                state = {k: v for k, v in state.items()
                         if not k.startswith("_")}
                state.update({"pending": None,
                              "last_event_id": event["id"],
                              "resolved_count":
                                  int(state.get("resolved_count", 0)) + 1})
                state["_civ"] = civ
                state["_civ_ref"] = db.client.collection(
                    "civilizations").document(user_id)
                state["_state_ref"] = db.client.collection(
                    CHOICE_EVENTS_COLLECTION).document(user_id)
            else:  # unknown event id (definition removed): clear it
                txn.set(state["_state_ref"], {"pending": None}, merge=True)
                state["pending"] = None
        # Due chained follow-up: offered ahead of the cooldown (earned
        # by yesterday's choice), but it restarts the cooldown below,
        # so it replaces the next regular event rather than stacking.
        # Popping it off the civ doc and creating the pending event are
        # one transaction: it can be offered exactly once.
        if not event_id:
            chains = pending_chains(state.get("_civ"))
            while chains:
                chain = due_chain({"event_chains_pending": chains}, now)
                if chain is None:
                    break
                chains.remove(chain)
                follow_up = FOLLOW_UP_EVENTS_BY_ID.get(
                    chain["follow_up_event_id"])
                if follow_up is None:
                    # Definition removed since scheduling: drop the
                    # chain, check the next one, else fall through.
                    txn.update(state["_civ_ref"],
                               {"event_chains_pending": chains})
                    if isinstance(state.get("_civ"), dict):
                        state["_civ"]["event_chains_pending"] = chains
                    continue
                instance_id = uuid.uuid4().hex
                expires_at = now + timedelta(
                    seconds=CHOICE_EVENT_TIMEOUT_SECONDS)
                txn.update(state["_civ_ref"],
                           {"event_chains_pending": chains})
                if isinstance(state.get("_civ"), dict):
                    state["_civ"]["event_chains_pending"] = chains
                new_state = {k: v for k, v in state.items()
                             if not k.startswith("_")}
                new_state.update({
                    "user_id": user_id,
                    "last_trigger_at": now.isoformat(),
                    "pending": {
                        "instance_id": instance_id,
                        "event_id": follow_up["id"],
                        "offered_at": now.isoformat(),
                        "expires_at": expires_at.isoformat(),
                        "chain": chain,
                    },
                })
                txn.set(state["_state_ref"], new_state)
                return {"status": "offered",
                        "event": _event_with_chain(follow_up, chain),
                        "instance_id": instance_id,
                        "expires_at": expires_at.isoformat(),
                        "expired_resolution": expired_resolution,
                        "chain": chain, "is_follow_up": True}
        last_trigger = _parse_iso(state.get("last_trigger_at"))
        if last_trigger is not None:
            remaining = (last_trigger
                         + timedelta(seconds=CHOICE_EVENT_COOLDOWN_SECONDS)
                         - now).total_seconds()
            if remaining > 0:
                return {"status": "cooldown", "event": None,
                        "cooldown_remaining_seconds": int(remaining) + 1,
                        "expired_resolution": expired_resolution}
        event = (choice_event_by_id(event_id) if event_id else
                 pick_choice_event(rng, exclude_id=state.get("last_event_id")))
        if event is None:
            event = pick_choice_event(rng)
        instance_id = uuid.uuid4().hex
        expires_at = now + timedelta(seconds=CHOICE_EVENT_TIMEOUT_SECONDS)
        new_state = {k: v for k, v in state.items() if not k.startswith("_")}
        new_state.update({
            "user_id": user_id,
            "last_trigger_at": now.isoformat(),
            "pending": {"instance_id": instance_id, "event_id": event["id"],
                        "offered_at": now.isoformat(),
                        "expires_at": expires_at.isoformat()},
        })
        # Full-doc write: state was read in this transaction, and a
        # merge would deep-merge into pending=None.
        txn.set(state["_state_ref"], new_state)
        return {"status": "offered", "event": event,
                "instance_id": instance_id,
                "expires_at": expires_at.isoformat(),
                "expired_resolution": expired_resolution,
                "chain": None, "is_follow_up": False}

    result = db._run_transaction(_txn)
    _after_choice_write(db, user_id, result)
    return result


def resolve_choice_event(db, user_id, instance_id, choice_id,
                         now=None, rng=None):
    """Apply a player's choice (or the default on timeout) exactly once.

    Returns {status, event, choice, outcome_text, effects, timed_out};
    status: resolved / already_resolved (instance mismatch or no
    pending — a double-click or timeout-vs-click race loser) /
    invalid_choice / no_civilization. A click arriving after expiry
    resolves to the default outcome instead, so the deadline means
    the same thing whether the view, the player, or the next .event
    gets there first.
    """
    now = _choice_now(now)
    user_id = str(user_id)

    def _txn(txn):
        state = _read_choice_state(db, txn, user_id)
        if state["_civ"] is None:
            return {"status": "no_civilization", "event": None}
        pending = state.get("pending")
        if not pending or pending.get("instance_id") != instance_id:
            return {"status": "already_resolved", "event": None}
        event = choice_event_by_id(pending.get("event_id"))
        if event is None:
            txn.set(state["_state_ref"], {"pending": None}, merge=True)
            return {"status": "already_resolved", "event": None}
        expires = _parse_iso(pending.get("expires_at"))
        timed_out = expires is not None and now >= expires
        effective_choice = event["default_choice"] if timed_out else choice_id
        result = _resolve_pending_in_txn(
            db, txn, user_id, state, effective_choice, now, rng)
        result["timed_out"] = timed_out
        return result

    result = db._run_transaction(_txn)
    _after_choice_write(db, user_id, result)
    return result


def _after_choice_write(db, user_id, result):
    """Cache invalidation + event log after a resolved outcome."""
    resolutions = []
    if result.get("status") == "resolved":
        resolutions.append(result)
    expired = result.get("expired_resolution") or {}
    if expired.get("status") == "resolved":
        resolutions.append(expired)
    if not resolutions:
        return
    try:
        db.invalidate_bulk_cache("civilizations")
    except Exception:
        pass
    for resolution in resolutions:
        try:
            db.log_event(
                user_id, "choice_event",
                resolution["event"]["name"],
                f"{resolution['choice']['label']}: "
                f"{resolution['outcome_text']}",
                resolution.get("effects"))
        except Exception:
            pass


def format_effects(effects):
    icons = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨",
             "citizens": "👤", "happiness": "😊", "hunger": "🍽️",
             "soldiers": "⚔️", "spies": "🕵️", "tech_level": "🔬",
             "land_size": "🏞️"}
    lines = []
    for effect, value in (effects or {}).items():
        sign = "+" if value > 0 else ""
        lines.append(f"{icons.get(effect, '📊')} {sign}{format_number(value)} "
                     f"{effect.replace('_', ' ').title()}")
    return ", ".join(lines) if lines else "no direct effect"


def choice_event_embed(event, timeout_seconds=CHOICE_EVENT_TIMEOUT_SECONDS):
    embed = discord.Embed(
        title=f"{event.get('emoji', '📰')} {event['name']}",
        description=event["description"],
        color=discord.Color.blurple(),
    )
    if event.get("chain_context"):
        embed.add_field(name="⏳ Consequence of your earlier choice",
                        value=event["chain_context"], inline=False)
    for choice in event["choices"]:
        embed.add_field(
            name=f"{choice['emoji']} {choice['label']}",
            value=choice["description"], inline=False)
    default = next(c for c in event["choices"]
                   if c["id"] == event["default_choice"])
    embed.set_footer(
        text=f"Choose within {timeout_seconds}s — otherwise "
             f"“{default['label']}” happens by default.")
    return embed


def resolution_text(resolution):
    event, choice = resolution["event"], resolution["choice"]
    prefix = "⏰ Time ran out — " if resolution.get("timed_out") else ""
    text = (f"{prefix}**{event['name']}** → {choice['emoji']} "
            f"**{choice['label']}**\n{resolution['outcome_text']}\n"
            f"Effects: {format_effects(resolution['effects'])}")
    chain = resolution.get("chain") or {}
    if chain.get("context"):
        text = f"⏳ {chain['context']}\n{text}"
    if resolution.get("scheduled_chain"):
        text += ("\n⏳ This choice may have consequences — check "
                 "`.event` tomorrow.")
    return text


class ChoiceEventView(AuthorOnlyView):
    """Owner-only choice buttons; timeout applies the default outcome.

    on_resolve: async callable(choice_id) -> resolution dict from
    resolve_choice_event. The DB transaction is the real idempotency
    guard; self._done just stops this view double-firing.
    """

    def __init__(self, author_id, event, on_resolve,
                 timeout=CHOICE_EVENT_TIMEOUT_SECONDS):
        super().__init__(
            author_id, timeout=timeout,
            deny_message="This event is happening to someone else's "
                         "civilization — run `.event` for your own.")
        self.event = event
        self.on_resolve = on_resolve
        self._done = False
        styles = [discord.ButtonStyle.primary,
                  discord.ButtonStyle.danger,
                  discord.ButtonStyle.secondary]
        for i, choice in enumerate(event["choices"]):
            button = discord.ui.Button(
                label=choice["label"], emoji=choice["emoji"],
                style=styles[min(i, len(styles) - 1)],
                custom_id=f"choice_event:{choice['id']}")
            button.callback = self._make_callback(choice["id"])
            self.add_item(button)

    def _make_callback(self, choice_id):
        async def _callback(interaction):
            await self._finish(interaction, choice_id)
        return _callback

    async def _finish(self, interaction, choice_id):
        if self._done:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self._done = True
        self.disable_all()
        await interaction.response.defer()
        try:
            resolution = await self.on_resolve(choice_id)
        except Exception:
            logger.exception("Choice event resolution failed")
            resolution = None
        text = (resolution_text(resolution)
                if resolution and resolution.get("status") == "resolved"
                else "This event was already resolved.")
        try:
            await interaction.edit_original_response(
                content=text, embed=None, view=self)
        except discord.HTTPException:
            pass
        self.stop()

    async def on_timeout(self):
        if self._done:
            return
        self._done = True
        self.disable_all()
        try:
            resolution = await self.on_resolve(self.event["default_choice"])
        except Exception:
            logger.exception("Choice event timeout resolution failed")
            resolution = None
        if self.message is not None:
            text = (resolution_text({**resolution, "timed_out": True})
                    if resolution and resolution.get("status") == "resolved"
                    else None)
            try:
                await self.message.edit(content=text, embed=None, view=self)
            except discord.HTTPException:
                pass


class EventManager:
    def __init__(self, db):
        self.db = db
        self.running = False
        
        # Global events that affect all or multiple civilizations
        self.global_events = [
            {
                "name": "Solar Flare",
                "description": "Cosmic radiation disrupts technology worldwide",
                "effects": {"tech_level": -1},
                "probability": 0.05,
                "global": True
            },
            {
                "name": "Meteor Shower",
                "description": "Meteors bring rare minerals to Earth",
                "effects": {"stone": 500, "gold": 200},
                "probability": 0.03,
                "global": False
            },
            {
                "name": "Divine Blessing",
                "description": "The gods smile upon civilization",
                "effects": {"happiness": 15, "food": 300},
                "probability": 0.02,
                "global": False
            },
            {
                "name": "Pandemic Outbreak",
                "description": "Disease spreads across the land",
                "effects": {"citizens": -50, "happiness": -20},
                "probability": 0.04,
                "global": True
            },
            {
                "name": "Golden Age",
                "description": "A period of unprecedented prosperity",
                "effects": {"gold": 1000, "happiness": 20, "citizens": 100},
                "probability": 0.01,
                "global": False
            }
        ]
        
        # Local events that affect individual civilizations
        self.local_events = [
            {
                "name": "Bandit Raid",
                "description": "Bandits attack your territory",
                "effects": {"gold": -200, "food": -100, "soldiers": -5},
                "probability": 0.08
            },
            {
                "name": "Merchant Caravan",
                "description": "Wealthy merchants visit your city",
                "effects": {"gold": 300, "happiness": 5},
                "probability": 0.10
            },
            {
                "name": "Natural Disaster",
                "description": "Earthquake destroys infrastructure",
                "effects": {"stone": -150, "wood": -100, "citizens": -30},
                "probability": 0.06
            },
            {
                "name": "Population Boom",
                "description": "Your cities attract new inhabitants",
                "effects": {"citizens": 75, "happiness": 10},
                "probability": 0.07
            },
            {
                "name": "Technology Breakthrough",
                "description": "Scientists make an important discovery",
                "effects": {"tech_level": 1},
                "probability": 0.05
            },
            {
                "name": "Spy Infiltration",
                "description": "Enemy spies are caught in your territory",
                "effects": {"spies": 3, "happiness": -5},
                "probability": 0.06
            },
            {
                "name": "Harvest Festival",
                "description": "A bountiful harvest brings joy",
                "effects": {"food": 400, "happiness": 15},
                "probability": 0.09
            },
            {
                "name": "Royal Wedding",
                "description": "A noble wedding boosts morale",
                "effects": {"happiness": 20, "gold": -100},
                "probability": 0.04
            },
            {
                "name": "Military Desertion",
                "description": "Some soldiers abandon their posts",
                "effects": {"soldiers": -15, "happiness": -10},
                "probability": 0.05
            },
            {
                "name": "Ancient Ruins Discovered",
                "description": "Archaeologists uncover valuable artifacts",
                "effects": {"gold": 500, "stone": 200, "tech_level": 1},
                "probability": 0.03
            },
            {
                "name": "Forest Fire",
                "description": "Wildfires consume wooden structures",
                "effects": {"wood": -300, "happiness": -8},
                "probability": 0.06
            },
            {
                "name": "Trade Route Established",
                "description": "New trade connections boost economy",
                "effects": {"gold": 400, "food": 200},
                "probability": 0.08
            },
            {
                "name": "Plague of Locusts",
                "description": "Insects destroy crops",
                "effects": {"food": -500, "happiness": -15},
                "probability": 0.05
            },
            {
                "name": "Military Academy Founded",
                "description": "Better training improves your army",
                "effects": {"soldiers": 25, "gold": -200},
                "probability": 0.04
            },
            {
                "name": "Diplomatic Summit",
                "description": "International relations improve",
                "effects": {"happiness": 12, "gold": 150},
                "probability": 0.06
            }
        ]
        
        # Ideology-specific events
        self.ideology_events = {
            "fascism": [
                {
                    "name": "Military Parade",
                    "description": "Grand military display boosts nationalist pride",
                    "effects": {"happiness": 15, "soldiers": 20},
                    "probability": 0.12
                },
                {
                    "name": "Political Purge",
                    "description": "Internal enemies are eliminated",
                    "effects": {"happiness": -10, "spies": 10},
                    "probability": 0.08
                }
            ],
            "democracy": [
                {
                    "name": "Free Elections",
                    "description": "Democratic process strengthens society",
                    "effects": {"happiness": 20, "citizens": 50},
                    "probability": 0.10
                },
                {
                    "name": "Parliamentary Debate",
                    "description": "Political discourse slows decision-making",
                    "effects": {"happiness": 5, "gold": -100},
                    "probability": 0.09
                }
            ],
            "communism": [
                {
                    "name": "Worker's Revolution",
                    "description": "The proletariat rises with renewed vigor",
                    "effects": {"citizens": 100, "happiness": 10},
                    "probability": 0.11
                },
                {
                    "name": "Five Year Plan",
                    "description": "Central planning boosts production",
                    "effects": {"stone": 300, "wood": 300, "food": 400},
                    "probability": 0.08
                }
            ],
            "theocracy": [
                {
                    "name": "Divine Revelation",
                    "description": "Religious vision inspires the faithful",
                    "effects": {"happiness": 25, "tech_level": 1},
                    "probability": 0.09
                },
                {
                    "name": "Religious Festival",
                    "description": "Holy celebration unites the people",
                    "effects": {"happiness": 18, "food": 200},
                    "probability": 0.12
                }
            ],
            "anarchy": [
                {
                    "name": "Chaos Erupts",
                    "description": "Lawlessness brings both opportunity and danger",
                    "effects": {"gold": 300, "happiness": -15, "soldiers": -10},
                    "probability": 0.15
                },
                {
                    "name": "Spontaneous Organization",
                    "description": "Citizens self-organize for mutual benefit",
                    "effects": {"citizens": 60, "happiness": 12},
                    "probability": 0.10
                }
            ]
        }

    async def start_random_events(self, bot):
        """Start the random events loop"""
        if self.running:
            return
            
        self.running = True
        logger.info("Random events system started")
        
        while self.running:
            try:
                await asyncio.sleep(1800)  # Check every 30 minutes
                await self.process_random_events(bot)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in random events loop: {e}")
                await asyncio.sleep(300)  # Wait 5 minutes before retrying

    def stop_random_events(self):
        """Stop the random events loop"""
        self.running = False
        logger.info("Random events system stopped")

    async def process_random_events(self, bot):
        """Process random events for all civilizations"""
        if getattr(self.db, "breaker", None) is not None and self.db.breaker.is_open():
            return  # quota: skip cycle entirely
        try:
            # Stale snapshot up to 15 min (shares the happiness loop's
            # bulk query when recent) instead of a fresh N-doc stream
            # every 30 min on top of it.
            civilizations = await asyncio.to_thread(
                lambda: self.db.get_all_civilizations(max_stale_age=900))
            
            if not civilizations:
                return
                
            # Check for global events first
            await self._check_global_events(bot, civilizations)
            
            # Process local events for each civilization
            for civ in civilizations:
                if civ.get("is_bot"):
                    continue
                await self._check_local_events(bot, civ)
                
        except Exception as e:
            if getattr(self.db, "breaker", None) is not None and \
                    self.db.breaker.note_error(e, "random events"):
                return
            logger.error(f"Error processing random events: {e}")

    async def _check_global_events(self, bot, civilizations):
        """Check and process global events (players only)."""
        civilizations = [c for c in civilizations
                         if not c.get("is_bot")]
        if not civilizations:
            return
        for event in self.global_events:
            if random.random() < event["probability"]:
                if event.get("global", False):
                    # Apply to all civilizations
                    affected_civs = []
                    for civ in civilizations:
                        await asyncio.to_thread(
                            self._apply_event_effects, civ['user_id'],
                            event["effects"], civ)
                        affected_civs.append(civ['name'])
                        
                    # Log global event
                    await asyncio.to_thread(
                        self.db.log_event, None, "global_event",
                        event["name"], event["description"])
                    
                    # Announce globally (simplified)
                    logger.info(f"Global event triggered: {event['name']} - {len(affected_civs)} civilizations affected")
                    
                else:
                    # Apply to random civilization
                    target_civ = random.choice(civilizations)
                    await asyncio.to_thread(
                        self._apply_event_effects, target_civ['user_id'],
                        event["effects"], target_civ)
                    await asyncio.to_thread(
                        self.db.log_event, target_civ['user_id'], "global_event",
                        event["name"], event["description"])
                    
                    # Try to notify the affected user
                    await self._notify_user_of_event(bot, target_civ['user_id'], event)
                    
                break  # Only one global event per cycle

    async def _check_local_events(self, bot, civ):
        """Check and process local events for a civilization"""
        user_id = civ['user_id']
        ideology = civ.get('ideology', '')
        
        # Apply ideology modifier to event frequency
        base_chance = 0.15  # 15% base chance per 30-minute cycle
        
        if ideology == 'anarchy':
            event_modifier = self._get_anarchy_modifier(civ)
            base_chance *= event_modifier
            
        if random.random() < base_chance:
            # Sometimes the "random event" is interactive instead: a
            # choice event with buttons, DM'd in place of the usual
            # random-event DM (same DM volume). If the player is on
            # choice-event cooldown or already has one pending, fall
            # through to a normal local event.
            if random.random() < CHOICE_EVENT_LOCAL_SHARE:
                if await self.offer_choice_event(bot, user_id):
                    return

            # Choose event type
            available_events = self.local_events.copy()
            
            # Add ideology-specific events
            if ideology in self.ideology_events:
                available_events.extend(self.ideology_events[ideology])
                
            # Weight events by probability
            event = self._select_weighted_event(available_events)
            
            if event:
                # Apply effects (blocking Firestore -> thread)
                await asyncio.to_thread(self._apply_event_effects, user_id, event["effects"], civ)

                # Log event
                await asyncio.to_thread(
                    self.db.log_event, user_id, "random_event",
                    event["name"], event["description"])
                
                # Notify user
                await self._notify_user_of_event(bot, user_id, event)

    async def offer_choice_event(self, bot, user_id, channel=None):
        """Offer a choice event to one player; True if one was offered.

        Sends buttons to `channel` if given, else DMs the player (the
        random-events path). Returns False on cooldown / no civ / an
        already-pending event, so callers can fall back to a normal
        local event. If the DM fails the pending event stays live:
        the player can resume it with .event before it expires, after
        which the default outcome applies on their next .event.
        """
        user_id = str(user_id)
        result = await asyncio.to_thread(
            start_choice_event, self.db, user_id)
        if result.get("status") != "offered":
            return False
        event, instance_id = result["event"], result["instance_id"]

        async def _on_resolve(choice_id):
            resolution = await asyncio.to_thread(
                resolve_choice_event, self.db, user_id,
                instance_id, choice_id)
            civ_manager = getattr(bot, "civ_manager", None)
            if civ_manager is not None:
                civ_manager._invalidate_civ(user_id)
            return resolution

        view = ChoiceEventView(int(user_id), event, _on_resolve)
        try:
            if channel is not None:
                msg = await channel.send(
                    embed=choice_event_embed(event), view=view)
            else:
                user = await bot.fetch_user(int(user_id))
                msg = await user.send(
                    content="📰 Something is happening in your "
                            "civilization — your call:",
                    embed=choice_event_embed(event), view=view)
            view.message = msg
        except Exception as e:
            logger.debug(f"Could not deliver choice event to {user_id}: {e}")
        await asyncio.to_thread(
            self.db.log_event, user_id, "choice_event_offered",
            event["name"], event["description"])
        return True

    def _select_weighted_event(self, events):
        """Select an event based on probability weights"""
        weighted_events = []
        for event in events:
            weight = int(event["probability"] * 1000)  # Convert to integer weight
            weighted_events.extend([event] * weight)
            
        return random.choice(weighted_events) if weighted_events else None

    def _apply_event_effects(self, user_id, effects, civ=None):
        """Apply event effects. civ: optional bulk dict to skip the
        per-civ re-read (only territory effects need a fresh doc)."""
        try:
            if civ is None or 'land_size' in effects:
                civ = self.db.get_civilization(user_id)
            if not civ:
                return
                
            # Separate effects by category
            resource_effects = {}
            population_effects = {}
            military_effects = {}
            territory_effects = {}
            
            for effect, value in effects.items():
                if effect in ['gold', 'food', 'wood', 'stone']:
                    resource_effects[effect] = value
                elif effect in ['citizens', 'happiness', 'hunger']:
                    population_effects[effect] = value
                elif effect in ['soldiers', 'spies', 'tech_level']:
                    military_effects[effect] = value
                elif effect in ['land_size']:
                    territory_effects[effect] = value
                    
            # Apply effects using civilization manager methods
            from bot.civilization import CivilizationManager
            civ_manager = CivilizationManager(self.db)
            
            if resource_effects:
                civ_manager.update_resources(user_id, resource_effects)
            if population_effects:
                civ_manager.update_population(user_id, population_effects)
            if military_effects:
                civ_manager.update_military(user_id, military_effects)
            if territory_effects:
                # Handle territory updates
                territory = civ['territory']
                for effect, value in territory_effects.items():
                    territory[effect] = max(100, territory.get(effect, 1000) + value)  # Minimum 100 km²
                self.db.update_civilization(user_id, {"territory": territory})
                
        except Exception as e:
            logger.error(f"Error applying event effects for user {user_id}: {e}")

    def _get_anarchy_modifier(self, civ):
        """Get event frequency modifier for anarchy ideology"""
        # Anarchy causes events to happen twice as often
        return 2.0

    async def _notify_user_of_event(self, bot, user_id, event):
        """Notify a user about a random event"""
        try:
            user = await bot.fetch_user(int(user_id))
            
            # Determine event color based on effects
            color = self._get_event_color(event["effects"])
            
            embed = create_embed(
                f"📰 Random Event: {event['name']}",
                event["description"],
                color
            )
            
            # Add effects description
            effects_text = self._format_event_effects(event["effects"])
            embed.add_field(name="Effects", value=effects_text, inline=False)
            
            await user.send(embed=embed)
            
        except Exception as e:
            logger.debug(f"Could not notify user {user_id} of event: {e}")

    def _get_event_color(self, effects):
        """Determine embed color based on event effects"""
        positive_score = 0
        negative_score = 0
        
        positive_effects = ['gold', 'food', 'wood', 'stone', 'citizens', 'happiness', 'soldiers', 'spies', 'tech_level', 'land_size']
        negative_effects = ['hunger']
        
        for effect, value in effects.items():
            if effect in positive_effects and value > 0:
                positive_score += 1
            elif effect in positive_effects and value < 0:
                negative_score += 1
            elif effect in negative_effects and value > 0:
                negative_score += 1
            elif effect in negative_effects and value < 0:
                positive_score += 1
                
        if positive_score > negative_score:
            return discord.Color.green()
        elif negative_score > positive_score:
            return discord.Color.red()
        else:
            return discord.Color.blue()

    def _format_event_effects(self, effects):
        """Format event effects for display"""
        effect_lines = []
        
        effect_icons = {
            'gold': '🪙', 'food': '🌾', 'wood': '🪵', 'stone': '🪨',
            'citizens': '👤', 'happiness': '😊', 'hunger': '🍽️',
            'soldiers': '⚔️', 'spies': '🕵️', 'tech_level': '🔬',
            'land_size': '🏞️'
        }
        
        for effect, value in effects.items():
            icon = effect_icons.get(effect, '📊')
            if value > 0:
                effect_lines.append(f"{icon} +{format_number(value)} {effect.replace('_', ' ').title()}")
            else:
                effect_lines.append(f"{icon} {format_number(value)} {effect.replace('_', ' ').title()}")
                
        return '\n'.join(effect_lines) if effect_lines else "No direct effects"

    async def trigger_manual_event(self, bot, user_id, event_name):
        """Manually trigger a specific event (for admin use)"""
        try:
            # Find event in all event lists
            all_events = self.global_events + self.local_events
            for ideology_events in self.ideology_events.values():
                all_events.extend(ideology_events)
                
            target_event = None
            for event in all_events:
                if event["name"].lower() == event_name.lower():
                    target_event = event
                    break
                    
            if not target_event:
                return False
                
            # Apply event
            await asyncio.to_thread(self._apply_event_effects, user_id, target_event["effects"])
            await asyncio.to_thread(
                self.db.log_event, user_id, "manual_event",
                target_event["name"], target_event["description"])
            
            # Notify user
            await self._notify_user_of_event(bot, user_id, target_event)
            
            return True
            
        except Exception as e:
            logger.error(f"Error triggering manual event: {e}")
            return False

    def get_event_statistics(self):
        """Get statistics about recent events"""
        try:
            events = self.db.get_recent_events(100)
            
            # Count events by type
            event_types = {}
            for event in events:
                event_type = event['event_type']
                event_types[event_type] = event_types.get(event_type, 0) + 1
                
            # Count events by name
            event_names = {}
            for event in events:
                name = event['title']
                event_names[name] = event_names.get(name, 0) + 1
                
            return {
                "total_events": len(events),
                "event_types": event_types,
                "event_names": event_names,
                "recent_events": events[:10]  # Last 10 events
            }
            
        except Exception as e:
            logger.error(f"Error getting event statistics: {e}")
            return {}
