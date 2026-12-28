"""Espionage (Phase 2): deliberate, capped spy operations.

Distinct from the pre-existing spy-flavoured commands, which are left
untouched:
  * ``.stealthbattle`` (military cog) — random sabotage/theft/intel.
  * ``.superspy`` (hyperitems cog) — consumes a Spy Network HyperItem.

``.spy`` instead lets the player pick one operation — scout, sabotage
or steal — with a gold cost, a success chance from relative
spies/tech/power, a per attacker+target cooldown, diminishing returns
and hard daily caps per target, so it stays fun rather than a griefing
or farming loop.

All state lives in one new Firestore collection, ``espionage``:
  * ``pair_{attacker_id}_{target_id}`` — cooldown + per-pair daily
    counters (attempts/successes/stolen/damage).
  * ``targetday_{target_id}_{YYYY-MM-DD}`` — per-target daily totals
    across *all* attackers (pile-on protection).
No existing document shape changes; civilization docs only receive the
same ``resources``/``military`` dict updates other commands already do.

Resource movement runs in ONE Firestore transaction (via
``Database._run_transaction``, the same helper ``conquer_territory``
uses) spanning attacker civ, target civ, both espionage docs — and,
for union members, every member copy of the shared
resources/military dicts, so union shared totals stay in sync instead
of being bypassed the way a plain transactional spend would.
"""
import math
from datetime import datetime, timedelta, timezone

from bot import config

COLLECTION = "espionage"

# ---- balance (see module docstring; caps are mandatory) ----
OPS = {
    "scout": {
        "label": "Scout", "emoji": "🔭", "cost_gold": 25, "min_spies": 1,
        "base_chance": 0.80, "cooldown_minutes": 20,
        "blurb": "Approximate military & resource report (±20%).",
    },
    "sabotage": {
        "label": "Sabotage", "emoji": "🧨", "cost_gold": 100, "min_spies": 3,
        "base_chance": 0.60, "cooldown_minutes": 90,
        "blurb": "Destroy 4% of their wood & stone (max 400 each).",
    },
    "steal": {
        "label": "Steal", "emoji": "💰", "cost_gold": 75, "min_spies": 3,
        "base_chance": 0.55, "cooldown_minutes": 90,
        "blurb": "Steal 4% of their gold (max 500).",
    },
    # Round 4 depth (2026-12-28): steal tech / propaganda /
    # counter-intel shield (.counterintel).
    "stealtech": {
        "label": "Steal Tech", "emoji": "🔬", "cost_gold": 300,
        "min_spies": 5, "base_chance": 0.45, "cooldown_minutes": 360,
        "blurb": "Copy their blueprints: +1 general tech level "
                 "(only if they're ahead of you, max 10).",
    },
    "propaganda": {
        "label": "Propaganda", "emoji": "📣", "cost_gold": 150,
        "min_spies": 4, "base_chance": 0.55, "cooldown_minutes": 180,
        "blurb": "Leaflets & rumours: their happiness −8, yours +3.",
    },
}
ALIASES = {"intel": "scout", "spy": "scout", "theft": "steal",
           "rob": "steal", "tech": "stealtech",
           "blueprints": "stealtech", "prop": "propaganda",
           "leaflets": "propaganda"}

# Counter-intel shield (.counterintel): bought defence vs ALL ops.
COUNTERINTEL_COST = 200
COUNTERINTEL_HOURS = 24
COUNTERINTEL_PENALTY = 0.15   # success-chance cut while shielded
PROPAGANDA_TARGET_HAPPINESS = -8
PROPAGANDA_ATTACKER_HAPPINESS = 3
MAX_TECH_LEVEL = 10

STEAL_PCT = 0.04
STEAL_CAP_PER_OP = 500
STEAL_DAILY_CAP_PER_TARGET = 1000     # across all attackers
SABOTAGE_PCT = 0.04
SABOTAGE_CAP_PER_OP = 400             # per resource (wood, stone)
SABOTAGE_DAILY_CAP_PER_TARGET = 800   # per resource, all attackers
DAMAGING_SUCCESSES_PER_TARGET_DAY = 6
SCOUTS_PER_PAIR_DAY = 8
CAUGHT_FINE_GOLD = 50
CAUGHT_SPY_LOSS = 1
MIN_CHANCE, MAX_CHANCE = 0.15, 0.92


def normalize_op(op):
    if not op:
        return None
    op = str(op).strip().lower()
    op = ALIASES.get(op, op)
    return op if op in OPS else None


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def civ_power(civ):
    """Same formula as CivilizationManager.get_civilization_power,
    but pure (no DB round-trip) so it can run inside the transaction
    on the snapshots already read."""
    civ = civ or {}
    resources = civ.get("resources") or {}
    population = civ.get("population") or {}
    military = civ.get("military") or {}
    territory = civ.get("territory") or {}
    bonuses = civ.get("bonuses") or {}
    total = (
        sum(_num(v) for v in resources.values()) // 25
        + _num(population.get("citizens"))
        + _num(military.get("soldiers")) * 3
        + _num(military.get("spies")) * 5
        + _num(military.get("tech_level"), 1) * 50
        + _num(territory.get("land_size")) // 500
        + max(0.0, _num(population.get("happiness")))
    )
    return int(total * (1 + _num(bonuses.get("defense_strength")) / 100))


def counterintel_active(civ, now=None):
    """True while the civ's .counterintel shield is up."""
    until = _parse_iso((civ or {}).get("counter_intel_until"))
    if until is None:
        return False
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return until > now


def success_chance(op, attacker, target, attacker_ground_tech=1,
                   target_ground_tech=1, now=None):
    """Base chance shifted by relative spies, tech and overall power.

    Every term is capped so no single stat can push an op to certainty
    or impossibility; the final chance is clamped to [0.15, 0.92].
    Ideology ``spy_success`` (anarchy 0.80 / terrorism 1.30 in config)
    and the previously-unused store/card spy bonuses are honoured,
    also capped.
    """
    spec = OPS[op]
    a_mil = (attacker or {}).get("military") or {}
    t_mil = (target or {}).get("military") or {}

    spy_term = 0.08 * math.log2((_num(a_mil.get("spies")) + 1)
                                / (_num(t_mil.get("spies")) + 1))
    spy_term = max(-0.16, min(0.16, spy_term))

    a_tech = _num(a_mil.get("tech_level"), 1) + _num(attacker_ground_tech, 1)
    t_tech = _num(t_mil.get("tech_level"), 1) + _num(target_ground_tech, 1)
    tech_term = max(-0.10, min(0.10, 0.02 * (a_tech - t_tech)))

    power_term = 0.05 * math.log10((civ_power(attacker) + 100)
                                   / (civ_power(target) + 100))
    power_term = max(-0.08, min(0.08, power_term))

    bonuses = (attacker or {}).get("bonuses") or {}
    bonus = min(_num(bonuses.get("spy_bonus")), 0.10) \
        + min(_num(bonuses.get("spy_effectiveness")), 20) / 200
    bonus = max(0.0, min(0.12, bonus))

    chance = spec["base_chance"] + spy_term + tech_term + power_term + bonus
    # Bot counter-intelligence by tier: HARD empires catch spies.
    if (target or {}).get("is_bot"):
        _tier = str((target or {}).get("bot_tier") or "medium").lower()
        chance -= {"easy": 0.0, "medium": 0.07,
                   "hard": 0.15}.get(_tier, 0.07)
    if counterintel_active(target, now):
        chance -= COUNTERINTEL_PENALTY
    ideology = (attacker or {}).get("ideology")
    modifier = (config.IDEOLOGY_MODIFIERS.get(ideology) or {}).get("spy_success")
    if modifier:
        chance *= modifier
    return max(MIN_CHANCE, min(MAX_CHANCE, chance))


def diminishing_multiplier(prior_successes_today):
    """Anti-farm: repeat successes vs the same target today pay less."""
    if prior_successes_today <= 0:
        return 1.0
    if prior_successes_today == 1:
        return 0.5
    return 0.25


def steal_amount(target_gold, prior_pair_successes=0, already_stolen_today=0):
    raw = int(max(0, _num(target_gold)) * STEAL_PCT
              * diminishing_multiplier(prior_pair_successes))
    amount = min(raw, STEAL_CAP_PER_OP,
                 max(0, STEAL_DAILY_CAP_PER_TARGET - int(already_stolen_today)))
    return max(0, amount)


def sabotage_damage(target_resources, prior_pair_successes=0,
                    damage_today=None):
    damage_today = damage_today or {}
    mult = diminishing_multiplier(prior_pair_successes)
    damage = {}
    for resource in ("wood", "stone"):
        raw = int(max(0, _num((target_resources or {}).get(resource)))
                  * SABOTAGE_PCT * mult)
        remaining = max(0, SABOTAGE_DAILY_CAP_PER_TARGET
                        - int(damage_today.get(resource, 0)))
        damage[resource] = max(0, min(raw, SABOTAGE_CAP_PER_OP, remaining))
    return damage


def _range(value, pct=0.20):
    value = max(0, int(_num(value)))
    return (int(value * (1 - pct)), math.ceil(value * (1 + pct)))


def scout_report(target):
    """Approximate (±20%) ranges — intel, not a live readout."""
    target = target or {}
    resources = target.get("resources") or {}
    military = target.get("military") or {}
    population = target.get("population") or {}
    territory = target.get("territory") or {}
    tech = int(_num(military.get("tech_level"), 1))
    return {
        "name": target.get("name", "Unknown"),
        "power": _range(civ_power(target)),
        "soldiers": _range(military.get("soldiers")),
        "spies": _range(military.get("spies")),
        "tech_level": (max(1, tech - 1), min(10, tech + 1)),
        "citizens": _range(population.get("citizens")),
        "land_size": _range(territory.get("land_size")),
        "resources": {r: _range(resources.get(r))
                      for r in ("gold", "food", "wood", "stone")},
    }


def pair_doc_id(attacker_id, target_id):
    return f"pair_{attacker_id}_{target_id}"


def target_day_doc_id(target_id, day_iso):
    return f"targetday_{target_id}_{day_iso}"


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


def cooldown_remaining(pair_doc, now):
    """Seconds left on the pair cooldown (0 if none/expired)."""
    until = _parse_iso((pair_doc or {}).get("cooldown_until"))
    if until is None:
        return 0
    return max(0, int((until - now).total_seconds()))


def _union_members(civ, own_id):
    members = ((civ or {}).get("union") or {}).get("members") or []
    members = [str(m) for m in members]
    return members if len(members) >= 2 and str(own_id) in members else [str(own_id)]


def _apply_deltas(civ, resource_deltas, military_deltas,
                  population_deltas=None):
    """New resources/military/population dicts with deltas applied.
    Resources/military clamp >= 0; happiness clamps to [-100, 100];
    tech_level clamps to MAX_TECH_LEVEL."""
    updates = {}
    if resource_deltas:
        resources = dict(civ.get("resources") or {})
        for key, delta in resource_deltas.items():
            resources[key] = max(0, int(_num(resources.get(key))) + int(delta))
        updates["resources"] = resources
    if military_deltas:
        military = dict(civ.get("military") or {})
        for key, delta in military_deltas.items():
            value = int(_num(military.get(key), 1 if key == "tech_level"
                             else 0)) + int(delta)
            if key == "tech_level":
                value = min(MAX_TECH_LEVEL, value)
            military[key] = max(0, value)
        updates["military"] = military
    if population_deltas:
        population = dict(civ.get("population") or {})
        for key, delta in population_deltas.items():
            value = int(_num(population.get(key), 50)) + int(delta)
            if key == "happiness":
                value = max(-100, min(100, value))
            population[key] = value
        updates["population"] = population
    return updates


def buy_counterintel(db, user_id, now=None):
    """Buy/refresh the 24h counter-intel shield for COUNTERINTEL_COST.
    Atomic spend + stamp. Returns {ok, reason, until, gold}."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    until = now + timedelta(hours=COUNTERINTEL_HOURS)
    ok, info = db.spend_resources_transactional(
        str(user_id), {"gold": COUNTERINTEL_COST},
        extra_updates={"counter_intel_until": _iso(until)})
    if not ok:
        return {"ok": False, "reason": info, "until": None,
                "cost": COUNTERINTEL_COST}
    return {"ok": True, "reason": "shielded", "until": _iso(until),
            "cost": COUNTERINTEL_COST,
            "gold": (info or {}).get("gold")}


def execute_operation(db, attacker_id, target_id, op, now=None, rng=None):
    """Run one operation atomically. Returns a result dict:

    status: "ok" (succeeded, undetected) | "caught" | "error"
    reason: machine-readable error/cooldown reason when status=error
    plus op/chance/cost/stolen/damage/report/penalty/cooldown fields.
    Errors never charge gold and never start the cooldown.
    """
    import random as _random
    rng = rng or _random
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    attacker_id, target_id = str(attacker_id), str(target_id)
    op = normalize_op(op)
    if op is None:
        return {"status": "error", "reason": "bad_op"}
    if attacker_id == target_id:
        return {"status": "error", "reason": "self_target", "op": op}
    spec = OPS[op]
    day_iso = now.date().isoformat()

    def _txn(txn):
        client = db.client
        civs = client.collection("civilizations")
        a_ref, t_ref = civs.document(attacker_id), civs.document(target_id)
        a_doc, t_doc = a_ref.get(transaction=txn), t_ref.get(transaction=txn)
        if not a_doc.exists:
            return {"status": "error", "reason": "no_attacker_civ", "op": op}
        if not t_doc.exists:
            return {"status": "error", "reason": "no_target_civ", "op": op}
        attacker, target = a_doc.to_dict() or {}, t_doc.to_dict() or {}

        a_members = _union_members(attacker, attacker_id)
        t_members = _union_members(target, target_id)
        if set(a_members) & set(t_members):
            return {"status": "error", "reason": "same_union", "op": op}

        # Read every doc we may write before writing any (Firestore
        # transaction rule; the fake client is lenient but real isn't).
        member_refs, member_docs = {}, {}
        for uid in dict.fromkeys(a_members + t_members):
            if uid in (attacker_id, target_id):
                continue
            ref = civs.document(uid)
            doc = ref.get(transaction=txn)
            if doc.exists:
                member_refs[uid] = ref
                member_docs[uid] = doc.to_dict() or {}
        pair_ref = client.collection(COLLECTION).document(
            pair_doc_id(attacker_id, target_id))
        pair_doc = pair_ref.get(transaction=txn)
        pair = pair_doc.to_dict() if pair_doc.exists else {}
        tday_ref = client.collection(COLLECTION).document(
            target_day_doc_id(target_id, day_iso))
        tday_doc = tday_ref.get(transaction=txn)
        tday = tday_doc.to_dict() if tday_doc.exists else {}
        a_tech_doc = client.collection("military_tech") \
            .document(attacker_id).get(transaction=txn)
        t_tech_doc = client.collection("military_tech") \
            .document(target_id).get(transaction=txn)
        a_ground = (a_tech_doc.to_dict() or {}).get("ground_tech", 1) \
            if a_tech_doc.exists else 1
        t_ground = (t_tech_doc.to_dict() or {}).get("ground_tech", 1) \
            if t_tech_doc.exists else 1

        # Per-pair daily counters reset when the stored day rolls over.
        if pair.get("day") != day_iso:
            pair = {**pair, "day": day_iso, "day_counts": {},
                    "day_success": {}, "day_stolen": 0,
                    "day_damage": {"wood": 0, "stone": 0}}
        remaining = cooldown_remaining(pair, now)
        if remaining > 0:
            return {"status": "error", "reason": "cooldown", "op": op,
                    "cooldown_remaining": remaining,
                    "attacker_name": attacker.get("name"),
                    "target_name": target.get("name")}

        a_military = attacker.get("military") or {}
        a_resources = attacker.get("resources") or {}
        if int(_num(a_military.get("spies"))) < spec["min_spies"]:
            return {"status": "error", "reason": "not_enough_spies", "op": op,
                    "min_spies": spec["min_spies"],
                    "spies": int(_num(a_military.get("spies")))}
        if int(_num(a_resources.get("gold"))) < spec["cost_gold"]:
            return {"status": "error", "reason": "insufficient_gold", "op": op,
                    "cost": spec["cost_gold"],
                    "gold": int(_num(a_resources.get("gold")))}

        prior_successes = int((pair.get("day_success") or {}).get(op, 0))
        stolen, damage = 0, {"wood": 0, "stone": 0}
        if op == "scout":
            if int((pair.get("day_counts") or {}).get("scout", 0)) \
                    >= SCOUTS_PER_PAIR_DAY:
                return {"status": "error", "reason": "daily_cap", "op": op}
        else:
            if int(tday.get("damaging_successes", 0)) \
                    >= DAMAGING_SUCCESSES_PER_TARGET_DAY:
                return {"status": "error", "reason": "daily_cap", "op": op}
            if op == "steal":
                stolen = steal_amount(
                    (target.get("resources") or {}).get("gold"),
                    prior_successes, tday.get("stolen_gold", 0))
                if stolen <= 0:
                    return {"status": "error", "reason": "nothing_to_steal",
                            "op": op}
            elif op == "sabotage":
                damage = sabotage_damage(target.get("resources"),
                                         prior_successes,
                                         tday.get("damage"))
                if not any(damage.values()):
                    return {"status": "error", "reason": "nothing_to_sabotage",
                            "op": op}
            elif op == "stealtech":
                a_tech = int(_num(a_military.get("tech_level"), 1))
                t_tech = int(_num(
                    (target.get("military") or {}).get("tech_level"), 1))
                if a_tech >= MAX_TECH_LEVEL or t_tech <= a_tech:
                    return {"status": "error",
                            "reason": "nothing_to_stealtech", "op": op,
                            "attacker_tech": a_tech,
                            "target_tech": t_tech}
            elif op == "propaganda":
                t_happy = int(_num(
                    (target.get("population") or {}).get("happiness"),
                    50))
                if t_happy <= -100:
                    return {"status": "error",
                            "reason": "nothing_to_propagandise",
                            "op": op}

        chance = success_chance(op, attacker, target, a_ground,
                                t_ground, now=now)
        succeeded = rng.random() < chance
        cost = spec["cost_gold"]

        a_res_delta, a_mil_delta = {"gold": -cost}, {}
        a_pop_delta, t_pop_delta = {}, {}
        t_res_delta = {}
        tech_gained = 0
        penalty = {"gold": 0, "spies": 0}
        if succeeded:
            if op == "steal":
                a_res_delta["gold"] += stolen
                t_res_delta["gold"] = -stolen
            elif op == "sabotage":
                t_res_delta = {r: -amt for r, amt in damage.items() if amt}
            elif op == "stealtech":
                a_mil_delta["tech_level"] = 1
                tech_gained = 1
            elif op == "propaganda":
                t_pop_delta["happiness"] = PROPAGANDA_TARGET_HAPPINESS
                a_pop_delta["happiness"] = \
                    PROPAGANDA_ATTACKER_HAPPINESS
        else:
            stolen, damage = 0, {"wood": 0, "stone": 0}
            # Caught: fine clamped to what's left after the op cost,
            # plus one spy — never a negative balance.
            penalty["gold"] = min(
                CAUGHT_FINE_GOLD,
                max(0, int(_num(a_resources.get("gold"))) - cost))
            penalty["spies"] = min(
                CAUGHT_SPY_LOSS, int(_num(a_military.get("spies"))))
            a_res_delta["gold"] -= penalty["gold"]
            if penalty["spies"]:
                a_mil_delta["spies"] = -penalty["spies"]

        now_iso = _iso(now)
        cooldown_until = now + timedelta(minutes=spec["cooldown_minutes"])
        # Attacker side (all union copies get the same delta).
        for uid in a_members:
            civ = attacker if uid == attacker_id else member_docs.get(uid)
            if civ is None:
                continue
            ref = a_ref if uid == attacker_id else member_refs[uid]
            updates = _apply_deltas(civ, a_res_delta, a_mil_delta,
                                    a_pop_delta)
            updates["last_active"] = now_iso
            txn.update(ref, updates)
        if t_res_delta or t_pop_delta:
            for uid in t_members:
                civ = target if uid == target_id else member_docs.get(uid)
                if civ is None:
                    continue
                ref = t_ref if uid == target_id else member_refs[uid]
                updates = _apply_deltas(civ, t_res_delta, {},
                                        t_pop_delta)
                updates["last_active"] = now_iso
                txn.update(ref, updates)

        day_counts = dict(pair.get("day_counts") or {})
        day_counts[op] = int(day_counts.get(op, 0)) + 1
        day_success = dict(pair.get("day_success") or {})
        if succeeded:
            day_success[op] = int(day_success.get(op, 0)) + 1
        day_damage = dict(pair.get("day_damage") or {})
        for resource, amount in damage.items():
            day_damage[resource] = int(day_damage.get(resource, 0)) + amount
        txn.set(pair_ref, {
            "attacker_id": attacker_id, "target_id": target_id,
            "last_op": op, "last_at": now_iso,
            "cooldown_until": _iso(cooldown_until),
            "day": day_iso, "day_counts": day_counts,
            "day_success": day_success,
            "day_stolen": int(pair.get("day_stolen", 0)) + stolen,
            "day_damage": day_damage,
            "total_ops": int(pair.get("total_ops", 0)) + 1,
            "total_caught": int(pair.get("total_caught", 0))
            + (0 if succeeded else 1),
        })
        tday_damage = dict(tday.get("damage") or {})
        for resource, amount in damage.items():
            tday_damage[resource] = int(tday_damage.get(resource, 0)) + amount
        txn.set(tday_ref, {
            "target_id": target_id, "day": day_iso,
            "attempts": int(tday.get("attempts", 0)) + 1,
            "damaging_successes": int(tday.get("damaging_successes", 0))
            + (1 if succeeded and op != "scout" else 0),
            "stolen_gold": int(tday.get("stolen_gold", 0)) + stolen,
            "damage": tday_damage,
        })

        return {
            "status": "ok" if succeeded else "caught",
            "op": op, "chance": chance, "cost": cost,
            "stolen": stolen, "damage": damage, "penalty": penalty,
            "tech_gained": tech_gained if succeeded else 0,
            "counterintel": counterintel_active(target, now),
            "report": scout_report(target) if succeeded and op == "scout"
            else None,
            "attacker_name": attacker.get("name"),
            "target_name": target.get("name"),
            "cooldown_minutes": spec["cooldown_minutes"],
            "cooldown_until": _iso(cooldown_until),
            "touched_user_ids": list(dict.fromkeys(a_members + t_members)),
        }

    result = db._run_transaction(_txn)
    if result.get("status") in ("ok", "caught"):
        db.invalidate_bulk_cache("civilizations")
    if result.get("status") == "caught":
        try:
            from bot import bot_reactions as _br
            _target = db.get_civilization(target_id) or {}
            _warning = _br.provoke(
                db, target_id, _target, attacker_id,
                f"spy:{op}", rng=rng)
            if _warning:
                result["bot_warning"] = _warning
        except Exception:
            pass
    return result
