"""AI staff offense simulation (deterministic core, no Discord/DB).

This is a real simulation of the game's own combat models, not
flavour text. Every probability mirrors the resolution code in
bot/commands/military.py:

* Land (.attack): total strength = trained soldiers x10 + spies x5
  + ships/planes (strength x branch tech) + land/10000, scaled by
  the level multiplier 0.5..2.0; rolls U(0.8,1.2) both sides;
  land attacks require a shared border (adjacency); ideology modifiers;
  underdog defender bonus. Losses mirror _process_attack_*.
* Sea (.navalattack): naval strength = sum(count x strength x
  naval_tech), rolls U(0.8,1.2), loss fractions from the command.
  Ship counter-matchups (SHIP_TYPES counters/weak_against) are
  modelled as an effectiveness modifier and labelled as such —
  the game itself does not apply them.
* Air (.airattack): air strength vs defender air + 0.1 x defender
  soldiers, rolls U(0.8,1.2), loss fractions from the command.
  Plane range (fighter 0 / attacker 1 / bomber 2 subregions) is
  checked against the subregion-graph distance; the game does not
  enforce range, so out-of-range air power is reported separately
  instead of silently counted.
* Geography: provinces -> subregions -> continents from
  bot.regions; distance = BFS hops over SUBREGION_DATA neighbours;
  shared border = adjacent subregions (same rule as .attack).
  The game has NO terrain/coast/elevation data, so none is
  invented — that gap is stated in the plan.
* Combined arms: expected softening from sea/air phases (expected
  defender soldier/ship losses) is fed back into the land
  probability, so the combined route is simulated, not asserted.

The optional LLM staff note (BasicCommands.generate_ai_response,
when a key is configured) receives these computed numbers and may
only flavour them; with no key the plan is already complete.
"""
from collections import deque

from bot.regions import (PROVINCE_TO_SUBREGION, SUBREGION_DATA,
                         SUBREGION_TO_CONTINENT)

SHIP_STRENGTH = {"frigate": 10, "destroyer": 20, "battleship": 40,
                 "aircraft_carrier": 50, "submarine": 15}
SHIP_COUNTERS = {"frigate": [], "destroyer": ["frigate", "submarine"],
                 "battleship": ["destroyer", "submarine"],
                 "aircraft_carrier": ["frigate", "destroyer", "submarine"],
                 "submarine": ["battleship"]}
PLANE_STRENGTH = {"fighter": 15, "attacker": 25, "bomber": 40}
PLANE_RANGE = {"fighter": 0, "attacker": 1, "bomber": 2}
TRAINING_LEVELS = [1.0, 1.5, 2.0, 3.0]
MAX_BOOSTED_SOLDIERS = 300


def level_multiplier(level):
    return 0.5 + (level - 1) * (1.5 / 9)


def attack_cost(level):
    return (int(10 * (1 + (level - 1) * 0.1)),
            int(200 * (1 + (level - 1) * 0.15)))


def _roll_probability(attacker, defender, defender_scale=1.0):
    """Exact P(A*U(0.8,1.2) > D*scale*U(0.8,1.2)) by integration."""
    a, d = max(1e-9, float(attacker)), max(1e-9, float(defender))
    t = d * defender_scale / a
    lo, hi = 0.8, 1.2

    def p_above(cut):
        return 1.0 if cut <= 0.8 else 0.0 if cut >= 1.2 else (1.2 - cut) / 0.4

    n, h = 200, (hi - lo) / 200
    total = sum((1 if i in (0, n) else 4 if i % 2 else 2)
                * p_above(t * (lo + i * h)) for i in range(n + 1))
    return max(0.0, min(1.0, total * h / 3 / (hi - lo)))


def win_probability(attacker_strength, defender_strength, level,
                    shares_border=True):
    if not shares_border:
        return 0.0  # land warfare requires a border
    return _roll_probability(
        attacker_strength * level_multiplier(level), defender_strength,
        defender_scale=1.0)


# ---------------------------------------------------------------- forces
def domain_strengths(civ, navy, air, tech, training):
    """Mirror MilitaryCommands._calculate_military_strength, split
    by domain so land/sea/air can be simulated separately."""
    mil = civ.get("military") or {}
    soldiers, spies = mil.get("soldiers", 0), mil.get("spies", 0)
    lvl = (training or {}).get("level", 0)
    mult = TRAINING_LEVELS[lvl] if lvl < len(TRAINING_LEVELS) else 1.0
    boosted = min(soldiers, MAX_BOOSTED_SOLDIERS)
    ground = ((soldiers - boosted) + boosted * mult) * 10 + spies * 5
    sea = sum((navy or {}).get(k, 0) * v * (tech or {}).get("naval_tech", 1)
              for k, v in SHIP_STRENGTH.items())
    air_p = sum((air or {}).get(k, 0) * v * (tech or {}).get("air_tech", 1)
                for k, v in PLANE_STRENGTH.items())
    territory = (civ.get("territory") or {}).get("land_size", 0) / 10000
    return {"ground": ground, "sea": sea, "air": air_p,
            "territory": territory,
            "total": ground + sea + air_p + territory,
            "training_multiplier": mult}


def counter_modifier(own_navy, enemy_navy):
    """Modelled (not game-enforced) ship matchup modifier: share of
    own hulls that counter the enemy's dominant types, capped ±15%."""
    own = sum((own_navy or {}).values())
    enemy = {k: v for k, v in (enemy_navy or {}).items() if v}
    if not own or not enemy:
        return 1.0, None
    enemy_total = sum(enemy.values())
    score = 0.0
    for ship, count in (own_navy or {}).items():
        if not count:
            continue
        countered = sum(enemy.get(t, 0) for t in SHIP_COUNTERS.get(ship, []))
        score += (count / own) * (countered / enemy_total)
    modifier = 1.0 + max(-0.15, min(0.15, (score - 0.25) * 0.4))
    dominant = max(enemy, key=enemy.get)
    return modifier, dominant


# ---------------------------------------------------------------- geography
def geography(attacker_provinces, defender_provinces):
    def subs(provinces):
        return {PROVINCE_TO_SUBREGION[p] for p in provinces or []
                if p in PROVINCE_TO_SUBREGION}
    a_subs, d_subs = subs(attacker_provinces), subs(defender_provinces)
    # BFS over subregion neighbour graph from any attacker subregion.
    distance, frontier = None, deque((s, 0) for s in a_subs)
    seen = set(a_subs)
    while frontier:
        sub, hops = frontier.popleft()
        if sub in d_subs:
            distance = hops
            break
        for nb in SUBREGION_DATA.get(sub, {}).get("neighbours", []):
            if nb not in seen:
                seen.add(nb)
                frontier.append((nb, hops + 1))
    border_pairs = [(a, d) for a in a_subs for d in d_subs
                    if d in SUBREGION_DATA.get(a, {}).get("neighbours", [])
                    or a == d]
    a_cont = {SUBREGION_TO_CONTINENT.get(s) for s in a_subs} - {None}
    d_cont = {SUBREGION_TO_CONTINENT.get(s) for s in d_subs} - {None}
    return {
        "attacker_subregions": sorted(a_subs),
        "defender_subregions": sorted(d_subs),
        "attacker_continents": sorted(a_cont),
        "defender_continents": sorted(d_cont),
        "distance_hops": distance,  # 0 same, 1 adjacent, None unknown
        "shares_border": bool(border_pairs),
        "border_pairs": border_pairs,
        "overseas": bool(a_cont and d_cont and not (a_cont & d_cont)),
        "known": bool(a_subs and d_subs),
    }


# ---------------------------------------------------------------- routes
def _expected_land_losses(prob, level, atk_soldiers, def_soldiers, margin):
    """Mirror _process_attack_victory/defeat loss formulas (means)."""
    dmg = level_multiplier(level)
    win_own = min(5, atk_soldiers)  # randint(2,8) mean
    win_enemy = min(int(win_own * margin * dmg), def_soldiers)
    lose_own = min(int(10 * margin * dmg), atk_soldiers)  # randint(5,15)
    lose_enemy = min(3.5, def_soldiers)  # randint(2,5) mean
    return (round(prob * win_own + (1 - prob) * lose_own, 1),
            round(prob * win_enemy + (1 - prob) * lose_enemy, 1))


def _formation(plan_ctx):
    """Formation from actual force ratios/geography, with allocation."""
    soldiers = plan_ctx["atk_soldiers"]
    ratio, pairs = plan_ctx["ground_ratio"], plan_ctx["border_pairs"]
    if plan_ctx["overseas"] and plan_ctx["ships"] >= 5:
        return ("🌊 Naval blockade + landing",
                f"Blockade with {plan_ctx['ships']} ships (-30% enemy "
                f"income, 2h), land {int(soldiers*0.6):,} as the "
                f"beachhead spearhead, {int(soldiers*0.4):,} follow-on.")
    if plan_ctx["air_ratio"] >= 1.3 and plan_ctx["planes"] >= 3:
        return ("✈️ Air superiority first",
                f"Fighters sweep, attackers/bombers strike the "
                f"garrison, then {int(soldiers*0.7):,} advance under "
                f"air cover, {int(soldiers*0.3):,} reserve.")
    if len(pairs) >= 2:
        fronts = " + ".join(f"{a}→{d}" for a, d in pairs[:3])
        return ("🦀 Double pincer",
                f"Split across {len(pairs)} border fronts ({fronts}): "
                f"{int(soldiers*0.4):,} / {int(soldiers*0.4):,} on the "
                f"wings, {int(soldiers*0.2):,} central reserve.")
    if ratio >= 1.5:
        return ("⚡ Spearhead",
                f"{int(soldiers*0.65):,} concentrated on the weakest "
                f"border sector, {int(soldiers*0.35):,} echeloned "
                f"behind to exploit the breakthrough.")
    if plan_ctx["tech_edge"] >= 2:
        return ("📐 Echelon assault",
                f"Tech edge +{plan_ctx['tech_edge']}: staggered waves "
                f"of {int(soldiers*0.4):,} / {int(soldiers*0.35):,} / "
                f"{int(soldiers*0.25):,} so quality beats quantity.")
    if ratio >= 0.9:
        return ("🎯 Concentrated assault",
                f"Mass {int(soldiers*0.8):,} on one push, "
                f"{int(soldiers*0.2):,} reserve — parity punishes "
                f"half-measures.")
    return ("🛡️ Attrition screen",
            f"Screen with {int(soldiers*0.3):,}, keep "
            f"{int(soldiers*0.7):,} back while siege/blockade/spies "
            f"drain them; assault only after the ratio flips.")


def plan_offense(attacker, defender, *, atk_navy=None, atk_air=None,
                 def_navy=None, def_air=None, atk_tech=None,
                 def_tech=None, atk_training=None, def_training=None,
                 attacker_provinces=None, defender_provinces=None,
                 defender_border=None, level=None, at_war=True):
    atk = domain_strengths(attacker, atk_navy, atk_air, atk_tech,
                           atk_training)
    dfn = domain_strengths(defender, def_navy, def_air, def_tech,
                           def_training)
    geo = geography(attacker_provinces, defender_provinces)
    shares = geo["shares_border"]
    a_mil, d_mil = attacker.get("military") or {}, defender.get("military") or {}
    atk_soldiers, def_soldiers = a_mil.get("soldiers", 0), d_mil.get("soldiers", 0)
    ships = sum((atk_navy or {}).values())
    def_ships = sum((def_navy or {}).values())
    planes = sum((atk_air or {}).values())
    def_planes = sum((def_air or {}).values())
    gold = (attacker.get("resources") or {}).get("gold", 0)

    def affordable(lv):
        s, g = attack_cost(lv)
        return atk_soldiers >= s and gold >= g

    # Ideology roll modifiers exactly as .attack applies them.
    atk_roll_mod = def_roll_mod = 1.0
    if attacker.get("ideology") == "fascism":
        atk_roll_mod *= 1.1
    if defender.get("ideology") == "fascism":
        def_roll_mod *= 1.1
    if attacker.get("ideology") == "destruction":
        atk_roll_mod *= 1.15
        def_roll_mod *= 0.9
    if defender.get("ideology") == "pacifist":
        def_roll_mod *= 0.85

    def land_prob(lv, atk_total=None, def_total=None):
        a = (atk["total"] if atk_total is None else atk_total) * atk_roll_mod
        d = (dfn["total"] if def_total is None else def_total) * def_roll_mod
        # Underdog bonus: defender roll grows when heavily outmatched.
        ratio = d / max(1.0, a * level_multiplier(lv))
        scale = 1.0
        if ratio < 0.5:
            scale *= 1 + (0.5 - ratio) * 0.8
        return _roll_probability(a * level_multiplier(lv), d, scale)

    recommended = next(
        (lv for lv in range(1, 11)
         if affordable(lv) and land_prob(lv) >= 0.65), None)
    if recommended is None:
        aff = [lv for lv in range(1, 11) if affordable(lv)]
        recommended = max(aff) if aff else 1
    chosen = max(1, min(10, int(level))) if level else recommended
    s_cost, g_cost = attack_cost(chosen)
    margin = max(0.2, (atk["total"] * level_multiplier(chosen))
                 / max(1.0, dfn["total"]))
    land_p = land_prob(chosen)
    land_own, land_enemy = _expected_land_losses(
        land_p, chosen, atk_soldiers, def_soldiers, margin)
    routes = [{
        "name": "🪖 Land assault (.attack)",
        "feasible": atk_soldiers >= 10 and shares,
        "probability": land_p if shares else None, "own_losses": f"~{land_own:g} soldiers",
        "enemy_losses": f"~{land_enemy:g} soldiers",
        "note": f"Level {chosen}, cost {s_cost} soldiers/{g_cost:,} gold"
                + ("" if shares else
                   "; BLOCKED: no shared border — expand toward them"),
    }]

    # Sea route.
    counter_mod, dominant = counter_modifier(atk_navy, def_navy)
    sea_eff = atk["sea"] * counter_mod
    sea_p = _roll_probability(sea_eff, dfn["sea"]) if ships else 0.0
    sea_own = round(sea_p * min(int(ships * 0.1), ships)
                    + (1 - sea_p) * min(int(ships * 0.4 * max(
                        0.2, dfn["sea"] / max(1.0, sea_eff))), ships), 1)
    sea_enemy = round(sea_p * min(int(ships * 0.3 * max(
        0.2, sea_eff / max(1.0, dfn["sea"]))), def_ships)
        + (1 - sea_p) * min(int(ships * 0.1), def_ships), 1)
    routes.append({
        "name": "🚢 Sea battle (.navalattack)", "feasible": ships >= 1,
        "probability": sea_p if ships else None,
        "own_losses": f"~{sea_own:g} ships" if ships else "—",
        "enemy_losses": f"~{sea_enemy:g} ships" if ships else "—",
        "note": (f"{ships} vs {def_ships} ships, naval tech "
                 f"{(atk_tech or {}).get('naval_tech',1)} vs "
                 f"{(def_tech or {}).get('naval_tech',1)}"
                 + (f"; counters vs their {dominant}-heavy fleet "
                    f"modelled x{counter_mod:.2f}" if dominant else "")
                 if ships else "No ships — .buildship first"),
    })

    # Air route, split in-range vs total (range not game-enforced).
    hops = geo["distance_hops"]
    in_range_air = sum(
        (atk_air or {}).get(k, 0) * v * (atk_tech or {}).get("air_tech", 1)
        for k, v in PLANE_STRENGTH.items()
        if hops is None or PLANE_RANGE[k] >= hops)
    air_def = dfn["air"] + def_soldiers * 0.1
    air_p = _roll_probability(atk["air"], air_def) if planes else 0.0
    air_own = round(air_p * min(int(planes * 0.15), planes)
                    + (1 - air_p) * min(int(planes * 0.3 * max(
                        0.2, air_def / max(1.0, atk["air"]))), planes), 1)
    air_kills = round(air_p * min(
        int(def_soldiers * 0.1 * max(0.2, atk["air"] / max(1.0, air_def))),
        def_soldiers), 1)
    routes.append({
        "name": "✈️ Air strike (.airattack)", "feasible": planes >= 1,
        "probability": air_p if planes else None,
        "own_losses": f"~{air_own:g} planes" if planes else "—",
        "enemy_losses": f"~{air_kills:g} soldiers" if planes else "—",
        "note": (f"{planes} vs {def_planes} planes + ground AA "
                 f"({def_soldiers*0.1:.0f}); distance "
                 f"{hops if hops is not None else '?'} hop(s), "
                 f"in-range air power {in_range_air:.0f}/{atk['air']:.0f} "
                 f"(range advisory, not game-enforced)"
                 if planes else "No planes — .buildplane first"),
    })

    # Combined: expected air kills + blockade drain soften defender,
    # then land assault re-simulated against the reduced strength.
    softened_def = max(1.0, dfn["total"] - air_kills * 10
                       - sea_enemy * 20)
    combined_p = land_prob(chosen, def_total=softened_def)
    if ships >= 5 or planes >= 1:
        routes.append({
            "name": "🧩 Combined arms (sea/air → land)",
            "feasible": atk_soldiers >= 10,
            "probability": combined_p,
            "own_losses": f"~{land_own:g} soldiers"
                          + (f" + ~{air_own:g} planes" if planes else "")
                          + (f" + ~{sea_own:g} ships" if ships >= 5 else ""),
            "enemy_losses": f"~{land_enemy + air_kills:g} soldiers"
                            + (f" + ~{sea_enemy:g} ships" if ships else ""),
            "note": "Softening simulated first, land odds recomputed "
                    "against the reduced defender"
                    + ("; blockade available (5+ ships)" if ships >= 5
                       else ""),
        })

    feasible = [r for r in routes if r["feasible"]
                and r["probability"] is not None]
    best = (max(enumerate(feasible),
                key=lambda ir: ir[1]["probability"] + 0.002 * ir[0])[1]
            if feasible else routes[0])  # ties favour combined arms
    ground_ratio = atk["ground"] / max(1.0, dfn["ground"])
    air_ratio = atk["air"] / max(1.0, air_def)
    tech_edge = ((atk_tech or {}).get("ground_tech", 1)
                 - (def_tech or {}).get("ground_tech", 1))
    formation, formation_note = _formation({
        "atk_soldiers": atk_soldiers, "ground_ratio": ground_ratio,
        "air_ratio": air_ratio, "border_pairs": geo["border_pairs"],
        "overseas": geo["overseas"], "ships": ships, "planes": planes,
        "tech_edge": tech_edge})

    # Exact build-up to flip land odds to ~65% at recommended level.
    build = []
    if land_p < 0.65:
        # Soldiers needed: each adds ~10 strength (trained cap aside).
        lo_s, hi_s = 0, 100000
        for _ in range(40):
            mid = (lo_s + hi_s) // 2
            if land_prob(chosen, atk_total=atk["total"] + mid * 10) >= 0.65:
                hi_s = mid
            else:
                lo_s = mid + 1
        if hi_s:
            build.append(f"+{hi_s:,} soldiers (~{hi_s*20:,} gold via "
                         f".buysoldiers) reaches ~65% land odds")
        if ships < 5 and geo["overseas"]:
            build.append(f"+{5-ships} ships unlocks .navalblockade "
                         f"for the overseas landing")
        if planes == 0:
            build.append("First bomber (40 air power x air tech) "
                         "opens the air-softening route")

    gaps = []
    if not geo["known"]:
        gaps.append("Province ownership unknown for one side — "
                    "border/distance assumed from available data.")
    gaps.append("No terrain/coast/elevation data exists in the "
                "game; geography = provinces/subregions/borders only.")
    if defender_border and defender_border.get("has_border"):
        gaps.append(f"Defender border: strength "
                    f"{defender_border.get('border_strength',0)}, "
                    f"{defender_border.get('border_soldiers',0)} "
                    f"soldiers posted (not in .attack maths).")

    prob = best["probability"] or 0.0
    verdict = ("🟢 Favourable — launch window open." if prob >= 0.75 else
               "🟡 Contested — winnable, expect real losses." if prob >= 0.55 else
               "🟠 Risky — build up first." if prob >= 0.35 else
               "🔴 Unfavourable — do not launch yet.")
    return {
        "verdict": verdict, "routes": routes, "best_route": best,
        "formation": formation, "formation_note": formation_note,
        "level": chosen, "recommended_level": recommended,
        "win_probability": land_p,
        "recommended_probability": land_prob(recommended),
        "strength_ratio": atk["total"] / max(1.0, dfn["total"]),
        "attacker_strength": atk, "defender_strength": dfn,
        "geography": geo, "build_up": build, "data_gaps": gaps,
        "soldier_cost": s_cost, "gold_cost": g_cost,
        "affordable": affordable(chosen), "at_war": at_war,
        "shares_border": shares,
        "tech": {"attacker": atk_tech or {}, "defender": def_tech or {}},
        "forces": {"atk_soldiers": atk_soldiers,
                   "def_soldiers": def_soldiers, "ships": ships,
                   "def_ships": def_ships, "planes": planes,
                   "def_planes": def_planes,
                   "spies": a_mil.get("spies", 0)},
    }


def ai_prompt(attacker_name, defender_name, plan):
    routes = "; ".join(
        f"{r['name']} {r['probability']:.0%}" if r["probability"] is not None
        else f"{r['name']} n/a" for r in plan["routes"])
    return (
        "You are the AI chief of staff in a Discord nation game. "
        f"{attacker_name} vs {defender_name}. Simulated routes: "
        f"{routes}. Best: {plan['best_route']['name']}. Formation: "
        f"{plan['formation']}. Geography: distance "
        f"{plan['geography']['distance_hops']} subregion hops, "
        f"overseas={plan['geography']['overseas']}. Write ONE punchy "
        "sentence of tactical advice (max 35 words) consistent with "
        "these numbers; invent no new odds.")
