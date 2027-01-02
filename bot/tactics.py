"""AI staff offense simulation (deterministic core, no Discord/DB).

This is a real simulation of the game's own combat models, not
flavour text. Every probability mirrors the resolution code in
bot/commands/military.py:

* Land (.attack): total strength = trained soldiers x10 x
  ground-tech multiplier (+15%/level) + spies x5
  + ships/planes (strength x branch tech) + land/10000, scaled by
  the level multiplier 0.5..2.0; attacker roll = frontal variance
  U(0.85,1.15), defender U(0.85,1.15) (battle_tactics constants,
  shared verbatim with resolution); capped battle modifiers
  (counter/terrain/trait/capital/bot home defence), morale,
  ideology modifiers, capped underdog defender bonus.
  Losses mirror _process_attack_*.
* Sea (.navalattack): naval strength = sum(count x strength x
  naval_tech), rolls U(0.85,1.15), loss fractions from the command.
  Ship counter-matchups (SHIP_TYPES counters/weak_against) are
  modelled as an effectiveness modifier and labelled as such —
  the game itself does not apply them.
* Air (.airattack): air strength vs defender air + 0.1 x defender
  soldiers, rolls U(0.85,1.15), loss fractions from the command.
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
                         expand_owned,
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

# ------------------------------------------------------------ formations
# Formation effects are a modelled tactics layer on top of the game's
# combat maths (like ship counters): they change the simulated
# probability/losses/requirements, and are labelled as modelled in
# output. The underlying .attack/.navalattack/.airattack resolution
# is unchanged.
FORMATIONS = {
    # key: (domain, display, summary, requirement text)
    "spearhead": ("land", "⚡ Spearhead",
                  "Concentrated breakthrough; stronger with a tech "
                  "edge, bloodier either way", "50+ soldiers"),
    "pincer": ("land", "🦀 Double pincer",
               "Two-front flanking envelopment; lower losses",
               "2+ shared border fronts"),
    "echelon": ("land", "📐 Echelon assault",
                "Staggered tech/manpower waves; much lower losses, "
                "slower kill", "30+ soldiers"),
    "concentrated": ("land", "🎯 Concentrated assault",
                     "Mass everything on one push", "10+ soldiers"),
    "attrition": ("land", "🛡️ Attrition screen",
                  "Screen and drain them; low losses, low assault "
                  "odds until the ratio flips", "10+ soldiers"),
    "shock": ("land", "💥 Shock assault",
              "All-out first wave; biggest punch, heaviest losses",
              "100+ soldiers"),
    "infiltration": ("land", "🥷 Infiltration",
                     "Spy-guided weak-point attack; low losses",
                     "3+ spies, 30+ soldiers"),
    "guerrilla_war": ("land", "🌲 Guerrilla war",
                      "Punch up when outnumbered; terrain fighting",
                      "20+ soldiers"),
    "defensive": ("land", "🧱 Defensive counterattack",
                  "Absorb, then counter; safest land option, "
                  "weakest breakthrough", "10+ soldiers"),
    "blockade": ("sea", "🌊 Naval blockade",
                 "Strangle income (-30%, 2h in game) under ship "
                 "superiority; low ship losses", "5+ ships"),
    "taskforce": ("sea", "🚢 Carrier/task-force strike",
                  "Capital-ship strike group; heavy enemy ship "
                  "losses, higher own risk",
                  "3+ ships incl. carrier/battleship for full effect"),
    "escort": ("sea", "🛟 Convoy escort/screen",
               "Screened sea control; safest sea option, weak "
               "offensive punch", "2+ ships"),
    "amphibious": ("sea", "🏖️ Amphibious landing",
                   "Fleet covers a beachhead landing; naval "
                   "superiority decides the landing penalty",
                   "3+ ships, 50+ soldiers, within 2 subregion hops"),
    "wolfpack": ("sea", "🐺 Submarine wolfpack",
                 "Subs hunt capital ships; weak vs screens",
                 "2+ submarines"),
    "minefield": ("sea", "💣 Minefield / coastal denial",
                  "Deny their coast; safest sea option",
                  "2+ ships"),
    "carpet": ("air", "🧨 Carpet bombing",
               "Maximum destruction, maximum plane losses",
               "2+ bombers"),
    "interdiction": ("air", "🚧 Interdiction",
                     "Cut supply lines; balanced kills, low losses",
                     "1+ attacker or bomber"),
    "superiority": ("air", "✈️ Air superiority first",
                    "Fighters sweep air/AA, then ground support",
                    "1+ fighter"),
    "bombing": ("air", "💣 Bombing run",
                "Bomber-heavy strike; maximum soldier kills, "
                "highest plane losses", "1+ bomber"),
    "cas": ("air", "🛩️ Close air support",
            "Attackers work the front line; balanced kills/losses",
            "1+ attacker, target within 1 hop for full effect"),
    "stealth": ("air", "🕵️ Stealth strike",
                "Spy-guided strike halves AA effect; very low "
                "plane losses", "3+ spies, 1+ plane"),
}
FORMATION_ALIASES = {
    "screen": "attrition", "counterattack": "defensive",
    "defence": "defensive", "defense": "defensive",
    "carrier": "taskforce", "task-force": "taskforce",
    "task_force": "taskforce", "strike": "taskforce",
    "convoy": "escort", "landing": "amphibious",
    "beachhead": "amphibious", "air-superiority": "superiority",
    "bombing-run": "bombing", "close-air-support": "cas",
    "close": "cas", "stealth-strike": "stealth",
}
DOMAINS = ("land", "sea", "air", "combined")
# Multi-word phrases recognised by the option parser, longest first.
_PHRASES = {
    "close air support": "cas", "air superiority": "superiority",
    "task force": "taskforce", "convoy escort": "escort",
    "amphibious landing": "amphibious", "bombing run": "bombing",
    "stealth strike": "stealth", "attrition screen": "attrition",
    "double pincer": "pincer", "concentrated assault": "concentrated",
    "echelon assault": "echelon", "naval blockade": "blockade",
}


def formation_catalogue():
    """Human-readable formation list grouped by domain."""
    lines = []
    for domain in ("land", "sea", "air"):
        lines.append(f"**{domain.title()}**")
        for key, (dom, name, summary, req) in FORMATIONS.items():
            if dom == domain:
                lines.append(f"• `{key}` {name} — {summary} "
                             f"(needs: {req})")
    lines.append("Prefix any with `combined` (e.g. `combined "
                 "echelon`) to simulate sea/air softening first.")
    return "\n".join(lines)


def parse_tactics_options(text):
    """Parse '.tactics @rival [level] [domain] [formation] [launch]'.

    Backward compatible with '[level] [launch]'. Also accepts
    formation=<name>, domain=<name>, level=<n> and multi-word
    formation phrases. Returns dict with level/domain/formation/
    launch/list_formations/error keys."""
    out = {"level": 0, "domain": None, "formation": None,
           "launch": False, "list_formations": False, "error": None,
           "strategy": None, "province": None,
           "battle_tactic": None}
    rest = f" {(text or '').strip().lower()} "
    for phrase, key in sorted(_PHRASES.items(),
                              key=lambda kv: -len(kv[0])):
        if f" {phrase} " in rest:
            out["formation"] = key
            rest = rest.replace(f" {phrase} ", " ")
    for token in rest.split():
        if "=" in token:
            name, _, value = token.partition("=")
            if name in ("formation", "form"):
                token = value
            elif name == "domain":
                if value in DOMAINS:
                    out["domain"] = value
                    continue
                out["error"] = f"Unknown domain `{value}`"
                return out
            elif name == "level":
                token = value
            elif name in ("battle", "battle_tactic", "bt"):
                from bot.battle_tactics import normalize_tactic
                out["battle_tactic"] = normalize_tactic(value)
                if not out["battle_tactic"]:
                    out["error"] = f"Unknown battle tactic `{value}`"
                    return out
                continue
            elif name in ("strategy", "strat"):
                from bot.province_campaign import normalize_strategy
                out["strategy"] = normalize_strategy(value)
                if not out["strategy"]:
                    out["error"] = f"Unknown strategy `{value}`"
                    return out
                continue
            elif name == "province":
                out["province"] = value.replace("_", " ")  # partial ok, resolved later
                continue
            else:
                out["error"] = f"Unknown option `{token}`"
                return out
        if token in ("launch", "execute", "go"):
            out["launch"] = True
        elif token in ("plan", "simulate", "sim"):
            out["launch"] = False
        elif token in ("formations", "formation-list", "list"):
            out["list_formations"] = True
        elif token in DOMAINS:
            out["domain"] = token
        elif token.isdigit():
            out["level"] = int(token)
        elif token in FORMATIONS or token in FORMATION_ALIASES:
            out["formation"] = FORMATION_ALIASES.get(token, token)
        else:
            out["error"] = (f"Unknown tactic option `{token}` — try "
                            f"`.formations` for the list")
            return out
    if out["formation"] and not out["domain"]:
        out["domain"] = FORMATIONS[out["formation"]][0]
    return out


def level_multiplier(level):
    return 0.5 + (level - 1) * (1.5 / 9)


def attack_cost(level):
    return (int(10 * (1 + (level - 1) * 0.1)),
            int(200 * (1 + (level - 1) * 0.15)))


def _roll_probability(attacker, defender, defender_scale=1.0,
                      tactic="frontal"):
    """Exact P(attacker wins) — delegates to
    battle_tactics.roll_probability, the same constants the
    resolution code rolls, so sim and game cannot drift."""
    from bot.battle_tactics import roll_probability
    return roll_probability(attacker, defender, tactic=tactic,
                            defender_scale=defender_scale)


def win_probability(attacker_strength, defender_strength, level,
                    shares_border=True, tactic="frontal"):
    """P(one .attack wins) for pre-modifier strengths at `level`,
    frontal baseline: level multiplier + capped underdog bonus,
    exact shared rolls. (plan_offense layers ideology / battle
    modifiers / morale on top via the same helpers.)"""
    if not shares_border:
        return 0.0  # land warfare requires a border
    from bot.battle_tactics import underdog_mult
    atk = attacker_strength * level_multiplier(level)
    ratio = defender_strength / max(1.0, atk)
    return _roll_probability(
        atk, defender_strength,
        defender_scale=underdog_mult(ratio), tactic=tactic)


# ---------------------------------------------------------------- forces
def domain_strengths(civ, navy, air, tech, training):
    """Mirror MilitaryCommands._calculate_military_strength, split
    by domain so land/sea/air can be simulated separately."""
    mil = civ.get("military") or {}
    soldiers, spies = mil.get("soldiers", 0), mil.get("spies", 0)
    lvl = (training or {}).get("level", 0)
    mult = TRAINING_LEVELS[lvl] if lvl < len(TRAINING_LEVELS) else 1.0
    boosted = min(soldiers, MAX_BOOSTED_SOLDIERS)
    from bot.battle_tactics import ground_tech_mult
    ground = ((soldiers - boosted) + boosted * mult) * 10 \
        * ground_tech_mult((tech or {}).get("ground_tech", 1)) \
        + spies * 5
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
        return {PROVINCE_TO_SUBREGION[p]
                for p in expand_owned(provinces)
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
                 defender_border=None, level=None, at_war=True,
                 domain=None, formation=None):
    if formation is not None:
        formation = FORMATION_ALIASES.get(
            str(formation).lower(), str(formation).lower())
        if formation not in FORMATIONS:
            raise ValueError(f"Unknown formation: {formation}")
    if domain is not None and domain not in DOMAINS:
        raise ValueError(f"Unknown domain: {domain}")
    atk = domain_strengths(attacker, atk_navy, atk_air, atk_tech,
                           atk_training)
    dfn = domain_strengths(defender, def_navy, def_air, def_tech,
                           def_training)
    geo = geography(attacker_provinces, defender_provinces)
    shares = geo["shares_border"]
    has_port = bool((attacker or {}).get("has_port"))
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

    # Ideology + battle modifiers + morale exactly as .attack
    # applies them (shared battle_tactics helpers; frontal vs
    # the defender's stored stance, no province terrain/capital
    # since the plan does not pick a province).
    from bot import battle_tactics as _bt
    atk_roll_mod, def_roll_mod = _bt.ideology_roll_mults(
        attacker, defender)
    _stance = _bt.normalize_tactic(
        defender.get("defense_stance")) or "frontal"
    _mod_atk, _mod_def, _mod_lines = _bt.battle_modifiers(
        attacker, defender, "frontal", _stance,
        strength_ratio=atk["total"] / max(1.0, dfn["total"]))
    atk_roll_mod *= _mod_atk
    def_roll_mod *= _mod_def * _bt.morale_mult(defender)

    def land_prob(lv, atk_total=None, def_total=None):
        a = (atk["total"] if atk_total is None else atk_total) * atk_roll_mod
        d = (dfn["total"] if def_total is None else def_total) * def_roll_mod
        # Capped underdog bonus (shared helper, no spirit proc).
        ratio = d / max(1.0, a * level_multiplier(lv))
        return _roll_probability(
            a * level_multiplier(lv), d,
            defender_scale=_bt.underdog_mult(ratio))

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
        "feasible": atk_soldiers >= 10 and (shares or has_port),
        "probability": land_p if (shares or has_port) else None,
        "own_losses": f"~{land_own:g} soldiers",
        "enemy_losses": f"~{land_enemy:g} soldiers",
        "note": f"Level {chosen}, cost {s_cost} soldiers/{g_cost:,} gold"
                + ("; ⚓ port expedition — no border needed"
                   if has_port and not shares else
                   "" if shares else
                   "; BLOCKED: no shared border — expand toward "
                   "them or build a ⚓ port (.buildport)"),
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
    formation_name, formation_note = _formation({
        "atk_soldiers": atk_soldiers, "ground_ratio": ground_ratio,
        "air_ratio": air_ratio, "border_pairs": geo["border_pairs"],
        "overseas": geo["overseas"], "ships": ships, "planes": planes,
        "tech_edge": tech_edge})

    # ---- selectable formations: real modelled effects per domain
    navy, air_f = atk_navy or {}, atk_air or {}
    spies = a_mil.get("spies", 0)

    def evaluate(key, domain_override=None):
        dom, display, summary, req = FORMATIONS[key]
        use_domain = domain_override or dom
        result = {"key": key, "name": display, "domain": use_domain,
                  "native_domain": dom, "summary": summary,
                  "requirement": req, "feasible": True, "reason": None,
                  "probability": None, "own_losses": "—",
                  "enemy_losses": "—", "own_loss_units": 0.0,
                  "allocation": "", "effects": "", "score": -1.0}
        if use_domain not in (dom, "combined"):
            result.update(feasible=False, reason=(
                f"{display} is a {dom} formation — it cannot be run "
                f"as {use_domain}. Try `.tactics @rival {dom} {key}` "
                f"or `combined {key}`."))
            return result
        combined = use_domain == "combined"
        soft_def = softened_def if combined else dfn["total"]
        extra_own = ((f" + ~{air_own:g} planes" if planes else "")
                     + (f" + ~{sea_own:g} ships" if ships >= 5 else "")
                     ) if combined else ""
        extra_units = (air_own + sea_own) if combined else 0.0

        def land_result(atk_mult, own_mult, enemy_mult, allocation,
                        effects):
            prob = land_prob(chosen, atk_total=atk["total"] * atk_mult,
                             def_total=soft_def)
            own, enemy = _expected_land_losses(
                prob, chosen, atk_soldiers, def_soldiers,
                margin * atk_mult)
            own, enemy = own * own_mult, enemy * enemy_mult
            if combined:
                enemy += air_kills
            result.update(
                probability=prob,
                own_losses=f"~{own:.1f} soldiers{extra_own}",
                enemy_losses=f"~{enemy:.1f} soldiers",
                own_loss_units=own + extra_units,
                allocation=allocation, effects=effects)
            return result

        def sea_result(atk_mult, own_mult, enemy_mult, allocation,
                       effects, def_mult=1.0):
            prob = _roll_probability(sea_eff * atk_mult,
                                     dfn["sea"] * def_mult)
            own, enemy = sea_own * own_mult, sea_enemy * enemy_mult
            result.update(
                probability=prob, own_losses=f"~{own:.1f} ships",
                enemy_losses=f"~{enemy:.1f} ships",
                own_loss_units=own, allocation=allocation,
                effects=effects)
            return result

        def air_result(atk_mult, own_mult, enemy_mult, allocation,
                       effects, def_mult=1.0):
            prob = _roll_probability(atk["air"] * atk_mult,
                                     air_def * def_mult)
            own, kills = air_own * own_mult, air_kills * enemy_mult
            result.update(
                probability=prob, own_losses=f"~{own:.1f} planes",
                enemy_losses=f"~{kills:.1f} soldiers",
                own_loss_units=own, allocation=allocation,
                effects=effects)
            return result

        def impossible(reason):
            result.update(feasible=False, reason=reason)
            return result

        s = atk_soldiers
        if key == "spearhead":
            if s < 50:
                return impossible(f"Spearhead needs 50+ soldiers "
                                  f"(you have {s}).")
            mult = min(1.20, 1.08 + 0.03 * max(0, tech_edge))
            land_result(mult, 1.35, 1.20,
                        f"{int(s*.65):,} spearhead / {int(s*.35):,} "
                        f"exploitation echelon",
                        f"attack x{mult:.2f} (tech edge "
                        f"{tech_edge:+d}), own losses x1.35")
        elif key == "pincer":
            pairs = geo["border_pairs"]
            if len(pairs) < 2:
                return impossible(
                    f"Pincer needs 2+ shared border fronts — you "
                    f"have {len(pairs)}"
                    + (f" ({pairs[0][0]}→{pairs[0][1]})" if pairs
                       else " (no shared border)")
                    + ". One front cannot envelop; try spearhead/"
                      "concentrated, or take a second border province.")
            fronts = " + ".join(f"{a}→{d}" for a, d in pairs[:3])
            land_result(1.15, 0.85, 1.10,
                        f"40/40/20 across {len(pairs)} fronts "
                        f"({fronts})",
                        "flanking attack x1.15, own losses x0.85")
        elif key == "echelon":
            if s < 30:
                return impossible(f"Echelon needs 30+ soldiers "
                                  f"(you have {s}).")
            mult = min(1.15, 1.05 + 0.02 * max(0, tech_edge))
            land_result(mult, 0.70, 0.90,
                        f"waves {int(s*.4):,}/{int(s*.35):,}/"
                        f"{int(s*.25):,}",
                        f"attack x{mult:.2f}, own losses x0.70, "
                        f"enemy losses x0.90 (slower kill)")
        elif key == "concentrated":
            if s < 10:
                return impossible("Concentrated assault needs 10+ "
                                  "soldiers.")
            land_result(1.08, 1.15, 1.10,
                        f"{int(s*.8):,} main push / {int(s*.2):,} "
                        f"reserve", "attack x1.08, own losses x1.15")
        elif key == "attrition":
            if s < 10:
                return impossible("Attrition screen needs 10+ soldiers.")
            land_result(0.92, 0.45, 0.80,
                        f"{int(s*.3):,} screen / {int(s*.7):,} held "
                        f"back", "attack x0.92, own losses x0.45 — "
                        "drain first, assault later")
        elif key == "defensive":
            if s < 10:
                return impossible("Defensive counterattack needs 10+ "
                                  "soldiers.")
            land_result(0.85, 0.50, 1.00,
                        f"{int(s*.6):,} dug in / {int(s*.4):,} "
                        f"counterattack reserve",
                        "attack x0.85, own losses x0.50")
        elif key == "shock":
            if s < 100:
                return impossible(f"Shock assault needs 100+ soldiers (you have {s}).")
            land_result(1.25, 1.60, 1.30, f"{int(s*.9):,} first wave",
                        "attack x1.25, own losses x1.60")
        elif key == "infiltration":
            if spies < 3 or s < 30:
                return impossible(f"Infiltration needs 3+ spies + 30+ soldiers (you have {spies} spies, {s} soldiers).")
            land_result(1.12, 0.60, 1.05, f"{spies} spies mark weak points, {int(s*.5):,} infiltrate",
                        "attack x1.12, own losses x0.60")
        elif key == "guerrilla_war":
            if s < 20:
                return impossible("Guerrilla war needs 20+ soldiers.")
            mult = 1.20 if ground_ratio < 0.8 else 0.95
            land_result(mult, 0.55, 0.90, f"{int(s*.7):,} dispersed cells",
                        f"attack x{mult:.2f} ({'outnumbered bonus' if mult>1 else 'no bonus: you are stronger'}), own losses x0.55")
        elif key == "wolfpack":
            subs = navy.get("submarine", 0)
            if subs < 2:
                return impossible(f"Wolfpack needs 2+ submarines (you have {subs}).")
            sea_result(1.18, 0.80, 1.35, f"{subs} submarines hunt capital ships",
                       "sea attack x1.18, enemy ship losses x1.35")
        elif key == "minefield":
            if ships < 2:
                return impossible(f"Minefield needs 2+ ships (you have {ships}).")
            sea_result(0.90, 0.40, 0.70, f"{ships} ships lay mines",
                       "sea attack x0.90, own losses x0.40")
        elif key == "carpet":
            if air_f.get("bomber", 0) < 2:
                return impossible("Carpet bombing needs 2+ bombers.")
            air_result(1.18, 1.45, 1.70, f"{air_f['bomber']} bombers saturate",
                       "air attack x1.18, kills x1.70, own losses x1.45")
        elif key == "interdiction":
            if not (air_f.get("attacker") or air_f.get("bomber")):
                return impossible("Interdiction needs 1+ attacker or bomber.")
            air_result(1.02, 0.70, 1.10, "strike supply lines",
                       "air attack x1.02, own losses x0.70")
        elif key == "blockade":
            if ships < 5:
                return impossible(f"Blockade needs 5+ ships (game "
                                  f"rule; you have {ships}). Build "
                                  f"{5-ships} more via .buildship.")
            superior = sea_eff > dfn["sea"]
            sea_result(1.10 if superior else 0.95, 0.80, 0.90,
                       f"all {ships} ships on blockade stations",
                       ("ship superiority: sea attack x1.10, own "
                        "losses x0.80; in game -30% enemy income/2h"
                        if superior else
                        "NO ship superiority: sea attack x0.95 — "
                        "blockade will be contested; -30% income/2h "
                        "if it holds"))
        elif key == "taskforce":
            if ships < 3:
                return impossible(f"Task-force strike needs 3+ ships "
                                  f"(you have {ships}).")
            capital = navy.get("aircraft_carrier", 0) \
                + navy.get("battleship", 0)
            mult = 1.15 if navy.get("aircraft_carrier") else \
                1.08 if capital else 1.0
            sea_result(mult, 1.10, 1.25,
                       f"{ships} ships concentrated, capital ships "
                       f"({capital}) centre",
                       f"sea attack x{mult:.2f}"
                       + ("" if capital else
                          " (no carrier/battleship: no strike bonus)")
                       + ", enemy ship losses x1.25")
        elif key == "escort":
            if ships < 2:
                return impossible(f"Escort/screen needs 2+ ships "
                                  f"(you have {ships}).")
            sea_result(0.95, 0.55, 0.80,
                       f"{ships} ships in screen formation",
                       "sea attack x0.95, own losses x0.55")
        elif key == "amphibious":
            if (ships < 3 and not has_port) or s < 50:
                return impossible(f"Amphibious landing needs 3+ ships "
                                  f"(or a ⚓ port) and 50+ soldiers "
                                  f"(you have {ships} ships, "
                                  f"{s} soldiers).")
            if hops is not None and hops > 2 and not has_port:
                return impossible(f"Target is {hops} subregion hops "
                                  f"away — landing logistics cap at "
                                  f"2 hops. Stage closer first.")
            naval_ratio = sea_eff / max(1.0, dfn["sea"])
            mult = 0.78 + 0.22 * min(1.0, naval_ratio)
            prob = land_prob(chosen, atk_total=atk["total"] * mult,
                             def_total=softened_def)
            own, enemy = _expected_land_losses(
                prob, chosen, s, def_soldiers, margin * mult)
            own = own * 1.20
            result.update(
                probability=prob,
                own_losses=f"~{own:.1f} soldiers + "
                           f"~{sea_own*0.5:.1f} ships",
                enemy_losses=f"~{enemy + air_kills:.1f} soldiers",
                own_loss_units=own + sea_own * 0.5,
                allocation=f"{ships} ships cover, {int(s*.6):,} "
                           f"beachhead / {int(s*.4):,} follow-on",
                effects=f"landing attack x{mult:.2f} from naval "
                        f"ratio {naval_ratio:.2f} (1.00 = full "
                        f"superiority, 0.78 = contested); coast "
                        f"data does not exist in game, so landing "
                        f"site = adjacent subregion, not a real coast")
            result["domain"] = "combined" if combined else "sea"
        elif key == "superiority":
            if not air_f.get("fighter"):
                return impossible("Air superiority needs 1+ fighter "
                                  "(.buildplane fighter).")
            share = air_f["fighter"] / max(1, planes)
            mult = 1.05 + 0.15 * share
            air_result(mult, 0.85, 0.90,
                       f"{air_f['fighter']} fighters sweep, rest "
                       f"strike under cover",
                       f"air attack x{mult:.2f} (fighter share "
                       f"{share:.0%}), own losses x0.85")
        elif key == "bombing":
            if not air_f.get("bomber"):
                return impossible("Bombing run needs 1+ bomber "
                                  "(.buildplane bomber).")
            air_result(1.10, 1.20, 1.40,
                       f"{air_f['bomber']} bombers centre, escorts "
                       f"around", "air attack x1.10, enemy soldier "
                       "kills x1.40, own losses x1.20")
        elif key == "cas":
            if not air_f.get("attacker"):
                return impossible("Close air support needs 1+ "
                                  "attacker (.buildplane attacker).")
            far = hops is not None and hops > 1
            air_result(0.90 if far else 1.05, 0.90, 1.20,
                       f"{air_f['attacker']} attackers on the front "
                       f"line",
                       ("target beyond attacker range (1 hop): air "
                        "attack x0.90 advisory penalty" if far else
                        "air attack x1.05, enemy kills x1.20"))
        elif key == "stealth":
            if spies < 3 or planes < 1:
                return impossible(f"Stealth strike needs 3+ spies and "
                                  f"1+ plane (you have {spies} spies, "
                                  f"{planes} planes).")
            air_result(1.0, 0.60, 0.90,
                       f"{spies} spies guide {planes} planes in",
                       "defender air/AA x0.85 (spy-guided), own "
                       "losses x0.60", def_mult=0.85)
        if result["probability"] is not None:
            result["score"] = result["probability"] - min(
                0.10, result["own_loss_units"] / 1000)
        return result

    all_formations = [evaluate(k) for k in FORMATIONS]
    feasible_forms = [f for f in all_formations if f["feasible"]]
    recommended_formation = (max(feasible_forms,
                                 key=lambda f: f["score"])
                             if feasible_forms else None)
    if formation:
        chosen_formation = evaluate(formation, domain)
    elif domain:
        pool = [evaluate(k, domain) for k in FORMATIONS]
        pool = [f for f in pool if f["feasible"]]
        chosen_formation = (max(pool, key=lambda f: f["score"])
                            if pool else evaluate(
                                next(iter(FORMATIONS)), domain))
    else:
        chosen_formation = recommended_formation
    delta = None
    if (chosen_formation and recommended_formation
            and chosen_formation["probability"] is not None):
        delta = {
            "win_points": round((chosen_formation["probability"]
                                 - recommended_formation["probability"])
                                * 100, 1),
            "own_loss_units": round(
                chosen_formation["own_loss_units"]
                - recommended_formation["own_loss_units"], 1),
            "is_recommended": (chosen_formation["key"]
                               == recommended_formation["key"]
                               and chosen_formation["domain"]
                               == recommended_formation["domain"]),
        }

    # Exact build-up to flip land odds to ~65% at recommended level.
    build = []
    if land_p < 0.65:
        # Soldiers needed: each adds 10 x ground-tech strength.
        lo_s, hi_s = 0, 100000
        for _ in range(40):
            mid = (lo_s + hi_s) // 2
            if land_prob(chosen, atk_total=atk["total"] + mid * 10
                         * _bt.ground_tech_mult(
                             (atk_tech or {}).get(
                                 "ground_tech", 1))) >= 0.65:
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

    # ---- military-system realism layer (transparent proxies)
    hops_val = hops if hops is not None else 3
    supply_strain = min(1.0, hops_val / 4)  # 0 adjacent .. 1 far
    domains_present = sum([atk_soldiers >= 10, ships >= 1, planes >= 1])
    realism = {
        "force_ratio": atk["total"] / max(1.0, dfn["total"]),
        "ground_ratio": ground_ratio,
        "naval_superiority": sea_eff / max(1.0, dfn["sea"]),
        "air_superiority": atk["air"] / max(1.0, air_def),
        "aa_strength": def_soldiers * 0.1,
        "counter_modifier": counter_mod, "counter_dominant": dominant,
        "in_range_air": in_range_air, "total_air": atk["air"],
        "supply_strain": supply_strain,
        "logistics": ("adjacent front, supply lines short"
                      if hops_val <= 1 else
                      f"{hops_val} subregion hops — supply strain "
                      f"{supply_strain:.0%} (modelled from distance; "
                      f"no supply system in game)"),
        "combined_arms": (
            f"{domains_present}/3 domains present"
            + (" — full synergy, softening simulated"
               if domains_present == 3 else
               " — missing domain = no softening from it, "
               "defender can concentrate")),
        "readiness": (
            f"training x{atk['training_multiplier']:.1f} on first "
            f"{MAX_BOOSTED_SOLDIERS} soldiers (game), "
            f"{spies} spies intel"
            + (" (stealth options open)" if spies >= 3 else "")
            + "; morale/weather/terrain not modelled — no such "
              "data in game"),
        "defender_advantage": (
            "battle modifiers x%.2f atk / x%.2f def (counter, "
            "capital/bot home defence, morale, ideology; capped)"
            % (atk_roll_mod, def_roll_mod)),
        "intensity": f"level {chosen} = attack x"
                     f"{level_multiplier(chosen):.2f}, cost "
                     f"{s_cost} soldiers/{g_cost:,} gold",
    }
    risks = []
    if chosen_formation and not chosen_formation["feasible"]:
        risks.append(chosen_formation["reason"])
    if not at_war:
        risks.append("Not at war — declare first (.declare).")
    if not affordable(chosen):
        risks.append(f"Level {chosen} unaffordable right now "
                     f"({s_cost} soldiers/{g_cost:,} gold).")
    if supply_strain >= 0.5:
        risks.append("Long supply line (modelled): expect slower "
                     "reinforcement than the simulation's losses.")
    if planes and in_range_air < atk["air"]:
        risks.append("Part of your air force is out of advisory "
                     "range for this distance.")
    if ships and sea_eff <= dfn["sea"]:
        risks.append("No naval superiority — sea phases contested.")
    if planes and atk["air"] <= air_def:
        risks.append("No air superiority vs their air + AA.")

    chosen_prob = (chosen_formation["probability"]
                   if chosen_formation else None)
    prob = chosen_prob if chosen_prob is not None else \
        (best["probability"] or 0.0)
    verdict = ("🟢 Favourable — launch window open." if prob >= 0.75 else
               "🟡 Contested — winnable, expect real losses." if prob >= 0.55 else
               "🟠 Risky — build up first." if prob >= 0.35 else
               "🔴 Unfavourable — do not launch yet.")
    if chosen_formation and not chosen_formation["feasible"]:
        verdict = "⛔ Formation impossible with current forces/geography."
    return {
        "verdict": verdict, "routes": routes, "best_route": best,
        "formation": (chosen_formation["name"]
                      if chosen_formation else formation_name),
        "formation_note": (chosen_formation["allocation"]
                           if chosen_formation
                           and chosen_formation["feasible"]
                           else formation_note),
        "chosen_formation": chosen_formation,
        "recommended_formation": recommended_formation,
        "formation_options": all_formations,
        "formation_delta": delta, "realism": realism,
        "risks": risks, "domain": domain, "formation_key": formation,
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
