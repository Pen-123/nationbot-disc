"""Battle tactics: province-by-province warfare with counters.

Pure logic (no Discord/DB). One won land battle captures ONE
bordering province (capital last); a nation falls only when its
last province goes. Attacker picks a tactic, defender has a stance
(players: .stance, bots: tier AI that adapts), terrain + nation
traits modify the roll, morale/fatigue punish spam and reward
momentum. The existing .tactics AI planner (bot/tactics.py) stays
the planning surface; this module is the battle resolution layer
it recommends from.
"""
import random

TACTICS = {
    "frontal": {"emoji": "⚔️", "label": "Frontal",
                "desc": "Raw power straight at them.",
                "casualty_mult": 1.0, "variance": (0.85, 1.15)},
    "flank": {"emoji": "🌀", "label": "Flank",
              "desc": "Outmaneuver a frontal/fortified line.",
              "casualty_mult": 0.85, "variance": (0.83, 1.17)},
    "siege": {"emoji": "🏰", "label": "Siege",
              "desc": "Slow, low casualties; breaks fortifications "
                      "(first win takes no province, next win does).",
              "casualty_mult": 0.45, "variance": (0.92, 1.08)},
    "blitz": {"emoji": "⚡", "label": "Blitz",
              "desc": "High variance (still the gamble); 35% chance of a second province, "
                      "heavy losses if it fails.",
              "casualty_mult": 1.5, "variance": (0.70, 1.34)},
    "guerrilla": {"emoji": "🌲", "label": "Guerrilla",
                  "desc": "Underdog/terrain fighting; punches up.",
                  "casualty_mult": 0.7, "variance": (0.82, 1.20)},
    "naval": {"emoji": "🚢", "label": "Naval landing",
              "desc": "Needs ships; strong vs coastal/island land.",
              "casualty_mult": 0.9, "variance": (0.83, 1.17)},
    "air": {"emoji": "✈️", "label": "Air support",
            "desc": "Needs planes; kills soldiers/morale, captures NOTHING.",
            "casualty_mult": 0.8, "variance": (0.84, 1.18)},
}
ALIASES = {"front": "frontal", "charge": "frontal",
           "flanking": "flank", "besiege": "siege",
           "lightning": "blitz", "guerilla": "guerrilla",
           "ambush": "guerrilla", "landing": "naval",
           "naval_landing": "naval", "airstrike": "air",
           "air_support": "air", "fortified": "siege",
           "land": "frontal", "ground": "frontal",
           "sea": "naval", "combined": "frontal",
           "defend": "frontal", "auto": None}

# Attacker tactic vs defender stance -> attacker strength multiplier.
COUNTERS = {
    "frontal": {"frontal": 1.0, "flank": 0.92, "siege": 0.88,
                "blitz": 1.08, "guerrilla": 0.88, "naval": 1.0,
                "air": 0.96},
    "flank": {"frontal": 1.20, "flank": 1.0, "siege": 1.12,
              "blitz": 0.92, "guerrilla": 0.85, "naval": 1.04,
              "air": 0.92},
    "siege": {"frontal": 1.08, "flank": 0.96, "siege": 1.15,
              "blitz": 0.88, "guerrilla": 0.92, "naval": 1.0,
              "air": 1.0},
    "blitz": {"frontal": 1.15, "flank": 1.08, "siege": 0.85,
              "blitz": 1.0, "guerrilla": 0.80, "naval": 1.08,
              "air": 0.96},
    "guerrilla": {"frontal": 1.12, "flank": 1.15, "siege": 0.92,
                  "blitz": 1.20, "guerrilla": 1.0, "naval": 0.92,
                  "air": 0.88},
    "naval": {"frontal": 1.08, "flank": 1.0, "siege": 1.04,
              "blitz": 0.96, "guerrilla": 0.92, "naval": 1.0,
              "air": 0.88},
    "air": {"frontal": 1.12, "flank": 1.08, "siege": 1.08,
            "blitz": 1.04, "guerrilla": 0.90, "naval": 1.12,
            "air": 1.0},
}

# ---- shared battle-resolution constants (single source of truth) ----
# .attack (commands/military.py), bot tick battles
# (bot_countries._resolve_bot_battle), .tactics sim (tactics.py)
# and .bots conquer odds (bot_countries._win_probability) ALL read
# these, so the sim/odds can never drift from resolution again.
# 2026-12-31 rebalance: rolls narrowed (frontal/defender
# U(0.8,1.2) -> U(0.85,1.15), blitz U(0.65,1.45) ->
# U(0.70,1.34)), tactic means centred ~1.0 (guerrilla used to
# average 1.075 = a hidden +7.5% and win 66% at equal strength),
# underdog spirit proc removed, stacked modifiers capped.
DEFENDER_ROLL = (0.85, 1.15)
# Total battle_modifiers output caps: worst-case swing
# 1.45/0.85 = 1.71x (was ~3.7x stacked, enough to flip a 2x army).
ATK_MULT_CAP = (0.85, 1.30)
DEF_MULT_CAP = (0.80, 1.45)
# Bot home defence by tier (inside battle_modifiers, so every
# surface sees it): HARD bots are genuinely hard to shift.
BOT_DEFENSE_MULT = {"easy": 1.12, "medium": 1.25, "hard": 1.42}
# Bot attacker edge by tier (inside the same capped stack):
# HARD bots hit harder too, not only defend harder.
BOT_ATTACK_MULT = {"easy": 1.03, "medium": 1.08, "hard": 1.15}


# Spoils nerf (2027-01-02): was 15% gold / 10% goods x level
# (a rich bot funded a 20k army in a few wins). Now 3%/2% with
# hard caps whatever the defender hoards.
SPOILS_RATES = {"gold": 0.03, "food": 0.02, "stone": 0.02,
                "wood": 0.02}
SPOILS_CAPS = {"gold": 2500, "food": 1000, "stone": 1000,
               "wood": 1000}


def spoils_of_war(defender_civ, level=5, mult=1.0):
    resources = (defender_civ or {}).get("resources") or {}
    damage = 0.5 + (max(1, min(10, int(level or 5))) - 1) * (1.5 / 9)
    out = {}
    for res, rate in SPOILS_RATES.items():
        have = max(0, int(resources.get(res) or 0))
        out[res] = min(have, SPOILS_CAPS[res],
                       int(have * rate * damage * mult))
    return out


def ground_tech_mult(tech):
    """Ground strength scale from ground/general tech level:
    +15%/level, tech 1..10 -> x1.0..x2.35. Ground tech used to
    be fetched and then ignored in .attack strength."""
    try:
        level = int(tech or 1)
    except (TypeError, ValueError):
        level = 1
    return 1.0 + 0.15 * (max(1, min(10, level)) - 1)


def underdog_mult(defender_ratio):
    """Defender roll bonus when outmatched >2:1
    (defender_ratio = defender/attacker effective strength).
    Max +10% (was +40% deterministic PLUS a 15% x1.5 spirit
    proc = up to x2.1 stacked). No random proc any more."""
    if defender_ratio >= 0.5:
        return 1.0
    return 1.0 + (0.5 - max(0.0, defender_ratio)) * 0.2


def ideology_roll_mults(attacker_civ, defender_civ):
    """(attacker, defender) ideology roll multipliers, shared by
    .attack, bot tick battles and the .tactics sim."""
    atk = dfn = 1.0
    if (attacker_civ or {}).get("ideology") == "fascism":
        atk *= 1.05
    if (defender_civ or {}).get("ideology") == "fascism":
        dfn *= 1.05
    if (attacker_civ or {}).get("ideology") == "destruction":
        atk *= 1.08
        dfn *= 0.95
    if (defender_civ or {}).get("ideology") == "pacifist":
        dfn *= 0.92
    return atk, dfn


def roll_probability(attacker, defender, tactic="frontal",
                     defender_scale=1.0):
    """Exact P(attacker wins) for attacker_strength x
    U(tactic variance) vs defender_strength x defender_scale x
    U(DEFENDER_ROLL), by numeric integration over the defender
    roll. THE probability mirror for every resolution surface."""
    a = max(1e-9, float(attacker or 0))
    d = max(1e-9, float(defender or 0)) * float(defender_scale)
    if a <= 0:
        return 0.0
    if d <= 0:
        return 1.0
    a_lo, a_hi = TACTICS[normalize_tactic(tactic)
                         or "frontal"]["variance"]
    d_lo, d_hi = DEFENDER_ROLL
    t = d / a  # need attacker_roll > t * defender_roll

    def p_above(cut):
        if cut <= a_lo:
            return 1.0
        if cut >= a_hi:
            return 0.0
        return (a_hi - cut) / (a_hi - a_lo)

    n = 200
    h = (d_hi - d_lo) / n
    total = sum((1 if i in (0, n) else 4 if i % 2 else 2)
                * p_above(t * (d_lo + i * h))
                for i in range(n + 1))
    return max(0.0, min(1.0, total * h / 3 / (d_hi - d_lo)))

_ISLAND = {"Cyprus", "Malta", "Iceland", "Japan", "Sri Lanka",
           "Taiwan", "Philippines", "Indonesia", "Madagascar",
           "Cuba", "New Zealand", "United Kingdom", "Ireland",
           "Papua New Guinea", "Comoros", "Seychelles", "Mauritius",
           "Cape Verde", "Bahrain", "Singapore"}
_MOUNTAIN = {"Nepal", "Bhutan", "Switzerland", "Austria", "Peru",
             "Bolivia", "Afghanistan", "Kyrgyzstan", "Tajikistan",
             "Georgia", "Armenia", "Ethiopia", "Yemen", "Andorra",
             "Liechtenstein", "Lesotho", "Montenegro",
             "North Macedonia", "Albania", "Kyrgyzstan"}
_DESERT = {"Saudi Arabia", "Libya", "Algeria", "Mali", "Niger",
            "Chad", "Sudan", "Egypt", "Mauritania", "Namibia",
            "Botswana", "Oman", "Yemen", "Australia", "Kazakhstan",
            "Mongolia", "Western Sahara", "Qatar",
            "United Arab Emirates", "Kuwait", "Iraq", "Jordan"}
_FOREST = {"Brazil", "DR Congo", "Indonesia", "Malaysia", "Canada",
           "Russia", "Finland", "Sweden", "Gabon", "Congo",
           "Papua New Guinea", "Myanmar", "Vietnam", "Colombia",
           "Peru", "Ecuador", "Guyana", "Suriname"}


def terrain_of(province):
    if province in _ISLAND:
        return "island"
    if province in _MOUNTAIN:
        return "mountain"
    if province in _DESERT:
        return "desert"
    if province in _FOREST:
        return "forest"
    return "plains"


def normalize_tactic(word):
    if not word:
        return None
    key = str(word).strip().lower().replace("-", "_")
    if key in TACTICS:
        return key
    return ALIASES.get(key)


def parse_attack_args(tokens):
    """Split trailing level/tactic tokens off an attack target.

    ['Napoleonic','France','5','flank'] -> (['Napoleonic','France'],
    5, 'flank'). Level and tactic may appear in either order, or
    neither. Returns (name_tokens, level_or_None, tactic_or_None).
    """
    tokens = [str(t) for t in tokens]
    level = tactic = None
    changed = True
    while tokens and changed:
        changed = False
        for end in (-1, 0):  # trailing or leading: any order
            if not tokens:
                break
            tok = tokens[end]
            if tactic is None and normalize_tactic(tok) \
                    and len(tokens) > 1:
                tactic = normalize_tactic(tok)
                tokens.pop(end)
                changed = True
            elif level is None and tok.isdigit() \
                    and 1 <= int(tok) <= 10 and len(tokens) > 1:
                level = int(tok)
                tokens.pop(end)
                changed = True
    return tokens, level, tactic


# Nation traits: (tactic, multiplier, blurb) applied when attacking
# (or defending for *_defense keys via stance match).
TRAITS = {
    "Napoleonic France": ("blitz", 1.15, "Napoleonic manoeuvre"),
    "Ottoman Empire": ("frontal", 1.12, "Janissary mass"),
    "British Empire": ("naval", 1.15, "Royal Navy"),
    "German Empire": ("frontal", 1.10, "German general staff"),
    "Kingdom of Prussia": ("frontal", 1.10, "Prussian drill"),
    "Republic of Venice": ("naval", 1.12, "Venetian galleys"),
    "Kingdom of Castile": ("frontal", 1.10, "Castilian tercios"),
    "Kingdom of Cyprus": ("guerrilla", 1.12, "Cypriot ambushes"),
    "Mamluk Sultanate": ("guerrilla", 1.12, "Mamluk cavalry"),
    "Polish-Lithuanian Commonwealth": ("flank", 1.10, "Winged hussars"),
}


def trait_for(civ):
    name = (civ or {}).get("name") or ""
    return TRAITS.get(name)


def battle_modifiers(attacker_civ, defender_civ, tactic, stance,
                     province=None, attacker_ships=0,
                     attacker_planes=0, strength_ratio=1.0):
    """(attacker_mult, defender_mult, [explanation lines]).

    strength_ratio = attacker/defender raw strength (guerrilla
    underdog bonus). Terrain is the contested border province.
    """
    tactic = normalize_tactic(tactic) or "frontal"
    stance = normalize_tactic(stance) or "frontal"
    terrain = terrain_of(province) if province else "plains"
    atk, dfn, lines = 1.0, 1.0, []
    counter = COUNTERS[tactic][stance]
    atk *= counter
    if counter > 1.02:
        lines.append(
            f"{TACTICS[tactic]['emoji']} Your {TACTICS[tactic]['label']} "
            f"outmaneuvered their {TACTICS[stance]['label']} "
            f"(+{int(round((counter - 1) * 100))}%)")
    elif counter < 0.98:
        lines.append(
            f"{TACTICS[stance]['emoji']} Their {TACTICS[stance]['label']} "
            f"stance countered your {TACTICS[tactic]['label']} "
            f"({int(round((counter - 1) * 100))}%)")
    # Terrain.
    if terrain in ("mountain", "forest") and tactic == "guerrilla":
        atk *= 1.12
        lines.append(f"🌲 {terrain.title()} terrain favours guerrillas (+12%)")
    if terrain == "mountain" and tactic in ("frontal", "blitz"):
        atk *= 0.90
        lines.append("⛰️ Mountain passes blunted the assault (-10%)")
    if terrain == "desert" and tactic == "siege":
        atk *= 0.9
        lines.append("🏜️ Desert supply lines strained the siege (-10%)")
    if terrain == "island" and tactic != "naval":
        dfn *= 1.10
        lines.append("🏝️ Island defence (+10% defender)")
    if terrain in ("island",) and tactic == "naval":
        atk *= 1.12
        lines.append("🚢 Naval landing on island shores (+12%)")
    if tactic == "naval" and attacker_ships:
        bonus = min(0.15, 0.03 * attacker_ships)
        atk *= 1 + bonus
        lines.append(f"🚢 Fleet support (+{int(bonus * 100)}%)")
    if tactic == "air" and attacker_planes:
        bonus = min(0.15, 0.03 * attacker_planes)
        atk *= 1 + bonus
        lines.append(f"✈️ Air support (+{int(bonus * 100)}%)")
    if tactic == "guerrilla" and strength_ratio < 0.7:
        atk *= 1.10
        lines.append("🌲 Underdog guerrillas punch up (+10%)")
    # Traits + ideology.
    for civ, is_atk in ((attacker_civ, True), (defender_civ, False)):
        trait = trait_for(civ)
        if trait and ((is_atk and trait[0] == tactic)
                      or (not is_atk and trait[0] == stance)):
            if is_atk:
                atk *= trait[1]
            else:
                dfn *= trait[1]
            lines.append(
                f"🎖️ {trait[2]} (+{int(round((trait[1] - 1) * 100))}% "
                f"{'attacker' if is_atk else 'defender'})")
    ideology = (attacker_civ or {}).get("ideology")
    if ideology == "fascism" and tactic == "frontal":
        atk *= 1.05
        lines.append("🎖️ Fascist shock troops (+5% frontal)")
    def_ideology = (defender_civ or {}).get("ideology")
    if def_ideology == "pacifist" and stance == "guerrilla":
        dfn *= 1.1
        lines.append("🕊️ Pacifist home defence (+10%)")
    # Capital defence: the capital province fights hardest —
    # lose it and the nation crumbles (bot/capital_fall.py).
    if province and province == capital_of(defender_civ):
        dfn *= 1.20
        lines.append("🏛️ Capital defence (+20% defender) — "
                     "if it falls, the nation crumbles!")
    # Overextension: mega-empires (>15 regions) defend worse,
    # especially far from their capital — supply lines stretch.
    # Tech branches (.research): attack/defence always, navy/air
    # on their tactics. Read straight off the civ docs.
    try:
        from bot import tech_branches as _tb
        _atk_fx, _def_fx = _tb.effects(attacker_civ), _tb.effects(defender_civ)
        if _atk_fx["attack"]:
            atk *= 1 + _atk_fx["attack"] / 100.0
            lines.append(f"🌳 Tech branches (+{_atk_fx['attack']}% attack)")
        if tactic == "naval" and _atk_fx["navy"]:
            atk *= 1 + _atk_fx["navy"] / 100.0
            lines.append(f"🚢 Naval tech (+{_atk_fx['navy']}% naval power)")
        if tactic == "air" and _atk_fx["air"]:
            atk *= 1 + _atk_fx["air"] / 100.0
            lines.append(f"✈️ Air tech (+{_atk_fx['air']}% air power)")
        if _def_fx["defence"]:
            dfn *= 1 + _def_fx["defence"] / 100.0
            lines.append(f"🌳 Tech branches (+{_def_fx['defence']}% defence)")
        if stance == "naval" and _def_fx["navy"]:
            dfn *= 1 + _def_fx["navy"] / 100.0
            lines.append(f"🚢 Naval tech (+{_def_fx['navy']}% naval defence)")
        if stance == "air" and _def_fx["air"]:
            dfn *= 1 + _def_fx["air"] / 100.0
            lines.append(f"✈️ Air tech (+{_def_fx['air']}% air defence)")
    except Exception:
        pass
    penalty = overextension_penalty(defender_civ, province)
    if penalty > 0:
        dfn *= 1 - penalty
        lines.append(
            f"📦 Overextended empire: supply lines stretched "
            f"(-{int(round(penalty * 100))}% defender)")
    if (attacker_civ or {}).get("is_bot"):
        tier = str((attacker_civ or {}).get("bot_tier")
                   or "medium").lower()
        bot_atk = BOT_ATTACK_MULT.get(tier, 1.08)
        atk *= bot_atk
        lines.append(
            f"🤖 Bot offensive ({tier.upper()} "
            f"+{int(round((bot_atk - 1) * 100))}% attacker)")
    # Bot home defence: tier-scaled, inside the shared modifiers
    # so .attack, bot tick battles, .tactics and .bots odds all
    # price it in identically.
    if (defender_civ or {}).get("is_bot"):
        tier = str((defender_civ or {}).get("bot_tier")
                   or "medium").lower()
        bot_def = BOT_DEFENSE_MULT.get(tier, 1.18)
        dfn *= bot_def
        lines.append(
            f"🤖 Bot home defence ({tier.upper()} "
            f"+{int(round((bot_def - 1) * 100))}% defender)")
    # Cap the STACK: numbers/tech decide, modifiers tilt. No
    # combination of counter+terrain+trait+capital+tech may
    # flip a clearly stronger army on its own any more.
    atk = max(ATK_MULT_CAP[0], min(ATK_MULT_CAP[1], atk))
    dfn = max(DEF_MULT_CAP[0], min(DEF_MULT_CAP[1], dfn))
    return atk, dfn, lines


def capital_of(civ):
    """The civ's REAL capital, or None. No owned[0] fallback:
    a missing/stale capital_province used to make an arbitrary
    border province "the capital", so one bot capture crumbled
    a player overnight (Free Norge / half the land to Sicily)."""
    civ = civ or {}
    owned = civ.get("owned_territories") or []
    capital = civ.get("capital_province")
    if capital and capital in owned:
        return capital
    return None


def _hops_from(start, goal, limit=24):
    if not start or not goal:
        return None
    if start == goal:
        return 0
    try:
        from bot import adjacency
    except Exception:
        return None
    seen = {start}
    frontier = [start]
    for hops in range(1, limit + 1):
        nxt = []
        for province in frontier:
            for adj in adjacency.neighbors(province, sea=True):
                if adj == goal:
                    return hops
                if adj not in seen:
                    seen.add(adj)
                    nxt.append(adj)
        frontier = nxt
        if not frontier:
            break
    return None


def overextension_penalty(defender_civ, province=None):
    """0..0.30 defense penalty for >15-region empires (region
    merge rescale; Soviet 29 / British ~41): base by size +
    supply distance from capital."""
    owned = (defender_civ or {}).get("owned_territories") or []
    n_prov = len(owned)
    if n_prov <= 15:
        return 0.0
    penalty = min(0.18, (n_prov - 15) * 0.006)
    hops = _hops_from(capital_of(defender_civ), province)
    if hops is not None:
        penalty += min(0.17, max(0, hops - 2) * 0.03)
    elif province in owned:
        # No land/narrow-sea route from the capital at all
        # (e.g. British Australia): worst supply lines.
        penalty += 0.12
    return min(0.30, penalty)


def counter_to(tactic):
    """Stance that best counters an attacker tactic."""
    tactic = normalize_tactic(tactic) or "frontal"
    return min(COUNTERS[tactic], key=lambda s: COUNTERS[tactic][s])


def choose_bot_stance(tier, last_faced_tactic=None, rng=None,
                      terrain=None):
    """Bot defender stance AI. EASY naive, MEDIUM mixes, HARD
    adapts to counter your last tactic."""
    rng = rng or random
    tier = (tier or "medium").lower()
    if tier == "easy":
        return rng.choices(["frontal", "guerrilla", "siege"],
                           weights=[70, 15, 15])[0]
    if tier == "hard":
        if last_faced_tactic and rng.random() < 0.97:
            return counter_to(last_faced_tactic)
        return rng.choice(["flank", "guerrilla", "siege", "frontal"])
    return rng.choices(
        ["frontal", "flank", "siege", "guerrilla", "blitz"],
        weights=[30, 25, 20, 15, 10])[0]


def choose_bot_tactic(tier, defender_stance=None, rng=None,
                      strength_ratio=1.0):
    """Bot attacker tactic AI (tick wars / vs players)."""
    rng = rng or random
    tier = (tier or "medium").lower()
    if strength_ratio < 0.7:
        return "guerrilla" if rng.random() < 0.7 else "siege"
    if tier == "easy":
        return rng.choices(["frontal", "blitz", "flank"],
                           weights=[70, 15, 15])[0]
    if tier == "hard" and defender_stance:
        # Pick the tactic their stance is weakest against.
        return max(COUNTERS, key=lambda t: COUNTERS[t].get(
            defender_stance, 1.0)) if rng.random() < 0.95 \
            else rng.choice(list(TACTICS)[:5])
    return rng.choices(["frontal", "flank", "siege", "blitz",
                        "guerrilla"], weights=[30, 25, 15, 15, 15])[0]


def recommended_tactic(defender_civ, province=None, stance_hint=None,
                       has_ships=False, has_planes=False,
                       strength_ratio=1.0):
    """Best tactic vs this defender (for .tactics/.scout)."""
    best, best_score = "frontal", -1
    for tactic in TACTICS:
        if tactic == "naval" and not has_ships:
            continue
        if tactic == "air" and not has_planes:
            continue
        atk, dfn, _ = battle_modifiers(
            {}, defender_civ, tactic, stance_hint or "frontal",
            province=province,
            attacker_ships=3 if has_ships else 0,
            attacker_planes=3 if has_planes else 0,
            strength_ratio=strength_ratio)
        score = atk / dfn
        if score > best_score:
            best, best_score = tactic, score
    return best


def morale_of(civ):
    try:
        return max(0, min(100, int((civ or {}).get("war_morale", 100))))
    except (TypeError, ValueError):
        return 100


def morale_mult(civ):
    """Defender strength scale from war morale (100 -> 1.0,
    0 -> 0.85; was 0.70, a hidden -30% swing)."""
    return 0.85 + 0.15 * morale_of(civ) / 100


def fatigue_mult(recent_attacks):
    """Attacker spam fatigue: first 2 attacks/hour free, then
    -3% each, floored at -15% (was -5% each to -25%)."""
    return max(0.85, 1 - 0.03 * max(0, int(recent_attacks or 0) - 2))


def capture_count(tactic, won, fortification_broken=False, rng=None):
    """Provinces captured on a won battle (0/1, blitz may take 2)."""
    if not won:
        return 0
    tactic = normalize_tactic(tactic) or "frontal"
    if tactic == "air":
        return 0  # air force kills soldiers, captures NOTHING ever
    if tactic == "siege" and not fortification_broken:
        return 0  # breaks the fortification instead
    if tactic == "blitz" and (rng or random).random() < 0.35:
        return 2
    return 1


def pick_capture_province(defender_provinces, bordering, rng=None,
                          capital=None):
    """One bordering province, capital last (its fall crumbles
    the nation, so it is the final prize)."""
    rng = rng or random
    if not bordering:
        return None
    if capital is None:
        capital = defender_provinces[0] if defender_provinces \
            else None
    non_capital = [p for p in bordering if p != capital]
    return rng.choice(non_capital or bordering)


def capitulation_due(defender_civ, provinces_left, score_lead=0):
    """Offer/accept capitulation when beaten down: last province
    and broken morale, or a huge score lead."""
    if provinces_left <= 1 and morale_of(defender_civ) <= 35:
        return True
    return score_lead >= 60 and provinces_left <= 2


def matrix_text():
    lines = []
    for tactic, info in TACTICS.items():
        beats = [TACTICS[s]["label"] for s, m in COUNTERS[tactic].items()
                 if m >= 1.15]
        lines.append(f"{info['emoji']} **{info['label']}** — "
                     f"{info['desc']}"
                     + (f" Beats: {', '.join(beats)}." if beats else ""))
    return "\n".join(lines)
