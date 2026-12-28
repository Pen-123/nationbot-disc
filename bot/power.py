"""Central civilization-power formula + rank ladder (2026-12-28).

ONE formula, everywhere. Before this module the same math was copied
in civilization.power_from_civ, espionage.civ_power,
seasons.civilization_power and (a different, wrong one) in
utils.format_civilization_summary; the copies had already drifted
(espionage/seasons omitted wonder + prestige buffs). All of them now
delegate here, so they agree by construction.

RESCALE x35 (2026-12-28): power numbers were tiny (a Town was
1,500-3,000, a Superpower 50k-100k). POWER_SCALE multiplies the
legacy integer result by 35 exactly, so relative standings, ratios
and every %-based consumer are unchanged; only the displayed
magnitude grows:

    legacy = int( (resources_total//25 + citizens + soldiers*3
                   + spies*5 + tech_level*50 + land_size//500
                   + max(0, happiness + wonder happiness_points))
                  * (1 + (defense_strength + wonder power_pct
                          + prestige_pct) / 100) )
    power  = legacy * POWER_SCALE          # POWER_SCALE = 35

Rank thresholds are the legacy thresholds x35, so a nation keeps the
exact rank it had, at 35x the number: Town 52,500-105,000 (a mid
Town, legacy ~2,000, reads ~70,000), Superpower 1.75M-3.5M,
Galactic Empire 3.5M+.

Consumers that used power as an absolute (not a ratio) were rescaled
with it: prestige points use sqrt(power / (1000*35)), espionage's
smoothing constant is 100*35, and season snapshots carry
``snapshot_power_scale`` so a pre-rescale baseline is multiplied up
instead of reading as a giant fake gain. Anything new that compares
power against a constant MUST derive the constant from POWER_SCALE.
"""
from bot.prestige import prestige_pct
from bot.wonders import wonder_buffs

POWER_SCALE = 35

# (exclusive upper bound, rank, emoji); last row is the open top.
# Legacy bounds (500/1500/3000/6000/12000/25000/50000/100000) x35.
RANK_LADDER = (
    (500 * POWER_SCALE, "Hamlet", "🏘️"),
    (1500 * POWER_SCALE, "Village", "🏡"),
    (3000 * POWER_SCALE, "Town", "🏘️"),
    (6000 * POWER_SCALE, "City", "🏙️"),
    (12000 * POWER_SCALE, "City-State", "🏛️"),
    (25000 * POWER_SCALE, "Kingdom", "👑"),
    (50000 * POWER_SCALE, "Empire", "⚜️"),
    (100000 * POWER_SCALE, "Superpower", "🌟"),
    (None, "Galactic Empire", "🌌"),
)


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def legacy_power(civ, prestige_points=0):
    """Pre-rescale integer power (the old formula, buffs included).

    Tolerant: missing/malformed sections count as zero, so one bad
    civ can't zero a whole leaderboard. Callers that historically
    raised on malformed civs (CivilizationManager.power_from_civ)
    keep their own strictness check before delegating.
    """
    civ = civ or {}
    resources = civ.get("resources") or {}
    population = civ.get("population") or {}
    military = civ.get("military") or {}
    territory = civ.get("territory") or {}
    bonuses = civ.get("bonuses") or {}
    buffs = wonder_buffs(civ)
    total = (
        sum(_num(v) for v in resources.values()) // 25
        + _num(population.get("citizens"))
        + _num(military.get("soldiers")) * 3
        + _num(military.get("spies")) * 5
        + _num(military.get("tech_level")) * 50
        + _num(territory.get("land_size")) // 500
        + max(0.0, _num(population.get("happiness"))
              + buffs["happiness_points"])
    )
    pct = (_num(bonuses.get("defense_strength"))
           + buffs["power_pct"] + prestige_pct(prestige_points))
    return int(total * (1 + pct / 100))


def civilization_power(civ, prestige_points=0):
    """Displayed civilization power: legacy formula x POWER_SCALE.

    prestige_points is the raw prestige total (buff capped inside);
    pure-dict callers without a DB pass 0 and therefore agree with
    each other and with the manager for un-prestiged civs.
    """
    return legacy_power(civ, prestige_points) * POWER_SCALE


def rank_for_power(power_score):
    """(rank, emoji) for a rescaled power score."""
    try:
        power_score = int(power_score or 0)
    except (TypeError, ValueError):
        power_score = 0
    for bound, rank, emoji in RANK_LADDER:
        if bound is None or power_score < bound:
            return rank, emoji
    return RANK_LADDER[-1][1], RANK_LADDER[-1][2]  # unreachable
