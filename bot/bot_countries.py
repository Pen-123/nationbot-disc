"""Bot countries (NPC civilizations) with EASY/MEDIUM/HARD tiers.

Aahil's spec: bot countries labeled (HARD)/(MEDIUM)/(EASY), green
when you can easily conquer it.  Bots are ordinary civilization docs
with ``is_bot=True`` and a ``bot_tier``, so map/leaderboard/wars/
warpreview/coalition all work on them unchanged; they are labeled
🤖 everywhere a player might mistake them for a human.

Lag rules (the bot must stay fast): seeding is idempotent and only
into unclaimed provinces; the behaviour tick reads bulk-cached
collections and persists everything in ONE batched write.
"""
import logging
import random
import re
from datetime import timedelta

from bot import adjacency
from bot.regions import ALL_PROVINCES, PROVINCE_TO_SUBREGION
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

CONFIG_DOC = "bot_countries"
DEFAULT_COUNT = 15
TICK_SECONDS = 600  # balance baseline: income/recruit per 10 min
LOOP_SECONDS = 45   # cog wake-up; only due bots act (staggered)
# Per-bot action intervals (seconds, randomized each cycle) so bot
# wars/expansions spread out instead of firing in one 10-min burst.
ACTION_INTERVALS = {"easy": (360, 720), "medium": (300, 600),
                    "hard": (240, 480)}


def _next_action_delay(tier, rng):
    lo, hi = ACTION_INTERVALS.get(tier, (300, 600))
    return rng.uniform(lo, hi)
RESPAWN_DELAY_HOURS = 6

TIERS = {
    "easy": {
        "dot": "🟢", "label": "EASY", "color": 0x2ECC71,
        "provinces": 2, "soldiers": 35, "army_cap": 140,
        "gold": 800, "income": 60, "recruit": 3,
        "expand_chance": 0.10, "aggression": 0.0,
        "loot_mult": 0.6, "ally_accept": 0.85, "tech": 1,
    },
    "medium": {
        "dot": "🟡", "label": "MEDIUM", "color": 0xF1C40F,
        "provinces": 4, "soldiers": 350, "army_cap": 900,
        "gold": 3000, "income": 180, "recruit": 15,
        "expand_chance": 0.25, "aggression": 0.05,
        "loot_mult": 1.0, "ally_accept": 0.5, "tech": 2,
    },
    "hard": {
        "dot": "🔴", "label": "HARD", "color": 0xE74C3C,
        "provinces": 7, "soldiers": 1500, "army_cap": 5000,
        "gold": 12000, "income": 500, "recruit": 50,
        "expand_chance": 0.45, "aggression": 0.12,
        "loot_mult": 1.8, "ally_accept": 0.2, "tech": 4,
    },
}

# (name, tier, home province preference, map color) — colours are
# hand-picked for max perceptual distance (pairwise ΔE >= 20, tested)
# so no two bots read as the same nation on the map.
ROSTER = [
    ("Pebble Republic", "easy", "Malta", "#A3E635"),
    ("Mossland", "easy", "Ireland", "#15803D"),
    ("Tiny Turtlestan", "easy", "Sri Lanka", "#0D9488"),
    ("Coconut Kingdom", "easy", "Papua New Guinea", "#06B6D4"),
    ("Sleepy Hollow", "easy", "Iceland", "#A78BFA"),
    ("Banana Bay", "easy", "Panama", "#FACC15"),
    ("Brickistan", "medium", "Italy", "#EA580C"),
    ("Copper Coast", "medium", "Chile", "#B45309"),
    ("Ironwood Union", "medium", "Canada", "#713F12"),
    ("Sahara Syndicate", "medium", "Algeria", "#C2A15C"),
    ("Volcano Isles", "medium", "Indonesia", "#DC2626"),
    ("Napoleonic France", "hard", "France", "#1D4ED8"),
    ("Steel Empire", "hard", "Germany", "#64748B"),
    ("Dragon Throne", "hard", "China", "#991B1B"),
    ("Bear Dominion", "hard", "Russia", "#7C3AED"),
]

# Unique flag design per roster bot: (pattern, secondary, accent).
# Patterns: hbands, vbands, diagonal, cross, saltire, canton,
# chevron, border. No two bots share pattern+colours.
FLAG_DESIGNS = {
    "Pebble Republic": ("diagonal", "#365314", "#FFFFFF"),
    "Mossland": ("hbands", "#FFFFFF", "#052E16"),
    "Tiny Turtlestan": ("cross", "#FFFFFF", "#134E4A"),
    "Coconut Kingdom": ("canton", "#164E63", "#FFFFFF"),
    "Sleepy Hollow": ("border", "#4C1D95", "#FFFFFF"),
    "Banana Bay": ("vbands", "#FFFFFF", "#854D0E"),
    "Brickistan": ("vbands", "#FFFFFF", "#7C2D12"),
    "Copper Coast": ("saltire", "#FFFFFF", "#451A03"),
    "Ironwood Union": ("chevron", "#FDE68A", "#451A03"),
    "Sahara Syndicate": ("diagonal", "#78350F", "#FFFBEB"),
    "Volcano Isles": ("canton", "#450A0A", "#FDE68A"),
    "Napoleonic France": ("vbands", "#FFFFFF", "#DC2626"),
    "Steel Empire": ("cross", "#111827", "#F9FAFB"),
    "Dragon Throne": ("border", "#F59E0B", "#450A0A"),
    "Bear Dominion": ("saltire", "#EDE9FE", "#2E1065"),
}
IDENTITY_VERSION = 3

_RESPAWN_NAMES = [
    "New Pebble", "Free Mossland", "Second Brickistan", "Ironhaven",
    "Copperfall", "Ember Coast", "Stonewatch", "Gilded Shore",
    "Night Market", "Highland Pact", "Saltwind", "Thornfield",
]


def is_bot(civ):
    return bool((civ or {}).get("is_bot"))


def tier_of(civ):
    tier = str((civ or {}).get("bot_tier") or "medium").lower()
    return tier if tier in TIERS else "medium"


def bot_label(civ):
    """'🤖 Napoleonic France 🔴 (HARD)' for a bot civ, else name."""
    name = (civ or {}).get("name") or "Unknown"
    if not is_bot(civ):
        return name
    t = TIERS[tier_of(civ)]
    return f"🤖 {name} {t['dot']} ({t['label']})"


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def bot_id(name):
    return f"bot:{slug(name)}"


# .attack resolution (bot/commands/military.py): strength =
# soldiers*10 + spies*5 (+navy/air, ignored here), attacker scaled by
# level multiplier 0.5+(level-1)*1.5/9, both sides roll uniform
# 0.8-1.2, defender gets an underdog bonus when outmatched 2:1+.
# military.tech_level does NOT affect ground strength. Odds assume
# the recommended level-5 attack (multiplier ~1.167).
ATTACK_LEVEL = 5
_LEVEL_MULT = 0.5 + (ATTACK_LEVEL - 1) * (1.5 / 9)


def _win_probability(attacker_strength, defender_strength):
    """Exact P(attacker wins one .attack) under the real rolls."""
    if attacker_strength <= 0:
        return 0.0
    if defender_strength <= 0:
        return 1.0
    ratio = defender_strength / attacker_strength
    # Underdog defender bonus (deterministic part + 15% spirit proc).
    mult = 1.0
    if ratio < 0.5:
        mult = 1 + (0.5 - ratio) * 0.8
    branches = [(1.0, mult)]
    if ratio < 0.25:
        branches = [(0.85, mult), (0.15, mult * 1.5)]
    total = 0.0
    steps = 400
    for weight, m in branches:
        t = ratio * m  # need attacker_roll/defender_roll > t
        acc = 0.0
        for i in range(steps):
            u_def = 0.8 + 0.4 * (i + 0.5) / steps
            acc += min(1.0, max(0.0, (1.2 - t * u_def) / 0.4))
        total += weight * acc / steps
    return total


def conquer_odds(player_soldiers, player_tech, bot_civ):
    """(win_pct, dot, text): can YOU take them in one level-5 attack?

    Calibrated to the real battle math (Monte Carlo checked):
    fresh player (25 soldiers) vs EASY (35) ~15%, after tutorial
    recruit (~110) >99% green, 300 vs MEDIUM (350) ~50% yellow,
    fresh vs HARD (1500) ~1% red. Display clamped 1-99: never a
    fake "~0%" or "~100%". player_tech kept for API compatibility;
    ground strength ignores tech_level in .attack.
    """
    military = (bot_civ or {}).get("military") or {}
    bot_strength = ((military.get("soldiers", 0) or 0) * 10
                    + (military.get("spies", 0) or 0) * 5)
    player_strength = (player_soldiers or 0) * 10 * _LEVEL_MULT
    pct = int(round(100 * _win_probability(player_strength,
                                           bot_strength)))
    pct = max(1, min(99, pct))
    if pct >= 70:
        return pct, "🟢", "easily conquerable"
    if pct >= 30:
        return pct, "🟡", "a real fight"
    return pct, "🔴", "they would crush you"


def recruit_needed(player_soldiers, player_tech, bot_civ,
                   target_pct=70):
    """Extra soldiers to reach target_pct odds (0 if already there)."""
    if conquer_odds(player_soldiers, player_tech, bot_civ)[0] \
            >= target_pct:
        return 0
    lo, hi = 1, 200000
    while lo < hi:
        mid = (lo + hi) // 2
        if conquer_odds((player_soldiers or 0) + mid, player_tech,
                        bot_civ)[0] >= target_pct:
            hi = mid
        else:
            lo = mid + 1
    return lo


def bots_display_lines(bots, player_soldiers=None, player_tech=1,
                       my_land=None):
    """Compact .bots lines grouped by tier, one line per bot.

    Plain emoji only (🟢🟡🔴🤖⚔️💰) — no glyphs that render as
    boxes on some clients.
    """
    lines = []
    for tier_key in ("easy", "medium", "hard"):
        group = [b for b in bots if tier_of(b) == tier_key]
        if not group:
            continue
        tier = TIERS[tier_key]
        lines.append(f"{tier['dot']} **{tier['label']}**")
        for bot in group:
            military = bot.get("military") or {}
            provinces = len(bot.get("owned_territories") or [])
            line = (f"{tier['dot']} 🤖 **{bot.get('name')}** · "
                    f"{provinces} prov · "
                    f"⚔️ {military.get('soldiers', 0):,} · "
                    f"💰 {(bot.get('resources') or {}).get('gold', 0):,}")
            if player_soldiers is not None:
                pct, dot, _text = conquer_odds(
                    player_soldiers, player_tech, bot)
                land = adjacency.land_borders(
                    my_land or [], bot.get("owned_territories") or [])
                sea = adjacency.sea_borders(
                    my_land or [], bot.get("owned_territories") or [])
                line += (f" · you {dot} ~{pct}% · "
                         + ("borders you ✓" if land else
                            "sea — needs navy" if sea else
                            "no border"))
            lines.append(line)
    return lines


def loot_multiplier(bot_civ, recent_kills=0):
    """Tier loot scale with anti-farm diminishing on repeat easy kills."""
    mult = TIERS[tier_of(bot_civ)]["loot_mult"]
    if tier_of(bot_civ) == "easy" and recent_kills:
        mult *= max(0.2, 0.6 ** recent_kills)
    return mult


# ------------------------------------------------------------------ config
def get_config(db):
    try:
        doc = db.client.collection("config").document(CONFIG_DOC).get()
        data = (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        data = {}
    return {"enabled": data.get("enabled", True),
            "target_count": int(data.get("target_count")
                                or DEFAULT_COUNT)}


def set_config(db, **updates):
    cfg = get_config(db)
    cfg.update(updates)
    db.client.collection("config").document(CONFIG_DOC).set(cfg)
    return cfg


# ------------------------------------------------------------------ seeding
def _adjacent_provinces(province, sea=False):
    """Land-bordering provinces; sea links only with a navy
    (overseas capture/expansion requires ships, same as players)."""
    return sorted(adjacency.neighbors(province, sea=sea))


def _bot_has_navy(bot):
    return (bot.get("navy_ships") or 0) > 0


def _claim_cluster(home, count, claimed, rng):
    """home + nearest unclaimed neighbours, up to count provinces."""
    if home in claimed:
        return []
    chosen = [home]
    home_sub = PROVINCE_TO_SUBREGION.get(home)
    while len(chosen) < count:
        # Prefer same-subregion land so bot empires look contiguous,
        # then neighbouring subregions.
        same, near = [], []
        for province in chosen:
            for adj in _adjacent_provinces(province):
                if adj in claimed or adj in chosen:
                    continue
                (same if PROVINCE_TO_SUBREGION.get(adj) == home_sub
                 else near).append(adj)
        pool = same or near
        if not pool:
            break
        chosen.append(rng.choice(pool))
    return chosen


FLAG_VERSION = 3


def make_flag_b64(color, tier, name=""):
    """Generated bot flag v3: unique design per roster bot
    (FLAG_DESIGNS pattern + secondary/accent colours) + initials
    disc + tier stripe, readable at marker size. Generated extras
    get a hashed design. Never a recolored identical template."""
    try:
        import base64
        import hashlib
        import io
        from PIL import Image, ImageDraw, ImageFont
        def rgb(hex_color):
            h = str(hex_color).lstrip("#")
            return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))
        field = rgb(color)
        tier_rgb = rgb(f"#{TIERS[tier]['color']:06X}")
        design = FLAG_DESIGNS.get(name)
        if design is None:
            patterns = ["hbands", "vbands", "diagonal", "cross",
                        "saltire", "canton", "chevron", "border"]
            h = int(hashlib.md5(str(name).encode()).hexdigest(), 16)
            design = (patterns[h % len(patterns)], "#FFFFFF",
                      "#111827")
        pattern, secondary, accent = design
        sec, acc = rgb(secondary), rgb(accent)
        dark = tuple(int(c * 0.5) for c in field)
        img = Image.new("RGB", (240, 160), field)
        draw = ImageDraw.Draw(img)
        if pattern == "hbands":
            draw.rectangle([0, 53, 240, 107], fill=sec)
            draw.rectangle([0, 107, 240, 160], fill=acc)
        elif pattern == "vbands":
            draw.rectangle([80, 0, 160, 160], fill=sec)
            draw.rectangle([160, 0, 240, 160], fill=acc)
        elif pattern == "diagonal":
            draw.polygon([(0, 160), (240, 0), (240, 70), (70, 160)],
                         fill=sec)
            draw.polygon([(0, 160), (70, 160), (240, 70), (240, 95),
                          (95, 160)], fill=acc)
        elif pattern == "cross":
            draw.rectangle([100, 0, 140, 160], fill=sec)
            draw.rectangle([0, 60, 240, 100], fill=sec)
            draw.rectangle([112, 0, 128, 160], fill=acc)
            draw.rectangle([0, 72, 240, 88], fill=acc)
        elif pattern == "saltire":
            draw.polygon([(0, 0), (45, 0), (240, 125), (240, 160),
                          (195, 160), (0, 35)], fill=sec)
            draw.polygon([(240, 0), (240, 35), (45, 160), (0, 160),
                          (0, 125), (195, 0)], fill=sec)
        elif pattern == "canton":
            draw.rectangle([0, 0, 120, 80], fill=sec)
            draw.rectangle([0, 80, 240, 110], fill=acc)
        elif pattern == "chevron":
            draw.polygon([(0, 0), (110, 80), (0, 160)], fill=sec)
            draw.polygon([(0, 35), (70, 80), (0, 125)], fill=acc)
        elif pattern == "border":
            draw.rectangle([0, 0, 240, 160], outline=sec, width=22)
            draw.rectangle([22, 22, 218, 138], outline=acc, width=6)
        # Tier stripe: thick bottom band in tier colour.
        draw.rectangle([0, 140, 240, 160], fill=tier_rgb)
        # Initials disc.
        draw.ellipse([88, 28, 152, 92], fill=(255, 255, 255),
                     outline=dark, width=5)
        words = [w for w in str(name).split() if w]
        initials = "".join(w[0] for w in words[:2]).upper() or "?"
        try:
            font = ImageFont.load_default(size=36)
        except TypeError:
            font = ImageFont.load_default()
        draw.text((120, 60), initials, fill=dark, font=font,
                  anchor="mm")
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        return base64.b64encode(buf.getvalue()).decode()
    except Exception:
        return None


def _bot_doc(name, tier, color, provinces, now):
    t = TIERS[tier]
    return {
        "name": name, "is_bot": True, "bot_tier": tier,
        "ideology": None, "map_color": color,
        "resources": {"gold": t["gold"], "food": t["gold"] // 2,
                      "stone": t["gold"] // 4, "wood": t["gold"] // 4},
        "population": {"citizens": 500 * len(provinces),
                       "happiness": 75, "hunger": 0,
                       "employed": 300 * len(provinces)},
        "military": {"soldiers": t["soldiers"],
                     "spies": {"easy": 2, "medium": 5,
                               "hard": 10}[tier],
                     "tech_level": t["tech"]},
        "territory": {"land_size": 1000 * len(provinces)},
        "hyper_items": [], "bonuses": {}, "selected_cards": [],
        "region": PROVINCE_TO_SUBREGION.get(provinces[0]),
        "black_market_history": {}, "job": "🤖 Bot Country",
        "owned_territories": list(provinces),
        "created_at": now, "last_active": now,
        "purchased_cards": [], "victory_achieved": False,
        "discord_username": None, "discord_display_name": None,
        "bot_kills_by": {},
        "flag_image_b64": make_flag_b64(color, tier, name),
        "flag_version": FLAG_VERSION,
        "balance_version": 2,
        "identity_version": IDENTITY_VERSION,
        "flag_format": "png",
        "war_morale": 100, "navy_ships": 0,
        "last_action_at": now,
        "next_action_at": iso_utc(
            (parse_iso_utc(now) or utcnow())
            + timedelta(seconds=_next_action_delay(
                tier, random))),
    }


def seed_bots(db, rng=None, force_count=None):
    """Idempotently seed missing roster bots into unclaimed land.

    Never overwrites player (or existing bot) territory. Returns
    list of newly seeded bot names. One batched write.
    """
    rng = rng or random
    cfg = get_config(db)
    if not cfg["enabled"]:
        return []
    target = force_count if force_count is not None \
        else cfg["target_count"]
    civs = db.get_all_civilizations() or []
    existing_bots = [c for c in civs if is_bot(c)]
    if len(existing_bots) >= target:
        return []
    claimed = set()
    for civ in civs:
        claimed.update(civ.get("owned_territories") or [])
    territories = db.get_all_territories() or {}
    claimed.update(p for p, d in territories.items()
                   if (d or {}).get("owner_id"))
    existing_names = {c.get("name") for c in civs}
    now = iso_utc()
    batch = db.client.batch()
    seeded = []
    roster = sorted(ROSTER, key=lambda r: -TIERS[r[1]]["provinces"])
    for name, tier, home, color in roster:
        if len(existing_bots) + len(seeded) >= target:
            break
        if name in existing_names:
            continue
        provinces = _claim_cluster(
            home, TIERS[tier]["provinces"], claimed, rng)
        if not provinces:
            # Home taken: try any unclaimed province as the capital.
            free = [p for p in ALL_PROVINCES if p not in claimed]
            if not free:
                break
            provinces = _claim_cluster(
                rng.choice(free), TIERS[tier]["provinces"],
                claimed, rng)
        if not provinces:
            continue
        claimed.update(provinces)
        bid = bot_id(name)
        batch.set(db.client.collection("civilizations").document(bid),
                  _bot_doc(name, tier, color, provinces, now))
        for province in provinces:
            batch.set(db.client.collection("territories")
                      .document(province),
                      {"owner_id": bid, "conquered_at": now,
                       "previous_owner": None})
        seeded.append(name)
    # Admin count above roster size: generated extra bots.
    extra_names = [n for n in _RESPAWN_NAMES if n not in existing_names]
    while len(existing_bots) + len(seeded) < target and extra_names:
        name = extra_names.pop(0)
        tier = rng.choice(["easy", "easy", "medium", "medium", "hard"])
        free = [p for p in ALL_PROVINCES if p not in claimed]
        if not free:
            break
        provinces = _claim_cluster(
            rng.choice(free), TIERS[tier]["provinces"], claimed, rng)
        if not provinces:
            break
        claimed.update(provinces)
        bid = bot_id(name)
        color = rng.choice(["#5DADE2", "#AF7AC5", "#45B39D",
                            "#F39C12", "#EC7063", "#5499C7"])
        batch.set(db.client.collection("civilizations").document(bid),
                  _bot_doc(name, tier, color, provinces, now))
        for province in provinces:
            batch.set(db.client.collection("territories")
                      .document(province),
                      {"owner_id": bid, "conquered_at": now,
                       "previous_owner": None})
        seeded.append(name)
    if seeded:
        batch.commit()
        db.invalidate_bulk_cache("civilizations", "territories")
        db._notify_civ_write(None)
        logger.info("Seeded bot countries: %s", ", ".join(seeded))
    return seeded


# ------------------------------------------------------------------ tick
def _strength(civ):
    military = (civ or {}).get("military") or {}
    return max(1.0, (military.get("soldiers", 0) or 0)
               * (1 + 0.25 * ((military.get("tech_level", 1) or 1) - 1)))


def _neighbours_of(civ, civs_by_province):
    """Civs owning provinces adjacent to this civ's land."""
    out = {}
    for province in civ.get("owned_territories") or []:
        for adj in _adjacent_provinces(
                province, sea=_bot_has_navy(civ)):
            owner = civs_by_province.get(adj)
            if owner and owner.get("user_id") != civ.get("user_id"):
                out[owner["user_id"]] = owner
    return out


def tick(db, rng=None, now=None, force=False):
    """One behaviour tick for every bot. ONE batched write total.

    Income/recruit/expand, bot-vs-bot wars (real war docs + battles),
    hard-bot warnings vs weak rich players, respawn of wiped bots.
    Returns {"events": [str], "writes": n} for announcements/tests.
    """
    rng = rng or random
    now = now or utcnow()
    cfg = get_config(db)
    if not cfg["enabled"]:
        return {"events": [], "writes": 0}
    civs = db.get_all_civilizations() or []  # fresh: tick writes invalidate bulk cache
    bots = [c for c in civs if is_bot(c)]
    if not bots:
        return {"events": [], "writes": 0}
    by_id = {str(c["user_id"]): c for c in civs if c.get("user_id")}
    by_province = {}
    claimed = set()
    for civ in civs:
        for province in civ.get("owned_territories") or []:
            by_province[province] = civ
            claimed.add(province)
    wars = []
    try:
        wars = [dict(d.to_dict() or {}, id=d.id)
                for d in db.client.collection("wars").stream()]
    except Exception:
        logger.exception("bot tick: wars read failed")
    ongoing = [w for w in wars if w.get("result") == "ongoing"]
    war_pairs = {frozenset((str(w.get("attacker_id")),
                            str(w.get("defender_id"))))
                 for w in ongoing}

    events = []
    dirty_civs = {}
    dirty_territories = {}
    dirty_wars = {}

    def touch(civ):
        dirty_civs[str(civ["user_id"])] = civ
        return civ

    # --- identity fix-up (idempotent, every wake-up) -------------
    roster_colors = {name: color for name, _t, _h, color in ROSTER}
    for bot in bots:
        if bot.get("identity_version") != IDENTITY_VERSION:
            color = roster_colors.get(bot.get("name"),
                                      bot.get("map_color")
                                      or "#95A5A6")
            bot["map_color"] = color
            bot["flag_image_b64"] = make_flag_b64(
                color, tier_of(bot), bot.get("name"))
            bot["flag_format"] = "png"
            bot["flag_version"] = FLAG_VERSION
            bot["identity_version"] = IDENTITY_VERSION
            touch(bot)

    # --- staggered schedules: only due bots act -------------------
    # Missing/very overdue next_action_at (fresh seed, restart):
    # spread over the next interval instead of all firing at once.
    due = {}  # user_id -> prorate factor (elapsed / 10 min)
    for bot in bots:
        if not (bot.get("owned_territories") or []):
            continue
        tier_key = tier_of(bot)
        nxt = parse_iso_utc(bot.get("next_action_at") or "")
        last = parse_iso_utc(bot.get("last_action_at") or "")
        if force:
            due[str(bot["user_id"])] = 1.0
            continue
        if nxt is None or (now - nxt).total_seconds() \
                > ACTION_INTERVALS[tier_key][1]:
            bot["next_action_at"] = iso_utc(now + timedelta(
                seconds=_next_action_delay(tier_key, rng)))
            if last is None:
                bot["last_action_at"] = iso_utc(now)
            touch(bot)
            continue
        if nxt <= now:
            if len(due) >= 3 and not force:
                # Burst cap: defer extras a little so actions
                # spread instead of firing in one synchronized lump.
                bot["next_action_at"] = iso_utc(now + timedelta(
                    seconds=rng.uniform(60, 180)))
                touch(bot)
                continue
            elapsed = ((now - last).total_seconds()
                       if last else TICK_SECONDS)
            due[str(bot["user_id"])] = min(
                max(elapsed, 60), 1800) / TICK_SECONDS
            bot["last_action_at"] = iso_utc(now)
            bot["next_action_at"] = iso_utc(now + timedelta(
                seconds=_next_action_delay(tier_key, rng)))
            touch(bot)

    # --- economy / recruitment / expansion -------------------------
    for bot in bots:
        if str(bot["user_id"]) not in due:
            continue
        factor = due[str(bot["user_id"])]
        tier = TIERS[tier_of(bot)]
        provinces = bot.get("owned_territories") or []
        if not provinces:
            continue  # wiped; respawn handled below
        resources = bot.setdefault("resources", {})
        resources["gold"] = (resources.get("gold", 0) or 0) + round(
            tier["income"] * len(provinces) * factor)
        resources["food"] = (resources.get("food", 0) or 0) + round(
            tier["income"] // 2 * len(provinces) * factor)
        military = bot.setdefault("military", {})
        soldiers = military.get("soldiers", 0) or 0
        cap = tier["army_cap"] + 25 * len(provinces)
        if soldiers < cap:
            # Fractional recruit carry keeps the hourly rate exact.
            carry = (bot.get("recruit_carry") or 0) \
                + tier["recruit"] * factor
            gained = int(carry)
            bot["recruit_carry"] = carry - gained
            military["soldiers"] = min(cap, soldiers + gained)
        population = bot.setdefault("population", {})
        population["happiness"] = 75  # bots never civil-war
        bot["last_active"] = iso_utc(now)
        if bot.get("balance_version") != 2:
            # Rebalance v2: live EASY bots seeded at 45 soldiers were
            # unbeatable for fresh players; clamp to the new start.
            if tier_of(bot) == "easy" and soldiers > tier["soldiers"]:
                military["soldiers"] = tier["soldiers"]
            bot["balance_version"] = 2
        if bot.get("flag_version") != FLAG_VERSION:
            # Self-heal live bots still carrying glitchy v1 flags.
            bot["flag_image_b64"] = make_flag_b64(
                bot.get("map_color") or "#95A5A6", tier_of(bot),
                bot.get("name"))
            bot["flag_format"] = "png"
            bot["flag_version"] = FLAG_VERSION
        # Bots build a navy before island hopping: coastal bots
        # save up and buy ships (1,000 gold each, max 6).
        if any(adjacency.coastal(pr) for pr in provinces) \
                and (bot.get("navy_ships") or 0) < 6 \
                and resources.get("gold", 0) >= 2500 \
                and rng.random() < 0.5 * factor:
            resources["gold"] -= 1000
            bot["navy_ships"] = (bot.get("navy_ships") or 0) + 1
            events.append(
                f"🚢 {bot_label(bot)} built a ship "
                f"({bot['navy_ships']} in its navy).")
        touch(bot)
        # Expand into adjacent unclaimed land (sea only with navy).
        if rng.random() < 1 - (1 - tier["expand_chance"]) ** factor:
            frontier = []
            for province in provinces:
                frontier.extend(
                    p for p in _adjacent_provinces(
                        province, sea=_bot_has_navy(bot))
                    if p not in claimed)
            if frontier:
                gained = rng.choice(frontier)
                claimed.add(gained)
                by_province[gained] = bot
                bot["owned_territories"] = provinces + [gained]
                bot.setdefault("territory", {})["land_size"] = \
                    (bot["territory"].get("land_size", 0) or 0) + 1000
                dirty_territories[gained] = {
                    "owner_id": str(bot["user_id"]),
                    "conquered_at": iso_utc(now),
                    "previous_owner": None}
                events.append(
                    f"{bot_label(bot)} expanded into **{gained}**.")

    # --- wars: declare + resolve bot battles -----------------------
    for bot in bots:
        if str(bot["user_id"]) not in due:
            continue
        if not (bot.get("owned_territories") or []):
            continue
        tier = TIERS[tier_of(bot)]
        neighbours = _neighbours_of(bot, by_province)
        at_war_with = {p for pair in war_pairs if str(bot["user_id"])
                       in pair for p in pair
                       if p != str(bot["user_id"])}
        # Resolve one battle in each ongoing bot-involved war where
        # this bot is the attacker (bot-vs-bot and bot-vs-player).
        for war in ongoing:
            if str(war.get("attacker_id")) != str(bot["user_id"]):
                continue
            defender = by_id.get(str(war.get("defender_id")))
            if not defender or not (defender.get("owned_territories")
                                    or []):
                continue
            _land = adjacency.land_borders(
                bot.get("owned_territories") or [],
                defender.get("owned_territories") or [])
            _sea = adjacency.sea_borders(
                bot.get("owned_territories") or [],
                defender.get("owned_territories") or [])
            if not _land and not (_sea and _bot_has_navy(bot)):
                continue  # no land border / no navy: no battles
            event = _resolve_bot_battle(
                bot, defender, war, rng, now, dirty_territories,
                by_province)
            touch(bot)
            touch(defender)
            dirty_wars[war["id"]] = war
            if event:
                events.append(event)
        # Declare new wars (easy bots never attack players first).
        if at_war_with or rng.random() >= 1 - (1 - tier["aggression"] - 0.04) ** due[str(bot["user_id"])]:
            continue
        candidates = []
        for other in neighbours.values():
            if is_bot(other):
                if _strength(bot) > _strength(other) * 0.8:
                    candidates.append(other)
            elif tier_of(bot) == "hard":
                gold = (other.get("resources") or {}).get("gold", 0) or 0
                if gold >= 5000 and _strength(bot) \
                        > _strength(other) * 1.5:
                    candidates.append(other)
        if not candidates:
            continue
        target = rng.choice(candidates)
        pair = frozenset((str(bot["user_id"]), str(target["user_id"])))
        if pair in war_pairs:
            continue
        war_id = f"botwar-{slug(bot['name'])}-{slug(target['name'])}" \
                 f"-{int(now.timestamp())}"
        from bot import war_names
        try:
            fields = war_names.name_new_war(
                db, str(bot["user_id"]), str(target["user_id"]))
        except Exception:
            fields = {}
        war = {"attacker_id": str(bot["user_id"]),
               "defender_id": str(target["user_id"]),
               "war_type": "standard", "declared_at": iso_utc(now),
               "ended_at": None, "result": "ongoing", **fields}
        dirty_wars[war_id] = war
        ongoing.append(dict(war, id=war_id))
        war_pairs.add(pair)
        if is_bot(target):
            events.append(
                f"⚔️ {bot_label(bot)} declared war on "
                f"{bot_label(target)}! "
                f"Watch: `.warpreview {war.get('war_name', '')}`")
        else:
            # 1-tick warning: battle resolution starts next tick
            # because this war was created after the resolve pass.
            events.append(
                f"🚨 {bot_label(bot)} declared war on "
                f"**{target.get('name')}** (<@{target['user_id']}>)! "
                f"First battle next tick — recruit or ally up!")
            target["bot_war_warning_at"] = iso_utc(now)
            touch(target)

    # --- respawn wiped bots ----------------------------------------
    for bot in bots:
        if bot.get("owned_territories"):
            continue
        wiped_at = parse_iso_utc(bot.get("bot_wiped_at") or "")
        if wiped_at is None:
            bot["bot_wiped_at"] = iso_utc(now)
            touch(bot)
            continue
        if now - wiped_at < timedelta(hours=RESPAWN_DELAY_HOURS):
            continue
        free = [p for p in ALL_PROVINCES if p not in claimed]
        if not free:
            continue
        # Far from the action: province with fewest claimed neighbours.
        free.sort(key=lambda p: sum(
            1 for a in _adjacent_provinces(p) if a in claimed))
        home = rng.choice(free[:max(1, len(free) // 4)])
        new_tier = rng.choice(["easy", "easy", "medium", "medium",
                               "hard"])
        used = {c.get("name") for c in civs}
        name = next((n for n in _RESPAWN_NAMES if n not in used),
                    f"{bot.get('name')} Reborn")
        provinces = _claim_cluster(
            home, TIERS[new_tier]["provinces"], claimed, rng)
        if not provinces:
            continue
        claimed.update(provinces)
        fresh = _bot_doc(name, new_tier, bot.get("map_color")
                         or "#95A5A6", provinces, iso_utc(now))
        fresh["user_id"] = bot["user_id"]
        by_id[str(bot["user_id"])] = fresh
        touch(fresh)
        for province in provinces:
            dirty_territories[province] = {
                "owner_id": str(bot["user_id"]),
                "conquered_at": iso_utc(now), "previous_owner": None}
            by_province[province] = fresh
        events.append(
            f"🌱 A new bot country rises: {bot_label(fresh)} "
            f"in **{provinces[0]}**!")

    if not dirty_civs and not dirty_territories and not dirty_wars:
        return {"events": events, "writes": 0}
    batch = db.client.batch()
    writes = 0
    for uid, civ in dirty_civs.items():
        data = {k: v for k, v in civ.items() if k != "user_id"}
        batch.set(db.client.collection("civilizations").document(uid),
                  data)
        writes += 1
    for province, data in dirty_territories.items():
        batch.set(db.client.collection("territories").document(province),
                  data)
        writes += 1
    for war_id, war in dirty_wars.items():
        data = {k: v for k, v in war.items() if k != "id"}
        batch.set(db.client.collection("wars").document(war_id), data)
        writes += 1
    batch.commit()
    db.invalidate_bulk_cache("civilizations", "territories")
    db._notify_civ_write(None)
    return {"events": events, "writes": writes}


def _resolve_bot_battle(bot, defender, war, rng, now,
                        dirty_territories, by_province):
    """One tick battle; mutates civs + war doc in memory."""
    from bot.war_score import battle_points
    from bot import battle_tactics as _bt
    _def_land = defender.get("owned_territories") or []
    _my_land = bot.get("owned_territories") or []
    _land_bordering = [pr for pr in _def_land
                       if adjacency.land_borders(_my_land, [pr])]
    _sea_bordering = [pr for pr in _def_land
                      if adjacency.sea_borders(_my_land, [pr])]
    _naval = not _land_bordering and bool(_sea_bordering) \
        and _bot_has_navy(bot)
    _stance = (_bt.choose_bot_stance(
        tier_of(defender),
        (defender.get("last_faced_tactic") or {}).get(
            str(bot["user_id"])), rng=rng)
        if is_bot(defender) else
        _bt.normalize_tactic(defender.get("defense_stance"))
        or "frontal")
    tactic = "naval" if _naval else _bt.choose_bot_tactic(
        tier_of(bot), defender_stance=_stance, rng=rng,
        strength_ratio=_strength(bot) / max(1, _strength(defender)))
    _province = _bt.pick_capture_province(
        _def_land, _sea_bordering if _naval else _land_bordering,
        rng=rng)
    _atk_mult, _def_mult, _lines = _bt.battle_modifiers(
        bot, defender, tactic, _stance, province=_province,
        attacker_ships=bot.get("navy_ships") or 0,
        strength_ratio=_strength(bot) / max(1, _strength(defender)))
    _faced = dict(defender.get("last_faced_tactic") or {})
    _faced[str(bot["user_id"])] = tactic
    defender["last_faced_tactic"] = _faced
    a_str = _strength(bot) * rng.uniform(
        *_bt.TACTICS[tactic]["variance"]) * _atk_mult
    d_str = _strength(defender) * rng.uniform(0.85, 1.15) * 1.1 \
        * _def_mult * _bt.morale_mult(defender)
    attacker_won = a_str > d_str
    a_mil = bot.setdefault("military", {})
    d_mil = defender.setdefault("military", {})
    a_losses = min(a_mil.get("soldiers", 0) or 0,
                   max(1, int((a_mil.get("soldiers", 0) or 0)
                              * rng.uniform(0.03, 0.10))))
    d_losses = min(d_mil.get("soldiers", 0) or 0,
                   max(1, int((d_mil.get("soldiers", 0) or 0)
                              * rng.uniform(0.03, 0.12))))
    a_mil["soldiers"] = (a_mil.get("soldiers", 0) or 0) - a_losses
    d_mil["soldiers"] = (d_mil.get("soldiers", 0) or 0) - d_losses
    # Province-by-province: one per won battle (blitz may take
    # two; siege breaks fortifications first; air never captures).
    captured = None
    captured_list = []
    if attacker_won:
        _broken = dict(defender.get("fortification_broken") or {})
        _n = _bt.capture_count(
            tactic, True,
            fortification_broken=bool(
                _broken.get(str(bot["user_id"]))), rng=rng)
        if tactic == "siege" and _n == 0:
            _broken[str(bot["user_id"])] = True
            defender["fortification_broken"] = _broken
        for _ in range(_n):
            provinces = list(defender.get("owned_territories") or [])
            _mine = list(bot.get("owned_territories") or [])
            bordering = [pr for pr in provinces
                         if (adjacency.borders(_mine, [pr])
                             if tactic == "naval" else
                             adjacency.land_borders(_mine, [pr]))]
            pick = _bt.pick_capture_province(
                provinces, bordering, rng=rng)
            if not pick:
                break
            provinces.remove(pick)
            defender["owned_territories"] = provinces
            bot["owned_territories"] = _mine + [pick]
            dirty_territories[pick] = {
                "owner_id": str(bot["user_id"]),
                "conquered_at": iso_utc(now),
                "previous_owner": str(defender["user_id"])}
            by_province[pick] = bot
            captured_list.append(pick)
        captured = captured_list[0] if captured_list else None
    defender["war_morale"] = max(
        0, _bt.morale_of(defender) - (12 if attacker_won else -5))
    bot["war_morale"] = min(
        100, _bt.morale_of(bot) + (3 if attacker_won else -6))
    # Loot on a win.
    if attacker_won:
        d_res = defender.setdefault("resources", {})
        loot = int((d_res.get("gold", 0) or 0) * 0.08)
        d_res["gold"] = (d_res.get("gold", 0) or 0) - loot
        a_res = bot.setdefault("resources", {})
        a_res["gold"] = (a_res.get("gold", 0) or 0) + loot
    score = war.setdefault("war_score", {})
    points = score.setdefault("points", {})
    a_id, d_id = str(bot["user_id"]), str(defender["user_id"])
    points[a_id] = points.get(a_id, 0) + battle_points(
        attacker_won, d_losses, len(captured_list))
    points[d_id] = points.get(d_id, 0) + battle_points(
        not attacker_won, a_losses, 0)
    score["battles"] = (score.get("battles") or 0) + 1
    log = score.setdefault("battles_log", [])
    log.append({
        "at": iso_utc(now), "attacker_id": a_id, "defender_id": d_id,
        "attacker_name": bot.get("name"),
        "defender_name": defender.get("name"),
        "attacker_forces": a_mil.get("soldiers", 0) + a_losses,
        "defender_forces": d_mil.get("soldiers", 0) + d_losses,
        "attacker_losses": a_losses, "defender_losses": d_losses,
        "outcome": "attacker" if attacker_won else "defender",
        "territory": captured, "battle_kind": "Bot Offensive",
        "tactic": tactic, "stance": _stance,
        "province_captured": ", ".join(captured_list) or None,
        "level": None, "spoils": {},
    })
    score["battles_log"] = log[-20:]
    score["last_battle"] = log[-1]
    score["updated_at"] = iso_utc(now)
    # War end: defender wiped or score blowout.
    if not (defender.get("owned_territories") or []):
        war["result"] = "attacker_won"
        war["ended_at"] = iso_utc(now)
        if is_bot(defender):
            defender["bot_wiped_at"] = iso_utc(now)
        return (f"🏆 {bot_label(bot)} conquered "
                f"{bot_label(defender) if is_bot(defender) else defender.get('name')}!")
    if abs(points[a_id] - points[d_id]) >= 60:
        war["result"] = "peace"
        war["ended_at"] = iso_utc(now)
        return (f"🕊️ Peace in {war.get('war_name') or 'the war'} "
                f"({points[a_id]}–{points[d_id]}).")
    if captured:
        return (f"⚔️ {bot_label(bot)} ({_bt.TACTICS[tactic]['label']}) "
                f"captured **{', '.join(captured_list)}** from "
                f"{bot_label(defender) if is_bot(defender) else defender.get('name')}.")
    return None


def list_bots(db):
    civs = db.get_all_civilizations() or []
    bots = [c for c in civs if is_bot(c)]
    order = {"easy": 0, "medium": 1, "hard": 2}
    bots.sort(key=lambda c: (order[tier_of(c)],
                             -len(c.get("owned_territories") or [])))
    return bots


def find_bot_by_name(db, name):
    """Resolve a bot (or any civ) by nation name: exact, then
    unique prefix, then unique substring (case-insensitive).
    'brick' -> Brickistan; ambiguous partials return None."""
    needle = (name or "").strip().lower()
    if not needle:
        return None
    civs = db.get_all_civilizations() or []
    for civ in civs:
        if (civ.get("name") or "").lower() == needle:
            return civ
    prefix = [c for c in civs
              if (c.get("name") or "").lower().startswith(needle)]
    if len(prefix) == 1:
        return prefix[0]
    matches = [c for c in civs
               if needle in (c.get("name") or "").lower()]
    return matches[0] if len(matches) == 1 else None


def suggest_names(db, name, limit=3):
    """Did-you-mean nation names for a failed lookup."""
    import difflib
    needle = str(name or "").strip().lower()
    if not needle:
        return []
    civs = db.get_all_civilizations() or []
    names = [c.get("name") for c in civs if c.get("name")]
    close = difflib.get_close_matches(
        needle, [n.lower() for n in names], n=limit, cutoff=0.5)
    by_lower = {n.lower(): n for n in names}
    out = [by_lower[c] for c in close]
    for n in names:
        if needle in n.lower() and n not in out:
            out.append(n)
    return out[:limit]


def did_you_mean(db, name):
    suggestions = suggest_names(db, name)
    if not suggestions:
        return ""
    return (" Did you mean " + " / ".join(
        f"**{s}**" for s in suggestions) + "?")


def resolve_target(db, raw):
    """Resolve a command target: Member-like object, <@id> mention,
    raw Discord id, or nation name (bots have no Discord user).
    Trailing/leading level or tactic tokens are stripped and
    retried, so '.attack Brickistan 5' style strings resolve even
    if a caller forgets to parse them. Returns (target_id, civ)."""
    if raw is None:
        return None, None
    if hasattr(raw, "id"):
        return str(raw.id), None
    text = str(raw).strip()
    match = re.fullmatch(r"<@!?(\d+)>", text)
    if match:
        return match.group(1), None
    if text.isdigit() and len(text) >= 15:
        return text, None
    civ = find_bot_by_name(db, text)
    if civ:
        return str(civ.get("user_id")), civ
    # Retry without level/tactic tokens in any position.
    from bot import battle_tactics as _bt
    tokens, _lvl, _tac = _bt.parse_attack_args(text.split())
    if tokens and " ".join(tokens) != text:
        civ = find_bot_by_name(db, " ".join(tokens))
        if civ:
            return str(civ.get("user_id")), civ
    return None, None


class _BotMember:
    """Member-shaped stand-in so existing flows work for bot civs."""

    def __init__(self, civ):
        self.id = str(civ.get("user_id"))
        self.name = None
        self.display_name = civ.get("name")
        self.mention = bot_label(civ)
        self.bot = True

    async def send(self, *args, **kwargs):
        return None
