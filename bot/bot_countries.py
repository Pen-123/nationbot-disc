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

from bot.regions import (ALL_PROVINCES, PROVINCE_TO_SUBREGION,
                         PROVINCES, SUBREGION_DATA)
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

CONFIG_DOC = "bot_countries"
DEFAULT_COUNT = 15
TICK_SECONDS = 600
RESPAWN_DELAY_HOURS = 6

TIERS = {
    "easy": {
        "dot": "🟢", "label": "EASY", "color": 0x2ECC71,
        "provinces": 2, "soldiers": 45, "army_cap": 250,
        "gold": 800, "income": 60, "recruit": 8,
        "expand_chance": 0.10, "aggression": 0.0,
        "loot_mult": 0.6, "ally_accept": 0.85, "tech": 1,
    },
    "medium": {
        "dot": "🟡", "label": "MEDIUM", "color": 0xF1C40F,
        "provinces": 4, "soldiers": 350, "army_cap": 1200,
        "gold": 3000, "income": 180, "recruit": 25,
        "expand_chance": 0.25, "aggression": 0.05,
        "loot_mult": 1.0, "ally_accept": 0.5, "tech": 2,
    },
    "hard": {
        "dot": "🔴", "label": "HARD", "color": 0xE74C3C,
        "provinces": 7, "soldiers": 1500, "army_cap": 5000,
        "gold": 12000, "income": 500, "recruit": 70,
        "expand_chance": 0.45, "aggression": 0.12,
        "loot_mult": 1.8, "ally_accept": 0.2, "tech": 4,
    },
}

# (name, tier, home province preference, map color)
ROSTER = [
    ("Pebble Republic", "easy", "Malta", "#7ED957"),
    ("Mossland", "easy", "Ireland", "#58B368"),
    ("Tiny Turtlestan", "easy", "Sri Lanka", "#3FA34D"),
    ("Coconut Kingdom", "easy", "Papua New Guinea", "#8BC34A"),
    ("Sleepy Hollow", "easy", "Iceland", "#A3D9B1"),
    ("Banana Bay", "easy", "Panama", "#C6E265"),
    ("Brickistan", "medium", "Italy", "#E67E22"),
    ("Copper Coast", "medium", "Chile", "#D35400"),
    ("Ironwood Union", "medium", "Canada", "#B9770E"),
    ("Sahara Syndicate", "medium", "Algeria", "#D4AC0D"),
    ("Volcano Isles", "medium", "Indonesia", "#CA6F1E"),
    ("Napoleonic France", "hard", "France", "#2E5AAC"),
    ("Steel Empire", "hard", "Germany", "#922B21"),
    ("Dragon Throne", "hard", "China", "#C0392B"),
    ("Bear Dominion", "hard", "Russia", "#7D3C98"),
]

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


def conquer_odds(player_soldiers, player_tech, bot_civ):
    """(win_pct, dot, text): can YOU take them? Green = easy for you.

    Strength ~ soldiers * (1 + 0.25*(tech-1)); logistic on ratio.
    """
    military = (bot_civ or {}).get("military") or {}
    bot_strength = max(1.0, (military.get("soldiers", 0) or 0)
                       * (1 + 0.25 * ((military.get("tech_level", 1)
                                        or 1) - 1)))
    player_strength = max(0.0, (player_soldiers or 0)
                          * (1 + 0.25 * ((player_tech or 1) - 1)))
    ratio = player_strength / bot_strength
    pct = int(round(100 * ratio / (ratio + 1))) if ratio else 0
    if pct >= 65:
        return pct, "🟢", "easily conquerable"
    if pct >= 40:
        return pct, "🟡", "a real fight"
    return pct, "🔴", "they would crush you"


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
def _adjacent_provinces(province):
    sub = PROVINCE_TO_SUBREGION.get(province)
    out = list(PROVINCES.get(sub) or [])
    for neighbour in (SUBREGION_DATA.get(sub) or {}).get(
            "neighbours") or []:
        out.extend(PROVINCES.get(neighbour) or [])
    return [p for p in out if p != province]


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


def make_flag_b64(color, tier):
    """Generated bot flag: map-colour field, tier-colour stripe +
    disc. Small PNG so map territory fill shows a real flag."""
    try:
        import base64
        import io
        from PIL import Image, ImageDraw
        def rgb(hex_color):
            h = str(hex_color).lstrip("#")
            return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))
        img = Image.new("RGB", (120, 80), rgb(color))
        draw = ImageDraw.Draw(img)
        tier_rgb = rgb(f"#{TIERS[tier]['color']:06X}")
        draw.rectangle([0, 52, 120, 80], fill=tier_rgb)
        draw.ellipse([45, 12, 75, 42], fill=tier_rgb,
                     outline=(255, 255, 255), width=3)
        buf = io.BytesIO()
        img.save(buf, format="PNG")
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
        "military": {"soldiers": t["soldiers"], "spies": 5,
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
        "flag_image_b64": make_flag_b64(color, tier),
        "flag_format": "png",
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
        for adj in _adjacent_provinces(province):
            owner = civs_by_province.get(adj)
            if owner and owner.get("user_id") != civ.get("user_id"):
                out[owner["user_id"]] = owner
    return out


def tick(db, rng=None, now=None):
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

    # --- economy / recruitment / expansion -------------------------
    for bot in bots:
        tier = TIERS[tier_of(bot)]
        provinces = bot.get("owned_territories") or []
        if not provinces:
            continue  # wiped; respawn handled below
        resources = bot.setdefault("resources", {})
        resources["gold"] = (resources.get("gold", 0) or 0) \
            + tier["income"] * len(provinces)
        resources["food"] = (resources.get("food", 0) or 0) \
            + tier["income"] // 2 * len(provinces)
        military = bot.setdefault("military", {})
        soldiers = military.get("soldiers", 0) or 0
        cap = tier["army_cap"] + 150 * len(provinces)
        if soldiers < cap:
            military["soldiers"] = min(cap, soldiers + tier["recruit"])
        population = bot.setdefault("population", {})
        population["happiness"] = 75  # bots never civil-war
        bot["last_active"] = iso_utc(now)
        touch(bot)
        # Expand into adjacent unclaimed land.
        if rng.random() < tier["expand_chance"]:
            frontier = []
            for province in provinces:
                frontier.extend(p for p in _adjacent_provinces(province)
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
            event = _resolve_bot_battle(
                bot, defender, war, rng, now, dirty_territories,
                by_province)
            touch(bot)
            touch(defender)
            dirty_wars[war["id"]] = war
            if event:
                events.append(event)
        # Declare new wars (easy bots never attack players first).
        if at_war_with or rng.random() >= tier["aggression"] + 0.04:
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
    a_str = _strength(bot) * rng.uniform(0.85, 1.15)
    d_str = _strength(defender) * rng.uniform(0.85, 1.15) * 1.1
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
    captured = None
    if attacker_won and rng.random() < 0.45:
        provinces = list(defender.get("owned_territories") or [])
        if provinces:
            captured = rng.choice(provinces)
            provinces.remove(captured)
            defender["owned_territories"] = provinces
            bot["owned_territories"] = list(
                bot.get("owned_territories") or []) + [captured]
            dirty_territories[captured] = {
                "owner_id": str(bot["user_id"]),
                "conquered_at": iso_utc(now),
                "previous_owner": str(defender["user_id"])}
            by_province[captured] = bot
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
        attacker_won, d_losses, 1 if captured else 0)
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
        return (f"⚔️ {bot_label(bot)} captured **{captured}** from "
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
    """Resolve a bot (or any civ) by nation name, case-insensitive."""
    needle = (name or "").strip().lower()
    if not needle:
        return None
    civs = db.get_all_civilizations() or []
    for civ in civs:
        if (civ.get("name") or "").lower() == needle:
            return civ
    matches = [c for c in civs
               if needle in (c.get("name") or "").lower()]
    return matches[0] if len(matches) == 1 else None


def resolve_target(db, raw):
    """Resolve a command target: Member-like object, <@id> mention,
    raw Discord id, or nation name (bots have no Discord user).
    Returns (target_id, civ_or_None)."""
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
