"""Achievements & titles: pure definitions + evaluation.

No Discord/Firestore here — persistence is Database.unlock_achievements
(new `achievements` collection, backwards-compatible) and the cog is
bot/commands/achievements.py.

Thresholds are set against real game numbers: civs start with 500 gold,
100 citizens, 10 soldiers, 1,000 km², tech 1 and one HyperItem; store
upgrades cost 500–3,000 gold; a full day of quests pays ~750–1,250.
Rewards are one-time and modest (250–5,000 gold).
"""

from bot.wonders import owned_ids

# stat key -> how to read it lives in civ_stats() below.
ACHIEVEMENTS = [
    # territory
    {"id": "first_steps", "category": "🗺️ Territory", "title": "First Steps",
     "description": "Own 1 territory", "stat": "territories",
     "target": 1, "reward_gold": 250},
    {"id": "expanding_empire", "category": "🗺️ Territory",
     "title": "Expanding Empire", "description": "Own 5 territories",
     "stat": "territories", "target": 5, "reward_gold": 750},
    {"id": "world_power", "category": "🗺️ Territory", "title": "World Power",
     "description": "Own 15 territories", "stat": "territories",
     "target": 15, "reward_gold": 2500},
    {"id": "vast_lands", "category": "🗺️ Territory", "title": "Vast Lands",
     "description": "Reach 500,000 km² of land", "stat": "land_size",
     "target": 500_000, "reward_gold": 1500},
    # economy
    {"id": "rich", "category": "💰 Economy", "title": "Rich",
     "description": "Hold 10,000 gold", "stat": "gold",
     "target": 10_000, "reward_gold": 500},
    {"id": "tycoon", "category": "💰 Economy", "title": "Tycoon",
     "description": "Hold 100,000 gold", "stat": "gold",
     "target": 100_000, "reward_gold": 3000},
    {"id": "stockpiler", "category": "💰 Economy", "title": "Stockpiler",
     "description": "Hold 50,000 total resources", "stat": "total_resources",
     "target": 50_000, "reward_gold": 1500},
    {"id": "upgraded", "category": "💰 Economy", "title": "Upgraded",
     "description": "Own 3 store upgrades", "stat": "upgrades",
     "target": 3, "reward_gold": 750},
    # population
    {"id": "growing_nation", "category": "👥 Population",
     "title": "Growing Nation", "description": "Reach 1,000 citizens",
     "stat": "citizens", "target": 1_000, "reward_gold": 500},
    {"id": "beloved_ruler", "category": "👥 Population",
     "title": "Beloved Ruler", "description": "Reach 90% happiness",
     "stat": "happiness", "target": 90, "reward_gold": 750},
    # military
    {"id": "standing_army", "category": "⚔️ Military",
     "title": "Standing Army", "description": "Train 500 soldiers",
     "stat": "soldiers", "target": 500, "reward_gold": 750},
    {"id": "legion", "category": "⚔️ Military", "title": "Legion",
     "description": "Train 5,000 soldiers", "stat": "soldiers",
     "target": 5_000, "reward_gold": 2500},
    {"id": "spy_master", "category": "⚔️ Military", "title": "Spy Master",
     "description": "Recruit 50 spies", "stat": "spies",
     "target": 50, "reward_gold": 1000},
    {"id": "high_tech", "category": "⚔️ Military", "title": "High Tech",
     "description": "Reach tech level 5", "stat": "tech_level",
     "target": 5, "reward_gold": 1500},
    {"id": "arsenal", "category": "⚔️ Military", "title": "Arsenal",
     "description": "Hold 5 HyperItems", "stat": "hyper_items",
     "target": 5, "reward_gold": 1000},
    # diplomacy / quests
    {"id": "united", "category": "🤝 Diplomacy", "title": "United",
     "description": "Be in a union of 2+ members", "stat": "union_members",
     "target": 2, "reward_gold": 500},
    {"id": "quest_regular", "category": "📜 Quests", "title": "Quest Regular",
     "description": "Claim 10 daily quests", "stat": "quests_claimed",
     "target": 10, "reward_gold": 750},
    {"id": "quest_legend", "category": "📜 Quests", "title": "Quest Legend",
     "description": "Claim 50 daily quests", "stat": "quests_claimed",
     "target": 50, "reward_gold": 2500},
    {"id": "on_fire", "category": "📜 Quests", "title": "On Fire",
     "description": "Reach a 7-day quest streak", "stat": "quest_streak",
     "target": 7, "reward_gold": 1000},
    {"id": "victorious", "category": "🏆 Victory", "title": "Victorious",
     "description": "Achieve a victory condition", "stat": "victory",
     "target": 1, "reward_gold": 5000},
    # wonders (appended round 3; existing ids/targets unchanged)
    {"id": "wonder_builder", "category": "🏛️ Wonders",
     "title": "Wonder Builder", "description": "Build 1 wonder",
     "stat": "wonders", "target": 1, "reward_gold": 1000},
    {"id": "wonder_collector", "category": "🏛️ Wonders",
     "title": "Wonder Collector", "description": "Build 4 wonders",
     "stat": "wonders", "target": 4, "reward_gold": 3000},
    {"id": "wonder_legend", "category": "🏛️ Wonders",
     "title": "Wonder Legend", "description": "Build all 8 wonders",
     "stat": "wonders", "target": 8, "reward_gold": 10000},
]

BY_ID = {a["id"]: a for a in ACHIEVEMENTS}

# (min unlocked count, title) — highest matching wins.
TITLES = [
    (15, "👑 Emperor"),
    (10, "🏰 Sovereign"),
    (6, "⚔️ Warlord"),
    (3, "🛡️ Chieftain"),
    (1, "🌱 Founder"),
]


def civ_stats(civ, quest_profile=None):
    """Flat stat dict achievements evaluate against. {}-safe."""
    civ = civ or {}
    resources = civ.get("resources") or {}
    population = civ.get("population") or {}
    military = civ.get("military") or {}
    territory = civ.get("territory") or {}
    union = civ.get("union") or {}
    profile = quest_profile or {}
    return {
        "territories": len(civ.get("owned_territories") or []),
        "land_size": territory.get("land_size", 0) or 0,
        "gold": resources.get("gold", 0) or 0,
        "total_resources": sum(
            v for v in resources.values() if isinstance(v, (int, float))),
        "upgrades": len(civ.get("bonuses") or {}),
        "citizens": population.get("citizens", 0) or 0,
        "happiness": population.get("happiness", 0) or 0,
        "soldiers": military.get("soldiers", 0) or 0,
        "spies": military.get("spies", 0) or 0,
        "tech_level": military.get("tech_level", 1) or 1,
        "hyper_items": len(civ.get("hyper_items") or []),
        "union_members": len(union.get("members") or []),
        "quests_claimed": int(profile.get("total_claimed", 0) or 0),
        "quest_streak": int(profile.get("streak", 0) or 0),
        "victory": 1 if civ.get("victory_achieved") else 0,
        "wonders": len(owned_ids(civ)),
    }


def evaluate(stats, unlocked_ids):
    """Split achievements into (newly_earned, progress_rows).

    progress_rows: [{achievement, value, unlocked}] for display.
    """
    unlocked = set(unlocked_ids or [])
    newly, rows = [], []
    for ach in ACHIEVEMENTS:
        value = stats.get(ach["stat"], 0) or 0
        is_unlocked = ach["id"] in unlocked
        if not is_unlocked and value >= ach["target"]:
            newly.append(ach)
            is_unlocked = True
        rows.append({"achievement": ach, "value": value,
                     "unlocked": is_unlocked})
    return newly, rows


def title_for(unlocked_count):
    for minimum, title in TITLES:
        if unlocked_count >= minimum:
            return title
    return None
