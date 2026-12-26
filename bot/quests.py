"""Daily quests: deterministic per-user/per-day quest selection + claim math.

Pure logic only (no Discord, no Firestore) so it is unit-testable.
Persistence lives in Database (daily_quests / daily_quest_profiles
collections) and the cog in bot/commands/quests.py.

Rewards are deliberately modest next to the existing economy: base
gather/work/farm actions pay a few hundred resources, festival costs
200 gold + 100 food, a soldier costs 50 gold. A full day of quests pays
roughly 750-1,250 gold-equivalent plus a small streak bonus — a nudge to
play daily, not an economy breaker.
"""
import hashlib
import random
from datetime import date, timedelta

# counter -> which commands increment it (matched on command name)
COUNTER_COMMANDS = {
    "economy_actions": {
        "gather", "work", "farm", "mine", "harvest", "drill", "labor",
        "fish", "tax", "raidcaravan", "globaltrade", "festival", "cheer",
        "advertise", "immigration", "invest", "lottery", "buytech",
    },
    "military_actions": {
        "train", "attack", "siege", "declare", "buildship", "buildplane",
        "addborder", "rectract", "retrieve", "removeborder", "trainboost",
        "tech", "stealthbattle", "reclaim",
    },
    "diplomacy_actions": {
        "ally", "trade", "mail", "send", "acceptally", "accepttrade",
        "inbox", "peace", "accept_peace", "coalition",
    },
    "territory_actions": {
        "expand", "rapidexpansion", "reclaim", "territories", "states",
    },
    "store_actions": {
        "store", "blackmarket", "buycard", "inventory", "market", "auction",
    },
    "map_views": {"map"},
}

# Commands that should not count towards the generic commands_used counter
# (otherwise .quests itself would farm the quest).
EXCLUDED_FROM_COMMANDS_USED = {"quests", "questclaim", "warhelp", "help",
                               "tutorial", "daily"}

QUEST_POOL = [
    {"id": "active_ruler", "counter": "commands_used", "target": 5,
     "title": "Active Ruler", "description": "Use 5 NationBot commands",
     "reward": {"gold": 250}},
    {"id": "marathon_ruler", "counter": "commands_used", "target": 10,
     "title": "Marathon Ruler", "description": "Use 10 NationBot commands",
     "reward": {"gold": 500}},
    {"id": "busy_economy", "counter": "economy_actions", "target": 3,
     "title": "Busy Economy", "description": "Run 3 economy commands (.gather, .work, .farm…)",
     "reward": {"food": 300}},
    {"id": "economic_engine", "counter": "economy_actions", "target": 5,
     "title": "Economic Engine", "description": "Run 5 economy commands",
     "reward": {"gold": 500}},
    {"id": "show_of_force", "counter": "military_actions", "target": 2,
     "title": "Show of Force", "description": "Run 2 military commands (.train, .attack…)",
     "reward": {"gold": 400}},
    {"id": "diplomat", "counter": "diplomacy_actions", "target": 1,
     "title": "Diplomat", "description": "Run a diplomacy command (.ally, .trade, .mail…)",
     "reward": {"gold": 350}},
    {"id": "cartographer", "counter": "map_views", "target": 1,
     "title": "Cartographer", "description": "View the world map (.map)",
     "reward": {"gold": 150}},
    {"id": "expansionist", "counter": "territory_actions", "target": 1,
     "title": "Expansionist", "description": "Run a territory command (.expand, .territories…)",
     "reward": {"wood": 200, "stone": 200}},
    {"id": "merchant", "counter": "store_actions", "target": 1,
     "title": "Merchant", "description": "Visit the store (.store, .inventory…)",
     "reward": {"food": 200}},
]

QUESTS_PER_DAY = 3
STREAK_BONUS_PER_DAY = 50
STREAK_BONUS_CAP_DAYS = 7


def counters_for_command(command_name):
    """Counters a completed command increments."""
    name = (command_name or "").lower()
    counters = [c for c, cmds in COUNTER_COMMANDS.items() if name in cmds]
    if name and name not in EXCLUDED_FROM_COMMANDS_USED:
        counters.append("commands_used")
    return counters


def daily_quests(user_id, day):
    """The 3 quests for this user on this date (deterministic).

    Seeded by sha256(user:date) so every process/redeploy agrees, and
    picks quests with distinct counters so progress isn't triple-counted
    from a single action type.
    """
    if isinstance(day, date):
        day = day.isoformat()
    seed = int(hashlib.sha256(f"{user_id}:{day}".encode()).hexdigest(), 16)
    pool = list(QUEST_POOL)
    random.Random(seed).shuffle(pool)
    chosen, seen_counters = [], set()
    for quest in pool:
        if quest["counter"] in seen_counters:
            continue
        chosen.append(dict(quest))
        seen_counters.add(quest["counter"])
        if len(chosen) == QUESTS_PER_DAY:
            break
    return chosen


def quest_progress(quest, counters):
    return min(int((counters or {}).get(quest["counter"], 0)), quest["target"])


def evaluate_claims(state, quests):
    """Which quests are claimable now, and their total reward.

    state: {"counters": {...}, "claimed": [quest_id, ...]}
    Returns (claimable_quest_ids, total_reward_dict).
    """
    counters = (state or {}).get("counters") or {}
    claimed = set((state or {}).get("claimed") or [])
    claimable, total = [], {}
    for quest in quests:
        if quest["id"] in claimed:
            continue
        if int(counters.get(quest["counter"], 0)) >= quest["target"]:
            claimable.append(quest["id"])
            for resource, amount in quest["reward"].items():
                total[resource] = total.get(resource, 0) + amount
    return claimable, total


def next_streak(profile, today):
    """(new_streak, streak_bonus_gold) for a first claim on `today`.

    profile: {"streak": int, "last_claim_date": "YYYY-MM-DD"} or None.
    Claiming again the same day keeps the streak and pays no bonus.
    """
    if isinstance(today, str):
        today = date.fromisoformat(today)
    profile = profile or {}
    last = profile.get("last_claim_date")
    if last == today.isoformat():
        return int(profile.get("streak", 1)), 0
    if last == (today - timedelta(days=1)).isoformat():
        streak = int(profile.get("streak", 0)) + 1
    else:
        streak = 1
    bonus = min(streak, STREAK_BONUS_CAP_DAYS) * STREAK_BONUS_PER_DAY
    return streak, bonus
