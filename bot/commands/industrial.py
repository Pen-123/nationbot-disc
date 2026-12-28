import functools          # <-- add this
import random
import asyncio
import logging
from datetime import timedelta
from typing import Optional, Dict, Any

import discord
from discord.ext import commands

from bot.utils import format_number, iso_utc, parse_iso_utc, utcnow
from bot import config

logger = logging.getLogger(__name__)

# ---- Default stats ----
DEFAULT_STATS = {
    "industrial_power": 0,
    "factory_output": 50,
    "worker_morale": 50,
    "resource_stockpile": 200,
    "pollution": 10,
    "tech_level": 1,
    "infrastructure": 20,
    "energy_supply": 40,
    "labor_unrest": 10,
    "machine_breakdown_risk": 30,
    "production_efficiency": 60,
    "raw_materials": 150,
    "transport_network": 25,
    "urbanization": 20,
    "education": 15,
    "health": 50,
    "environmental_damage": 10,
    "financial_reserves": 500,
    "military_protection": 20,
    "government_support": 40,
    "coal_quality": 50,
    "steam_pressure": 40,
    "railway_coverage": 10,
    "trade_influence": 30,
    "public_trust": 60
}


# ---- Cooldown decorator using config ----
def industrial_cooldown(command_name: str):
    """Per-user lock + cooldown set only after a resolved attempt.

    Previously the cooldown was set before the command ran, so
    "no active revolution" / insufficient-resources failures burned
    the 2-minute cooldown. Failures return False; successes return
    None/True and burn it.
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(self, ctx, *args, **kwargs):
            locks = getattr(getattr(self, "bot", None), "user_locks", None)
            if locks is None:
                return await _run(self, ctx, args, kwargs)
            async with locks.lock(str(ctx.author.id)):
                return await _run(self, ctx, args, kwargs)

        async def _run(self, ctx, args, kwargs):
            user_id = str(ctx.author.id)
            minutes = config.COOLDOWNS.get(command_name, 0)
            if minutes > 0:
                last_used = (await self.bot.adb.get_command_cooldown(user_id, command_name))
                if last_used:
                    cooldown_end = last_used + timedelta(minutes=minutes)
                    if utcnow() < cooldown_end:
                        remaining = cooldown_end - utcnow()
                        mins = int(remaining.total_seconds() // 60)
                        secs = int(remaining.total_seconds() % 60)
                        await ctx.send(
                            f"⏳ `.{command_name}` is on cooldown — try "
                            f"again in {mins}m {secs}s. "
                            "(Nothing was charged.)")
                        return False
            result = await func(self, ctx, *args, **kwargs)
            if minutes > 0 and result is not False:
                (await self.bot.adb.set_command_cooldown(user_id, command_name, utcnow()))
            return result
        return wrapper
    return decorator

class IndustrialCog(commands.Cog):
    """Industrial Revolution – permanent micromanagement challenge (once per player)."""

    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self._active_revolutions = {}
        self._passive_task = None

    # ---- Firestore-based helpers ----
    def _get_revolution(self, user_id: str) -> Optional[Dict[str, Any]]:
        if user_id in self._active_revolutions:
            return self._active_revolutions[user_id]
        data = self.db.get_industrial_revolution(user_id)
        if not data:
            return None
        data.setdefault("active", False)
        data.setdefault("completed", False)
        data.setdefault("started_at", None)
        data.setdefault("stats", DEFAULT_STATS.copy())
        if data.get("started_at") and isinstance(data["started_at"], str):
            try:
                data["started_at"] = parse_iso_utc(data["started_at"])
            except ValueError:
                data["started_at"] = None
        if not isinstance(data["stats"], dict):
            data["stats"] = DEFAULT_STATS.copy()
        if data["active"] or data["completed"]:
            self._active_revolutions[user_id] = data
        return data

    def _save_revolution(self, user_id: str, data: Dict[str, Any]):
        store_data = {
            "active": data["active"],
            "completed": data.get("completed", False),
            "started_at": iso_utc(data["started_at"]) if data.get("started_at") else None,
            "stats": data["stats"]
        }
        self.db.set_industrial_revolution(user_id, store_data)
        if data["active"] or data.get("completed", False):
            self._active_revolutions[user_id] = data
        else:
            self._active_revolutions.pop(user_id, None)

    def _get_civ_resources(self, user_id: str) -> Dict[str, int]:
        civ = self.civ_manager.get_civilization(user_id)
        if not civ:
            return {}
        return civ.get('resources', {})

    def _update_civ_resources(self, user_id: str, changes: Dict[str, int]):
        self.civ_manager.update_resources(user_id, changes)

    async def _require_active(self, ctx, user_id: str):
        """Active revolution data, or None after messaging exactly
        what to do first (start a civ / start the revolution)."""
        data = (await asyncio.to_thread(self._get_revolution, user_id))
        if data and data.get("active"):
            return data
        if data and data.get("completed", False):
            await ctx.send(
                "✅ You already completed the Industrial Revolution — "
                "it can only be done once. View your final stats with "
                "`.industrial_status`.")
            return None
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send(
                "❌ You don't have a civilization yet! Start one with "
                "`.start <name>`, then begin with `.industrial_start`.")
        else:
            await ctx.send(
                "❌ No active Industrial Revolution. Begin with "
                "`.industrial_start` (full list: `.indushelp`).")
        return None

    @staticmethod
    def _delta(before: Dict[str, Any], stats: Dict[str, Any]) -> str:
        """before -> after suffix for reserves/power + changed stats."""
        labels = {"financial_reserves": "💰 Reserves",
                  "industrial_power": "⚙️ Power",
                  "resource_stockpile": "📦 Stockpile",
                  "raw_materials": "🪨 Raw Materials"}
        parts = []
        for key in ("financial_reserves", "industrial_power",
                    "resource_stockpile", "raw_materials"):
            if before.get(key) != stats.get(key):
                parts.append(f"{labels[key]}: {before.get(key, 0):,} "
                             f"→ {stats.get(key, 0):,}")
        return ("\n" + " · ".join(parts)) if parts else ""

    @staticmethod
    def _short(stats, costs=None, minimums=None) -> str:
        """'need X (you have Y)' detail for prerequisite failures."""
        names = {"financial_reserves": "Reserves (industrial gold)",
                 "resource_stockpile": "Stockpile",
                 "raw_materials": "Raw Materials",
                 "education": "Education", "tech_level": "Tech Level",
                 "trade_influence": "Trade Influence",
                 "government_support": "Government Support",
                 "military_protection": "Military Protection",
                 "transport_network": "Transport"}
        parts = []
        for key, amt in (costs or {}).items():
            parts.append(f"{amt:,} {names.get(key, key)} "
                         f"(you have {stats.get(key, 0):,})")
        for key, amt in (minimums or {}).items():
            parts.append(f"{names.get(key, key)} ≥ {amt} "
                         f"(you have {stats.get(key, 0)})")
        return "; ".join(parts)

    # ---------- PASSIVE INCOME ----------
    async def _passive_income_loop(self):
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            try:
                await asyncio.sleep(300)  # 5 minutes
                db = getattr(self.bot, "db", None)
                if db is not None and getattr(db, "breaker", None) is not None \
                        and db.breaker.is_open():
                    continue  # quota: skip tick (in-memory state kept)
                await asyncio.to_thread(self._apply_passive_income_sync)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in passive income loop: {e}", exc_info=True)

    def _apply_passive_income_sync(self):
        for user_id, data in list(self._active_revolutions.items()):
            if not data["active"] or data.get("completed", False):
                continue
            stats = data["stats"]
            base = stats["factory_output"] / 10
            efficiency = stats["production_efficiency"] / 100
            morale = stats["worker_morale"] / 100
            tech_bonus = 1 + (stats["tech_level"] * 0.05)
            unrest_penalty = 1 - (stats["labor_unrest"] / 200)
            stockpile_gain = int(base * efficiency * morale * tech_bonus * unrest_penalty)
            stockpile_gain = max(0, stockpile_gain)
            raw_gain = int(stats["raw_materials"] * 0.02)
            raw_gain = max(1, raw_gain)
            gold_gain = int(stats["financial_reserves"] * 0.01)
            gold_gain = max(1, gold_gain)
            stats["resource_stockpile"] += stockpile_gain
            stats["raw_materials"] += raw_gain
            stats["financial_reserves"] += gold_gain
            stats["pollution"] = min(100, stats["pollution"] + max(0, int(stockpile_gain * 0.05)))
            self._save_revolution(user_id, data)

    async def cog_load(self):
        if self._passive_task is None or self._passive_task.done():
            self._passive_task = asyncio.create_task(self._passive_income_loop())
            logger.info("Industrial passive income loop started")

    async def cog_unload(self):
        if self._passive_task and not self._passive_task.done():
            self._passive_task.cancel()
            try:
                await self._passive_task
            except asyncio.CancelledError:
                pass
            logger.info("Industrial passive income loop stopped")

    # ---------- COMMAND LISTENER FOR DISASTERS ----------
    @commands.Cog.listener()
    async def on_command(self, ctx: commands.Context):
        user_id = str(ctx.author.id)
        if user_id not in self._active_revolutions:
            return
        data = self._active_revolutions[user_id]
        if not data["active"] or data.get("completed", False):
            return
        stats = data["stats"]
        if stats["industrial_power"] >= 1000:
            await self._finish_revolution(ctx, user_id, data)
            return
        if random.random() < 0.30:
            await self._trigger_random_disaster(ctx, user_id, data)

    async def _trigger_random_disaster(self, ctx, user_id: str, data: Dict[str, Any]):
        stats = data["stats"]
        events = [
            ("Factory explosion! -20 Power, +15 Pollution", {"industrial_power": -20, "pollution": 15}),
            ("Worker strike! -15 Morale, +10 Unrest", {"worker_morale": -15, "labor_unrest": 10}),
            ("Machine breakdown! -10 Efficiency, +20 Breakdown Risk", {"production_efficiency": -10, "machine_breakdown_risk": 20}),
            ("Resource shortage! -50 Stockpile, -20 Raw Materials", {"resource_stockpile": -50, "raw_materials": -20}),
            ("Coal mine collapse! -30 Energy, -20 Infrastructure", {"energy_supply": -30, "infrastructure": -20}),
            ("Pollution spike! +25 Env Damage, -10 Health", {"environmental_damage": 25, "health": -10}),
            ("Govt cuts support! -15 Support, -10 Reserves", {"government_support": -15, "financial_reserves": -10}),
            ("Riot! -20 Urbanization, +30 Unrest, -5 Morale", {"urbanization": -20, "labor_unrest": 30, "worker_morale": -5}),
            ("Train derailment! -15 Transport, -10 Infra", {"transport_network": -15, "infrastructure": -10}),
            ("Tech leak! -2 Tech, +10 Pollution", {"tech_level": -2, "pollution": 10}),
            ("Bank run! -200 Reserves", {"financial_reserves": -200}),
            ("Disease outbreak! -25 Health, -10 Morale", {"health": -25, "worker_morale": -10}),
            ("Foreign embargo! -20 Trade Influence", {"trade_influence": -20}),
            ("Steam engine failure! -20 Steam Pressure, +15 Breakdown", {"steam_pressure": -20, "machine_breakdown_risk": 15}),
            ("Railway sabotage! -20 Railway Coverage", {"railway_coverage": -20}),
            ("Public panic! -20 Public Trust, +15 Unrest", {"public_trust": -20, "labor_unrest": 15}),
        ]
        event = random.choice(events)
        description, changes = event
        for stat, delta in changes.items():
            if stat in stats:
                new_val = stats[stat] + delta
                if stat in ["worker_morale", "pollution", "labor_unrest", "machine_breakdown_risk",
                            "production_efficiency", "environmental_damage", "health", "government_support",
                            "coal_quality", "steam_pressure", "public_trust", "trade_influence"]:
                    stats[stat] = max(0, min(100, new_val))
                elif stat == "tech_level":
                    stats[stat] = max(1, min(10, new_val))
                elif stat in ["industrial_power", "resource_stockpile", "financial_reserves", "raw_materials",
                              "infrastructure", "energy_supply", "transport_network", "urbanization", "education",
                              "military_protection", "railway_coverage"]:
                    stats[stat] = max(0, new_val)
                else:
                    stats[stat] = new_val
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        embed = discord.Embed(title="💥 INDUSTRIAL DISASTER!", description=description, color=discord.Color.red())
        embed.set_footer(text="Your revolution is getting messy!")
        await ctx.send(embed=embed)

    async def _finish_revolution(self, ctx, user_id: str, data: Dict[str, Any]):
        stats = data["stats"]
        power = stats["industrial_power"]
        data["active"] = False
        data["completed"] = True
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        if power >= 1000:
            gold_reward = random.randint(5000, 12000)
            food_reward = random.randint(3000, 7000)
            stone_reward = random.randint(2000, 5000)
            wood_reward = random.randint(2000, 5000)
            citizens_reward = random.randint(200, 600)
            tech_reward = random.randint(3, 7)
            (await asyncio.to_thread(self._update_civ_resources, user_id, {
                "gold": gold_reward,
                "food": food_reward,
                "stone": stone_reward,
                "wood": wood_reward
            }))
            (await self.bot.aciv.update_population(user_id, {"citizens": citizens_reward}))
            (await self.bot.aciv.update_military(user_id, {"tech_level": tech_reward}))
            embed = discord.Embed(
                title="🏭 INDUSTRIAL REVOLUTION COMPLETE!",
                description="You successfully transformed your nation!",
                color=discord.Color.gold()
            )
            embed.add_field(
                name="Rewards",
                value=(
                    f"🪙 {format_number(gold_reward)} Gold\n"
                    f"🌾 {format_number(food_reward)} Food\n"
                    f"🪨 {format_number(stone_reward)} Stone\n"
                    f"🪵 {format_number(wood_reward)} Wood\n"
                    f"👤 +{format_number(citizens_reward)} Citizens\n"
                    f"🔬 +{tech_reward} Tech Levels"
                ),
                inline=False
            )
            await ctx.send(embed=embed)
        else:
            embed = discord.Embed(
                title="💔 Industrial Revolution Interrupted",
                description="Something went wrong. You can try again.",
                color=discord.Color.red()
            )
            await ctx.send(embed=embed)
        (await self.bot.adb.log_event(user_id, "industrial_revolution", "Industrial Revolution Ended",
                          f"Power: {power}/1000 - {'Success' if power>=1000 else 'Failure'}"))

    # ---------- COMMANDS (with cooldowns via decorator) ----------
    @commands.hybrid_command(name='industrial_start')
    @industrial_cooldown("industrial_start")
    async def industrial_start(self, ctx):
        user_id = str(ctx.author.id)
        data = (await asyncio.to_thread(self._get_revolution, user_id))
        if data and data.get("completed", False):
            await ctx.send("❌ You have already completed the Industrial Revolution! It cannot be started again.")
            return False
        if data and data["active"]:
            await ctx.send("❌ You already have an active revolution! Use `.industrial_status` to check.")
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You don't have a civilization yet! Start one with `.start <name>`, then `.industrial_start`.")
            return False
        embed = discord.Embed(
            title="🏭 Start the Industrial Revolution?",
            description=(
                "This is a permanent challenge – no time limit.\n"
                "You must reach **1000 Industrial Power** to complete it.\n"
                "**Every command** you type has a 30% chance to trigger a disaster.\n"
                "Industrial **Reserves** are a separate pool seeded from "
                "your current civ gold (your civ gold is NOT deducted).\n"
                "**You can only do this once!**\n\n"
                "Type `yes` within 30s to confirm."
            ),
            color=discord.Color.orange()
        )
        await ctx.send(embed=embed)

        def check(m):
            return (m.author.id == ctx.author.id
                    and getattr(m.channel, "id", None) == getattr(ctx.channel, "id", None)
                    and m.content.lower() == "yes")

        try:
            await self.bot.wait_for('message', timeout=30.0, check=check)
        except asyncio.TimeoutError:
            await ctx.send("❌ Revolution cancelled (no `yes` within 30s) — nothing started, you can retry `.industrial_start`.")
            return False

        now = utcnow()
        stats = DEFAULT_STATS.copy()
        tech = civ['military']['tech_level']
        stats["tech_level"] = max(1, min(10, tech + random.randint(0, 2)))
        stats["financial_reserves"] = civ['resources'].get('gold', 500)
        data = {
            "active": True,
            "completed": False,
            "started_at": now,
            "stats": stats
        }
        (await asyncio.to_thread(self._save_revolution, user_id, data))

        embed = discord.Embed(
            title="🔥 Industrial Revolution has begun!",
            description=(
                "Use `.industrial_status` to monitor progress.\n"
                "Commands: `.industrial_build`, `.industrial_tech`, `.industrial_workers`, `.industrial_cleanup`,\n"
                "plus **20+ new commands** – see `.indushelp` for the full list.\n"
                "Every command you type may cause chaos! Good luck."
            ),
            color=discord.Color.green()
        )
        await ctx.send(embed=embed)
        (await self.bot.adb.log_event(user_id, "industrial_revolution", "Industrial Revolution Started", "Began the revolution."))

    @commands.hybrid_command(name='industrial_status')
    @industrial_cooldown("industrial_status")
    async def industrial_status(self, ctx):
        user_id = str(ctx.author.id)
        data = (await asyncio.to_thread(self._get_revolution, user_id))
        if not data or not (data["active"] or data.get("completed", False)):
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You don't have a civilization yet! Start one with `.start <name>`, then `.industrial_start`.")
            else:
                await ctx.send("❌ No Industrial Revolution yet. Begin with `.industrial_start` (full list: `.indushelp`).")
            return False
        completed = bool(data.get("completed", False)) and not data["active"]
        stats = data["stats"]
        embed = discord.Embed(
            title="🏭 Industrial Revolution Status" + (" — COMPLETED ✅" if completed else ""),
            description=("Final stats — revolution complete. It can only be done once."
                         if completed else
                         "Reach 1000 Industrial Power to complete it. "
                         "Reserves are a separate pool from civ gold."),
            color=discord.Color.gold() if completed else discord.Color.blue()
        )
        groups = {
            "⚙️ Core": ["industrial_power", "factory_output", "production_efficiency", "tech_level"],
            "👷 Workforce": ["worker_morale", "labor_unrest", "education", "health"],
            "🏗️ Infrastructure": ["infrastructure", "transport_network", "urbanization", "railway_coverage", "energy_supply"],
            "📦 Resources": ["resource_stockpile", "raw_materials", "financial_reserves", "coal_quality"],
            "🌍 Environment": ["pollution", "environmental_damage"],
            "🛡️ Safety & Stability": ["machine_breakdown_risk", "military_protection", "government_support", "public_trust", "trade_influence"],
            "⚡ Power": ["steam_pressure"]
        }
        for group_name, keys in groups.items():
            lines = []
            for key in keys:
                val = stats.get(key, 0)
                if key in ["industrial_power", "factory_output"]:
                    val_str = f"{val}"
                elif key in ["worker_morale", "pollution", "labor_unrest", "machine_breakdown_risk",
                             "production_efficiency", "environmental_damage", "health", "government_support",
                             "coal_quality", "steam_pressure", "public_trust", "trade_influence"]:
                    val_str = f"{val}%"
                elif key == "tech_level":
                    val_str = f"Level {val}"
                else:
                    val_str = f"{val}"
                lines.append(f"**{key.replace('_',' ').title()}:** {val_str}")
            embed.add_field(name=group_name, value="\n".join(lines), inline=False)
        progress = min(100, int((stats["industrial_power"] / 1000) * 100))
        bar = "▓" * (progress // 10) + "░" * (10 - progress // 10)
        embed.add_field(
            name="Progress to 1000",
            value=f"`{bar}` {stats['industrial_power']}/1000",
            inline=False
        )
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='industrial_build')
    @industrial_cooldown("industrial_build")
    async def industrial_build(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 100 or stats["resource_stockpile"] < 50 or stats["raw_materials"] < 20:
            await ctx.send(f"❌ Not enough to build a factory: {self._short(stats, costs={'financial_reserves': 100, 'resource_stockpile': 50, 'raw_materials': 20})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 100
        stats["resource_stockpile"] -= 50
        stats["raw_materials"] -= 20
        gain = random.randint(20, 50)
        stats["industrial_power"] += gain
        stats["factory_output"] += 5
        stats["pollution"] = min(100, stats["pollution"] + 3)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send(f"🏗️ Factory built! Power +{gain} (now {stats['industrial_power']}/1000)." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_tech')
    @industrial_cooldown("industrial_tech")
    async def industrial_tech(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 200 or stats["education"] < 20:
            await ctx.send(f"❌ Not enough for tech research: {self._short(stats, costs={'financial_reserves': 200}, minimums={'education': 20})}. Raise Education with `.industrial_school`. Nothing was charged.")
            return False
        stats["financial_reserves"] -= 200
        stats["tech_level"] = min(10, stats["tech_level"] + 1)
        stats["production_efficiency"] = min(100, stats["production_efficiency"] + 5)
        stats["industrial_power"] += 30
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send(f"🔬 Tech advanced! Level: {stats['tech_level']}." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_workers')
    @industrial_cooldown("industrial_workers")
    async def industrial_workers(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 80 or stats["education"] < 10:
            await ctx.send(f"❌ Not enough to train workers: {self._short(stats, costs={'financial_reserves': 80}, minimums={'education': 10})}. Raise Education with `.industrial_school`. Nothing was charged.")
            return False
        stats["financial_reserves"] -= 80
        stats["worker_morale"] = min(100, stats["worker_morale"] + 10)
        stats["labor_unrest"] = max(0, stats["labor_unrest"] - 5)
        stats["industrial_power"] += 15
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("👷 Workers trained! Morale +10, Unrest -5, Power +15." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_cleanup')
    @industrial_cooldown("industrial_cleanup")
    async def industrial_cleanup(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 150:
            await ctx.send(f"❌ Not enough for cleanup: {self._short(stats, costs={'financial_reserves': 150})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 150
        stats["pollution"] = max(0, stats["pollution"] - 15)
        stats["environmental_damage"] = max(0, stats["environmental_damage"] - 10)
        stats["health"] = min(100, stats["health"] + 5)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🌿 Cleanup success! Pollution -15, Env Damage -10, Health +5." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_railway')
    @industrial_cooldown("industrial_railway")
    async def industrial_railway(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 120 or stats["raw_materials"] < 30:
            await ctx.send(f"❌ Not enough for railways: {self._short(stats, costs={'financial_reserves': 120, 'raw_materials': 30})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 120
        stats["raw_materials"] -= 30
        stats["infrastructure"] = min(100, stats["infrastructure"] + 20)
        stats["railway_coverage"] = min(100, stats["railway_coverage"] + 15)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🚂 Railways built! Infra +20, Coverage +15, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_transport')
    @industrial_cooldown("industrial_transport")
    async def industrial_transport(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 100 or stats["resource_stockpile"] < 40:
            await ctx.send(f"❌ Not enough for transport: {self._short(stats, costs={'financial_reserves': 100, 'resource_stockpile': 40})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 100
        stats["resource_stockpile"] -= 40
        stats["transport_network"] = min(100, stats["transport_network"] + 15)
        stats["industrial_power"] += 15
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🚚 Transport improved! +15 Network, +15 Power." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_army')
    @industrial_cooldown("industrial_army")
    async def industrial_army(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 200 or stats["resource_stockpile"] < 60:
            await ctx.send(f"❌ Not enough to raise the military: {self._short(stats, costs={'financial_reserves': 200, 'resource_stockpile': 60})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 200
        stats["resource_stockpile"] -= 60
        stats["military_protection"] = min(100, stats["military_protection"] + 20)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🛡️ Military raised! Protection +20, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_policy')
    @industrial_cooldown("industrial_policy")
    async def industrial_policy(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 150:
            await ctx.send(f"❌ Not enough to enact a policy: {self._short(stats, costs={'financial_reserves': 150})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 150
        stats["government_support"] = min(100, stats["government_support"] + 15)
        stats["public_trust"] = min(100, stats["public_trust"] + 10)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("📜 Policy enacted! Gov Support +15, Trust +10, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_import')
    @industrial_cooldown("industrial_import")
    async def industrial_import(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 200 or stats["trade_influence"] < 20:
            await ctx.send(f"❌ Not enough to import: {self._short(stats, costs={'financial_reserves': 200}, minimums={'trade_influence': 20})}. Raise Trade Influence with `.industrial_export` / `.industrial_trade`. Nothing was charged.")
            return False
        stats["financial_reserves"] -= 200
        stats["raw_materials"] += 50
        stats["industrial_power"] += 20
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("📦 Imports secured! +50 Raw Materials, +20 Power." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_export')
    @industrial_cooldown("industrial_export")
    async def industrial_export(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["resource_stockpile"] < 80:
            await ctx.send(f"❌ Not enough to export: {self._short(stats, costs={'resource_stockpile': 80})}. Grow Stockpile with `.industrial_build` / `.industrial_mine` / passive income. Nothing was charged.")
            return False
        stats["resource_stockpile"] -= 80
        stats["financial_reserves"] += 100
        stats["trade_influence"] = min(100, stats["trade_influence"] + 15)
        stats["industrial_power"] += 15
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("📤 Exported goods! +100 Gold, +15 Trade, +15 Power." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_steam')
    @industrial_cooldown("industrial_steam")
    async def industrial_steam(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 300 or stats["tech_level"] < 3:
            await ctx.send(f"❌ Not enough for steam research: {self._short(stats, costs={'financial_reserves': 300}, minimums={'tech_level': 3})}. Raise Tech with `.industrial_tech`. Nothing was charged.")
            return False
        stats["financial_reserves"] -= 300
        stats["steam_pressure"] = min(100, stats["steam_pressure"] + 20)
        stats["industrial_power"] += 25
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("💨 Steam research done! Pressure +20, Power +25." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_mine')
    @industrial_cooldown("industrial_mine")
    async def industrial_mine(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 150 or stats["raw_materials"] < 30:
            await ctx.send(f"❌ Not enough for a mine: {self._short(stats, costs={'financial_reserves': 150, 'raw_materials': 30})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 150
        stats["raw_materials"] -= 30
        stats["resource_stockpile"] += 30
        stats["industrial_power"] += 15
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("⛏️ Mine built! +30 Stockpile, +15 Power." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_hospital')
    @industrial_cooldown("industrial_hospital")
    async def industrial_hospital(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 180 or stats["resource_stockpile"] < 40:
            await ctx.send(f"❌ Not enough for a hospital: {self._short(stats, costs={'financial_reserves': 180, 'resource_stockpile': 40})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 180
        stats["resource_stockpile"] -= 40
        stats["health"] = min(100, stats["health"] + 25)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🏥 Hospital built! Health +25, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_school')
    @industrial_cooldown("industrial_school")
    async def industrial_school(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 160 or stats["raw_materials"] < 20:
            await ctx.send(f"❌ Not enough for a school: {self._short(stats, costs={'financial_reserves': 160, 'raw_materials': 20})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 160
        stats["raw_materials"] -= 20
        stats["education"] = min(100, stats["education"] + 20)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("📚 School built! Education +20, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_law')
    @industrial_cooldown("industrial_law")
    async def industrial_law(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["government_support"] < 30:
            await ctx.send(f"❌ Not enough support to enforce law: {self._short(stats, minimums={'government_support': 30})}. Raise it with `.industrial_policy`. Nothing changed.")
            return False
        stats["labor_unrest"] = max(0, stats["labor_unrest"] - 20)
        stats["public_trust"] = max(0, stats["public_trust"] - 5)
        stats["industrial_power"] = max(0, stats["industrial_power"] - 10)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("⚖️ Law enforced! Unrest -20, Trust -5, Power -10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_trade')
    @industrial_cooldown("industrial_trade")
    async def industrial_trade(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 250 or stats["transport_network"] < 20:
            await ctx.send(f"❌ Not enough for diplomatic trade: {self._short(stats, costs={'financial_reserves': 250}, minimums={'transport_network': 20})}. Raise Transport with `.industrial_transport`. Nothing was charged.")
            return False
        stats["financial_reserves"] -= 250
        stats["trade_influence"] = min(100, stats["trade_influence"] + 25)
        stats["industrial_power"] += 30
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🤝 Diplomatic trade! +25 Influence, +30 Power." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_aid')
    @industrial_cooldown("industrial_aid")
    async def industrial_aid(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["trade_influence"] < 15:
            await ctx.send(f"❌ Not enough influence to request aid: {self._short(stats, minimums={'trade_influence': 15})}. Raise it with `.industrial_export` / `.industrial_trade`. Nothing changed.")
            return False
        stats["trade_influence"] = max(0, stats["trade_influence"] - 10)
        stats["financial_reserves"] += 200
        stats["industrial_power"] += 5
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🤲 Aid received! +200 Gold, Power +5." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_suppress')
    @industrial_cooldown("industrial_suppress")
    async def industrial_suppress(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["military_protection"] < 30:
            await ctx.send(f"❌ Not enough protection to suppress revolts: {self._short(stats, minimums={'military_protection': 30})}. Raise it with `.industrial_army`. Nothing changed.")
            return False
        stats["labor_unrest"] = max(0, stats["labor_unrest"] - 30)
        stats["public_trust"] = max(0, stats["public_trust"] - 15)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🔫 Revolt suppressed! Unrest -30, Trust -15." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_bribe')
    @industrial_cooldown("industrial_bribe")
    async def industrial_bribe(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 30:
            await ctx.send(f"❌ Not enough to bribe workers: {self._short(stats, costs={'financial_reserves': 30})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 30
        stats["worker_morale"] = min(100, stats["worker_morale"] + 20)
        stats["labor_unrest"] = max(0, stats["labor_unrest"] - 10)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("💵 Bribes paid! Morale +20, Unrest -10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_automate')
    @industrial_cooldown("industrial_automate")
    async def industrial_automate(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["tech_level"] < 4:
            await ctx.send(f"❌ Automation needs more tech: {self._short(stats, minimums={'tech_level': 4})}. Raise Tech with `.industrial_tech`. Nothing changed.")
            return False
        stats["production_efficiency"] = min(100, stats["production_efficiency"] + 15)
        stats["industrial_power"] += 10
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🤖 Automation complete! Efficiency +15, Power +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_upgrade')
    @industrial_cooldown("industrial_upgrade")
    async def industrial_upgrade(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 300 or stats["resource_stockpile"] < 50:
            await ctx.send(f"❌ Not enough to upgrade factories: {self._short(stats, costs={'financial_reserves': 300, 'resource_stockpile': 50})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 300
        stats["resource_stockpile"] -= 50
        stats["industrial_power"] += 30
        stats["pollution"] = min(100, stats["pollution"] + 10)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("⬆️ Factory upgraded! Power +30, Pollution +10." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_relief')
    @industrial_cooldown("industrial_relief")
    async def industrial_relief(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 200:
            await ctx.send(f"❌ Not enough for disaster relief: {self._short(stats, costs={'financial_reserves': 200})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 200
        stats["health"] = min(100, stats["health"] + 20)
        stats["public_trust"] = min(100, stats["public_trust"] + 15)
        stats["industrial_power"] = max(0, stats["industrial_power"] - 20)
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🆘 Disaster relief! Health +20, Trust +15, Power -20." + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_expand')
    @industrial_cooldown("industrial_expand")
    async def industrial_expand(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["financial_reserves"] < 250 or stats["raw_materials"] < 40:
            await ctx.send(f"❌ Not enough to expand the city: {self._short(stats, costs={'financial_reserves': 250, 'raw_materials': 40})}. Nothing was charged. Earn Reserves via `.industrial_export`, `.industrial_aid`, `.industrial_banking`, or passive income (every 5 min).")
            return False
        stats["financial_reserves"] -= 250
        stats["raw_materials"] -= 40
        stats["urbanization"] = min(100, stats["urbanization"] + 30)
        stats["industrial_power"] += 15
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🏙️ City expanded! Urbanization +30, Power +15." + self._delta(before, stats))

    # ---- FIXED BANKING COMMAND (no infinite spam) ----
    @commands.hybrid_command(name='industrial_banking')
    @industrial_cooldown("industrial_banking")
    async def industrial_banking(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        
        stats = data["stats"]
        before = dict(stats)
        
        # Check max uses limit (stored in stats)
        banking_uses = stats.get("banking_uses", 0)
        max_uses = config.INDUSTRIAL.get("banking_max_uses", 5)
        
        if banking_uses >= max_uses:
            await ctx.send(f"❌ Banking is capped at {max_uses} uses per revolution and you've used all {banking_uses}. Nothing was charged." + " Earn Reserves via `.industrial_export` / `.industrial_aid` / passive income instead.")
            return False
        
        if stats["financial_reserves"] < 100:
            await ctx.send(f"❌ Not enough to invest: {self._short(stats, costs={'financial_reserves': 100})}. Nothing was charged.")
            return False
        
        stats["financial_reserves"] -= 100
        # Random return: 150-300 gold (profit 50-200)
        gain = random.randint(150, 300)
        stats["financial_reserves"] += gain
        stats["industrial_power"] += 20
        # Increment use counter
        stats["banking_uses"] = banking_uses + 1
        
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send(f"🏦 Banking invest! Paid 100, returned {gain} Reserves (net {gain - 100:+,}), +20 Power. (Uses: {banking_uses+1}/{max_uses})" + self._delta(before, stats))

    @commands.hybrid_command(name='industrial_nationalize')
    @industrial_cooldown("industrial_nationalize")
    async def industrial_nationalize(self, ctx):
        user_id = str(ctx.author.id)
        data = await self._require_active(ctx, user_id)
        if data is None:
            return False
        stats = data["stats"]
        before = dict(stats)
        if stats["government_support"] < 40:
            await ctx.send(f"❌ Not enough support to nationalize: {self._short(stats, minimums={'government_support': 40})}. Raise it with `.industrial_policy`. Nothing changed.")
            return False
        stats["government_support"] = max(0, stats["government_support"] - 30)
        stats["industrial_power"] += 50
        (await asyncio.to_thread(self._save_revolution, user_id, data))
        await ctx.send("🏭 Nationalized! Power +50, Gov Support -30." + self._delta(before, stats))

    @commands.hybrid_command(name='indushelp')
    @industrial_cooldown("indushelp")
    async def indus_help(self, ctx):
        embed = discord.Embed(
            title="🏭 Industrial Revolution – Complete Command List",
            description=(
                "**Goal:** Reach 1000 Industrial Power (once per player). "
                "Reserves = industrial gold, a separate pool seeded from "
                "your civ gold at start (civ gold is not deducted). "
                "Passive income lands every 5 min while active. "
                "Action commands have a 2-min cooldown (banking 10 min, "
                "nationalize 5 min); failed attempts don't burn it.\n"
                "**Caution:** Every command you type has a 30% disaster chance!\n\n"
                "**Core:**\n"
                "`.industrial_start` – Begin (`yes` confirmation; needs a civ: `.start` first).\n"
                "`.industrial_status` – View all stats / final stats.\n"
                "`.industrial_build` – Factory: 100 Reserves, 50 Stockpile, 20 Raw → +20-50 Power.\n"
                "`.industrial_tech` – 200 Reserves, Education ≥20 → +1 Tech, +30 Power.\n"
                "`.industrial_workers` – 80 Reserves, Education ≥10 → Morale +10, +15 Power.\n"
                "`.industrial_cleanup` – 150 Reserves → Pollution -15, Health +5.\n\n"
                "**Build & grow:**\n"
                "`.industrial_railway` – 120 Reserves, 30 Raw → Infra +20, +10 Power.\n"
                "`.industrial_transport` – 100 Reserves, 40 Stockpile → Transport +15, +15 Power.\n"
                "`.industrial_army` – 200 Reserves, 60 Stockpile → Protection +20, +10 Power.\n"
                "`.industrial_mine` – 150 Reserves, 30 Raw → Stockpile +30, +15 Power.\n"
                "`.industrial_hospital` – 180 Reserves, 40 Stockpile → Health +25, +10 Power.\n"
                "`.industrial_school` – 160 Reserves, 20 Raw → Education +20, +10 Power.\n"
                "`.industrial_expand` – 250 Reserves, 40 Raw → Urbanization +30, +15 Power.\n"
                "`.industrial_upgrade` – 300 Reserves, 50 Stockpile → +30 Power, Pollution +10.\n"
                "`.industrial_steam` – 300 Reserves, Tech ≥3 → Steam +20, +25 Power.\n"
                "`.industrial_automate` – Tech ≥4 → Efficiency +15, +10 Power.\n\n"
                "**Money & trade:**\n"
                "`.industrial_import` – 200 Reserves, Trade ≥20 → Raw +50, +20 Power.\n"
                "`.industrial_export` – 80 Stockpile → +100 Reserves, Trade +15, +15 Power.\n"
                "`.industrial_trade` – 250 Reserves, Transport ≥20 → Trade +25, +30 Power.\n"
                "`.industrial_aid` – Trade ≥15 → +200 Reserves, +5 Power (Trade -10).\n"
                "`.industrial_banking` – Invest 100 Reserves → 150-300 back, +20 Power (max 5 uses, 10-min cooldown).\n\n"
                "**Order & politics:**\n"
                "`.industrial_policy` – 150 Reserves → Gov Support +15, Trust +10, +10 Power.\n"
                "`.industrial_law` – Gov Support ≥30 → Unrest -20 (Trust -5, Power -10).\n"
                "`.industrial_suppress` – Protection ≥30 → Unrest -30 (Trust -15).\n"
                "`.industrial_bribe` – 30 Reserves → Morale +20, Unrest -10.\n"
                "`.industrial_relief` – 200 Reserves → Health +20, Trust +15 (Power -20).\n"
                "`.industrial_nationalize` – Gov Support ≥40 → +50 Power (Support -30, 5-min cooldown)."
            ),
            color=discord.Color.blue()
        )
        embed.set_footer(text="Manage wisely – disasters are brutal!")
        await ctx.send(embed=embed)

    # ---------- ON READY: LOAD ACTIVE REVOLUTIONS ----------
    def _load_revolutions_sync(self):
        """Blocking Firestore read; run via to_thread from on_ready."""
        loaded = {}
        for doc in self.db.client.collection("industrial_revolutions").stream():
            data = doc.to_dict() or {}
            if data.get("active") or data.get("completed"):
                stats = data.get("stats", {})
                if not isinstance(stats, dict):
                    stats = DEFAULT_STATS.copy()
                started_at = data.get("started_at")
                if started_at and isinstance(started_at, str):
                    try:
                        started_at = parse_iso_utc(started_at)
                    except ValueError:
                        started_at = None
                loaded[doc.id] = {
                    "active": data.get("active", False),
                    "completed": data.get("completed", False),
                    "started_at": started_at,
                    "stats": stats,
                }
        return loaded

    @commands.Cog.listener()
    async def on_ready(self):
        try:
            loaded = await asyncio.to_thread(self._load_revolutions_sync)
            self._active_revolutions.update(loaded)
            logger.info(
                f"Restored {len(loaded)} industrial revolutions from Firestore.")
        except Exception as e:
            logger.error(f"Error loading industrial revolutions on_ready: {e}")

async def setup(bot):
    await bot.add_cog(IndustrialCog(bot))
