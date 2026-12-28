import random
import asyncio
import math
import json
import os
import discord as guilded
from discord import app_commands
from discord.ext import commands
from datetime import timedelta
import logging
from bot.utils import (
    format_number,
    create_embed,
    get_territory_modifier,
    daily_limit_decorator,
    iso_utc,
    utcnow,
)
from bot import config
from bot.wonders import scale as _wonder_scale, wonder_buffs
from bot.prestige import apply_prestige, prestige_pct_for
from functools import wraps
from typing import List, Optional, Dict, Any

logger = logging.getLogger(__name__)


# ---- Cooldown decorator (kept for backward compat, but prefs daily_limit) ----
def check_cooldown_decorator(command_name: str):
    """Cooldown + per-user lock.

    The lock serializes economy commands per user: without it, two
    simultaneous invokes both pass the cooldown check before either
    sets it, and both pay out. Transactions cover balances; this
    covers the check-then-set cooldown and multi-step flows.
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(self, ctx, *args, **kwargs):
            user_id = str(ctx.author.id)
            locks = getattr(getattr(self, "bot", None), "user_locks", None)
            if locks is None:
                return await _run(self, ctx, args, kwargs)
            async with locks.lock(user_id):
                return await _run(self, ctx, args, kwargs)

        async def _run(self, ctx, args, kwargs):
            if await asyncio.to_thread(self.db.get_testing_mode):
                return await func(self, ctx, *args, **kwargs)
            minutes = config.COOLDOWNS.get(command_name, 0)
            if minutes <= 0:
                return await func(self, ctx, *args, **kwargs)
            user_id = str(ctx.author.id)
            last_used = await asyncio.to_thread(
                self.db.get_command_cooldown, user_id, command_name)
            if last_used:
                cooldown_end = last_used + timedelta(minutes=minutes)
                if utcnow() < cooldown_end:
                    remaining = cooldown_end - utcnow()
                    mins = int(remaining.total_seconds() // 60)
                    secs = int(remaining.total_seconds() % 60)
                    await ctx.send(
                        f"⏳ `.{command_name}` is on cooldown — try again "
                        f"in {mins}m {secs}s. (Nothing was charged.)")
                    return False
            result = await func(self, ctx, *args, **kwargs)
            # Cooldown is set only after a resolved attempt: validation
            # failures (no civ, bad amount, insufficient funds) return
            # False and must not burn the cooldown. Resolved gambles /
            # empty gathers return None/True and do burn it, so they
            # cannot be re-rolled for free.
            if result is not False:
                await asyncio.to_thread(
                    self.db.set_command_cooldown, user_id, command_name,
                    utcnow())
            return result
        return wrapper
    return decorator


def _locked(func):
    """Per-user lock for mutating commands with no cooldown, so a
    double-invoke cannot double-spend / double-grant (corp build,
    policy enable, sell, buycard, ...). Read-only hubs stay unlocked."""
    @wraps(func)
    async def wrapper(self, ctx, *args, **kwargs):
        locks = getattr(getattr(self, "bot", None), "user_locks", None)
        if locks is None:
            return await func(self, ctx, *args, **kwargs)
        async with locks.lock(str(ctx.author.id)):
            return await func(self, ctx, *args, **kwargs)
    return wrapper


class EconomyCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self._tasks = []

    async def _no_civ(self, ctx):
        await ctx.send(
            "❌ You don't have a civilization yet! "
            "Start one with `.start <name>` (e.g. `.start Testland`).")
        return False

    async def _spend(self, ctx, user_id, cost):
        """Checked spend: the transactional result was previously
        ignored everywhere, so a failed charge still granted the
        benefit. Returns True only if the charge actually landed."""
        if await self.bot.aciv.spend_resources(user_id, cost):
            return True
        civ = await self.bot.aciv.get_civilization(user_id)
        have = (civ or {}).get("resources", {})
        short = ", ".join(
            f"{res}: have {have.get(res, 0):,}, need {amt:,}"
            for res, amt in cost.items() if have.get(res, 0) < amt)
        await ctx.send(
            f"❌ Not enough resources ({short or 'balance changed'}). "
            "Nothing was charged.")
        return False

    @staticmethod
    def _ba(label, before, after):
        """before -> after line with exact (comma) formatting."""
        return f"{label}: {before:,} → {after:,}"

    def _res_ba(self, civ, deltas):
        """Resource before -> after lines from a pre-write snapshot."""
        icons = {"gold": "🪙 Gold", "food": "🌾 Food",
                 "wood": "🪵 Wood", "stone": "🪨 Stone"}
        res = (civ or {}).get("resources", {})
        return "\n".join(
            self._ba(icons.get(r, r), res.get(r, 0),
                     max(0, res.get(r, 0) + d))
            for r, d in deltas.items() if d)

    async def cog_load(self):
        # One merged hourly loop (was two, each streaming all civs:
        # 48N reads/day; merged + shared fetch = 24N, same payouts).
        self._tasks.append(asyncio.create_task(self._passive_economy_loop()))
        self._tasks.append(asyncio.create_task(self._investment_settle_loop()))

    async def _investment_settle_loop(self):
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            try:
                from bot import investments
                paid = await asyncio.to_thread(
                    investments.settle_due, self.db, self.civ_manager)
                for user_id, returns in paid:
                    try:
                        u = await self.bot.fetch_user(int(user_id))
                        await u.send(
                            f"💰 **Investment settled**: "
                            f"{format_number(returns)} gold!")
                    except Exception:
                        pass
            except Exception:
                logger.exception("investment settle loop error")
            await asyncio.sleep(60)

    async def cog_unload(self):
        for t in self._tasks:
            try:
                t.cancel()
            except Exception:
                pass

    # ---------------- PASSIVE LOOPS ----------------
    async def _passive_economy_loop(self):
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            await asyncio.sleep(3600)
            if getattr(self.db, "breaker", None) is not None and self.db.breaker.is_open():
                continue  # quota: skip hour, payouts resume after
            try:
                await asyncio.to_thread(self._passive_economy_tick)
            except Exception as e:
                if getattr(self.db, "breaker", None) is not None and \
                        self.db.breaker.note_error(e, "passive economy loop"):
                    continue
                logger.error(f"Passive economy loop error: {e}")

    # Back-compat aliases (old loop names).
    _corporation_loop = _passive_economy_loop
    _investment_bank_loop = _passive_economy_loop

    def _passive_economy_tick(self):
        civs = self.db.get_all_civilizations(max_stale_age=900)
        self._corporation_tick(civs)
        self._investment_bank_tick(civs)

    def _corporation_tick(self, civs=None):
        try:
            for civ in (civs if civs is not None
                        else self.db.get_all_civilizations()):
                corps = civ.get('corporations', [])
                if corps:
                    total_income = 0
                    for corp in corps:
                        level = corp.get('level', 1)
                        total_income += self._get_corp_income(civ, level)
                    if total_income > 0:
                        self.civ_manager.update_resources(civ['user_id'], {"gold": total_income})
                        logger.info(f"Corporation paid {total_income} gold to {civ['user_id']}")
        except Exception as e:
            logger.error(f"Corporation loop error: {e}")

    def _get_corp_income(self, civ: dict, level: int) -> int:
        tech = civ['military']['tech_level']
        base = level * 500
        tech_multiplier = 1 + (tech * 0.25)   # nerfed from 0.5
        if tech < 5:
            return int(base * tech_multiplier / 2)
        return int(base * tech_multiplier)

    def _investment_bank_tick(self, civs=None):
        try:
            for civ in (civs if civs is not None
                        else self.db.get_all_civilizations()):
                bank = civ.get('bank', {})
                if bank.get('deposits', 0) > 0:
                    tech = civ['military']['tech_level']
                    rate = 0.005 + (tech * 0.001)
                    interest = int(bank['deposits'] * rate)
                    if interest > 0:
                        bank['deposits'] += interest
                        bank['last_interest'] = iso_utc()
                        self.db.update_civilization(civ['user_id'], {"bank": bank})
                        logger.info(f"Investment bank paid {interest} interest to {civ['user_id']}")
        except Exception as e:
            logger.error(f"Investment bank loop error: {e}")

    # ---------------- AI MEGAPROJECT ----------------
    async def _ai_evaluate_megaproject(self, description: str, civ: dict) -> Optional[Dict[str, Any]]:
        tech_level = civ['military']['tech_level']
        pop = civ['population']['citizens']
        gold = civ['resources']['gold']
        food = civ['resources']['food']
        wood = civ['resources']['wood']
        stone = civ['resources']['stone']

        prompt = f"""You are a game balance AI for NationBot. A player wants to build a custom megaproject: "{description}".
Current player stats:
- Tech Level: {tech_level}
- Population: {pop}
- Gold: {gold}
- Food: {food}
- Wood: {wood}
- Stone: {stone}
Generate a JSON response with:
- "cost": object with gold, food, wood, stone (each number, 20-50% of stockpile, min 100,000 each)
- "effect": object with game modifiers
- "description": short description
Return ONLY valid JSON."""

        basic_cog = self.bot.get_cog("BasicCommands")
        if not basic_cog:
            return None
        try:
            response = await basic_cog.generate_ai_response([{"role": "system", "content": prompt}])
            import re
            m = re.search(r'\{.*\}', response, re.DOTALL)
            if m:
                data = json.loads(m.group())
                if "cost" in data and all(k in data["cost"] for k in ["gold", "food", "wood", "stone"]):
                    return data
            return None
        except Exception as e:
            logger.error(f"AI megaproject evaluation failed: {e}")
            return None

    # ---------------- AUTOCOMPLETE ----------------
    async def _sell_item_autocomplete(self, interaction: guilded.Interaction, current: str) -> List[app_commands.Choice[str]]:
        user_id = str(interaction.user.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return []
        choices = []
        for item in civ.get("hyper_items", []):
            if current.lower() in item.lower():
                choices.append(app_commands.Choice(name=item[:100], value=item))
        return choices[:25]

    # ---------------- CIVIL WAR HANDLER ----------------
    async def check_civil_war_and_proceed(self, ctx, user_id: str) -> bool:
        """Returns True if the command should proceed, False if blocked."""
        try:
            result = await self.bot.aciv.check_civil_war_risk(user_id)
            if not result:
                return True

            # --- Single-territory warning (no split) ---
            if result.get("single_territory"):
                embed = create_embed(
                    "⚠️ Unrest Brewing",
                    "Your people are deeply unhappy. With only one territory, "
                    "your nation cannot split — but civil war looms if happiness stays low.",
                    guilded.Color.orange()
                )
                await ctx.send(embed=embed)
                return True

            # --- Real civil war just started ---
            state = result.get("state", {})
            civ = await self.bot.aciv.get_civilization(user_id)
            civ_name = civ['name'] if civ else "your nation"
            rebel_list = ", ".join(state.get("rebel_territories", [])[:5])
            embed = create_embed(
                "💥 CIVIL WAR ERUPTS!",
                f"Rebels have seized **{len(state.get('rebel_territories', []))} territories**: {rebel_list}\n"
                f"Rebel strength: **{state.get('rebel_strength')}** troops\n\n"
                f"Use `.reclaim <territory>` to fight them back.\n"
                f"You have a **+30% offensive bonus** when reclaiming land.",
                guilded.Color.red()
            )
            await ctx.send(embed=embed)

            # --- AI documentation (fire and forget, don't block the command) ---
            asyncio.create_task(self._post_civil_war_news(ctx.channel, civ_name, state))

            return False
        except Exception as e:
            logger.error(f"Error checking civil war for {user_id}: {e}")
            return True

    async def _post_civil_war_news(self, channel, civ_name: str, state: Dict[str, Any]):
        """Non-blocking: generate AI article + Pollinations image for the civil war."""
        try:
            openrouter_key = os.getenv("OPENROUTER")
            article = await asyncio.to_thread(
                self.civ_manager.generate_civil_war_article,
                civ_name, state, openrouter_key
            )
            if article:
                # Split into chunks to respect Discord's 2000-char limit
                for i in range(0, len(article), 1800):
                    chunk = article[i:i+1800]
                    await channel.send(f"📰 **BREAKING NEWS**\n\n{chunk}")
                    await asyncio.sleep(1)
            image_url = (await self.bot.aciv.generate_civil_war_image_url(civ_name, state))
            await channel.send(image_url)
        except Exception as e:
            logger.error(f"_post_civil_war_news error: {e}")

    # =================================================================
    # EARLY-GAME COMMANDS
    # =================================================================

    @commands.hybrid_command(name='gather')
    @check_cooldown_decorator("gather")
    @daily_limit_decorator("gather")
    async def gather_resources(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        if (await self.bot.adb.get_testing_mode()):
            gathered = {r: config.TESTING_GAIN for r in ["gold", "wood", "stone", "food"]}
            (await self.bot.aciv.update_resources(user_id, gathered))
            await ctx.send(embed=create_embed("🧪 TESTING MODE", f"Gained {config.TESTING_GAIN} of each resource!", guilded.Color.gold()))
            return False

        possible_resources = ['gold', 'wood', 'stone', 'food']
        gathered = {}
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * config.ECONOMY["gather_employment_coeff"]
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.04)   # was 0.1

        for resource in possible_resources:
            if random.random() < config.ECONOMY["gather_chance"]:
                base = random.randint(config.ECONOMY["gather_base_min"], config.ECONOMY["gather_base_max"])
                amount = int(base * employment_factor * territory_factor * tech_multiplier)
                amount = min(amount, config.CAPS["gather"] * tech_multiplier)
                gathered[resource] = amount

        if not gathered:
            await ctx.send("🔍 Your scouts searched but found nothing of value this time. (Cooldown still applies — no free re-rolls.)")
            return True

        luck_modifier = (await self.bot.aciv.calculate_total_modifier(user_id, "luck"))
        if luck_modifier > 1.0:
            for resource in gathered:
                gathered[resource] = int(gathered[resource] * luck_modifier)

        wonder_gather_pct = wonder_buffs(civ)["gather_pct"]
        if wonder_gather_pct:
            gathered = {r: _wonder_scale(a, wonder_gather_pct)
                        for r, a in gathered.items()}

        prestige_gather_pct = await asyncio.to_thread(
            prestige_pct_for, self.bot.db, user_id)
        if prestige_gather_pct:
            gathered = {r: apply_prestige(a, prestige_gather_pct)
                        for r, a in gathered.items()}

        (await self.bot.aciv.update_resources(user_id, gathered))
        embed = create_embed("🔍 Resource Gathering", "Your scouts return with valuable resources!", guilded.Color.green())
        icons = {"gold": "🪙", "wood": "🪵", "stone": "🪨", "food": "🌾"}
        embed.add_field(name="Resources Gathered",
                        value="\n".join(f"{icons[r]} {format_number(a)} {r.capitalize()}" for r, a in gathered.items()),
                        inline=False)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, gathered),
                        inline=False)
        if wonder_gather_pct:
            embed.add_field(name="🏛️ Wonder Bonus",
                            value=f"+{wonder_gather_pct}% gather yield (included above)",
                            inline=False)
        if prestige_gather_pct:
            embed.add_field(name="🌟 Prestige Bonus",
                            value=f"+{prestige_gather_pct}% gather yield (included above)",
                            inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='work')
    @app_commands.describe(amount="Citizens to employ")
    @check_cooldown_decorator("work")
    @daily_limit_decorator("work")
    async def work(self, ctx, amount: Optional[int] = None):
        if amount is None or amount < 1:
            await ctx.send("💼 **Work** — employ unemployed citizens for gold.\nUsage: `.work <amount>` (e.g. `.work 50`)\nMax: your unemployed citizens (see `.census`). Undo with `.drive <amount>`.")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        population = civ['population']
        current_employed = population.get('employed', 0)
        unemployed = population['citizens'] - current_employed
        if amount > unemployed:
            await ctx.send(f"❌ Only {unemployed:,} unemployed citizens available — max `.work {unemployed}`. Nothing changed.")
            return False

        (await self.bot.aciv.update_employment(user_id, amount))
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.04)   # was 0.1
        gold_gain = amount * random.randint(config.ECONOMY["work_gold_per_citizen_min"], config.ECONOMY["work_gold_per_citizen_max"])
        gold_gain = int(gold_gain * tech_multiplier)
        gold_gain = min(gold_gain, config.CAPS["work"] * tech_multiplier)
        (await self.bot.aciv.update_resources(user_id, {"gold": gold_gain}))
        new_rate = (await self.bot.aciv.get_employment_rate(user_id))
        embed = create_embed("💼 Citizens Employed", f"Employed {format_number(amount)} citizens for {format_number(gold_gain)} gold!", guilded.Color.green())
        embed.add_field(name="Employment Rate", value=f"{new_rate:.1f}%", inline=True)
        embed.add_field(name="👥 Employed", value=self._ba("Employed", current_employed, current_employed + amount), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": gold_gain}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='farm')
    @check_cooldown_decorator("farm")
    @daily_limit_decorator("farm")
    async def farm_food(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        base_food = random.randint(config.ECONOMY["farm_base_min"], config.ECONOMY["farm_base_max"])
        citizen_bonus = civ['population']['citizens'] // config.ECONOMY["farm_citizen_divisor"]
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * config.ECONOMY["farm_employment_coeff"]
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.04)   # was 0.1

        total_food = int((base_food + citizen_bonus) * employment_factor * territory_factor * tech_multiplier)
        if civ.get('ideology') == 'communism':
            total_food = int(total_food * 1.1)
        total_food = min(total_food, config.CAPS["farm"] * tech_multiplier)

        event_text = ""
        if random.random() < 0.1:
            mult = random.choice([0.5, 1.5, 2.0])
            total_food = int(total_food * mult)
            event_text = "🦗 Locust swarm damaged crops!" if mult < 1 else "🌈 Perfect weather blessed your harvest!"

        (await self.bot.aciv.update_resources(user_id, {"food": total_food}))
        embed = create_embed("🌾 Farming", f"Farmers produced {format_number(total_food)} food!", guilded.Color.green())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"food": total_food}), inline=False)
        if event_text:
            embed.add_field(name="Special Event", value=event_text, inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='mine')
    @check_cooldown_decorator("mine")
    @daily_limit_decorator("mine")
    async def mine_resources(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        stone_yield = random.randint(config.ECONOMY["mine_stone_base_min"], config.ECONOMY["mine_stone_base_max"])
        wood_yield = random.randint(config.ECONOMY["mine_wood_base_min"], config.ECONOMY["mine_wood_base_max"])

        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * config.ECONOMY["mine_employment_coeff"]
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.04)   # was 0.1

        stone_yield = int(stone_yield * employment_factor * territory_factor * tech_multiplier)
        wood_yield = int(wood_yield * employment_factor * territory_factor * tech_multiplier)

        stone_yield = min(stone_yield, config.CAPS["mine_stone"] * tech_multiplier)
        wood_yield = min(wood_yield, config.CAPS["mine_wood"] * tech_multiplier)

        bonus_gold = 0
        if random.random() < config.ECONOMY["mine_bonus_gold_chance"]:
            bonus_gold = random.randint(config.ECONOMY["mine_bonus_gold_min"], config.ECONOMY["mine_bonus_gold_max"])
            bonus_gold = min(bonus_gold, config.ECONOMY["mine_bonus_gold_cap"])

        updates = {"stone": stone_yield, "wood": wood_yield}
        if bonus_gold > 0:
            updates["gold"] = bonus_gold
        (await self.bot.aciv.update_resources(user_id, updates))

        embed = create_embed("⛏️ Mining Operation", "Miners extracted resources!", guilded.Color.blue())
        result_text = f"🪨 {format_number(stone_yield)} Stone\n🪵 {format_number(wood_yield)} Wood"
        if bonus_gold > 0:
            result_text += f"\n🪙 {format_number(bonus_gold)} Gold (Lucky find!)"
        embed.add_field(name="Resources Extracted", value=result_text, inline=False)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, updates), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='harvest')
    @check_cooldown_decorator("harvest")
    @daily_limit_decorator("harvest")
    async def harvest_food(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        pop = civ['population']['citizens']
        happiness = civ['population']['happiness']
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.04)   # was 0.15

        total_harvest = int((pop * 2 + happiness * 5) * territory_factor * 0.5 * tech_multiplier)
        total_harvest = min(total_harvest, config.CAPS["harvest"] * tech_multiplier)

        (await self.bot.aciv.update_resources(user_id, {"food": total_harvest}))
        (await self.bot.aciv.update_population(user_id, {"happiness": 3}))
        embed = create_embed("🌽 Great Harvest", f"Bountiful harvest: {format_number(total_harvest)} food!", guilded.Color.gold())
        embed.add_field(name="Morale Boost", value="+3 happiness", inline=False)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"food": total_harvest}), inline=False)
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", happiness, min(100, happiness + 3)), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='drill')
    @check_cooldown_decorator("drill")
    @daily_limit_decorator("drill")
    async def drill_minerals(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if civ['military']['tech_level'] < 2:
            await ctx.send(f"❌ You need Tech Level 2 to drill (you are level {civ['military']['tech_level']}). Raise it with `.buytech` (2,000 gold).")
            return False

        tech = civ['military']['tech_level']
        pop = civ['population']['citizens']
        territory_factor = get_territory_modifier(civ['territory']['land_size'])

        base = 200 + (tech * 50) + (pop // 20)
        gold_gain = int(base * 2 * territory_factor * (1 + tech * 0.04))   # was 0.1
        stone_gain = int(base * 1.5 * territory_factor * (1 + tech * 0.04))

        gold_gain = min(gold_gain, config.CAPS["drill_gold"] * (1 + tech * 0.04))
        stone_gain = min(stone_gain, config.CAPS["drill_stone"] * (1 + tech * 0.04))

        (await self.bot.aciv.update_resources(user_id, {"gold": gold_gain, "stone": stone_gain}))
        embed = create_embed("⛏️ Deep Drilling",
                             f"Extracted {format_number(gold_gain)} gold and {format_number(stone_gain)} stone!",
                             guilded.Color.purple())
        embed.add_field(name="Stockpile", value=self._res_ba(
            civ, {"gold": gold_gain, "stone": stone_gain}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='labor', aliases=['labour'])
    @check_cooldown_decorator("labor")
    @daily_limit_decorator("labor")
    async def forced_labor(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if civ['military']['tech_level'] < 3:
            await ctx.send(f"❌ You need Tech Level 3 for forced labor (you are level {civ['military']['tech_level']}). Raise it with `.buytech` (2,000 gold).")
            return False

        pop = civ['population']['citizens']
        tech = civ['military']['tech_level']
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        base = 50 + (pop // 10) + (tech * 20)
        loot = {
            "gold": int(base * 1.2 * territory_factor * (1 + tech * 0.04)),
            "food": int(base * 1.0 * territory_factor * (1 + tech * 0.04)),
            "wood": int(base * 1.5 * territory_factor * (1 + tech * 0.04)),
            "stone": int(base * 1.5 * territory_factor * (1 + tech * 0.04))
        }
        for key in loot:
            loot[key] = min(loot[key], config.CAPS["labor"] * (1 + tech * 0.04))

        (await self.bot.aciv.update_resources(user_id, loot))
        (await self.bot.aciv.update_population(user_id, {"happiness": config.ECONOMY["labor_happiness_cost"]}))
        embed = create_embed("⛏️ Forced Labor", "Citizens worked tirelessly!", guilded.Color.orange())
        icons = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}
        embed.add_field(name="Resources",
                        value="\n".join(f"{icons[r]} {format_number(a)} {r.capitalize()}" for r, a in loot.items()),
                        inline=False)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, loot),
                        inline=False)
        _happy = civ['population']['happiness']
        embed.add_field(name="😡 Happiness", value=self._ba(
            "Happiness", _happy,
            max(-100, _happy + config.ECONOMY["labor_happiness_cost"])),
            inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='raidcaravan')
    @check_cooldown_decorator("raidcaravan")
    @daily_limit_decorator("raidcaravan")
    async def raid_caravan(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        military = civ['military']
        if military['soldiers'] < config.ECONOMY["raid_min_soldiers"]:
            await ctx.send(f"❌ You need {config.ECONOMY['raid_min_soldiers']} soldiers to raid caravans (you have {military['soldiers']:,}). Get more with `.buysoldiers <amount>` or `.recruit <amount>`.")
            return False

        base_success = 0.6
        soldier_bonus = min(0.3, military['soldiers'] / 100)
        spy_bonus = min(0.1, military['spies'] / 50)
        success_chance = base_success + soldier_bonus + spy_bonus
        if civ.get('ideology') == 'anarchy':
            success_chance += 0.1

        if random.random() < success_chance:
            soldier_power = military['soldiers'] * 2
            territory_factor = get_territory_modifier(civ['territory']['land_size']) ** 1.3
            tech = civ['military']['tech_level']
            tech_multiplier = 1 + (tech * 0.04)   # was 0.1

            loot = {
                "gold": int(random.randint(config.ECONOMY["raid_gold_min"], config.ECONOMY["raid_gold_max"]) * territory_factor * (1 + soldier_power/500) * tech_multiplier),
                "food": int(random.randint(config.ECONOMY["raid_food_min"], config.ECONOMY["raid_food_max"]) * territory_factor * (1 + soldier_power/500) * tech_multiplier),
                "wood": int(random.randint(config.ECONOMY["raid_wood_min"], config.ECONOMY["raid_wood_max"]) * territory_factor * (1 + soldier_power/500) * tech_multiplier),
                "stone": int(random.randint(config.ECONOMY["raid_stone_min"], config.ECONOMY["raid_stone_max"]) * territory_factor * (1 + soldier_power/500) * tech_multiplier)
            }
            if random.random() < config.ECONOMY["raid_bonus_gold_chance"]:
                loot["gold"] += random.randint(config.ECONOMY["raid_bonus_gold_min"], config.ECONOMY["raid_bonus_gold_max"])
            for key in loot:
                loot[key] = min(loot[key], config.CAPS["raidcaravan"] * tech_multiplier)

            (await self.bot.aciv.update_resources(user_id, loot))
            embed = create_embed("🏴‍☠️ Caravan Raid - Success!", "Raiders ambushed a wealthy caravan!", guilded.Color.green())
            icons = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}
            embed.add_field(name="Loot",
                            value="\n".join(f"{icons[r]} {format_number(a)} {r.capitalize()}" for r, a in loot.items() if a > 0),
                            inline=False)
            embed.add_field(name="Stockpile",
                            value=self._res_ba(civ, loot), inline=False)
        else:
            loss = random.randint(1, 3)
            (await self.bot.aciv.update_military(user_id, {"soldiers": -loss}))
            embed = create_embed("🏴‍☠️ Caravan Raid - Failed!", f"Guards were too strong. Lost {loss} soldiers.", guilded.Color.red())
            embed.add_field(name="🛡️ Soldiers", value=self._ba(
                "Soldiers", military['soldiers'],
                max(0, military['soldiers'] - loss)), inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # LATE-GAME COMMANDS
    # =================================================================

    @commands.hybrid_command(name='globaltrade')
    @check_cooldown_decorator("globaltrade")
    @daily_limit_decorator("globaltrade")
    @app_commands.describe(resource="Resource to trade away", amount="Amount to trade")
    @app_commands.choices(resource=[
        app_commands.Choice(name="gold", value="gold"),
        app_commands.Choice(name="food", value="food"),
        app_commands.Choice(name="wood", value="wood"),
        app_commands.Choice(name="stone", value="stone"),
    ])
    async def global_trade(self, ctx, resource: str = None, amount: int = None):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        resource = (resource or "").lower()
        if resource not in ("gold", "food", "wood", "stone") or amount is None:
            await ctx.send("🌍 **Global Trade** — trade one resource for a random other at a tech-scaled profit.\nUsage: `.globaltrade <gold|food|wood|stone> <amount>` (e.g. `.globaltrade wood 10000`)\nMinimum: 10,000 · Requires Tech Level 3.")
            return False

        tech = civ['military']['tech_level']
        if tech < 3:
            await ctx.send(f"❌ You need Tech Level 3 to access global trade (you are level {tech}). Raise it with `.buytech` (2,000 gold).")
            return False
        if amount < 10000:
            await ctx.send(f"❌ Minimum trade amount is 10,000 (you tried {amount:,}). Nothing was charged.")
            return False

        margin = 1.0 + (tech * 0.03)
        resources = ["gold", "food", "wood", "stone"]
        resources.remove(resource)
        receive = random.choice(resources)
        receive_amount = int(amount * margin)

        if not (await self.bot.aciv.can_afford(user_id, {resource: amount})):
            await ctx.send(f"❌ You don't have {amount:,} {resource} (you have {civ['resources'].get(resource, 0):,}). Nothing was charged.")
            return False

        if not await self._spend(ctx, user_id, {resource: amount}):
            return False
        (await self.bot.aciv.update_resources(user_id, {receive: receive_amount}))
        embed = create_embed("🌍 Global Trade",
                             f"Traded {format_number(amount)} {resource} for {format_number(receive_amount)} {receive} (profit: {int((margin-1)*100)}%)",
                             guilded.Color.blue())
        embed.add_field(name="Stockpile", value=self._res_ba(
            civ, {resource: -amount, receive: receive_amount}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='investmentbank')
    @check_cooldown_decorator("investmentbank")
    @daily_limit_decorator("investmentbank")
    async def investment_bank(self, ctx, action: str = None, amount: int = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        bank = dict(civ.get('bank', {}) or {})
        action = (action or "").lower()
        if action not in ("deposit", "withdraw", "balance"):
            await ctx.send("🏦 **Investment Bank** — deposits earn hourly interest.\nUsage: `.investmentbank balance` · `.investmentbank deposit <amount>` (e.g. `.investmentbank deposit 1000`) · `.investmentbank withdraw <amount>`")
            return False
        if action == "balance":
            deposits = bank.get('deposits', 0)
            tech = civ['military']['tech_level']
            rate = (0.005 + (tech * 0.001)) * 100
            embed = create_embed("🏦 Investment Bank Balance", f"Current deposits: {deposits:,} gold\n🪙 Gold on hand: {civ['resources'].get('gold', 0):,}", guilded.Color.blue())
            embed.add_field(name="Interest Rate", value=f"{rate:.2f}% per hour", inline=True)
            embed.add_field(name="Projected Daily Growth", value=f"{format_number(int(deposits * (rate/100) * 24))} gold/day", inline=True)
            await ctx.send(embed=embed)
            return False

        if action == "deposit":
            if amount is None or amount <= 0:
                await ctx.send("❌ Usage: `.investmentbank deposit <amount>` — amount must be positive (e.g. `.investmentbank deposit 1000`).")
                return False
            if not (await self.bot.aciv.can_afford(user_id, {"gold": amount})):
                await ctx.send(f"❌ You don't have {amount:,} gold (you have {civ['resources'].get('gold', 0):,}). Nothing was charged.")
                return False
            if not await self._spend(ctx, user_id, {"gold": amount}):
                return False
            before_deposits = bank.get('deposits', 0)
            bank['deposits'] = before_deposits + amount
            bank['last_interest'] = iso_utc()
            if not (await self.bot.adb.update_civilization(user_id, {"bank": bank})):
                # Refund: never take the gold and lose the deposit.
                (await self.bot.aciv.update_resources(user_id, {"gold": amount}))
                await ctx.send("❌ Deposit failed and your gold was refunded. Try again.")
                return False
            await ctx.send(f"🏦 Deposited {amount:,} gold.\n{self._ba('🏦 Bank', before_deposits, bank['deposits'])}\n{self._res_ba(civ, {'gold': -amount})}")
            return True

        if action == "withdraw":
            if amount is None or amount <= 0:
                await ctx.send("❌ Usage: `.investmentbank withdraw <amount>` — amount must be positive (e.g. `.investmentbank withdraw 1000`).")
                return False
            if bank.get('deposits', 0) < amount:
                await ctx.send(f"❌ You only have {bank.get('deposits', 0):,} gold in the bank — max `.investmentbank withdraw {bank.get('deposits', 0)}`. Nothing changed.")
                return False
            before_deposits = bank.get('deposits', 0)
            bank['deposits'] = before_deposits - amount
            if not (await self.bot.adb.update_civilization(user_id, {"bank": bank})):
                await ctx.send("❌ Withdrawal failed; your deposit is unchanged. Try again.")
                return False
            if not (await self.bot.aciv.update_resources(user_id, {"gold": amount})):
                # Restore the deposit: never debit the bank and lose it.
                bank['deposits'] = before_deposits
                (await self.bot.adb.update_civilization(user_id, {"bank": bank}))
                await ctx.send("❌ Withdrawal failed and your deposit was restored. Try again.")
                return False
            await ctx.send(f"🏦 Withdrew {amount:,} gold.\n{self._ba('🏦 Bank', before_deposits, bank['deposits'])}\n{self._res_ba(civ, {'gold': amount})}")
            return True

    @commands.hybrid_command(name='revolution')
    @check_cooldown_decorator("revolution")
    @daily_limit_decorator("revolution")
    async def revolution(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        if civ['military']['tech_level'] < 10:
            await ctx.send(f"❌ You need Tech Level 10 to start the revolution (you are level {civ['military']['tech_level']}). Raise it with `.buytech` (2,000 gold/level).")
            return False
        if civ.get('revolution_done', False):
            await ctx.send("❌ Your civilization has already undergone a revolution!")
            return False

        cost = 500_000_000
        if civ['resources']['gold'] < cost:
            await ctx.send(f"❌ You need {cost:,} gold (you have {civ['resources']['gold']:,}). Nothing was charged.")
            return False

        embed = create_embed("💥 REVOLUTION",
                             "This resets tech to 1 and grants permanent +100% global production.\n\nType `yes` to confirm.",
                             guilded.Color.red())
        await ctx.send(embed=embed)

        def check(m):
            return (m.author.id == ctx.author.id
                    and getattr(m.channel, "id", None) == getattr(ctx.channel, "id", None)
                    and m.content.lower() == "yes")

        try:
            await self.bot.wait_for('message', timeout=30.0, check=check)
        except asyncio.TimeoutError:
            await ctx.send("❌ Revolution cancelled.")
            return False

        if not await self._spend(ctx, user_id, {"gold": cost}):
            return False
        (await self.bot.aciv.update_military(user_id, {"tech_level": -9}))
        bonuses = dict(civ.get('bonuses', {}) or {})
        bonuses['revolution_bonus'] = 100
        (await self.bot.adb.update_civilization(user_id, {"revolution_done": True, "bonuses": bonuses}))
        embed = create_embed("💥 REVOLUTION COMPLETE!",
                             "Tech reset to 1. Permanent **+100% resource production** bonus unlocked.",
                             guilded.Color.gold())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -cost}), inline=False)
        embed.add_field(name="🔬 Tech Level", value=self._ba("Tech", 10, 1), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='cheerup')
    @check_cooldown_decorator("cheerup")
    @daily_limit_decorator("cheerup")
    async def cheer_up(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        current = civ['population']['happiness']
        boost = int((100 - current) * 0.5)
        if boost <= 0:
            await ctx.send(f"😊 Happiness is already {current}/100 — `.cheerup` would do nothing, so you were not charged.")
            return False
        if civ['resources']['gold'] < 2000:
            await ctx.send(f"❌ You need 2,000 gold (you have {civ['resources']['gold']:,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 2000}):
            return False
        (await self.bot.aciv.update_population(user_id, {"happiness": boost}))
        embed = create_embed("😊 Cheer Up!", f"Citizens are much happier! (+{boost} happiness)", guilded.Color.green())
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", current, min(100, current + boost)), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -2000}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='buytech', aliases=['buylevel'])
    @check_cooldown_decorator("buytech")
    @daily_limit_decorator("buytech")
    async def buy_tech_level(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        current_level = civ['military']['tech_level']
        if current_level >= 10:
            await ctx.send("❌ Already at max tech level (10) — nothing was charged.")
            return False
        if civ['resources']['gold'] < 2000:
            await ctx.send(f"❌ You need 2,000 gold (you have {civ['resources']['gold']:,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 2000}):
            return False
        (await self.bot.aciv.update_military(user_id, {"tech_level": 1}))
        new_level = current_level + 1
        embed = create_embed("🔬 Technology Purchased!",
                             f"Tech level: **{current_level}** → **{new_level}**",
                             guilded.Color.blue())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -2000}), inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # CORPORATIONS
    # =================================================================

    @commands.hybrid_group(name='corporation', invoke_without_command=True,
                           description='Corporations: build, upgrade, list')
    async def corporation(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        corps = civ.get('corporations', [])
        if not corps:
            await ctx.send("📭 No corporations yet. Build one with `.corporation build` (100,000 gold, pays hourly).")
            return
        embed = create_embed("🏢 Your Corporations", "", guilded.Color.blue())
        total_income = 0
        for i, corp in enumerate(corps, 1):
            level = corp.get('level', 1)
            income = self._get_corp_income(civ, level)
            total_income += income
            embed.add_field(name=f"Corp #{i}", value=f"Level: {level}\nIncome: {format_number(income)} gold/hour", inline=True)
        embed.add_field(name="Total Passive Income", value=f"{format_number(total_income)} gold/hour", inline=False)
        await ctx.send(embed=embed)

    @corporation.command(name='build', description='Build a corporation (100,000 gold)')
    @_locked
    async def corp_build(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        corps = list(civ.get('corporations', []) or [])
        if len(corps) >= 5:
            await ctx.send("❌ Maximum 5 corporations — upgrade one with `.corporation upgrade <number>` instead. Nothing was charged.")
            return False
        if civ['resources']['gold'] < 100000:
            await ctx.send(f"❌ You need 100,000 gold (you have {civ['resources']['gold']:,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 100000}):
            return False
        corps.append({"level": 1})
        if not (await self.bot.adb.update_civilization(user_id, {"corporations": corps})):
            (await self.bot.aciv.update_resources(user_id, {"gold": 100000}))
            await ctx.send("❌ Build failed and your gold was refunded. Try again.")
            return False
        income = self._get_corp_income(civ, 1)
        await ctx.send(f"🏢 Corporation #{len(corps)} built (level 1, ~{income:,} gold/hour)!\n{self._ba('🏢 Corporations', len(corps) - 1, len(corps))}\n{self._res_ba(civ, {'gold': -100000})}")

    @corporation.command(name='upgrade', description='Upgrade a corporation by number')
    @_locked
    async def corp_upgrade(self, ctx, corp_number: int = 1):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        corps = [dict(c) for c in (civ.get('corporations', []) or [])]
        if not corps:
            await ctx.send("❌ No corporations to upgrade — build one with `.corporation build` (100,000 gold).")
            return False
        if corp_number < 1 or corp_number > len(corps):
            await ctx.send(f"❌ Usage: `.corporation upgrade <number>` — you have corporations 1-{len(corps)} (e.g. `.corporation upgrade 1`). Nothing was charged.")
            return False
        if civ['resources']['gold'] < 200000:
            await ctx.send(f"❌ You need 200,000 gold (you have {civ['resources']['gold']:,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 200000}):
            return False
        old_level = corps[corp_number - 1].get('level', 1)
        corps[corp_number - 1]['level'] = old_level + 1
        if not (await self.bot.adb.update_civilization(user_id, {"corporations": corps})):
            (await self.bot.aciv.update_resources(user_id, {"gold": 200000}))
            await ctx.send("❌ Upgrade failed and your gold was refunded. Try again.")
            return False
        await ctx.send(f"⬆️ Corporation #{corp_number} upgraded!\n{self._ba('🏢 Level', old_level, old_level + 1)} (~{self._get_corp_income(civ, old_level + 1):,} gold/hour)\n{self._res_ba(civ, {'gold': -200000})}")

    @corporation.command(name='list', aliases=['view'], description='List your corporations')
    async def corp_list(self, ctx):
        await self.corporation.callback(self, ctx)

    # =================================================================
    # MEGAPROJECTS
    # =================================================================

    @commands.hybrid_group(name='megaproject', invoke_without_command=True,
                           description='Megaprojects: presets and custom builds')
    async def megaproject(self, ctx):
        embed = create_embed("🏗️ Megaprojects",
                             "**Custom:** `.megaproject build <description>`\n**Presets:** `.megaproject preset <name>`\n**List presets:** `.megaproject presets`",
                             guilded.Color.gold())
        await ctx.send(embed=embed)

    @megaproject.command(name='presets', description='List megaproject presets')
    async def megaproject_presets(self, ctx):
        embed = create_embed("📜 Predefined Megaprojects", "", guilded.Color.blue())
        for key, data in config.MEGAPROJECTS.items():
            cost_str = ", ".join([f"{amt:,} {res}" for res, amt in data['cost'].items()])
            embed.add_field(name=f"{data['name']} (Tech {data['tech_required']})",
                            value=f"Cost: {cost_str}\nEffect: {data['description']}",
                            inline=False)
        embed.add_field(name="Usage", value="`.megaproject preset <name>` (e.g. `.megaproject preset great_wall`)", inline=False)
        await ctx.send(embed=embed)

    @megaproject.command(name='preset', description='Build a preset megaproject')
    @_locked
    async def megaproject_preset_build(self, ctx, preset_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        if not preset_name:
            await ctx.send("🏗️ Usage: `.megaproject preset <name>` (e.g. `.megaproject preset great_wall`).\nPresets: " + ", ".join(config.MEGAPROJECTS) + " — details: `.megaproject presets`.")
            return False
        preset = None
        for key, data in config.MEGAPROJECTS.items():
            if key.lower() == preset_name.lower() or data['name'].lower() == preset_name.lower():
                preset = (key, data)
                break
        if not preset:
            import difflib
            close = difflib.get_close_matches(preset_name.lower(), list(config.MEGAPROJECTS), n=1)
            hint = f" Did you mean `{close[0]}`?" if close else ""
            await ctx.send(f"❌ Unknown preset `{preset_name}`.{hint} Valid: " + ", ".join(config.MEGAPROJECTS) + " (details: `.megaproject presets`). Nothing was charged.")
            return False

        key, data = preset
        if civ['military']['tech_level'] < data['tech_required']:
            await ctx.send(f"❌ {data['name']} needs Tech Level {data['tech_required']} (you are level {civ['military']['tech_level']}). Raise it with `.buytech`. Nothing was charged.")
            return False
        built = list(civ.get('megaprojects', []) or [])
        if key in built:
            await ctx.send(f"❌ Already built {data['name']} — each preset can be built once. Nothing was charged.")
            return False
        if not (await self.bot.aciv.can_afford(user_id, data['cost'])):
            cost_str = ", ".join([f"{amt:,} {res} (have {civ['resources'].get(res, 0):,})" for res, amt in data['cost'].items()])
            await ctx.send(f"❌ Cannot afford {data['name']}! Requires: {cost_str}. Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, data['cost']):
            return False
        built.append(key)
        bonuses = dict(civ.get('bonuses', {}) or {})
        for ek, ev in data['effect'].items():
            bonuses[ek] = bonuses.get(ek, 0) + ev
        if not (await self.bot.adb.update_civilization(user_id, {"megaprojects": built, "bonuses": bonuses})):
            (await self.bot.aciv.update_resources(user_id, data['cost']))
            await ctx.send("❌ Build failed and your resources were refunded. Try again.")
            return False
        embed = create_embed(f"🏗️ {data['name']} Complete!", data['description'], guilded.Color.gold())
        embed.add_field(name="Stockpile", value=self._res_ba(
            civ, {r: -a for r, a in data['cost'].items()}), inline=False)
        await ctx.send(embed=embed)

    @megaproject.command(name='build', description='Build a custom megaproject from a description')
    @_locked
    async def megaproject_build_custom(self, ctx, *, description: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if not description:
            await ctx.send("🏗️ Usage: `.megaproject build <description>` (e.g. `.megaproject build a giant solar dome`). The AI prices it (min 100,000 of each resource, Tech Level 4+, one custom project per civ).")
            return False
        if civ['military']['tech_level'] < 4:
            await ctx.send(f"❌ Custom megaprojects need Tech Level 4 (you are level {civ['military']['tech_level']}). Raise it with `.buytech`. Nothing was charged.")
            return False
        if civ.get('custom_megaproject_built', False):
            await ctx.send("❌ Only one custom megaproject per civ — yours is already built. Nothing was charged.")
            return False

        await ctx.send("🧠 Consulting the AI...")
        ai = await self._ai_evaluate_megaproject(description, civ)
        if not ai:
            await ctx.send("❌ AI couldn't evaluate your project.")
            return

        # Validate AI output before charging: non-numeric costs/effects
        # used to crash (or worse) after the spend.
        raw_cost = ai.get("cost", {}) if isinstance(ai.get("cost"), dict) else {}
        raw_effect = ai.get("effect", {}) if isinstance(ai.get("effect"), dict) else {}
        cost = {}
        for res in ["gold", "food", "wood", "stone"]:
            try:
                cost[res] = max(100000, int(raw_cost.get(res, 100000)))
            except (TypeError, ValueError):
                cost[res] = 100000
        effect = {}
        for ek, ev in raw_effect.items():
            if isinstance(ev, (int, float)) and not isinstance(ev, bool):
                effect[str(ek)] = ev
        proj_desc = ai.get("description", description)

        if not (await self.bot.aciv.can_afford(user_id, cost)):
            cost_str = ", ".join([f"{amt:,} {res} (have {civ['resources'].get(res, 0):,})" for res, amt in cost.items()])
            await ctx.send(f"❌ Cannot afford this project! Requires: {cost_str}. Nothing was charged.")
            return False

        if not await self._spend(ctx, user_id, cost):
            return False
        bonuses = dict(civ.get('bonuses', {}) or {})
        for ek, ev in effect.items():
            bonuses[ek] = bonuses.get(ek, 0) + ev
        if not (await self.bot.adb.update_civilization(user_id, {
            "megaprojects": list(civ.get('megaprojects', []) or []) + ["custom_megaproject"],
            "bonuses": bonuses,
            "custom_megaproject_built": True
        })):
            (await self.bot.aciv.update_resources(user_id, cost))
            await ctx.send("❌ Build failed and your resources were refunded. Try again.")
            return False
        embed = create_embed("🏗️ Custom Megaproject Built!",
                             f"**Project:** {proj_desc}\n\n**Cost:**\n" +
                             "\n".join([f"{'🪙' if res=='gold' else '🌾' if res=='food' else '🪵' if res=='wood' else '🪨'} {format_number(amt)} {res.capitalize()}" for res, amt in cost.items()]),
                             guilded.Color.gold())
        embed.add_field(name="Stockpile", value=self._res_ba(
            civ, {r: -a for r, a in cost.items()}), inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # POLICIES
    # =================================================================

    @staticmethod
    def _policy_key(policy_name):
        if not policy_name:
            return None
        for key, data in config.POLICIES.items():
            if key.lower() == policy_name.lower() or data['name'].lower() == policy_name.lower():
                return key
        return None

    @staticmethod
    def _policy_usage(action):
        return (f"📜 Usage: `.policy {action} <name>` "
                f"(e.g. `.policy {action} military_service`).\n"
                "Valid: " + ", ".join(config.POLICIES) +
                " — details: `.policieshelp`. Nothing was charged.")

    @commands.hybrid_group(name='policy', invoke_without_command=True,
                           description='Policies: enable, upgrade, disable, list')
    async def policy(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        active = civ.get('policies', {})
        if not active:
            await ctx.send("📭 No active policies. Enable one with `.policy enable <name>` (e.g. `.policy enable military_service`); list: `.policieshelp`.")
            return
        embed = create_embed("📜 Active Policies", "", guilded.Color.blue())
        for pk, level in active.items():
            if pk in config.POLICIES:
                pdata = config.POLICIES[pk]
                ld = pdata['levels'].get(level)
                if ld:
                    embed.add_field(name=f"{pdata['name']} (Level {level})", value=ld['desc'], inline=False)
        await ctx.send(embed=embed)

    @policy.command(name='enable', description='Enable a policy')
    @_locked
    async def policy_enable(self, ctx, policy_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        pk = self._policy_key(policy_name)
        if not pk:
            await ctx.send(self._policy_usage("enable"))
            return False
        active = dict(civ.get('policies', {}) or {})
        if pk in active:
            await ctx.send(f"❌ **{config.POLICIES[pk]['name']}** is already active (level {active[pk]}). Upgrade with `.policy upgrade {pk}`. Nothing was charged.")
            return False
        pdata = config.POLICIES[pk]
        ld = pdata['levels'][1]
        cost = {res.replace('_cost', ''): amt for res, amt in ld.items() if res.endswith('_cost')}
        if not (await self.bot.aciv.can_afford(user_id, cost)):
            cost_str = ", ".join([f"{amt:,} {res} (have {civ['resources'].get(res, 0):,})" for res, amt in cost.items()])
            await ctx.send(f"❌ Cannot afford **{pdata['name']}**! Requires: {cost_str}. Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, cost):
            return False
        active[pk] = 1
        if not (await self.bot.adb.update_civilization(user_id, {"policies": active})):
            (await self.bot.aciv.update_resources(user_id, cost))
            await ctx.send("❌ Enabling failed and your resources were refunded. Try again.")
            return False
        (await asyncio.to_thread(self._apply_policy_effects, user_id, pk, 1, active))
        await ctx.send(f"✅ Enabled **{pdata['name']}**! ({ld['desc']})\n{self._ba('📜 Level', 0, 1)}\n{self._res_ba(civ, {r: -a for r, a in cost.items()})}")

    @policy.command(name='upgrade', description='Upgrade a policy')
    @_locked
    async def policy_upgrade(self, ctx, policy_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        pk = self._policy_key(policy_name)
        if not pk:
            await ctx.send(self._policy_usage("upgrade"))
            return False
        active = dict(civ.get('policies', {}) or {})
        if pk not in active:
            await ctx.send(f"❌ **{config.POLICIES[pk]['name']}** is not active — enable it first with `.policy enable {pk}`. Nothing was charged.")
            return False
        pdata = config.POLICIES[pk]
        cl = active[pk]
        if cl >= pdata['max_level']:
            await ctx.send(f"❌ **{pdata['name']}** is already max level ({pdata['max_level']}). Nothing was charged.")
            return False
        nl = cl + 1
        ld = pdata['levels'][nl]
        cost = {res.replace('_cost', ''): amt for res, amt in ld.items() if res.endswith('_cost')}
        if not (await self.bot.aciv.can_afford(user_id, cost)):
            cost_str = ", ".join([f"{amt:,} {res} (have {civ['resources'].get(res, 0):,})" for res, amt in cost.items()])
            await ctx.send(f"❌ Cannot afford **{pdata['name']}** level {nl}! Requires: {cost_str}. Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, cost):
            return False
        active[pk] = nl
        if not (await self.bot.adb.update_civilization(user_id, {"policies": active})):
            (await self.bot.aciv.update_resources(user_id, cost))
            await ctx.send("❌ Upgrade failed and your resources were refunded. Try again.")
            return False
        (await asyncio.to_thread(self._apply_policy_effects, user_id, pk, nl, active))
        await ctx.send(f"⬆️ Upgraded **{pdata['name']}**! ({ld['desc']})\n{self._ba('📜 Level', cl, nl)}\n{self._res_ba(civ, {r: -a for r, a in cost.items()})}")

    @policy.command(name='disable', description='Disable a policy')
    @_locked
    async def policy_disable(self, ctx, policy_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        pk = self._policy_key(policy_name)
        if not pk:
            await ctx.send(self._policy_usage("disable"))
            return False
        active = dict(civ.get('policies', {}) or {})
        if pk not in active:
            await ctx.send(f"❌ **{config.POLICIES[pk]['name']}** is not active, so there is nothing to disable.")
            return False
        old_level = active.pop(pk)
        (await self.bot.adb.update_civilization(user_id, {"policies": active}))
        (await asyncio.to_thread(self._apply_all_policies, user_id))
        await ctx.send(f"📜 Disabled **{config.POLICIES[pk]['name']}**.\n{self._ba('📜 Level', old_level, 0)} (bonuses removed; re-enable with `.policy enable {pk}`)")

    @policy.command(name='list', description='List policies')
    async def policy_list(self, ctx):
        embed = create_embed("📜 Available Policies", "Enable with `.policy enable <name>` (e.g. `.policy enable military_service`), upgrade with `.policy upgrade <name>`.", guilded.Color.blue())
        for key, data in config.POLICIES.items():
            embed.add_field(name=f"{data['name']} (Max {data['max_level']})",
                            value=f"{data['base_desc']}\nLevel 1: {data['levels'][1]['desc']}",
                            inline=False)
        await ctx.send(embed=embed)

    def _format_cost(self, level_data: dict) -> str:
        items = []
        for key, val in level_data.items():
            if key.endswith('_cost'):
                items.append(f"{val} {key.replace('_cost', '')}")
        return ", ".join(items) if items else "Free"

    def _apply_policy_effects(self, user_id: str, pk: str, level: int, active: dict):
        pdata = config.POLICIES[pk]
        ld = pdata['levels'][level]
        effect = ld.get('effect', {})
        if not effect:
            return
        self._remove_policy_effect(user_id, pk)
        civ = self.civ_manager.get_civilization(user_id)
        if not civ:
            return
        bonuses = civ.get('bonuses', {})
        for ek, ev in effect.items():
            bonuses[f"policy_{pk}_{ek}"] = ev
        self.db.update_civilization(user_id, {"bonuses": bonuses})

    def _remove_policy_effect(self, user_id: str, pk: str):
        civ = self.civ_manager.get_civilization(user_id)
        if not civ:
            return
        bonuses = civ.get('bonuses', {})
        for k in [k for k in bonuses if k.startswith(f"policy_{pk}_")]:
            del bonuses[k]
        self.db.update_civilization(user_id, {"bonuses": bonuses})

    def _apply_all_policies(self, user_id: str):
        civ = self.civ_manager.get_civilization(user_id)
        if not civ:
            return
        active = civ.get('policies', {})
        bonuses = civ.get('bonuses', {})
        for k in [k for k in bonuses if k.startswith("policy_")]:
            del bonuses[k]
        self.db.update_civilization(user_id, {"bonuses": bonuses})
        for pk, level in active.items():
            self._apply_policy_effects(user_id, pk, level, active)

    @commands.hybrid_command(name='policieshelp')
    async def policies_help(self, ctx):
        await self.policy_list.callback(self, ctx)

    # =================================================================
    # TAX (fully rewritten)
    # =================================================================

    @commands.hybrid_command(name='tax')
    @check_cooldown_decorator("tax")
    @daily_limit_decorator("tax")
    async def collect_taxes(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        population = civ['population']
        tech = civ['military']['tech_level']
        happiness = population['happiness']

        base_tax = population['citizens'] * (1 + tech * 0.25)
        happiness_modifier = max(0.0, happiness / 100)
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * 0.2

        land = civ['territory']['land_size']
        if land <= 0:
            territory_factor = 1.0
        else:
            territory_factor = min(1.0 + 0.15 * math.log10(land / 1000 + 1), 1.5)

        total_tax = int(base_tax * happiness_modifier * employment_factor * territory_factor)
        # HOI4 cities: victory points pay tax (25 gold/VP).
        from bot import cities as _cities
        city_bonus = _cities.city_tax_bonus(
            civ.get("owned_territories"))
        total_tax += city_bonus
        # Wonder tax buff applies before the hard cap, so the cap binds.
        total_tax = _wonder_scale(total_tax, wonder_buffs(civ)["tax_pct"])

        TAX_CAP = 150_000
        capped = total_tax > TAX_CAP
        total_tax = min(total_tax, TAX_CAP)

        ideology = civ.get('ideology', '')
        if ideology == 'democracy':
            total_tax = int(total_tax * 1.05)
        elif ideology == 'fascism':
            total_tax = int(total_tax * 1.1)
        elif ideology == 'communism':
            total_tax = int(total_tax * 0.8)

        if total_tax >= 120_000:
            happiness_cost = -30
        elif total_tax >= 80_000:
            happiness_cost = -20
        elif total_tax >= 40_000:
            happiness_cost = -12
        elif total_tax >= 10_000:
            happiness_cost = -7
        else:
            happiness_cost = -3

        if ideology == 'fascism':
            happiness_cost -= 5

        (await self.bot.aciv.update_resources(user_id, {"gold": total_tax}))

        population_loss = 0
        soldier_loss = 0
        riot = False

        if total_tax >= 40_000:
            loss_chance = min(0.75, 0.15 + (total_tax / 300_000))
            if random.random() < loss_chance:
                population_loss = max(1, int(population['citizens'] * random.uniform(0.02, 0.07)))
                riot = True

        if happiness + happiness_cost < 30:
            extra = max(1, int(population['citizens'] * 0.04))
            population_loss += extra
            riot = True

        if total_tax >= 80_000 and happiness + happiness_cost < 50:
            if random.random() < 0.5:
                soldier_loss = max(1, int(civ['military']['soldiers'] * random.uniform(0.05, 0.12)))

        (await self.bot.aciv.update_population(user_id, {
            "happiness": happiness_cost,
            "citizens": -population_loss,
        }))
        if soldier_loss > 0:
            (await self.bot.aciv.update_military(user_id, {"soldiers": -soldier_loss}))

        embed = create_embed("💰 Tax Collection",
                             f"Collected {format_number(total_tax)} gold in taxes.",
                             guilded.Color.gold())
        embed.add_field(name="Social Cost", value=f"😡 Happiness: {happiness_cost}", inline=True)
        if city_bonus:
            embed.add_field(
                name="🏙️ Cities",
                value=f"+{city_bonus:,} gold from victory points "
                      f"(`.cities`)", inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": total_tax}), inline=False)
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", happiness, max(-100, min(100, happiness + happiness_cost))), inline=True)
        if population_loss:
            embed.add_field(name="👥 Citizens", value=self._ba("Citizens", population['citizens'], max(0, population['citizens'] - population_loss)), inline=True)
        if capped:
            embed.add_field(name="⚠️ Hard Cap", value=f"Tax capped at {format_number(TAX_CAP)} per collection.", inline=False)
        if population_loss > 0:
            embed.add_field(name="💀 Population Loss", value=f"{population_loss:,} citizens emigrated!", inline=False)
        if soldier_loss > 0:
            embed.add_field(name="⚔️ Desertion", value=f"{soldier_loss:,} soldiers deserted!", inline=False)
        if riot:
            embed.add_field(name="🔥 Tax Revolt", value="Riots broke out!", inline=False)
        embed.set_footer(text=f"Cooldown: {config.COOLDOWNS.get('tax', 5)} min.")
        await ctx.send(embed=embed)

    # =================================================================
    # REMAINING ECONOMY COMMANDS
    # =================================================================

    @commands.hybrid_command(name='lottery')
    @app_commands.describe(bet="Gold to bet (min 50)")
    @check_cooldown_decorator("lottery")
    @daily_limit_decorator("lottery")
    async def play_lottery(self, ctx, bet: Optional[int] = None):
        if bet is None:
            await ctx.send("💸 **Lottery** — 1% mega jackpot (50x), 4% big win (10x), 15% win (2x), 20% break even.\nUsage: `.lottery <amount>` (e.g. `.lottery 500`)\nMinimum: 50 gold · Max: your gold balance.")
            return False
        if bet < 50:
            await ctx.send(f"❌ Minimum bet is 50 gold (you tried {bet:,}). Nothing was charged.")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if not (await self.bot.aciv.can_afford(user_id, {"gold": bet})):
            await ctx.send(f"❌ Bet exceeds your balance: you have {civ['resources'].get('gold', 0):,} gold, max bet is that much. Nothing was charged.")
            return False

        if not await self._spend(ctx, user_id, {"gold": bet}):
            return False
        roll = random.random()
        if roll < 0.01:
            winnings = bet * 50
            result = f"🎰 **MEGA JACKPOT!** Won {format_number(winnings)} gold!"
            color = guilded.Color.gold()
        elif roll < 0.05:
            winnings = bet * 10
            result = f"🎰 **Big Win!** Won {format_number(winnings)} gold!"
            color = guilded.Color.green()
        elif roll < 0.20:
            winnings = bet * 2
            result = f"🎰 **Winner!** Won {format_number(winnings)} gold!"
            color = guilded.Color.green()
        elif roll < 0.40:
            winnings = bet
            result = f"🎰 Break even."
            color = guilded.Color.blue()
        else:
            winnings = 0
            result = f"🎰 No luck."
            color = guilded.Color.red()

        if winnings > 0:
            winnings = min(winnings, 10000000)
            (await self.bot.aciv.update_resources(user_id, {"gold": winnings}))

        embed = create_embed("🎰 Lottery Results", result, color)
        embed.add_field(name="Bet", value=f"{bet:,} gold", inline=True)
        embed.add_field(name="Winnings", value=f"{winnings:,} gold", inline=True)
        embed.add_field(name="Net", value=f"{winnings - bet:+,} gold", inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(
            civ, {"gold": winnings - bet}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='invest')
    @app_commands.describe(amount="Gold to invest (min 100)")
    @check_cooldown_decorator("invest")
    @daily_limit_decorator("invest")
    async def invest_gold(self, ctx, amount: Optional[int] = None):
        if amount is None:
            await ctx.send("💼 **Investment** — returns in 2h: 80% chance of 1.2-1.8x, else 0.3-0.7x back.\nUsage: `.invest <gold>` (e.g. `.invest 1000`)\nMinimum: 100 gold · Max: your gold balance.")
            return False
        if amount < 100:
            await ctx.send(f"❌ Minimum investment is 100 gold (you tried {amount:,}). Nothing was charged.")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if not (await self.bot.aciv.can_afford(user_id, {"gold": amount})):
            await ctx.send(f"❌ You don't have {amount:,} gold (you have {civ['resources'].get('gold', 0):,}). Nothing was charged.")
            return False

        if not await self._spend(ctx, user_id, {"gold": amount}):
            return False
        # Persisted payout: a restart inside 2h used to eat the
        # principal (in-memory sleep task). Settle loop pays it.
        from bot import investments
        doc_id = await asyncio.to_thread(
            investments.create_investment, self.db, user_id, amount)
        if not doc_id:
            await self.bot.aciv.update_resources(
                user_id, {"gold": amount})
            await ctx.send("❌ Investment failed — refunded in full.")
            return False
        embed = create_embed("💼 Investment Made", f"Invested {amount:,} gold. Returns in 2h (80% chance of profit).", guilded.Color.blue())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -amount}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='drive')
    @_locked
    async def drive_citizens(self, ctx, amount: int = None):
        if amount is None or amount < 1:
            await ctx.send("🚗 **Drive** — unemploy citizens (frees them, -2 happiness).\nUsage: `.drive <amount>` (e.g. `.drive 50`)\nMax: your employed citizens (see `.census`).")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        current_employed = civ['population'].get('employed', 0)
        if amount > current_employed:
            await ctx.send(f"❌ Only {current_employed:,} employed citizens — max `.drive {current_employed}`. Nothing changed.")
            return False
        (await self.bot.aciv.update_employment(user_id, -amount))
        (await self.bot.aciv.update_population(user_id, {"happiness": -2}))
        new_rate = (await self.bot.aciv.get_employment_rate(user_id))
        embed = create_embed("🚗 Citizens Unemployed", f"Unemployed {format_number(amount)} citizens.", guilded.Color.red())
        embed.add_field(name="Employment Rate", value=f"{new_rate:.1f}%", inline=True)
        embed.add_field(name="👥 Employed", value=self._ba("Employed", current_employed, current_employed - amount), inline=True)
        _happy = civ['population']['happiness']
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", _happy, max(-100, _happy - 2)), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='festival')
    @check_cooldown_decorator("festival")
    @daily_limit_decorator("festival")
    async def hold_festival(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        boost = 10
        if civ.get('ideology') == 'theocracy':
            boost = int(boost * 1.2)
        _happy = civ['population']['happiness']
        if _happy >= 100:
            await ctx.send("🎉 Happiness is already 100/100 — a festival would do nothing, so you were not charged.")
            return False
        cost = {"gold": 200, "food": 100}
        if not (await self.bot.aciv.can_afford(user_id, cost)):
            await ctx.send(f"❌ Need 200 gold and 100 food (you have {civ['resources'].get('gold', 0):,} gold, {civ['resources'].get('food', 0):,} food). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, cost):
            return False
        (await self.bot.aciv.update_population(user_id, {"happiness": boost}))
        embed = create_embed("🎉 Grand Festival", f"+{boost} happiness!", guilded.Color.gold())
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", _happy, min(100, _happy + boost)), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -200, "food": -100}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='cheer')
    @check_cooldown_decorator("cheer")
    @daily_limit_decorator("cheer")
    async def cheer_citizens(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        boost = 5
        if civ.get('ideology') == 'democracy':
            boost = int(boost * 1.1)
        _happy = civ['population']['happiness']
        if _happy >= 100:
            await ctx.send("😊 Happiness is already 100/100 — cheer would do nothing, so you were not charged.")
            return False
        if not (await self.bot.aciv.can_afford(user_id, {"gold": 50})):
            await ctx.send(f"❌ Need 50 gold (you have {civ['resources'].get('gold', 0):,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 50}):
            return False
        (await self.bot.aciv.update_population(user_id, {"happiness": boost}))
        embed = create_embed("😊 Spreading Cheer", f"+{boost} happiness!", guilded.Color.green())
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", _happy, min(100, _happy + boost)), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -50}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='sell')
    @app_commands.describe(item_name="Hyper item name to sell")
    @app_commands.autocomplete(item_name=_sell_item_autocomplete)
    @_locked
    async def sell_hyper_item(self, ctx, *, item_name: str = None):
        if not item_name:
            await ctx.send("💰 **Sell** a hyper item for gold.\nUsage: `.sell <item-name>` (e.g. `.sell Lucky-Charm`)\nSee what you own with `.inventory`.")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        hyper_items = list(civ.get('hyper_items') or [])
        match = next((i for i in hyper_items
                      if i.lower() == item_name.strip().lower()), None)
        if match is None:
            import difflib
            close = difflib.get_close_matches(
                item_name, hyper_items, n=1, cutoff=0.4)
            hint = f" Did you mean `{close[0]}`?" if close else ""
            owned = ", ".join(f"`{i}`" for i in hyper_items) or "nothing"
            await ctx.send(f"❌ You don't own '{item_name}'.{hint}\nYou own: {owned}. Nothing was sold.")
            return False
        item_name = match

        prices = {
            "Lucky-Charm": random.randint(config.ECONOMY["sell_common_min"], config.ECONOMY["sell_common_max"]),
            "Ancient-Relic": random.randint(config.ECONOMY["sell_rare_min"], config.ECONOMY["sell_rare_max"]),
            "Crystal-Heart": random.randint(config.ECONOMY["sell_rare_min"], config.ECONOMY["sell_rare_max"]),
            "Dragon-Scale": random.randint(config.ECONOMY["sell_rare_min"] + 50, config.ECONOMY["sell_rare_max"] + 50),
            "Phoenix-Feather": random.randint(config.ECONOMY["sell_legendary_min"], config.ECONOMY["sell_legendary_max"])
        }
        gold_value = min(prices.get(item_name, random.randint(50, 150)), config.CAPS["sell"])
        # Checked: previously the result was ignored, so a stale/racing
        # invoke paid out for an item that was never consumed.
        if not (await self.bot.aciv.use_hyper_item(user_id, item_name)):
            await ctx.send(f"❌ Could not sell '{item_name}' — it is no longer in your inventory. Nothing was sold.")
            return False
        (await self.bot.aciv.update_resources(user_id, {"gold": gold_value}))
        embed = create_embed("💰 Item Sold!", f"Sold '{item_name}' for {gold_value:,} gold!", guilded.Color.gold())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": gold_value}), inline=False)
        embed.add_field(name="🎒 Hyper Items", value=self._ba("Items", len(hyper_items), len(hyper_items) - 1), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='advertise')
    @check_cooldown_decorator("advertise")
    @daily_limit_decorator("advertise")
    async def advertise_civilization(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        ad_cost = config.ECONOMY["advertise_cost"]
        if not (await self.bot.aciv.can_afford(user_id, {"gold": ad_cost})):
            await ctx.send(f"❌ Need {ad_cost:,} gold (you have {civ['resources'].get('gold', 0):,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": ad_cost}):
            return False
        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.05)
        base = random.randint(config.ECONOMY["advertise_citizen_min"], config.ECONOMY["advertise_citizen_max"])
        happiness_bonus = civ['population']['happiness'] // 10
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * config.ECONOMY["advertise_employment_coeff"]
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        total = int((base + happiness_bonus) * employment_factor * territory_factor * tech_multiplier)
        total = min(total, config.CAPS["advertise"] * tech_multiplier)
        if civ.get('ideology') == 'democracy':
            total = int(total * 1.2)
        elif civ.get('ideology') == 'fascism':
            total = int(total * 0.8)
        (await self.bot.aciv.update_population(user_id, {"citizens": total}))
        embed = create_embed("📢 Advertising Campaign", f"{format_number(total)} people became citizens!", guilded.Color.green())
        _cit = civ['population']['citizens']
        embed.add_field(name="👥 Citizens", value=self._ba("Citizens", _cit, _cit + total), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -ad_cost}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='census')
    async def show_census(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        resources = civ.get('resources', {}) or {}
        population = civ.get('population', {}) or {}
        military = civ.get('military', {}) or {}
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id))
        embed = create_embed("📊 National Census Report", f"Status of {civ['name']}", guilded.Color.blue())
        embed.add_field(name="💰 Resources",
                        value=(f"🪙 Gold: {format_number(resources.get('gold', 0))}\n"
                               f"🌾 Food: {format_number(resources.get('food', 0))}\n"
                               f"🪵 Wood: {format_number(resources.get('wood', 0))}\n"
                               f"🪨 Stone: {format_number(resources.get('stone', 0))}"),
                        inline=True)
        embed.add_field(name="👥 Population",
                        value=(f"👥 Citizens: {format_number(population.get('citizens', 0))}\n"
                               f"💼 Employed: {format_number(population.get('employed', 0))}\n"
                               f"📈 Rate: {employment_rate:.1f}%\n"
                               f"😊 Happiness: {population.get('happiness', 0)}%\n"
                               f"🍽️ Hunger: {population.get('hunger', 0)}%"),
                        inline=True)
        embed.add_field(name="⚔️ Military",
                        value=(f"🛡️ Soldiers: {format_number(military.get('soldiers', 0))}\n"
                               f"🕵️ Spies: {format_number(military.get('spies', 0))}\n"
                               f"🔬 Tech Level: {military.get('tech_level', 1)}"),
                        inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='recruit')
    @app_commands.describe(number="Citizens to recruit as soldiers")
    @_locked
    async def recruit_soldiers(self, ctx, number: Optional[int] = None):
        if number is None or number < 1:
            await ctx.send("🎖️ **Recruit** — convert citizens to soldiers (success depends on happiness; failure loses citizens).\nUsage: `.recruit <number>` (e.g. `.recruit 50`)\nMax: your citizens (see `.census`). Safer: `.buysoldiers <amount>`.")
            return False
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        population = civ['population']
        current = population['citizens']
        if number > current:
            await ctx.send(f"❌ Only {current:,} citizens available — max `.recruit {current}`. Nothing changed.")
            return False

        base_success = 0.7
        happiness_modifier = population['happiness'] / 100
        ratio = number / current
        ratio_penalty = max(0, (ratio - 0.1) * 2) if ratio > 0.1 else 0
        success_chance = max(0.1, min(0.9, base_success * happiness_modifier - ratio_penalty))

        if random.random() < success_chance:
            (await self.bot.aciv.update_population(user_id, {"citizens": -number}))
            (await self.bot.aciv.update_military(user_id, {"soldiers": number}))
            embed = create_embed("🎖️ Recruitment Success!", f"{format_number(number)} citizens enlisted!", guilded.Color.green())
            embed.add_field(name="👥 Citizens", value=self._ba("Citizens", current, current - number), inline=True)
            embed.add_field(name="🛡️ Soldiers", value=self._ba("Soldiers", civ['military']['soldiers'], civ['military']['soldiers'] + number), inline=True)
        else:
            lost = min(number * 2, current // 2)
            (await self.bot.aciv.update_population(user_id, {"citizens": -lost, "happiness": -5}))
            embed = create_embed("🎖️ Recruitment Failed!", f"{format_number(lost)} citizens fled.", guilded.Color.red())
            embed.add_field(name="👥 Citizens", value=self._ba("Citizens", current, max(0, current - lost)), inline=True)
            _happy = population['happiness']
            embed.add_field(name="😊 Happiness", value=self._ba("Happiness", _happy, max(-100, _happy - 5)), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='buysoldiers')
    @_locked
    async def buy_soldiers(self, ctx, amount: int = None):
        if amount is None or amount < 1:
            await ctx.send(f"⚔️ **Buy Soldiers**\nUsage: `.buysoldiers <amount>` (e.g. `.buysoldiers 100`)\nCost: {config.MILITARY['soldier_buy_cost']} gold each · Max: your gold ÷ {config.MILITARY['soldier_buy_cost']}.")
            return False
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        cost = amount * config.MILITARY['soldier_buy_cost']
        if not (await self.bot.aciv.can_afford(user_id, {"gold": cost})):
            _gold = civ['resources'].get('gold', 0)
            await ctx.send(f"❌ Need {cost:,} gold (you have {_gold:,}) — max `.buysoldiers {_gold // config.MILITARY['soldier_buy_cost']}`. Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": cost}):
            return False
        (await self.bot.aciv.update_military(user_id, {"soldiers": amount}))
        embed = create_embed("⚔️ Soldiers Bought!", f"Bought {amount:,} soldiers for {cost:,} gold!", guilded.Color.green())
        _sol = civ['military'].get('soldiers', 0)
        embed.add_field(name="🛡️ Soldiers", value=self._ba("Soldiers", _sol, _sol + amount), inline=True)
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -cost}), inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='burn')
    @_locked
    async def burn_resources(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        resources = civ.get('resources', {}) or {}
        changes = {res: 1000 - resources.get(res, 0) for res in ['gold', 'food', 'wood', 'stone'] if resources.get(res, 0) > 1000}
        if not changes:
            await ctx.send("✅ All resources already ≤1,000 — nothing to burn.")
            return False
        # Destructive and irreversible: preview + confirm (previously a
        # single accidental `.burn` wiped every stockpile to 1,000).
        preview = "\n".join(
            f"{res.capitalize()}: {resources[res]:,} → 1,000 "
            f"(-{resources[res] - 1000:,})" for res in changes)
        await ctx.send(
            f"🔥 **Burn resources?** This permanently destroys:\n{preview}\n"
            "Type `yes` within 30s to confirm, anything else cancels.")
        def check(m):
            return (m.author.id == ctx.author.id
                    and getattr(m.channel, "id", None) == getattr(ctx.channel, "id", None)
                    and m.content.lower() == "yes")
        try:
            await self.bot.wait_for('message', timeout=30.0, check=check)
        except asyncio.TimeoutError:
            await ctx.send("❌ Burn cancelled — nothing was destroyed.")
            return False
        # Re-read after the wait so we burn current, not stale, amounts.
        civ = (await self.bot.aciv.get_civilization(user_id)) or civ
        resources = civ.get('resources', {}) or {}
        changes = {res: 1000 - resources.get(res, 0) for res in ['gold', 'food', 'wood', 'stone'] if resources.get(res, 0) > 1000}
        if not changes:
            await ctx.send("✅ All resources already ≤1,000 — nothing to burn.")
            return False
        (await self.bot.aciv.update_resources(user_id, changes))
        embed = create_embed("🔥 Resources Burned!", "Excess reduced to 1000 each.", guilded.Color.orange())
        for res, change in changes.items():
            embed.add_field(name=res.capitalize(), value=f"{resources[res]:,} → 1,000", inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='immigration')
    @check_cooldown_decorator("immigration")
    @daily_limit_decorator("immigration")
    async def open_immigration(self, ctx):
        user_id = str(ctx.author.id)
        if not await self.check_civil_war_and_proceed(ctx, user_id):
            return False
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)

        tech_multiplier = 1 + (civ['military']['tech_level'] * 0.05)
        employment_rate = (await self.bot.aciv.get_employment_rate(user_id)) / 100
        employment_factor = 1 + employment_rate * config.ECONOMY["immigration_employment_coeff"]
        territory_factor = get_territory_modifier(civ['territory']['land_size'])
        base = random.randint(config.ECONOMY["immigration_citizen_min"], config.ECONOMY["immigration_citizen_max"])
        gained = int(base * employment_factor * territory_factor * tech_multiplier)
        gained = min(gained, config.CAPS["immigration"] * tech_multiplier)
        (await self.bot.aciv.update_population(user_id, {"citizens": gained}))

        happiness_loss = random.randint(config.ECONOMY["immigration_happiness_loss_min"], config.ECONOMY["immigration_happiness_loss_max"])
        (await self.bot.aciv.update_population(user_id, {"happiness": -happiness_loss}))

        riot_triggered = False
        if random.random() < config.ECONOMY["immigration_riot_chance"]:
            riot_triggered = True
            extra_h = random.randint(config.ECONOMY["immigration_riot_happiness_loss_min"], config.ECONOMY["immigration_riot_happiness_loss_max"])
            s_loss = random.randint(config.ECONOMY["immigration_riot_soldier_loss_min"], config.ECONOMY["immigration_riot_soldier_loss_max"])
            (await self.bot.aciv.update_population(user_id, {"happiness": -extra_h}))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -s_loss}))
            (await self.bot.adb.log_event(user_id, "immigration_riot", "Immigration Riot!",
                              f"Anti-immigration protests turned violent! Lost {s_loss} soldiers and {extra_h} happiness."))

        (await self.bot.adb.log_event(user_id, "immigration", "Immigration Opened",
                          f"Gained {gained} citizens, lost {happiness_loss} happiness. Riot: {riot_triggered}"))

        embed = create_embed("🛂 Immigration Open!", f"{gained:,} new citizens arrived!", guilded.Color.blue())
        embed.add_field(name="👥 Citizens Gained", value=f"+{format_number(gained)}", inline=True)
        embed.add_field(name="😡 Happiness", value=f"-{happiness_loss}", inline=True)
        _cit = civ['population']['citizens']
        embed.add_field(name="👥 Citizens", value=self._ba("Citizens", _cit, _cit + gained), inline=True)
        _happy = civ['population']['happiness']
        _total_h = happiness_loss + (extra_h if riot_triggered else 0)
        embed.add_field(name="😊 Happiness", value=self._ba("Happiness", _happy, max(-100, _happy - _total_h)), inline=True)
        if riot_triggered:
            _sol = civ['military'].get('soldiers', 0)
            embed.add_field(name="🛡️ Soldiers", value=self._ba("Soldiers", _sol, max(0, _sol - s_loss)), inline=True)
        if riot_triggered:
            embed.add_field(name="💥 PROTEST RIOT!", value=f"Lost {s_loss} soldiers and {extra_h} more happiness!", inline=False)
            embed.color = guilded.Color.red()
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='buycard')
    @_locked
    async def buy_card(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            return await self._no_civ(ctx)
        if not (await self.bot.aciv.can_afford(user_id, {"gold": 500})):
            await ctx.send(f"❌ Need 500 gold (you have {civ['resources'].get('gold', 0):,}). Nothing was charged.")
            return False
        if not await self._spend(ctx, user_id, {"gold": 500}):
            return False
        card = random.choice(config.CARD_POOL)
        purchased = list(civ.get('purchased_cards', []) or [])
        purchased.append(card)
        if not (await self.bot.adb.update_civilization(user_id, {"purchased_cards": purchased})):
            (await self.bot.aciv.update_resources(user_id, {"gold": 500}))
            await ctx.send("❌ Purchase failed and your gold was refunded. Try again.")
            return False
        embed = create_embed("🎴 Card Purchased!",
                             f"You received:\n**{card['name']}** – {card['description']}",
                             guilded.Color.gold())
        embed.add_field(name="Stockpile", value=self._res_ba(civ, {"gold": -500}), inline=False)
        embed.add_field(name="🎴 Cards Owned", value=self._ba("Cards", len(purchased) - 1, len(purchased)), inline=True)
        embed.add_field(name="How to use", value="`.cards use \"Card Name\"`", inline=False)
        await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(EconomyCommands(bot))
