import discord
from discord.ext import commands
from discord import app_commands
import difflib
import functools
import logging
import os
import asyncio
from datetime import timedelta
from typing import Dict, List

from bot.utils import iso_utc, utcnow
from bot import config

logger = logging.getLogger(__name__)

REGION_TO_COUNTRYBALL = {
    "Eastern Europe": "soviet_union",
    "Western Europe": "reich",
    "Central Europe": "german_empire",
    "Balkans": "austria-hungary",
    "Southern Europe": "italy",
    "Northern Europe": "british_empire",
    "Central Asia": "soviet_union",
    "Northeast Asia": "china",
    "South Asia": "british_empire",
    "Southeast Asia": "japanese_empire",
    "Middle East": "ottoman_empire",
    "North Africa": "ottoman_empire",
    "West Africa": "france",
    "Central Africa": "france",
    "East Africa": "british_empire",
    "Southern Africa": "british_empire",
    "Western North America": "america",
    "Central North America": "america",
    "Eastern North America": "america",
    "Mexico": "america",
    "Central America": "america",
    "Northern South America": "america",
    "Western South America": "america",
    "Eastern South America": "america",
    "Brazil": "america",
    "Southern Cone": "america",
    "Australia": "british_empire",
    "New Zealand": "british_empire",
    "Pacific Islands": "british_empire",
    "Antarctic Peninsula": None,
    "East Antarctica": None,
    "West Antarctica": None,
}

COUNTRYBALLS = {
    "china": {
        "name": "China", "continent": "Asia",
        "flag_colors": ["#ff0000", "#ffff00"], "flag_colors_human": "Red and Yellow",
        "power_rank": 3, "image_file": "china.png",
        "evolution": {"base": None, "condition": None}, "synergy_group": "axis",
        "modifiers": {"military": 1.10, "production": 1.05, "gold": 1.10, "stone": 1.15, "wood": 1.15, "food": 1.05}
    },
    "reich": {
        "name": "German Reich", "continent": "Europe",
        "flag_colors": ["#000000", "#ffffff", "#ff0000"], "flag_colors_human": "Black, White, and Red",
        "power_rank": 2, "image_file": "reich.jpg",
        "evolution": {"base": "german_empire", "condition": "Own all provinces in Western Europe and Eastern Europe"},
        "synergy_group": "axis",
        "modifiers": {"soldier_training": 1.25, "tech": 1.10, "gold": 1.15, "stone": 1.10, "wood": 1.10, "food": 1.05}
    },
    "america": {
        "name": "United States", "continent": "North America",
        "flag_colors": ["#ff0000", "#ffffff", "#0000ff"], "flag_colors_human": "Red, White, and Blue",
        "power_rank": 1, "image_file": "america.jpg",
        "evolution": {"base": None, "condition": None}, "synergy_group": "allies",
        "modifiers": {"industry": 1.20, "trade": 1.15, "gold": 1.20, "stone": 1.15, "wood": 1.15, "food": 1.20}
    },
    "austria-hungary": {
        "name": "Austria-Hungary", "continent": "Europe",
        "flag_colors": ["#ff0000", "#ffffff", "#006600"], "flag_colors_human": "Red, White, and Green",
        "power_rank": 4, "image_file": "austria-hungary.png",
        "evolution": {"base": None, "condition": None}, "synergy_group": "central_powers",
        "modifiers": {"population_growth": 1.15, "happiness": 1.10, "gold": 1.10, "stone": 1.05, "wood": 1.05, "food": 1.10}
    },
    "british_empire": {
        "name": "British Empire", "continent": "Europe",
        "flag_colors": ["#ff0000", "#ffffff", "#0000ff"], "flag_colors_human": "Red, White, and Blue",
        "power_rank": 1, "image_file": "british empire.jpg",
        "evolution": {"base": "united_kingdom", "condition": "Own all provinces in Western Europe, Southern Europe, and Eastern North America"},
        "synergy_group": "allies",
        "modifiers": {"trade": 1.30, "diplomacy": 1.20, "naval": 1.25, "gold": 1.25, "stone": 1.15, "wood": 1.15, "food": 1.15}
    },
    "france": {
        "name": "France", "continent": "Europe",
        "flag_colors": ["#0000ff", "#ffffff", "#ff0000"], "flag_colors_human": "Blue, White, and Red",
        "power_rank": 2, "image_file": "france.png",
        "evolution": {"base": None, "condition": None}, "synergy_group": "allies",
        "modifiers": {"diplomacy": 1.15, "culture": 1.10, "gold": 1.15, "stone": 1.10, "wood": 1.10, "food": 1.15}
    },
    "german_empire": {
        "name": "German Empire", "continent": "Europe",
        "flag_colors": ["#000000", "#ffffff", "#ff0000"], "flag_colors_human": "Black, White, and Red",
        "power_rank": 2, "image_file": "german empire.jpg",
        "evolution": {"base": "reich", "condition": "Own all provinces in Western Europe and Eastern Europe"},
        "synergy_group": "central_powers",
        "modifiers": {"soldier_training": 1.30, "tech": 1.15, "industry": 1.10, "gold": 1.20, "stone": 1.20, "wood": 1.20, "food": 1.10}
    },
    "italy": {
        "name": "Kingdom of Italy", "continent": "Europe",
        "flag_colors": ["#009246", "#ffffff", "#ce2b37"], "flag_colors_human": "Green, White, and Red",
        "power_rank": 3, "image_file": "italy.jpg",
        "evolution": {"base": None, "condition": None}, "synergy_group": "axis",
        "modifiers": {"naval": 1.20, "trade": 1.10, "gold": 1.10, "stone": 1.05, "wood": 1.05, "food": 1.10}
    },
    "japanese_empire": {
        "name": "Japanese Empire", "continent": "Asia",
        "flag_colors": ["#ff0000", "#ffffff"], "flag_colors_human": "Red and White",
        "power_rank": 2, "image_file": "japanese empire.jpg",
        "evolution": {"base": "japan", "condition": "Own all provinces in Northeast Asia and Southeast Asia"},
        "synergy_group": "axis",
        "modifiers": {"military": 1.20, "naval": 1.30, "gold": 1.15, "stone": 1.15, "wood": 1.15, "food": 1.10}
    },
    "north_korea": {
        "name": "North Korea", "continent": "Asia",
        "flag_colors": ["#ff0000", "#ffffff", "#0000ff"], "flag_colors_human": "Red, White, and Blue",
        "power_rank": 5, "image_file": "north korea.jpg",
        "evolution": {"base": None, "condition": None}, "synergy_group": "axis",
        "modifiers": {"military": 1.05, "unrest": -0.10, "gold": 1.05, "stone": 1.05, "wood": 1.05, "food": 1.05}
    },
    "ottoman_empire": {
        "name": "Ottoman Empire", "continent": "Asia",
        "flag_colors": ["#ff0000", "#ffffff", "#006600"], "flag_colors_human": "Red, White, and Green",
        "power_rank": 3, "image_file": "ottoman empire.jpg",
        "evolution": {"base": "turkey", "condition": "Own all provinces in Middle East, North Africa, and Eastern Europe"},
        "synergy_group": "central_powers",
        "modifiers": {"trade": 1.20, "culture": 1.15, "happiness": 1.10, "gold": 1.20, "stone": 1.15, "wood": 1.15, "food": 1.15}
    },
    "soviet_union": {
        "name": "Soviet Union", "continent": "Europe/Asia",
        "flag_colors": ["#ff0000", "#ffff00"], "flag_colors_human": "Red and Yellow",
        "power_rank": 1, "image_file": "soviet union.jpg",
        "evolution": {"base": "russia", "condition": "Own all provinces in Eastern Europe and Central Asia"},
        "synergy_group": "allies",
        "modifiers": {"production": 1.30, "military": 1.25, "tech": 1.15, "gold": 1.20, "stone": 1.25, "wood": 1.25, "food": 1.20}
    },
    "taiwan": {
        "name": "Taiwan", "continent": "Asia",
        "flag_colors": ["#ff0000", "#ffffff", "#0000ff"], "flag_colors_human": "Red, White, and Blue",
        "power_rank": 4, "image_file": "taiwan.jpg",
        "evolution": {"base": None, "condition": None}, "synergy_group": "allies",
        "modifiers": {"tech": 1.15, "trade": 1.10, "gold": 1.10, "stone": 1.05, "wood": 1.05, "food": 1.10}
    }
}

SYNERGIES = {
    "axis": {
        "name": "Axis Powers",
        "members": ["reich", "italy", "japanese_empire", "north_korea"],
        "bonuses": {"military": 0.25, "soldier_training": 0.20, "gold": 0.15, "stone": 0.15, "wood": 0.15, "food": 0.15}
    },
    "allies": {
        "name": "Allied Powers",
        "members": ["america", "british_empire", "france", "soviet_union", "taiwan"],
        "bonuses": {"trade": 0.25, "diplomacy": 0.20, "industry": 0.15, "gold": 0.25, "stone": 0.20, "wood": 0.20, "food": 0.20, "military": 0.15}
    },
    "central_powers": {
        "name": "Central Powers",
        "members": ["austria-hungary", "german_empire", "ottoman_empire"],
        "bonuses": {"soldier_training": 0.30, "tech": 0.20, "industry": 0.15, "gold": 0.20, "stone": 0.20, "wood": 0.20, "food": 0.15, "military": 0.20}
    }
}


class CountryballManager:
    def __init__(self, db, bot):
        self.db = db
        self.bot = bot
        self.images_path = os.path.join(os.path.dirname(__file__), '..', '..', 'images')

    def _get_user_balls_ref(self, user_id: str):
        return self.db.client.collection("player_countryballs").document(user_id)

    def _get_active_managers_ref(self, user_id: str):
        return self.db.client.collection("active_managers").document(user_id)

    def unlock_countryball(self, user_id: str, ball_id: str) -> bool:
        try:
            doc_ref = self._get_user_balls_ref(user_id)
            doc = doc_ref.get()
            if doc.exists:
                balls = doc.to_dict().get("balls", {})
                if ball_id in balls:
                    return False
            else:
                balls = {}
            balls[ball_id] = {
                "unlocked_at": iso_utc(),
                "is_active": False,
                "evolution_stage": "base"
            }
            doc_ref.set({"balls": balls}, merge=True)
            logger.info(f"Unlocked countryball {ball_id} for {user_id}")
            return True
        except Exception as e:
            logger.error(f"Error unlocking countryball for {user_id}: {e}")
            return False

    def get_collection(self, user_id: str) -> List[Dict]:
        try:
            doc = self._get_user_balls_ref(user_id).get()
            if not doc.exists:
                return []
            balls = doc.to_dict().get("balls", {})
            collection = []
            for ball_id, info in balls.items():
                ball_data = COUNTRYBALLS.get(ball_id)
                if ball_data:
                    collection.append({
                        'id': ball_id, 'name': ball_data['name'],
                        'unlocked_at': info.get('unlocked_at'),
                        'is_active': info.get('is_active', False),
                        'evolution_stage': info.get('evolution_stage', 'base'),
                        'image_file': ball_data['image_file'],
                        'continent': ball_data['continent'],
                        'flag_colors_human': ball_data['flag_colors_human'],
                        'power_rank': ball_data['power_rank'],
                        'modifiers': ball_data['modifiers'],
                        'synergy_group': ball_data['synergy_group']
                    })
            return collection
        except Exception as e:
            logger.error(f"Error getting collection for {user_id}: {e}")
            return []

    def get_active_managers(self, user_id: str) -> List[str]:
        try:
            doc = self._get_active_managers_ref(user_id).get()
            if not doc.exists:
                return []
            return doc.to_dict().get("active", [])
        except Exception as e:
            logger.error(f"Error getting active managers for {user_id}: {e}")
            return []

    def activate(self, user_id: str, ball_id: str) -> bool:
        try:
            user_doc = self._get_user_balls_ref(user_id).get()
            if not user_doc.exists:
                return False
            balls = user_doc.to_dict().get("balls", {})
            if ball_id not in balls:
                return False
            if balls[ball_id].get("is_active", False):
                return False
            active_ref = self._get_active_managers_ref(user_id)
            active_doc = active_ref.get()
            if active_doc.exists:
                active = active_doc.to_dict().get("active", [])
                if len(active) >= 3:
                    return False
            else:
                active = []
            active.append(ball_id)
            active_ref.set({"active": active}, merge=True)
            balls[ball_id]["is_active"] = True
            self._get_user_balls_ref(user_id).set({"balls": balls}, merge=True)
            self._apply_modifiers(user_id)
            return True
        except Exception as e:
            logger.error(f"Error activating countryball {ball_id} for {user_id}: {e}")
            return False

    def deactivate(self, user_id: str, ball_id: str) -> bool:
        try:
            user_doc = self._get_user_balls_ref(user_id).get()
            if not user_doc.exists:
                return False
            balls = user_doc.to_dict().get("balls", {})
            if ball_id not in balls:
                return False
            if not balls[ball_id].get("is_active", False):
                return False
            active_ref = self._get_active_managers_ref(user_id)
            active_doc = active_ref.get()
            if not active_doc.exists:
                return False
            active = active_doc.to_dict().get("active", [])
            if ball_id not in active:
                return False
            active.remove(ball_id)
            active_ref.set({"active": active}, merge=True)
            balls[ball_id]["is_active"] = False
            self._get_user_balls_ref(user_id).set({"balls": balls}, merge=True)
            self._apply_modifiers(user_id)
            return True
        except Exception as e:
            logger.error(f"Error deactivating countryball {ball_id} for {user_id}: {e}")
            return False

    def _apply_modifiers(self, user_id: str):
        civ = self.db.get_civilization(user_id)
        if not civ:
            return
        active = self.get_active_managers(user_id)
        bonuses = civ.get('bonuses', {})
        for k in [k for k in bonuses if k.startswith('countryball_')]:
            del bonuses[k]
        for ball_id in active:
            ball_data = COUNTRYBALLS.get(ball_id)
            if ball_data:
                for key, val in ball_data['modifiers'].items():
                    bonuses[f"countryball_{ball_id}_{key}"] = (val - 1) * 100
        synergy_bonuses = self._get_synergy_bonuses(user_id)
        for key, val in synergy_bonuses.items():
            bonuses[f"countryball_synergy_{key}"] = val * 100
        self.db.update_civilization(user_id, {'bonuses': bonuses})
        cm = getattr(self.bot, "civ_manager", None)
        if cm is not None and hasattr(cm, "_invalidate_civ"):
            cm._invalidate_civ(str(user_id))

    def _get_synergy_bonuses(self, user_id: str) -> Dict[str, float]:
        active = self.get_active_managers(user_id)
        active_groups = set()
        for ball_id in active:
            ball_def = COUNTRYBALLS.get(ball_id)
            if ball_def:
                active_groups.add(ball_def['synergy_group'])
        bonuses = {}
        for group, synergy in SYNERGIES.items():
            if group in active_groups:
                members = synergy['members']
                active_members = [b for b in active if b in members]
                if len(active_members) >= 2:
                    for key, val in synergy['bonuses'].items():
                        bonuses[key] = bonuses.get(key, 0) + val
        return bonuses

    def check_evolution(self, user_id: str, ball_id: str, territory_cog) -> bool:
        ball_def = COUNTRYBALLS.get(ball_id)
        if not ball_def or not ball_def['evolution']['condition']:
            return False
        condition = ball_def['evolution']['condition']
        owned = territory_cog._get_owned_provinces(user_id)
        from bot.commands.territory import PROVINCES
        # Every real subregion named in the condition must be fully
        # owned (handles "A, B, and C" lists).
        subregions = [key for key in PROVINCES
                      if key.lower() in condition.lower()]
        if not subregions:
            return False
        for sub in subregions:
            if not all(p in owned for p in PROVINCES[sub]):
                return False
        try:
            balls_ref = self._get_user_balls_ref(user_id)
            doc = balls_ref.get()
            if not doc.exists:
                return False
            balls = doc.to_dict().get("balls", {})
            if ball_id not in balls:
                return False
            balls[ball_id]["evolution_stage"] = "evolved"
            balls_ref.set({"balls": balls}, merge=True)
            logger.info(f"Countryball {ball_id} evolved for {user_id}")
            return True
        except Exception as e:
            logger.error(f"Error evolving countryball {ball_id} for {user_id}: {e}")
            return False

    def get_synergy_bonuses(self, user_id: str) -> Dict[str, float]:
        return self._get_synergy_bonuses(user_id)


def _locked(func):
    """Per-user lock for mutating countryball commands, so a
    double-invoke cannot double-activate / double-unlock."""
    @functools.wraps(func)
    async def wrapper(self, ctx, *args, **kwargs):
        locks = getattr(getattr(self, "bot", None), "user_locks", None)
        if locks is None:
            return await func(self, ctx, *args, **kwargs)
        async with locks.lock(str(ctx.author.id)):
            return await func(self, ctx, *args, **kwargs)
    return wrapper


class CountryballCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self.ball_manager = CountryballManager(self.db, bot)

    # ---- LAZY lookup — never cached, never None ----
    def _territory(self):
        return self.bot.get_cog("TerritoryCog")

    async def _require_civ(self, ctx, user_id) -> bool:
        civ = await asyncio.to_thread(
            self.civ_manager.get_civilization, user_id)
        if not civ:
            await ctx.send(
                "❌ You don't have a civilization yet! Start one with "
                "`.start <name>` (e.g. `.start Testland`), then complete "
                "a subregion and run `.openpacks`.")
            return False
        return True

    def _owned_names(self, user_id):
        return [b['name'] for b in self.ball_manager.get_collection(user_id)]

    def _active_names(self, user_id):
        return [COUNTRYBALLS[b]['name']
                for b in self.ball_manager.get_active_managers(user_id)
                if b in COUNTRYBALLS]

    @staticmethod
    def _match_ball(ball_name, candidates):
        """(ball_id, matches): exact name/id wins, else substring."""
        text = (ball_name or "").strip().lower()
        for ball_id in candidates:
            if text in (ball_id.lower(), COUNTRYBALLS[ball_id]['name'].lower()):
                return ball_id, [(ball_id, COUNTRYBALLS[ball_id]['name'])]
        matches = [(b, COUNTRYBALLS[b]['name']) for b in candidates
                   if text and text in COUNTRYBALLS[b]['name'].lower()]
        return (matches[0][0] if len(matches) == 1 else None), matches

    def _check_cooldown(self, ctx, command_name: str):
        minutes = config.COOLDOWNS.get(command_name, 0)
        if minutes <= 0:
            return True, None
        user_id = str(ctx.author.id)
        last_used = self.db.get_command_cooldown(user_id, command_name)
        if last_used:
            cooldown_end = last_used + timedelta(minutes=minutes)
            if utcnow() < cooldown_end:
                remaining = cooldown_end - utcnow()
                mins = int(remaining.total_seconds() // 60)
                secs = int(remaining.total_seconds() % 60)
                return False, f"⏳ Please wait {mins}m {secs}s before using this command again!"
        self.db.set_command_cooldown(user_id, command_name, utcnow())
        return True, None

    async def reveal_countryball(self, ctx, ball_id: str, user_id: str):
        ball_def = COUNTRYBALLS.get(ball_id)
        if not ball_def:
            await ctx.send("❌ Unknown countryball.")
            return

        image_path = os.path.join(self.ball_manager.images_path, ball_def['image_file'])
        has_image = os.path.exists(image_path)

        embed1 = discord.Embed(
            title="🌍 **A New Power Rises!**",
            description=f"From the continent of **{ball_def['continent']}**...",
            color=discord.Color.blue()
        )
        rank = ball_def['power_rank']
        rank_emoji = "👑" if rank == 1 else ("🥈" if rank == 2 else ("🥉" if rank == 3 else "🏅"))
        embed2 = discord.Embed(
            title=f"{rank_emoji} **Rank #{rank}**",
            description=f"Bears the colors of **{ball_def['flag_colors_human']}**.",
            color=discord.Color.gold()
        )
        embed3 = discord.Embed(
            title="🔮 **A Legendary Power Emerges**",
            description="Ancient texts speak of a mighty empire...\nIts true name will be revealed shortly.",
            color=discord.Color.purple()
        )
        embed4 = discord.Embed(
            title=f"**{ball_def['name']}** Unlocked!",
            description=f"Added to your collection! {self._format_modifiers(ball_def['modifiers'])}",
            color=discord.Color.green()
        )

        await ctx.send(embed=embed1)
        await asyncio.sleep(1.5)
        await ctx.send(embed=embed2)
        await asyncio.sleep(1.5)
        await ctx.send(embed=embed3)
        await asyncio.sleep(2)

        if has_image:
            file = discord.File(image_path, filename=ball_def['image_file'])
            embed4.set_image(url=f"attachment://{ball_def['image_file']}")
            await ctx.send(embed=embed4, file=file)
        else:
            embed4.set_footer(text=f"(Art file '{ball_def['image_file']}' missing — text reveal only)")
            await ctx.send(embed=embed4)

    def _format_modifiers(self, modifiers):
        lines = []
        for key, val in modifiers.items():
            sign = "+" if val > 0 else ""
            lines.append(f"**{key.replace('_',' ').title()}:** {sign}{int((val-1)*100)}%")
        return "\n".join(lines)

    async def check_region_unlock(self, ctx, region: str, user_id: str):
        ball_id = REGION_TO_COUNTRYBALL.get(region)
        if not ball_id:
            return
        if not self.ball_manager.unlock_countryball(user_id, ball_id):
            return
        territory_cog = self._territory()
        if territory_cog:
            self.ball_manager.check_evolution(user_id, ball_id, territory_cog)
        active = self.ball_manager.get_active_managers(user_id)
        if len(active) < 3:
            self.ball_manager.activate(user_id, ball_id)
        await self.reveal_countryball(ctx, ball_id, user_id)

    @commands.hybrid_command(name='openpacks')
    @_locked
    async def open_packs(self, ctx):
        """Open packs for all completed subregions."""
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        territory_cog = self._territory()
        if not territory_cog:
            await ctx.send("❌ Territory system not available (TerritoryCog is not loaded).")
            return

        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "openpacks")
        if not ok:
            await ctx.send(msg)
            return

        owned = territory_cog._get_owned_provinces(user_id)
        if not owned:
            await ctx.send("🌍 You haven't conquered any provinces yet. Claim your first with `.expand`, complete a whole subregion, then `.openpacks`.")
            return

        from bot.commands.territory import PROVINCES
        completed_regions = []
        for subregion, provinces in PROVINCES.items():
            if provinces and all(p in owned for p in provinces):
                completed_regions.append(subregion)

        if not completed_regions:
            await ctx.send("📦 You haven't fully conquered any subregion yet. Keep expanding! Use `.packs` to see progress.")
            return

        before_count = len(self.ball_manager.get_collection(user_id))
        unlocked_any = False
        for region in completed_regions:
            ball_id = REGION_TO_COUNTRYBALL.get(region)
            if not ball_id:
                continue
            if self.ball_manager.unlock_countryball(user_id, ball_id):
                unlocked_any = True
                self.ball_manager.check_evolution(user_id, ball_id, territory_cog)
                active = self.ball_manager.get_active_managers(user_id)
                if len(active) < 3:
                    self.ball_manager.activate(user_id, ball_id)
                await self.reveal_countryball(ctx, ball_id, user_id)
                await asyncio.sleep(2)

        after_count = len(self.ball_manager.get_collection(user_id))
        if not unlocked_any:
            await ctx.send(
                "📦 You've already unlocked all countryballs for your "
                f"completed subregions ({', '.join(completed_regions)}). "
                f"Collection: {after_count} · Active managers: "
                f"{len(self._active_names(user_id))}/3 (`.packs`).")
        else:
            await ctx.send(
                f"📦 Collection: {before_count} → {after_count} · "
                f"Active managers: {len(self._active_names(user_id))}/3 "
                f"({', '.join(self._active_names(user_id)) or 'none'}).")

    @commands.hybrid_command(name='evolve')
    @_locked
    async def check_evolve(self, ctx):
        """Manually check evolution for all your countryballs."""
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        territory_cog = self._territory()
        if not territory_cog:
            await ctx.send("❌ Territory system not available (TerritoryCog is not loaded).")
            return

        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "evolve")
        if not ok:
            await ctx.send(msg)
            return

        collection = self.ball_manager.get_collection(user_id)
        if not collection:
            await ctx.send("📦 You don't have any countryballs yet. Complete a subregion (own every province in it), run `.openpacks`, then `.evolve`. Progress: `.packs`.")
            return

        evolved_any = False
        for ball in collection:
            ball_id = ball['id']
            if ball['evolution_stage'] == 'evolved':
                continue
            if self.ball_manager.check_evolution(user_id, ball_id, territory_cog):
                evolved_any = True
                ball_def = COUNTRYBALLS.get(ball_id)
                if ball_def:
                    await ctx.send(f"⭐ **{ball_def['name']}** has evolved! (Stage recorded in `.packs`; modifiers are unchanged.)")
                await asyncio.sleep(1)

        if not evolved_any:
            lines = ["🔍 No countryballs evolved yet. Conditions:"]
            for ball in collection:
                cond = COUNTRYBALLS[ball['id']]['evolution']['condition']
                stage = ball['evolution_stage']
                lines.append(
                    f"- **{ball['name']}** ({stage}): "
                    + (cond if cond else "no evolution"))
            await ctx.send("\n".join(lines))

    @commands.hybrid_command(name='packs')
    async def packs_list(self, ctx):
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "packs")
        if not ok:
            await ctx.send(msg)
            return

        collection = self.ball_manager.get_collection(user_id)
        active = self.ball_manager.get_active_managers(user_id)

        if not collection:
            # Show PROGRESS toward each subregion so the player knows what's needed
            territory_cog = self._territory()
            owned = territory_cog._get_owned_provinces(user_id) if territory_cog else []
            from bot.commands.territory import PROVINCES

            embed = discord.Embed(
                title="📦 Countryball Collection — Empty",
                description=(
                    "You have no countryballs yet.\n"
                    "Complete a subregion (own **every** province in it) and run `.openpacks`.\n\n"
                    "**Your progress toward each subregion:**"
                ),
                color=discord.Color.blue()
            )
            shown = 0
            for subregion, provinces in PROVINCES.items():
                if not provinces:
                    continue
                have = sum(1 for p in provinces if p in owned)
                total = len(provinces)
                if have > 0:
                    embed.add_field(
                        name=f"📍 {subregion} ({have}/{total})",
                        value=", ".join(f"✅ {p}" if p in owned else f"❌ {p}" for p in provinces[:8])
                              + ("..." if len(provinces) > 8 else ""),
                        inline=False
                    )
                    shown += 1
            if shown == 0:
                embed.add_field(name="No provinces yet", value="Use `.expand` to claim your first one.", inline=False)
            await ctx.send(embed=embed)
            return

        embed = discord.Embed(title="📦 Your Countryball Collection", color=discord.Color.blue())
        for ball in collection:
            status = "✅ Active" if ball['id'] in active else "🔒 Inactive"
            evo = f" ({ball['evolution_stage']})" if ball['evolution_stage'] != 'base' else ""
            embed.add_field(
                name=f"{ball['name']}{evo}",
                value=f"Rank #{ball['power_rank']} | {ball['continent']}\n{status}",
                inline=True
            )
        embed.set_footer(text=f"Total: {len(collection)} | Active managers: {len(active)}/3 | .activate <name> / .deactivate <name>")
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='activate')
    @app_commands.describe(ball_name="Name of the countryball to activate")
    @_locked
    async def activate_manager(self, ctx, *, ball_name: str = None):
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "activate")
        if not ok:
            await ctx.send(msg)
            return
        owned = self._owned_names(user_id)
        if not ball_name:
            await ctx.send(
                "🌍 Usage: `.activate <name>` (e.g. `.activate France`) "
                "— max 3 active managers.\nYou own: "
                + (", ".join(owned) if owned else
                   "nothing yet — complete a subregion, then `.openpacks`")
                + f"\nActive ({len(self._active_names(user_id))}/3): "
                + (", ".join(self._active_names(user_id)) or "none"))
            return
        ball_id, matches = self._match_ball(ball_name, list(COUNTRYBALLS))
        if len(matches) > 1:
            await ctx.send(f"⚠️ Multiple matches for `{ball_name}`: {', '.join(m[1] for m in matches)}. Please be more specific (e.g. `.activate {matches[0][1]}`).")
            return
        if not matches:
            close = difflib.get_close_matches(
                ball_name, [d['name'] for d in COUNTRYBALLS.values()],
                n=1, cutoff=0.4)
            hint = f" Did you mean `{close[0]}`?" if close else ""
            await ctx.send(f"❌ No countryball named `{ball_name}`.{hint} Valid: " + ", ".join(d['name'] for d in COUNTRYBALLS.values()) + ".")
            return
        name = COUNTRYBALLS[ball_id]['name']
        active_before = self._active_names(user_id)
        if name not in owned:
            await ctx.send(f"❌ You don't own **{name}** yet. You own: " + (", ".join(owned) or "nothing — complete a subregion, then `.openpacks`") + ".")
            return
        if name in active_before:
            await ctx.send(f"❌ **{name}** is already an active manager ({len(active_before)}/3: {', '.join(active_before)}).")
            return
        if len(active_before) >= 3:
            await ctx.send(f"❌ Manager limit reached (3/3: {', '.join(active_before)}). Deactivate one first with `.deactivate <name>`.")
            return
        if self.ball_manager.activate(user_id, ball_id):
            active_after = self._active_names(user_id)
            await ctx.send(
                f"✅ **{name}** is now an active manager!\n"
                f"👥 Active managers: {len(active_before)}/3 → "
                f"{len(active_after)}/3 ({', '.join(active_after)})")
            syn_bonuses = self.ball_manager.get_synergy_bonuses(user_id)
            if syn_bonuses:
                bonus_str = ", ".join([f"{k}: +{int(v*100)}%" for k, v in syn_bonuses.items()])
                await ctx.send(f"⚡ **Synergy activated!** {bonus_str}")
        else:
            await ctx.send(f"❌ Could not activate **{name}**. Try again, or check `.packs`.")

    @commands.hybrid_command(name='deactivate')
    @app_commands.describe(ball_name="Name of the countryball to deactivate")
    @_locked
    async def deactivate_manager(self, ctx, *, ball_name: str = None):
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "deactivate")
        if not ok:
            await ctx.send(msg)
            return
        active = self.ball_manager.get_active_managers(user_id)
        active_names = self._active_names(user_id)
        if not ball_name:
            await ctx.send(
                "🌍 Usage: `.deactivate <name>` (e.g. `.deactivate France`).\n"
                f"Active ({len(active_names)}/3): "
                + (", ".join(active_names) or "none"))
            return
        if not active:
            await ctx.send("❌ You have no active managers. Activate one with `.activate <name>` (see `.packs`).")
            return
        match, matches = self._match_ball(ball_name, active)
        if len(matches) > 1:
            await ctx.send(f"⚠️ Multiple active matches for `{ball_name}`: {', '.join(m[1] for m in matches)}. Please be more specific.")
            return
        if not match:
            close = difflib.get_close_matches(
                ball_name, active_names, n=1, cutoff=0.4)
            hint = f" Did you mean `{close[0]}`?" if close else ""
            await ctx.send(f"❌ No active countryball matches `{ball_name}`.{hint} Active: {', '.join(active_names)}.")
            return
        if self.ball_manager.deactivate(user_id, match):
            after = self._active_names(user_id)
            await ctx.send(
                f"✅ Deactivated **{COUNTRYBALLS[match]['name']}**.\n"
                f"👥 Active managers: {len(active_names)}/3 → "
                f"{len(after)}/3 ({', '.join(after) or 'none'})")
        else:
            await ctx.send(f"❌ Deactivation of **{COUNTRYBALLS[match]['name']}** failed. Try again, or check `.packs`.")

    @commands.hybrid_command(name='synergies')
    async def show_synergies(self, ctx):
        user_id = str(ctx.author.id)
        if not await self._require_civ(ctx, user_id):
            return
        ok, msg = await asyncio.to_thread(self._check_cooldown, ctx, "synergies")
        if not ok:
            await ctx.send(msg)
            return
        active = self.ball_manager.get_active_managers(user_id)
        bonuses = self.ball_manager.get_synergy_bonuses(user_id)
        embed = discord.Embed(
            title="⚡ Countryball Synergies",
            description=("Activate at least 2 managers from the same "
                         "faction (`.activate <name>`, max 3) to gain "
                         "its bonuses."),
            color=discord.Color.gold())
        for group, synergy in SYNERGIES.items():
            members = synergy['members']
            have = [COUNTRYBALLS[b]['name'] for b in members if b in active]
            status = "✅ ACTIVE" if len(have) >= 2 else f"{len(have)}/2 needed"
            bonus_str = ", ".join(
                f"{k.replace('_', ' ')} +{int(v * 100)}%"
                for k, v in synergy['bonuses'].items())
            embed.add_field(
                name=f"{synergy['name']} — {status}",
                value=("Members: " + ", ".join(
                    COUNTRYBALLS[b]['name'] for b in members)
                    + f"\nActive: {', '.join(have) or 'none'}"
                    + f"\nBonuses: {bonus_str}"),
                inline=False)
        if bonuses:
            embed.add_field(
                name="⚡ Current synergy bonuses",
                value=", ".join(f"{k.replace('_', ' ')} +{int(v * 100)}%"
                                for k, v in bonuses.items()),
                inline=False)
        await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(CountryballCog(bot))
