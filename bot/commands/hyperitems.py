import random
import asyncio
import discord as guilded
from discord.ext import commands
from discord import app_commands
import logging
from bot.utils import format_number, create_embed
from bot.views import ConfirmView

logger = logging.getLogger(__name__)


class HyperItemCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager

    def _has_hyperitem(self, user_id: str, item_name: str) -> bool:
        civ = self.civ_manager.get_civilization(user_id)
        if not civ:
            return False
        return item_name in civ.get('hyper_items', [])

    def _is_allied(self, user_id: str, target_id: str) -> bool:
        """True if the two users share an alliance."""
        try:
            for doc in self.db.client.collection("alliances").where("members", "array_contains", user_id).stream():
                if target_id in doc.to_dict().get("members", []):
                    return True
        except Exception as e:
            logger.error(f"_is_allied error: {e}")
        return False

    def _tech_mult(self, civ: dict) -> float:
        """Power-curve scaling helper: 1x at tech 1, ~3x at tech 10."""
        tech = civ['military']['tech_level']
        return 1 + (tech * 0.20)

    def _pop_mult(self, civ: dict) -> float:
        """Population scaling: 1x at 1000 citizens, grows with pop."""
        return 1 + (civ['population']['citizens'] / 5000)

    async def _block_with_shield(self, ctx, target_id: str, target_civ, attacker_civ, attack_type: str):
        (await self.bot.aciv.use_hyper_item(target_id, "Anti-Nuke Shield"))
        embed = create_embed(
            "🛡️ Attack Completely Blocked!",
            f"**{target_civ['name']}**'s Anti-Nuke Shield nullified the {attack_type} from **{attacker_civ['name']}**!",
            guilded.Color.blue()
        )
        embed.add_field(name="Result", value="Zero damage taken. Shield consumed on activation.", inline=False)
        await ctx.send(embed=embed)
        try:
            target_user = await self.bot.fetch_user(int(target_id))
            await target_user.send(f"🛡️ **Shield Popped Off!** Your Anti-Nuke Shield blocked that {attack_type} from {attacker_civ['name']}.")
        except Exception:
            pass

    async def _reflect_with_mirror(self, ctx, target_id: str, target_civ, attacker_civ, attack_type: str):
        (await self.bot.aciv.use_hyper_item(target_id, "Mirror"))
        embed = create_embed(
            "🪞 ATTACK REFLECTED!",
            f"**{target_civ['name']}**'s Mirror reflected the {attack_type} back at **{attacker_civ['name']}**!",
            guilded.Color.purple()
        )
        embed.add_field(name="Result", value="Attack completely reflected back to the attacker! Mirror consumed.", inline=False)
        await ctx.send(embed=embed)
        try:
            target_user = await self.bot.fetch_user(int(target_id))
            await target_user.send(f"🪞 **Attack Reflected!** Your Mirror reflected the {attack_type} back at {attacker_civ['name']}!")
        except Exception:
            pass
        try:
            attacker_user = await self.bot.fetch_user(int(attacker_civ['user_id']))
            await attacker_user.send(f"🪞 **ATTACK REFLECTED!** Your {attack_type} was reflected back at you by {target_civ['name']}'s Mirror!")
        except Exception:
            pass

    async def _announce_global_attack(self, ctx, attacker_name: str, target_name: str, attack_type: str):
        embed = create_embed(
            f"🌍 GLOBAL ALERT: {attack_type.upper()}",
            f"**{attacker_name}** has launched a {attack_type} against **{target_name}**!",
            guilded.Color.red()
        )
        embed.add_field(name="⚠️ World Event", value="This attack affects the global balance of power!", inline=False)
        await ctx.send(embed=embed)

    # ---- shared guards (union treatment) ----
    # Order everywhere: usage -> own civ (.start) -> item owned
    # (.blackmarket) -> self/union-partner/target-has-civ -> specific
    # guards -> confirmation -> ONLY THEN consume the item. Nothing
    # is consumed on a validation failure or a cancelled confirm;
    # once launched, the item is spent even if a Mirror/Shield stops
    # the attack (that is what the defense is for).

    async def _own_civ(self, ctx):
        civ = await self.bot.aciv.get_civilization(str(ctx.author.id))
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>` to found one.")
        return civ

    async def _require_item(self, ctx, civ, item):
        if item in (civ.get('hyper_items') or []):
            return True
        await ctx.send(
            f"❌ You don't have a **{item}** HyperItem. Get HyperItems "
            "from `.blackmarket` (random roll) and check what you own "
            "with `.inventory`. Nothing was consumed.")
        return False

    async def _target_civ(self, ctx, civ, target, verb):
        """Resolve + guard a target. Returns target civ or None."""
        user_id = str(ctx.author.id)
        from bot import bot_reactions as _br
        resolved = await asyncio.to_thread(
            _br.resolve_target_arg, self.db, target)
        if resolved is None:
            await ctx.send(
                "❌ No civilization by that name — check `.bots` / "
                "`.leaderboard`. Item not consumed.")
            return None
        target = resolved
        target_id = str(target.id)
        if target_id == user_id:
            await ctx.send(f"❌ You cannot {verb} yourself!")
            return None
        members = [str(m) for m in
                   ((civ.get('union') or {}).get('members') or [])]
        if len(members) >= 2 and target_id in members:
            await ctx.send(
                "❌ That's your union partner — you share one nation, "
                "so this would hit yourself. `.leave` the union first "
                "if you really mean it.")
            return None
        target_civ = await self.bot.aciv.get_civilization(target_id)
        if target_civ is not None:
            target_civ = dict(target_civ, user_id=target_id)
        if not target_civ:
            await ctx.send(
                f"❌ {getattr(target, 'mention', 'That user')} doesn't "
                "have a civilization yet — nothing to hit, and your "
                "item was not consumed.")
            return None
        return target_civ

    async def _confirm(self, ctx, title, description, label):
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label=label, cancel_label="Cancel")
        embed = create_embed(title, description, guilded.Color.red())
        embed.set_footer(text="Your item is only consumed if you confirm.")
        view.message = await ctx.send(embed=embed, view=view)
        await view.wait()
        if not view.confirmed:
            await ctx.send("🛑 Cancelled — nothing happened and your "
                           "item was not consumed.")
            return False
        return True

    async def _consume(self, ctx, user_id, item):
        if await self.bot.aciv.use_hyper_item(user_id, item):
            return True
        await ctx.send(f"❌ Couldn't consume your **{item}** (already "
                       "used?). Nothing happened.")
        return False

    def _invalidate(self, user_id):
        self.civ_manager._invalidate_civ(str(user_id))
        if hasattr(self.db, "invalidate_bulk_cache"):
            self.db.invalidate_bulk_cache("civilizations")

    async def _bot_react(self, ctx, target_civ, kind):
        from bot import bot_countries as _bc
        from bot import bot_reactions as _br
        if not _bc.is_bot(target_civ):
            return
        warning = await asyncio.to_thread(
            _br.provoke, self.db, str(target_civ.get("user_id")),
            target_civ, str(ctx.author.id), kind)
        if warning:
            await ctx.send(warning)

    def _check_defenses(self, target_id: str, attack_type: str):
        if self._has_hyperitem(target_id, "Mirror"):
            return "mirror"
        elif self._has_hyperitem(target_id, "Anti-Nuke Shield"):
            return "shield"
        return None

    # =================================================================
    # LAST STAND
    # =================================================================
    @commands.hybrid_command(name='laststand')
    async def last_stand(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Last Stand"):
            return
        if civ['resources']['gold'] >= 500:
            await ctx.send(
                f"❌ **Last Stand** only works under 500 gold — you have "
                f"🪙 {format_number(civ['resources']['gold'])}. "
                "Item not consumed.")
            return
        if not await self._consume(ctx, user_id, "Last Stand"):
            return
        poverty_factor = max(0.1, (500 - civ['resources']['gold']) / 500)
        military_boost_multiplier = 3.0 + (poverty_factor * 7.0)
        soldiers_boost = int(civ['military']['soldiers'] * military_boost_multiplier)
        spies_boost = int(civ['military']['spies'] * military_boost_multiplier)
        tech_boost = random.randint(3, 8)
        (await self.bot.aciv.update_military(user_id, {
            "soldiers": soldiers_boost,
            "spies": spies_boost,
            "tech_level": tech_boost
        }))
        (await self.bot.aciv.update_population(user_id, {"happiness": 40}))
        embed = create_embed(
            "💥 LAST STAND ACTIVATED!",
            f"**{civ['name']}** makes a desperate final stand with nothing left to lose!",
            guilded.Color.dark_red()
        )
        embed.add_field(name="Desperation Bonus",
                        value=f"Poverty: {poverty_factor:.1f}x → Total Boost: {military_boost_multiplier:.1f}x",
                        inline=False)
        embed.add_field(name="Reinforcements",
                        value=(f"⚔️ {format_number(civ['military']['soldiers'])} → "
                               f"{format_number(civ['military']['soldiers'] + soldiers_boost)} soldiers\n"
                               f"🕵️ {format_number(civ['military']['spies'])} → "
                               f"{format_number(civ['military']['spies'] + spies_boost)} spies\n"
                               f"🔬 Tech {civ['military']['tech_level']} → "
                               f"{min(10, civ['military']['tech_level'] + tech_boost)}"),
                        inline=True)
        embed.add_field(name="Morale Surge", value="😊 +40 Happiness", inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # SACRIFICE
    # =================================================================
    @commands.hybrid_command(name='sacrifice')
    @app_commands.describe(target="Target civilization leader")
    async def mutual_destruction(self, ctx, *, target: str = None):
        if not target:
            await ctx.send("💀 **MUTUAL DESTRUCTION**\nUsage: `.sacrifice @user` "
                           "(e.g. `.sacrifice @rival`)\nRequires: Sacrifice HyperItem\n"
                           "⚠️ DESTROYS BOTH CIVILIZATIONS — typed confirmation required.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Sacrifice"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "sacrifice with")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))

        def check(m):
            return m.author.id == ctx.author.id and m.channel.id == ctx.channel.id

        embed = create_embed(
            "💀 FINAL WARNING: MUTUAL DESTRUCTION",
            f"**This will COMPLETELY DESTROY both {civ['name']} and {target_civ['name']}!**",
            guilded.Color.dark_red()
        )
        embed.add_field(
            name="What is lost",
            value=(f"**{civ['name']}** (you): 🪙 {format_number(civ['resources']['gold'])}, "
                   f"⚔️ {format_number(civ['military']['soldiers'])}, "
                   f"{len(civ.get('owned_territories') or [])} territories\n"
                   f"**{target_civ['name']}**: 🪙 {format_number(target_civ['resources']['gold'])}, "
                   f"⚔️ {format_number(target_civ['military']['soldiers'])}, "
                   f"{len(target_civ.get('owned_territories') or [])} territories\n"
                   "A Mirror on the target reflects this onto you alone. "
                   "Your Sacrifice item is consumed once you confirm."),
            inline=False)
        embed.add_field(name="CONFIRMATION", value="Type `confirm` in the next 30 seconds. Anything else cancels.", inline=False)
        await ctx.send(embed=embed)
        try:
            reply = await self.bot.wait_for('message', timeout=30.0, check=check)
        except asyncio.TimeoutError:
            await ctx.send("❌ Mutual destruction cancelled. Item not consumed.")
            return
        if (reply.content or "").strip().lower() != 'confirm':
            await ctx.send("🛑 Mutual destruction cancelled. Item not consumed.")
            return
        if not await self._consume(ctx, user_id, "Sacrifice"):
            return
        defense = (await asyncio.to_thread(self._check_defenses, target_id, "sacrifice"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "mutual destruction sacrifice")
            try:
                if (await self.bot.adb.delete_civilization(user_id)):
                    await ctx.send("💀 **SACRIFICE REFLECTED!** You were destroyed by your own reflected sacrifice!")
                    try:
                        attacker_user = await self.bot.fetch_user(int(user_id))
                        await attacker_user.send("💀 **SACRIFICE REFLECTED!** Your mutual destruction attempt was reflected back at you!")
                    except Exception:
                        pass
                else:
                    await ctx.send("❌ Failed to delete your civilization after reflection.")
            except Exception as e:
                logger.error(f"Error in reflected sacrifice: {e}")
            return

        try:
            success1 = (await self.bot.adb.delete_civilization(user_id))
            success2 = (await self.bot.adb.delete_civilization(target_id))
            if not success1 or not success2:
                await ctx.send("❌ Failed to delete one or both civilizations.")
                return
            await self._announce_global_attack(ctx, civ['name'], target_civ['name'], "Mutual Destruction Sacrifice")
            embed = create_embed(
                "💀 MUTUAL DESTRUCTION COMPLETE",
                f"**{civ['name']}** and **{target_civ['name']}** have been annihilated!",
                guilded.Color.dark_red()
            )
            await ctx.send(embed=embed)
            try:
                target_user = await self.bot.fetch_user(int(target_id))
                await target_user.send(f"💀 **MUTUAL DESTRUCTION!** Your civilization was destroyed in a mutual sacrifice with {civ['name']}!")
            except Exception:
                pass
            try:
                user = await self.bot.fetch_user(int(user_id))
                await user.send(f"💀 **SACRIFICE COMPLETE!** You destroyed both yourself and {target_civ['name']}.")
            except Exception:
                pass
            (await self.bot.adb.log_event(user_id, "mutual_destruction", "Mutual Destruction", f"Destroyed both {civ['name']} and {target_civ['name']}"))
        except Exception as e:
            logger.error(f"Error in mutual destruction: {e}")
            await ctx.send("❌ Failed to execute mutual destruction.")

    # =================================================================
    # MIRROR
    # =================================================================
    @commands.hybrid_command(name='mirror')
    async def mirror_status(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Mirror"):
            return
        count = (civ.get('hyper_items') or []).count("Mirror")
        embed = create_embed(
            "🪞 Ultimate Mirror of Reflection",
            f"**{civ['name']}** is protected by the all-reflecting Mirror!",
            guilded.Color.purple()
        )
        embed.add_field(name="Mirror Status", value=f"✅ **ACTIVE** ({count} owned) - Will reflect the next ANY attack. Checking status does not consume it.", inline=False)
        embed.add_field(name="God-Tier Reflection",
                        value="• Reflects nukes, obliteration, missiles, assassinations\n"
                              "• Reflects propaganda, spy ops, sacrifice\n"
                              "• Consumed after one reflection",
                        inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # NUKE
    # =================================================================
    @commands.hybrid_command(name='nuke')
    @app_commands.describe(target="Target civilization leader")
    async def nuclear_strike(self, ctx, *, target: str = None):
        if not target:
            await ctx.send("☢️ **Nuclear Strike**\nUsage: `.nuke @user` (e.g. `.nuke @rival`)\n"
                           "Requires: Nuclear Warhead HyperItem. Devastates 40-70% of "
                           "their citizens and 60-90% of their soldiers.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Nuclear Warhead"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "nuke")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        if not await self._confirm(
                ctx, "☢️ Confirm nuclear strike",
                f"**{civ['name']}** → **{target_civ['name']}** "
                f"(👤 {format_number(target_civ['population']['citizens'])}, "
                f"⚔️ {format_number(target_civ['military']['soldiers'])}, "
                f"🪙 {format_number(target_civ['resources']['gold'])}).\n"
                "Expected: 40-70% citizens, 60-90% soldiers, 30-80% of "
                "resources and 20-40% land destroyed, happiness -50.\n"
                "⚠️ A Mirror reflects this onto you; an Anti-Nuke Shield "
                "blocks it. Either way the warhead is spent once launched.",
                "Launch nuke"):
            return
        if not await self._consume(ctx, user_id, "Nuclear Warhead"):
            return
        defense = (await asyncio.to_thread(self._check_defenses, target_id, "nuclear strike"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "nuclear strike")
            population_loss = int(civ['population']['citizens'] * random.uniform(0.4, 0.7))
            military_loss = int(civ['military']['soldiers'] * random.uniform(0.6, 0.9))
            resource_destruction = {
                "gold": int(civ['resources']['gold'] * random.uniform(0.3, 0.6)),
                "food": int(civ['resources']['food'] * random.uniform(0.5, 0.8)),
                "wood": int(civ['resources']['wood'] * random.uniform(0.4, 0.7)),
                "stone": int(civ['resources']['stone'] * random.uniform(0.4, 0.7))
            }
            territory_loss = int(civ['territory']['land_size'] * random.uniform(0.2, 0.4))
            (await self.bot.aciv.update_population(user_id, {"citizens": -population_loss, "happiness": -50, "hunger": 30}))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -military_loss, "spies": -int(civ['military']['spies'] * 0.5)}))
            (await self.bot.aciv.update_resources(user_id, {r: -a for r, a in resource_destruction.items()}))
            (await self.bot.aciv.update_territory(user_id, {"land_size": -territory_loss}))
            await ctx.send("💥 **NUCLEAR STRIKE REFLECTED!** Your own nuke was reflected back at you!")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "nuclear strike")
            return

        population_loss = int(target_civ['population']['citizens'] * random.uniform(0.4, 0.7))
        military_loss = int(target_civ['military']['soldiers'] * random.uniform(0.6, 0.9))
        resource_destruction = {
            "gold": int(target_civ['resources']['gold'] * random.uniform(0.3, 0.6)),
            "food": int(target_civ['resources']['food'] * random.uniform(0.5, 0.8)),
            "wood": int(target_civ['resources']['wood'] * random.uniform(0.4, 0.7)),
            "stone": int(target_civ['resources']['stone'] * random.uniform(0.4, 0.7))
        }
        territory_loss = int(target_civ['territory']['land_size'] * random.uniform(0.2, 0.4))
        (await self.bot.aciv.update_population(target_id, {"citizens": -population_loss, "happiness": -50, "hunger": 30}))
        (await self.bot.aciv.update_military(target_id, {"soldiers": -military_loss, "spies": -int(target_civ['military']['spies'] * 0.5)}))
        (await self.bot.aciv.update_resources(target_id, {r: -a for r, a in resource_destruction.items()}))
        (await self.bot.aciv.update_territory(target_id, {"land_size": -territory_loss}))
        await self._announce_global_attack(ctx, civ['name'], target_civ['name'], "Nuclear Strike")
        embed = create_embed("☢️ NUCLEAR DEVASTATION",
                             f"**{civ['name']}** has nuked **{target_civ['name']}**!",
                             guilded.Color.red())
        damage_text = f"💀 Population: {format_number(population_loss)}\n⚔️ Soldiers: {format_number(military_loss)}\n🏞️ Territory: {format_number(territory_loss)} km²"
        embed.add_field(name="Casualties", value=damage_text, inline=True)
        destruction_text = "\n".join([f"{'🪙' if r == 'gold' else '🌾' if r == 'food' else '🪨' if r == 'stone' else '🪵'} {format_number(a)} {r.capitalize()}" for r, a in resource_destruction.items() if a > 0])
        embed.add_field(name="Resources Destroyed", value=destruction_text, inline=True)
        embed.add_field(name="☢️ Fallout", value="Massive happiness loss, increased hunger", inline=False)
        await ctx.send(embed=embed)
        await self._bot_react(ctx, target_civ, "nuke")
        (await self.bot.adb.log_event(user_id, "nuclear_attack", "Nuclear Strike", f"Nuked {target_civ['name']}"))
        (await self.bot.adb.log_event(target_id, "nuclear_victim", "Nuclear Attack Victim", f"Devastated by {civ['name']}"))

    # =================================================================
    # OBLITERATE — REWORKED
    # =================================================================
    @commands.hybrid_command(name='obliterate')
    @app_commands.describe(target="Target civilization leader")
    async def obliterate_civilization(self, ctx, *, target: str = None):
        """
        HyperLaser obliteration.

        - If target already has ANY stat at 0 -> instant kill.
        - Otherwise -> randomly zero one of their stats (gold/food/wood/stone/soldiers/citizens)
          OR set happiness to -100 (instant civil war).
        - 30% chance the laser BACKFIRES: your own civilization is obliterated instead.
        """
        if not target:
            await ctx.send("💥 **Total Obliteration**\nUsage: `.obliterate @user` (e.g. `.obliterate @rival`)\n"
                           "Requires: HyperLaser. A weakened target (any stat at 0) is "
                           "destroyed outright; otherwise a random stat is zeroed "
                           "with a ⚠️ 30% backfire chance that destroys YOU.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "HyperLaser"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "obliterate")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        if not await self._confirm(
                ctx, "💥 Confirm HyperLaser obliteration",
                f"**{civ['name']}** → **{target_civ['name']}**.\n"
                "If they already have a stat at 0, their civilization is "
                "deleted. Otherwise one random stat (gold/food/wood/stone/"
                "soldiers/citizens) is set to 0 or happiness to -100 "
                "(civil war) — with a **30% chance the laser backfires "
                "and deletes YOUR civilization instead**.\n"
                "⚠️ A Mirror reflects this onto you; a Shield blocks it. "
                "Either way the HyperLaser is spent once fired.",
                "Fire HyperLaser"):
            return
        if not await self._consume(ctx, user_id, "HyperLaser"):
            return

        # ---- Defense checks ----
        defense = (await asyncio.to_thread(self._check_defenses, target_id, "HyperLaser obliteration"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "HyperLaser obliteration")
            try:
                if (await self.bot.adb.delete_civilization(user_id)):
                    await ctx.send("💥 **OBLITERATION REFLECTED!** You were destroyed by your own reflected HyperLaser!")
                    try:
                        u = await self.bot.fetch_user(int(user_id))
                        await u.send("💥 **OBLITERATION REFLECTED!** Your HyperLaser was reflected back at you!")
                    except Exception:
                        pass
            except Exception as e:
                logger.error(f"Error in reflected obliteration: {e}")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "HyperLaser obliteration")
            return

        # ---- Check if target has any stat at 0 (easy kill) ----
        target_stats = {
            "gold": target_civ['resources']['gold'],
            "stone": target_civ['resources']['stone'],
            "food": target_civ['resources']['food'],
            "wood": target_civ['resources']['wood'],
            "soldiers": target_civ['military']['soldiers'],
            "citizens": target_civ['population']['citizens']
        }
        has_zero = any(v <= 0 for v in target_stats.values())

        # ---- 30% backfire (only for the "forced" version) ----
        if not has_zero and random.random() < 0.30:
            # BACKFIRE! The HyperLaser overloads and destroys the wielder.
            try:
                if (await self.bot.adb.delete_civilization(user_id)):
                    await self._announce_global_attack(ctx, civ['name'], civ['name'], "HyperLaser Backfire")
                    embed = create_embed(
                        "💥 HYPERLASER BACKFIRE!",
                        f"**{civ['name']}**'s HyperLaser exploded in their own face! "
                        f"The forced obliteration of **{target_civ['name']}** catastrophically backfired.",
                        guilded.Color.dark_red()
                    )
                    embed.add_field(name="☠️ Attacker Destroyed", value=f"**{civ['name']}** has been erased from existence.", inline=False)
                    embed.add_field(name="🏳️ Target Survives", value=f"**{target_civ['name']}** sustained no damage.", inline=False)
                    await ctx.send(embed=embed)
                    try:
                        u = await self.bot.fetch_user(int(user_id))
                        await u.send(f"💥 **HYPERLASER BACKFIRE!** Your forced obliteration of {target_civ['name']} backfired. Your civilization has been destroyed.")
                    except Exception:
                        pass
                    try:
                        t = await self.bot.fetch_user(int(target_id))
                        await t.send(f"🏳️ **You survived!** {civ['name']}'s HyperLaser backfired and destroyed them instead.")
                    except Exception:
                        pass
                    (await self.bot.adb.log_event(user_id, "obliteration_backfire", "HyperLaser Backfire", f"Backfired against {target_civ['name']} — wielder destroyed"))
                else:
                    await ctx.send("❌ Backfire occurred but failed to delete your civilization. Contact admin.")
            except Exception as e:
                logger.error(f"Error in backfire: {e}")
                await ctx.send("❌ Error processing backfire.")
            return

        # ---- EASY KILL PATH ----
        if has_zero:
            try:
                if not (await self.bot.adb.delete_civilization(target_id)):
                    await ctx.send("❌ Failed to obliterate civilization.")
                    return
                await self._announce_global_attack(ctx, civ['name'], target_civ['name'], "HyperLaser Obliteration")
                embed = create_embed(
                    "💥 CIVILIZATION OBLITERATED",
                    f"**{target_civ['name']}** has been erased by **{civ['name']}**'s HyperLaser!",
                    guilded.Color.dark_red()
                )
                embed.add_field(name="💀 Total Annihilation",
                                value="• The target was already weakened (a stat at 0)\n• HyperLaser consumed",
                                inline=False)
                await ctx.send(embed=embed)
                try:
                    t = await self.bot.fetch_user(int(target_id))
                    await t.send(f"💥 **CIVILIZATION OBLITERATED!** Your civilization was destroyed by {civ['name']}'s HyperLaser! Use `.start <name>` to begin anew.")
                except Exception:
                    pass
                (await self.bot.adb.log_event(user_id, "obliteration", "Civilization Obliterated", f"Destroyed {target_civ['name']} (weakness kill)"))
            except Exception as e:
                logger.error(f"Error obliterating: {e}")
                await ctx.send("❌ Failed to obliterate civilization.")
            return

        # ---- FORCED RESET PATH (target has no zero stats, survived backfire) ----
        reset_choice = random.choice(["gold", "food", "wood", "stone", "soldiers", "citizens", "happiness"])

        if reset_choice == "happiness":
            # Force happiness to -100 → instant civil war on next check
            current_h = target_civ['population']['happiness']
            (await self.bot.aciv.update_population(target_id, {"happiness": -100 - current_h}))
            # Immediately trigger the civil war
            try:
                (await self.bot.aciv.trigger_civil_war(target_id))
            except Exception as e:
                logger.error(f"Failed to auto-trigger civil war after obliterate: {e}")

            embed = create_embed(
                "💥 HYPERLASER STRIKE!",
                f"**{civ['name']}** fired the HyperLaser at **{target_civ['name']}** — the beam struck the population's morale!",
                guilded.Color.dark_red()
            )
            embed.add_field(name="😡 Happiness → -100", value="The nation has spiraled into chaos. **A civil war has erupted!**", inline=False)
            embed.add_field(name="⚔️ Effect", value="The target's territories are now split between loyalists and rebels.", inline=False)
        else:
            # Zero out the chosen resource/unit stat
            if reset_choice in ("gold", "food", "wood", "stone"):
                current = target_civ['resources'][reset_choice]
                (await self.bot.aciv.update_resources(target_id, {reset_choice: -current}))
                display = f"{'🪙' if reset_choice == 'gold' else '🌾' if reset_choice == 'food' else '🪨' if reset_choice == 'stone' else '🪵'} {reset_choice.capitalize()}"
            elif reset_choice == "soldiers":
                current = target_civ['military']['soldiers']
                (await self.bot.aciv.update_military(target_id, {"soldiers": -current}))
                display = f"⚔️ Soldiers"
            else:  # citizens
                current = target_civ['population']['citizens']
                (await self.bot.aciv.update_population(target_id, {"citizens": -current}))
                display = f"👥 Citizens"

            embed = create_embed(
                "💥 HYPERLASER STRIKE!",
                f"**{civ['name']}** fired the HyperLaser at **{target_civ['name']}** — a forced disarmament strike!",
                guilded.Color.dark_red()
            )
            embed.add_field(name=f"🎯 {display} set to 0", value=f"Was **{format_number(current)}**", inline=False)
            embed.add_field(name="⚠️ Vulnerability", value="The target now has a stat at 0. **Next obliterate is an easy kill.**", inline=False)

        await ctx.send(embed=embed)
        try:
            t = await self.bot.fetch_user(int(target_id))
            await t.send(f"💥 **HYPERLASER STRIKE!** {civ['name']} fired a HyperLaser at you! Check `.status` immediately.")
        except Exception:
            pass
        (await self.bot.adb.log_event(user_id, "obliteration_forced", "HyperLaser Forced Reset", f"Reset {reset_choice} on {target_civ['name']}"))

    # =================================================================
    # SHIELD
    # =================================================================
    @commands.hybrid_command(name='shield')
    async def activate_shield(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Anti-Nuke Shield"):
            return
        count = (civ.get('hyper_items') or []).count("Anti-Nuke Shield")
        embed = create_embed("🛡️ Ultimate Anti-Nuke Shield",
                             f"**{civ['name']}** is locked down with the Anti-Nuke Shield!",
                             guilded.Color.blue())
        embed.add_field(name="Shield Status", value=f"✅ **ACTIVE** ({count} owned) - Auto-blocks the next ANY attack. Checking status does not consume it.", inline=False)
        embed.add_field(name="God-Tier Protection",
                        value="• Blocks nukes, obliteration, missiles, assassinations, propaganda, spy ops\n• Consumed after one block",
                        inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # LUCKY STRIKE
    # =================================================================
    @commands.hybrid_command(name='luckystrike')
    async def lucky_strike(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        bonuses = dict(civ.get('bonuses') or {})
        if bonuses.get('next_action_critical'):
            await ctx.send("🍀 A Lucky Charm crit is already pending for "
                           "your next action — no need to spend another. "
                           "Item not consumed.")
            return
        if not await self._require_item(ctx, civ, "Lucky Charm"):
            return
        if not await self._consume(ctx, user_id, "Lucky Charm"):
            return
        bonuses['next_action_critical'] = True
        (await self.bot.adb.update_civilization(user_id, {"bonuses": bonuses}))
        self._invalidate(user_id)
        embed = create_embed("🍀 Lucky Charm Activated!",
                             f"**{civ['name']}** radiates with mystical fortune!",
                             guilded.Color.gold())
        embed.add_field(name="Effect", value="Your next combat action, resource gathering, or diplomacy attempt will have guaranteed critical success!", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # PROPAGANDA
    # =================================================================
    @commands.hybrid_command(name='propaganda')
    @app_commands.describe(target="Target civilization leader")
    async def propaganda_campaign(self, ctx, *, target: str = None):
        if not target:
            await ctx.send("📢 **Propaganda Campaign**\nUsage: `.propaganda @user` "
                           "(e.g. `.propaganda @rival`)\nRequires: Propaganda Kit. "
                           "Steals 15-35% of their soldiers.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Propaganda Kit"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "run propaganda on")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        if target_civ['military']['soldiers'] <= 0:
            await ctx.send(f"❌ **{target_civ['name']}** has no soldiers to "
                           "sway. Item not consumed.")
            return
        # Per-target cooldown: no farming the same nation daily.
        from bot.utils import parse_iso_utc, utcnow
        _cd = ((civ.get('propaganda_cooldowns') or {})
               .get(target_id))
        _until = parse_iso_utc(_cd or "")
        if _until and _until > utcnow():
            await ctx.send(
                f"⌛ **{target_civ['name']}** is inoculated against "
                f"your propaganda for "
                f"{(_until - utcnow()).total_seconds() / 3600:.1f}h "
                f"more. Item not consumed.")
            return
        low = max(1, int(target_civ['military']['soldiers'] * 0.15))
        high = max(low, int(target_civ['military']['soldiers'] * 0.35))
        if not await self._confirm(
                ctx, "📢 Confirm propaganda campaign",
                f"**{civ['name']}** → **{target_civ['name']}** "
                f"(⚔️ {format_number(target_civ['military']['soldiers'])} soldiers).\n"
                f"Expected defectors: **{format_number(low)}-{format_number(high)}** "
                "soldiers (ideology may shift this).\n"
                "⚠️ Mirror reflects it onto your own army; Shield blocks "
                "it. Either way the kit is spent once launched.",
                "Launch propaganda"):
            return
        if not await self._consume(ctx, user_id, "Propaganda Kit"):
            return

        defense = (await asyncio.to_thread(self._check_defenses, target_id, "propaganda campaign"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "propaganda campaign")
            soldiers_stolen = max(1, int(civ['military']['soldiers'] * random.uniform(0.15, 0.35)))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -soldiers_stolen}))
            await ctx.send(f"📢 **PROPAGANDA REFLECTED!** Your own propaganda turned {soldiers_stolen} of your soldiers against you!")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "propaganda campaign")
            return

        from bot import bot_countries as _bc
        from bot import bot_reactions as _br
        from datetime import timedelta as _td
        from bot.utils import iso_utc as _iso, utcnow as _now
        _cds = dict(civ.get('propaganda_cooldowns') or {})
        _cds[target_id] = _iso(_now() + _td(hours=12))
        await self.bot.adb.update_civilization(
            user_id, {"propaganda_cooldowns": _cds})
        if _bc.is_bot(target_civ):
            _backfire = {"easy": 0.10, "medium": 0.20,
                         "hard": 0.35}[_bc.tier_of(target_civ)]
            if random.random() < _backfire:
                _lost = max(1, int(civ['military']['soldiers']
                                   * random.uniform(0.05, 0.15)))
                await self.bot.aciv.update_military(
                    user_id, {"soldiers": -_lost})
                await self.bot.aciv.update_military(
                    target_id, {"soldiers": _lost})
                await ctx.send(
                    f"📢 **PROPAGANDA BACKFIRED!** "
                    f"**{target_civ['name']}**'s counter-propaganda "
                    f"turned {_lost} of YOUR soldiers. "
                    f"({_backfire:.0%} backfire vs "
                    f"{_bc.tier_of(target_civ).upper()} bots)")
                await self._bot_react(ctx, target_civ, "propaganda")
                return
        target_soldiers = target_civ['military']['soldiers']
        soldiers_stolen = max(1, int(target_soldiers * random.uniform(0.15, 0.35)
                                     * _br.farm_factor(
                                         target_civ, user_id,
                                         "propaganda")))
        propaganda_modifier = (await self.bot.aciv.get_ideology_modifier(user_id, "propaganda_success"))
        # Cap at what they actually have (theocracy 1.15x could
        # otherwise mint soldiers out of thin air).
        soldiers_stolen = min(target_soldiers,
                              int(soldiers_stolen * propaganda_modifier))

        (await self.bot.aciv.update_military(target_id, {"soldiers": -soldiers_stolen}))
        (await self.bot.aciv.update_military(user_id, {"soldiers": soldiers_stolen}))

        embed = create_embed("📢 Propaganda Campaign Success!",
                             f"**{civ['name']}** swayed enemy soldiers to defect!",
                             guilded.Color.purple())
        embed.add_field(name="Defectors", value=f"⚔️ {format_number(soldiers_stolen)} soldiers joined you!", inline=True)
        embed.add_field(name="Target", value=f"**{target_civ['name']}** lost {format_number(soldiers_stolen)} soldiers", inline=True)
        await ctx.send(embed=embed)
        await asyncio.to_thread(
            _br.record_farm, self.db, target_id, user_id,
            "propaganda")
        await self._bot_react(ctx, target_civ, "propaganda")
        try:
            t = await self.bot.fetch_user(int(target_id))
            await t.send(f"📢 **Propaganda Attack!** {civ['name']} convinced {soldiers_stolen} of your soldiers to defect!")
        except Exception:
            pass

    # =================================================================
    # HIRE MERCS — scaled
    # =================================================================
    @commands.hybrid_command(name='hiremercs')
    async def hire_mercenaries(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Mercenary Contract"):
            return
        if not await self._consume(ctx, user_id, "Mercenary Contract"):
            return

        # Power-curve scaling: base + tech mult + pop mult
        base_soldiers = 50 + (civ['military']['soldiers'] // 4)
        tech_mult = self._tech_mult(civ)
        pop_mult = self._pop_mult(civ)
        mercenaries_hired = int(base_soldiers * tech_mult * pop_mult)
        spies_hired = max(5, int((10 + civ['military']['spies'] // 3) * tech_mult))

        (await self.bot.aciv.update_military(user_id, {
            "soldiers": mercenaries_hired,
            "spies": spies_hired
        }))
        embed = create_embed("⚔️ Mercenaries Hired!",
                             f"**{civ['name']}** recruited professional military units!",
                             guilded.Color.orange())
        embed.add_field(name="Forces Recruited",
                        value=(f"⚔️ {format_number(civ['military']['soldiers'])} → "
                               f"{format_number(civ['military']['soldiers'] + mercenaries_hired)} soldiers\n"
                               f"🕵️ {format_number(civ['military']['spies'])} → "
                               f"{format_number(civ['military']['spies'] + spies_hired)} spies"),
                        inline=False)
        embed.add_field(name="Scaling", value=f"Tech: {tech_mult:.2f}x | Pop: {pop_mult:.2f}x", inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # BOOST TECH
    # =================================================================
    @commands.hybrid_command(name='boosttech')
    async def boost_technology(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if civ['military']['tech_level'] >= 10:
            await ctx.send("❌ You're already at tech level 10 (the cap) — "
                           "an Ancient Scroll would do nothing. "
                           "Item not consumed.")
            return
        if not await self._require_item(ctx, civ, "Ancient Scroll"):
            return
        if not await self._consume(ctx, user_id, "Ancient Scroll"):
            return

        tech_advance = random.randint(2, 4)
        (await self.bot.aciv.update_military(user_id, {"tech_level": tech_advance}))
        embed = create_embed("📜 Ancient Knowledge Unlocked!",
                             f"**{civ['name']}** unlocked the secrets of an Ancient Scroll!",
                             guilded.Color.gold())
        embed.add_field(name="Technology Advancement", value=f"🔬 Tech {civ['military']['tech_level']} → {min(10, civ['military']['tech_level'] + tech_advance)} (+{tech_advance})", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # MINT GOLD — POWER-CURVE SCALED
    # =================================================================
    @commands.hybrid_command(name='mintgold')
    async def mint_gold(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Gold Mint"):
            return
        if not await self._consume(ctx, user_id, "Gold Mint"):
            return

        tech_mult = self._tech_mult(civ)
        pop_mult = self._pop_mult(civ)
        # Base scales with your PEAK gold, not a fixed number
        current_gold = civ['resources']['gold']
        base_gold = 5000 + (current_gold * 0.15)
        total_gold = int(base_gold * tech_mult * pop_mult)
        total_gold = min(total_gold, 100_000_000)

        (await self.bot.aciv.update_resources(user_id, {"gold": total_gold}))
        embed = create_embed("🪙 Gold Mint Activated!",
                             f"**{civ['name']}** has struck it rich with their Gold Mint!",
                             guilded.Color.gold())
        embed.add_field(name="Gold Generated", value=f"🪙 +{format_number(total_gold)} Gold ({format_number(current_gold)} → {format_number(current_gold + total_gold)})", inline=False)
        embed.add_field(name="Scaling", value=f"Tech: {tech_mult:.2f}x | Pop: {pop_mult:.2f}x | Base: {format_number(int(base_gold))}", inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # SUPER HARVEST — POWER-CURVE SCALED
    # =================================================================
    @commands.hybrid_command(name='superharvest')
    async def super_harvest(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Harvest Engine"):
            return
        if not await self._consume(ctx, user_id, "Harvest Engine"):
            return

        tech_mult = self._tech_mult(civ)
        pop_mult = self._pop_mult(civ)
        land = civ['territory']['land_size']
        base_food = 8000 + int(land * 3)
        total_food = int(base_food * tech_mult * pop_mult)
        total_food = min(total_food, 100_000_000)

        (await self.bot.aciv.update_resources(user_id, {"food": total_food}))
        (await self.bot.aciv.update_population(user_id, {"happiness": 15, "hunger": -50}))
        embed = create_embed("🌾 Super Harvest Complete!",
                             f"**{civ['name']}**'s Harvest Engine produced a massive bounty!",
                             guilded.Color.green())
        embed.add_field(name="Food Produced", value=f"🌾 +{format_number(total_food)} Food ({format_number(civ['resources']['food'])} → {format_number(civ['resources']['food'] + total_food)})", inline=True)
        embed.add_field(name="Effects", value="📈 +15 Happiness\n🍽️ Hunger eliminated", inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # SUPER SPY
    # =================================================================
    @commands.hybrid_command(name='superspy')
    @app_commands.describe(target="Target civilization leader")
    async def super_spy_mission(self, ctx, *, target: str = None):
        if not target:
            await ctx.send("🕵️ **Elite Spy Mission**\nUsage: `.superspy @user` "
                           "(e.g. `.superspy @rival`)\nRequires: Spy Network. "
                           "90% success: steal tech/gold, sabotage soldiers.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Spy Network"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "spy on")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        if not await self._confirm(
                ctx, "🕵️ Confirm elite spy mission",
                f"**{civ['name']}** → **{target_civ['name']}**.\n"
                "90% success: may steal 1 tech level, 15-30% of their "
                "gold, and sabotage 10-20% of their soldiers. "
                "10% detected (item still spent).\n"
                "⚠️ Mirror turns your spies on you; Shield blocks it.",
                "Send spies"):
            return
        if not await self._consume(ctx, user_id, "Spy Network"):
            return

        defense = (await asyncio.to_thread(self._check_defenses, target_id, "super spy mission"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "super spy mission")
            (await self.bot.aciv.update_military(user_id, {"tech_level": -1}))
            (await self.bot.aciv.update_resources(user_id, {"gold": -int(civ['resources']['gold'] * 0.15)}))
            await ctx.send("🕵️ **SPY MISSION REFLECTED!** Your spies were turned against you!")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "super spy mission")
            return

        from bot import bot_countries as _bc2
        _detect = ({"easy": 0.10, "medium": 0.20, "hard": 0.35}
                   [_bc2.tier_of(target_civ)]
                   if _bc2.is_bot(target_civ) else 0.10)
        if random.random() >= _detect:
            effects = []
            if random.random() < 0.7 and target_civ['military']['tech_level'] > 1:
                tech_stolen = 1
                (await self.bot.aciv.update_military(user_id, {"tech_level": tech_stolen}))
                (await self.bot.aciv.update_military(target_id, {"tech_level": -tech_stolen}))
                effects.append(f"🔬 Stole {tech_stolen} tech level")
            from bot import bot_reactions as _br2
            stolen_gold = int(target_civ['resources']['gold']
                              * random.uniform(0.15, 0.30)
                              * _br2.farm_factor(target_civ, user_id,
                                                 "superspy"))
            if stolen_gold > 0:
                (await self.bot.aciv.update_resources(user_id, {"gold": stolen_gold}))
                (await self.bot.aciv.update_resources(target_id, {"gold": -stolen_gold}))
                effects.append(f"🪙 Stole {format_number(stolen_gold)} gold")
            if random.random() < 0.5:
                sabotaged = int(target_civ['military']['soldiers'] * random.uniform(0.10, 0.20))
                (await self.bot.aciv.update_military(target_id, {"soldiers": -sabotaged}))
                effects.append(f"⚔️ Sabotaged {format_number(sabotaged)} enemy soldiers")
            embed = create_embed("🕵️ Elite Spy Mission Success!",
                                 f"**{civ['name']}**'s operatives infiltrated **{target_civ['name']}**!",
                                 guilded.Color.dark_blue())
            embed.add_field(name="Mission Results", value="\n".join(effects) or "Infiltrated cleanly, but there was nothing worth stealing.", inline=False)
            await ctx.send(embed=embed)
        else:
            embed = create_embed("🕵️ Mission Compromised!",
                                 f"Elite spy mission against **{target_civ['name']}** was detected!",
                                 guilded.Color.red())
            await ctx.send(embed=embed)

    # =================================================================
    # MEGA INVENT
    # =================================================================
    @commands.hybrid_command(name='megainvent')
    async def mega_invention(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if civ['military']['tech_level'] >= 10:
            await ctx.send("❌ You're already at tech level 10 (the cap) — "
                           "a Tech Core would do nothing. Item not consumed.")
            return
        if not await self._require_item(ctx, civ, "Tech Core"):
            return
        if not await self._consume(ctx, user_id, "Tech Core"):
            return
        tech_levels = random.randint(5, 10)
        (await self.bot.aciv.update_military(user_id, {"tech_level": tech_levels}))
        embed = create_embed("🔬 TECHNOLOGICAL BREAKTHROUGH!",
                             f"**{civ['name']}** achieved a revolutionary advancement!",
                             guilded.Color.purple())
        embed.add_field(name="Advancement", value=f"🚀 Tech {civ['military']['tech_level']} → {min(10, civ['military']['tech_level'] + tech_levels)} (+{tech_levels})", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # BACKSTAB — NERFED, ALLY-FOCUSED
    # =================================================================
    @commands.hybrid_command(name='backstab')
    @app_commands.describe(target="Target civilization leader")
    async def assassination_attempt(self, ctx, *, target: str = None):
        """Dagger assassination. MUCH stronger when target is your ally — this is a betrayal weapon.

        Allied target: 60% gold stolen, happiness forced to 0.
        Non-ally target: only 10% gold stolen, happiness -30.
        """
        if not target:
            await ctx.send("🗡️ **Assassination**\nUsage: `.backstab @user` (e.g. `.backstab @ally`)\n"
                           "Requires: Dagger. 60% success.\n💀 **Much stronger on allies: "
                           "60% of their gold (to you) + happiness to 0; non-allies only 10%.**")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Dagger"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "stab")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        is_allied_pre = (await asyncio.to_thread(self._is_allied, user_id, target_id))
        gold_pct_pre = 0.60 if is_allied_pre else 0.10
        if not await self._confirm(
                ctx, "🗡️ Confirm assassination",
                f"**{civ['name']}** → **{target_civ['name']}**"
                + (" — **your ally**. Betrayal: on success they lose "
                   "60% gold (to you), happiness crashes to 0, plus "
                   "citizen/soldier/spy losses.\n"
                   if is_allied_pre else
                   " — not your ally. On success they lose 10% gold "
                   "(to you), -30 happiness, small losses. "
                   "This weapon is far deadlier on allies.\n")
                + f"Gold at stake: 🪙 {format_number(int(target_civ['resources']['gold'] * gold_pct_pre))} "
                  f"of {format_number(target_civ['resources']['gold'])}. "
                  "60% success; failure costs you -15 happiness.\n"
                  "⚠️ Mirror reflects it; Shield blocks it. Dagger is "
                  "spent once you confirm.",
                "Strike"):
            return
        if not await self._consume(ctx, user_id, "Dagger"):
            return

        defense = (await asyncio.to_thread(self._check_defenses, target_id, "assassination attempt"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "assassination attempt")
            (await self.bot.aciv.update_population(user_id, {
                "happiness": -30,
                "citizens": -int(civ['population']['citizens'] * 0.1)
            }))
            (await self.bot.aciv.update_military(user_id, {
                "soldiers": -int(civ['military']['soldiers'] * 0.2),
                "spies": -int(civ['military']['spies'] * 0.3)
            }))
            await ctx.send("🗡️ **ASSASSINATION REFLECTED!** Your own attempt backfired!")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "assassination attempt")
            return

        if random.random() < 0.6:
            is_allied = (await asyncio.to_thread(self._is_allied, user_id, target_id))

            if is_allied:
                # ---- BETRAYAL: STRONG ----
                gold_pct = 0.60
                gold_lost = int(target_civ['resources']['gold'] * gold_pct)
                current_happiness = target_civ['population']['happiness']
                happiness_delta = -current_happiness  # force to 0
                citizen_loss = int(target_civ['population']['citizens'] * 0.10)
                soldier_loss = int(target_civ['military']['soldiers'] * 0.20)
                spy_loss = int(target_civ['military']['spies'] * 0.30)
                betrayal_text = "\n🗡️ **BETRAYAL!** The victim was your **ally** — the wound cuts deeper."
                header = "🗡️ Assassination Successful — Betrayal!"
            else:
                # ---- NORMAL: NERFED ----
                gold_pct = 0.10
                gold_lost = int(target_civ['resources']['gold'] * gold_pct)
                happiness_delta = -30  # just a delta
                citizen_loss = int(target_civ['population']['citizens'] * 0.03)
                soldier_loss = int(target_civ['military']['soldiers'] * 0.05)
                spy_loss = int(target_civ['military']['spies'] * 0.10)
                betrayal_text = "\n*Tip: this weapon is far deadlier against allies.*"
                header = "🗡️ Assassination Successful"

            (await self.bot.aciv.update_population(target_id, {
                "happiness": happiness_delta,
                "citizens": -citizen_loss,
            }))
            (await self.bot.aciv.update_military(target_id, {
                "soldiers": -soldier_loss,
                "spies": -spy_loss,
            }))
            (await self.bot.aciv.update_resources(target_id, {"gold": -gold_lost}))
            if gold_lost:
                (await self.bot.aciv.update_resources(user_id, {"gold": gold_lost}))

            happiness_display = "**set to 0**" if is_allied else f"{happiness_delta}"

            embed = create_embed(
                header,
                f"**{civ['name']}**'s assassin struck down key leaders in **{target_civ['name']}**!{betrayal_text}",
                guilded.Color.dark_red() if is_allied else guilded.Color.orange()
            )
            embed.add_field(
                name="Damage",
                value=(
                    f"• 😡 Happiness {happiness_display}\n"
                    f"• 💀 {format_number(citizen_loss)} citizens killed\n"
                    f"• ⚔️ {format_number(soldier_loss)} soldiers lost\n"
                    f"• 🕵️ {format_number(spy_loss)} spies lost\n"
                    f"• 🪙 {format_number(gold_lost)} gold stolen (**{int(gold_pct*100)}%**)"
                ),
                inline=False
            )
            if not is_allied:
                embed.set_footer(text="🗡️ Non-ally targets take far less damage. Use this on allies for maximum betrayal.")
            await ctx.send(embed=embed)

            try:
                t = await self.bot.fetch_user(int(target_id))
                if is_allied:
                    await t.send(f"🗡️ **BETRAYAL!** {civ['name']} — **your ally** — assassinated your leaders! You lost {format_number(gold_lost)} gold and your happiness crashed to 0.")
                else:
                    await t.send(f"🗡️ **Assassination!** {civ['name']} struck at your leaders. You lost {format_number(gold_lost)} gold.")
            except Exception:
                pass
        else:
            (await self.bot.aciv.update_population(user_id, {"happiness": -15}))
            embed = create_embed("🗡️ Assassination Failed!",
                                 f"The attempt against **{target_civ['name']}** was thwarted!",
                                 guilded.Color.red())
            embed.add_field(name="Consequences", value="International outrage! (-15 happiness)", inline=False)
            await ctx.send(embed=embed)
            await self._bot_react(ctx, target_civ, "assassination")
            try:
                t = await self.bot.fetch_user(int(target_id))
                await t.send(f"🗡️ **Assassination Attempt!** {civ['name']} tried to assassinate your leaders but failed!")
            except Exception:
                pass

    # =================================================================
    # BOMB
    # =================================================================
    @commands.hybrid_command(name='bomb')
    @app_commands.describe(target="Target civilization leader")
    async def missile_strike(self, ctx, *, target: str = None):
        if not target:
            await ctx.send("🚀 **Missile Strike**\nUsage: `.bomb @user` (e.g. `.bomb @rival`)\n"
                           "Requires: Missiles. Kills 10-25% citizens, 20-40% soldiers, "
                           "damages resources.")
            return
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if not await self._require_item(ctx, civ, "Missiles"):
            return
        target_civ = await self._target_civ(ctx, civ, target, "bomb")
        if not target_civ:
            return
        target_id = str(target_civ.get('user_id'))
        if not await self._confirm(
                ctx, "🚀 Confirm missile strike",
                f"**{civ['name']}** → **{target_civ['name']}** "
                f"(👤 {format_number(target_civ['population']['citizens'])}, "
                f"⚔️ {format_number(target_civ['military']['soldiers'])}).\n"
                "Expected: 10-25% citizens, 20-40% soldiers killed, "
                "10-30% resource damage, happiness -20.\n"
                "⚠️ Mirror reflects it onto you; Shield blocks it. "
                "Missiles are spent once launched.",
                "Launch missiles"):
            return
        if not await self._consume(ctx, user_id, "Missiles"):
            return

        defense = (await asyncio.to_thread(self._check_defenses, target_id, "missile strike"))
        if defense == "mirror":
            await self._reflect_with_mirror(ctx, target_id, target_civ, civ, "missile strike")
            population_loss = int(civ['population']['citizens'] * random.uniform(0.1, 0.25))
            military_loss = int(civ['military']['soldiers'] * random.uniform(0.2, 0.4))
            resource_damage = {
                "gold": int(civ['resources']['gold'] * random.uniform(0.1, 0.2)),
                "wood": int(civ['resources']['wood'] * random.uniform(0.15, 0.3)),
                "stone": int(civ['resources']['stone'] * random.uniform(0.15, 0.3))
            }
            (await self.bot.aciv.update_population(user_id, {"citizens": -population_loss, "happiness": -20}))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -military_loss}))
            (await self.bot.aciv.update_resources(user_id, {r: -a for r, a in resource_damage.items()}))
            await ctx.send("🚀 **MISSILE STRIKE REFLECTED!**")
            return
        elif defense == "shield":
            await self._block_with_shield(ctx, target_id, target_civ, civ, "missile strike")
            return

        population_loss = int(target_civ['population']['citizens'] * random.uniform(0.1, 0.25))
        military_loss = int(target_civ['military']['soldiers'] * random.uniform(0.2, 0.4))
        resource_damage = {
            "gold": int(target_civ['resources']['gold'] * random.uniform(0.1, 0.2)),
            "wood": int(target_civ['resources']['wood'] * random.uniform(0.15, 0.3)),
            "stone": int(target_civ['resources']['stone'] * random.uniform(0.15, 0.3))
        }
        (await self.bot.aciv.update_population(target_id, {"citizens": -population_loss, "happiness": -20}))
        (await self.bot.aciv.update_military(target_id, {"soldiers": -military_loss}))
        (await self.bot.aciv.update_resources(target_id, {r: -a for r, a in resource_damage.items()}))

        embed = create_embed("🚀 Missile Strike Successful!",
                             f"**{civ['name']}** launched a devastating missile attack on **{target_civ['name']}**!",
                             guilded.Color.orange())
        damage_text = f"💀 {format_number(population_loss)} citizens\n⚔️ {format_number(military_loss)} soldiers"
        embed.add_field(name="Casualties", value=damage_text, inline=True)
        destruction_text = "\n".join([f"{'🪙' if r == 'gold' else '🪨' if r == 'stone' else '🪵'} {format_number(a)} {r.capitalize()}" for r, a in resource_damage.items() if a > 0])
        embed.add_field(name="Infrastructure Destroyed", value=destruction_text, inline=True)
        await ctx.send(embed=embed)
        await self._bot_react(ctx, target_civ, "missile")
        try:
            t = await self.bot.fetch_user(int(target_id))
            await t.send(f"🚀 **Missile Attack!** Your civilization has been bombed by {civ['name']}!")
        except Exception:
            pass

    # =================================================================
    # CLONE — Bio-Replicator
    # =================================================================
    @commands.hybrid_command(name='clone')
    async def bio_replicator(self, ctx):
        """Use Bio-Replicator. Creates a Shadow Army that mirrors your current military.

        Effect: instantly adds a mirror force equal to 50% of your current soldiers
        and 40% of your spies. The shadow troops are unstable — costs happiness.
        """
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        if civ['military']['soldiers'] <= 0 and civ['military']['spies'] <= 0:
            await ctx.send("❌ You have no soldiers or spies to clone — "
                           "recruit some first (`.recruit`). "
                           "Item not consumed.")
            return
        if not await self._require_item(ctx, civ, "Bio-Replicator"):
            return
        if not await self._consume(ctx, user_id, "Bio-Replicator"):
            return

        tech_mult = self._tech_mult(civ)
        mirror_soldiers = int(civ['military']['soldiers'] * 0.50 * tech_mult)
        mirror_spies = int(civ['military']['spies'] * 0.40 * tech_mult)

        (await self.bot.aciv.update_military(user_id, {
            "soldiers": mirror_soldiers,
            "spies": mirror_spies,
        }))
        # Shadow army is unstable — costs morale
        (await self.bot.aciv.update_population(user_id, {"happiness": -15}))

        embed = create_embed(
            "🧬 Bio-Replicator Activated!",
            f"**{civ['name']}** has cloned its own military! A Shadow Army now marches alongside your forces.",
            guilded.Color.dark_purple()
        )
        embed.add_field(
            name="Shadow Army Manifested",
            value=(f"⚔️ {format_number(civ['military']['soldiers'])} → "
                   f"{format_number(civ['military']['soldiers'] + mirror_soldiers)} soldiers\n"
                   f"🕵️ {format_number(civ['military']['spies'])} → "
                   f"{format_number(civ['military']['spies'] + mirror_spies)} spies"),
            inline=False
        )
        embed.add_field(name="Tech Multiplier", value=f"{tech_mult:.2f}x", inline=True)
        embed.add_field(name="Cost", value="😡 -15 happiness (they are... unsettling)", inline=True)
        embed.set_footer(text="Bio-Replicator consumed.")
        await ctx.send(embed=embed)

    # =================================================================
    # FAKE FLAG — Decoy Banner
    # =================================================================
    @commands.hybrid_command(name='fakeflag')
    @app_commands.describe(target="@user to frame, or 'status' / 'clear'")
    async def decoy_banner(self, ctx, *, target: str = None):
        """Decoy Banner: frame another nation for your next attack.

        `.fakeflag @user` sets it (consumes the item),
        `.fakeflag status` shows the current frame,
        `.fakeflag clear` removes it (free, item not refunded).
        """
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        flags = dict(civ.get('hyperitem_flags') or {})
        current_id = flags.get('decoy_banner_attacker')
        current_name = flags.get('decoy_banner_attacker_name')
        mode = target.strip().lower() if isinstance(target, str) else None

        if mode in ("status", "show") or target is None:
            if current_id:
                await ctx.send(
                    f"🎭 **Decoy Banner active**: your next attack will "
                    f"be blamed on **{current_name or current_id}**. "
                    "`.fakeflag clear` removes it (item not refunded); "
                    "`.fakeflag @user` re-frames someone else.")
            else:
                await ctx.send(
                    "🎭 No decoy banner set. Usage: `.fakeflag @user` "
                    "(e.g. `.fakeflag @rival`) — requires a Decoy Banner "
                    "HyperItem; your next attack is then blamed on them.")
            return
        if mode in ("clear", "off", "remove"):
            if not current_id:
                await ctx.send("🎭 No decoy banner to clear.")
                return
            flags['decoy_banner_attacker'] = None
            flags['decoy_banner_attacker_name'] = None
            await self.bot.adb.update_civilization(
                user_id, {"hyperitem_flags": flags})
            self._invalidate(user_id)
            await ctx.send(f"🎭 Decoy banner cleared — **{current_name or current_id}** "
                           "will no longer be framed. (Item not refunded.)")
            return

        # Resolve @mention / raw ID / Member object.
        from bot import bot_reactions as _br
        resolved = await asyncio.to_thread(
            _br.resolve_target_arg, self.db, target)
        target_id = str(resolved.id) if resolved else None
        if not target_id:
            await ctx.send("🎭 Usage: `.fakeflag @user`, `.fakeflag status`, "
                           "or `.fakeflag clear`.")
            return
        if target_id == user_id:
            await ctx.send("❌ You cannot frame yourself!")
            return
        members = [str(m) for m in
                   ((civ.get('union') or {}).get('members') or [])]
        if len(members) >= 2 and target_id in members:
            await ctx.send("❌ That's your union partner — framing your "
                           "own shared nation makes no sense.")
            return
        target_civ = await self.bot.aciv.get_civilization(target_id)
        if not target_civ:
            await ctx.send("❌ That user doesn't have a civilization! "
                           "Item not consumed.")
            return
        if current_id == target_id:
            await ctx.send(f"🎭 **{target_civ['name']}** is already framed "
                           "for your next attack — no need to spend "
                           "another Decoy Banner.")
            return
        if not await self._require_item(ctx, civ, "Decoy Banner"):
            return
        if current_id and not await self._confirm(
                ctx, "🎭 Replace decoy banner?",
                f"Currently framing **{current_name or current_id}**. "
                f"Replace with **{target_civ['name']}**? This spends "
                "another Decoy Banner.",
                "Replace frame"):
            return
        if not await self._consume(ctx, user_id, "Decoy Banner"):
            return
        flags['decoy_banner_attacker'] = target_id
        flags['decoy_banner_attacker_name'] = target_civ['name']
        await self.bot.adb.update_civilization(
            user_id, {"hyperitem_flags": flags})
        self._invalidate(user_id)
        embed = create_embed(
            "🎭 Decoy Banner Set!",
            f"**{civ['name']}** has prepared a false flag operation.\n"
            f"Your **next attack** will be attributed to **{target_civ['name']}**.",
            guilded.Color.dark_teal()
        )
        embed.add_field(name="How it works", value="When you attack, the target will think the assault came from the decoy nation.", inline=False)
        embed.set_footer(text="Decoy Banner consumed. `.fakeflag status` to check, `.fakeflag clear` to remove.")
        await ctx.send(embed=embed)

    # =================================================================
    # GLITCH PROTOCOL — Corrupted
    # =================================================================
    @commands.hybrid_command(name='glitch_protocol')
    @app_commands.describe(mode="'status' to check, 'clear' to remove; empty activates")
    async def glitch_protocol(self, ctx, mode: str = None):
        """Corrupted (Glitch Protocol): randomize the next attack on you.

        `.glitch_protocol` activates (consumes Corrupted),
        `.glitch_protocol status` shows state,
        `.glitch_protocol clear` removes it (free, item not refunded).
        """
        user_id = str(ctx.author.id)
        civ = await self._own_civ(ctx)
        if not civ:
            return
        flags = dict(civ.get('hyperitem_flags') or {})
        active = bool(flags.get('glitch_protocol_active'))
        mode = (mode or "").strip().lower()

        if mode in ("status", "show"):
            await ctx.send(
                "💀 **Glitch Protocol ACTIVE** — the next attack on you "
                "will be randomized. `.glitch_protocol clear` removes it."
                if active else
                "💀 Glitch Protocol is not active. Run `.glitch_protocol` "
                "with a Corrupted HyperItem to activate it.")
            return
        if mode in ("clear", "off", "remove"):
            if not active:
                await ctx.send("💀 Glitch Protocol isn't active — nothing to clear.")
                return
            flags['glitch_protocol_active'] = None
            await self.bot.adb.update_civilization(
                user_id, {"hyperitem_flags": flags})
            self._invalidate(user_id)
            await ctx.send("💀 Glitch Protocol cleared. (Item not refunded.)")
            return
        if mode:
            await ctx.send("💀 Usage: `.glitch_protocol` to activate, "
                           "`.glitch_protocol status`, or "
                           "`.glitch_protocol clear`.")
            return
        if active:
            await ctx.send("💀 **Glitch Protocol is already ACTIVE** — "
                           "no need to spend another Corrupted. "
                           "`.glitch_protocol status` / `clear` to manage it.")
            return
        if not await self._require_item(ctx, civ, "Corrupted"):
            return
        if not await self._consume(ctx, user_id, "Corrupted"):
            return
        flags['glitch_protocol_active'] = True
        await self.bot.adb.update_civilization(
            user_id, {"hyperitem_flags": flags})
        self._invalidate(user_id)
        embed = create_embed(
            "💀 GLITCH PROTOCOL ACTIVE",
            f"**{civ['name']}** is now protected by pure, unfiltered chaos.",
            guilded.Color.dark_red()
        )
        embed.add_field(
            name="Effect",
            value="The **next attack** against you will have its outcome fully randomized — "
                  "attacker wins, defender wins, or mutual disaster — rolled by pure RNG.",
            inline=False
        )
        embed.add_field(name="Odds", value="🎲 50% attack fails harmlessly\n🎲 30% attack backfires on the attacker\n🎲 20% attack succeeds normally", inline=False)
        embed.set_footer(text="Corrupted consumed. `.glitch_protocol status` to check, `clear` to remove.")
        await ctx.send(embed=embed)

async def setup(bot):
    await bot.add_cog(HyperItemCommands(bot))
