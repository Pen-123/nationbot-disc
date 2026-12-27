import asyncio
import random
import discord
from discord.ext import commands
from discord import app_commands
import logging
from typing import Literal, Optional
from bot.utils import format_number, create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


class StoreCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager

        self.store_items = {
            "farm_upgrade": {
                "name": "Farm Upgrade",
                "cost": {"gold": 500, "wood": 200},
                "description": "Increases food production efficiency by 25%",
                "effect": {"farm_bonus": 0.25}
            },
            "mine_upgrade": {
                "name": "Mining Equipment",
                "cost": {"gold": 800, "stone": 150},
                "description": "Improves stone and wood extraction by 30%",
                "effect": {"mine_bonus": 0.30}
            },
            "barracks": {
                "name": "Military Barracks",
                "cost": {"gold": 1000, "stone": 300, "wood": 200},
                "description": "Reduces soldier training cost by 20%",
                "effect": {"training_cost_reduction": 0.20}
            },
            "walls": {
                "name": "City Walls",
                "cost": {"gold": 1500, "stone": 500},
                "description": "Provides +25% defensive bonus in battles",
                "effect": {"defense_bonus": 0.25}
            },
            "marketplace": {
                "name": "Grand Marketplace",
                "cost": {"gold": 2000, "wood": 400},
                "description": "Increases trade efficiency and tax income by 15%",
                "effect": {"trade_bonus": 0.15, "tax_bonus": 0.15}
            },
            "library": {
                "name": "Great Library",
                "cost": {"gold": 3000, "stone": 200, "wood": 300},
                "description": "Accelerates technology research by 50%",
                "effect": {"tech_speed": 0.50}
            },
            "granary": {
                "name": "Food Granary",
                "cost": {"gold": 750, "wood": 350},
                "description": "Reduces food consumption by 20%",
                "effect": {"food_efficiency": 0.20}
            },
            "spy_network": {
                "name": "Intelligence Network",
                "cost": {"gold": 1200, "stone": 100},
                "description": "Improves spy mission success rate by 30%",
                "effect": {"spy_bonus": 0.30}
            }
        }

        # Black Market pool — NO pity, adjusted weights so rare items are more accessible.
        self.hyperitem_pool = {
            # Common
            "Lucky Charm":      {"rarity": "common",    "weight": 22, "description": "Guarantees critical success on your next action", "command": "luckystrike"},
            "Propaganda Kit":   {"rarity": "common",    "weight": 22, "description": "Steal soldiers from enemy civilizations",         "command": "propaganda"},
            "Mercenary Contract":{"rarity": "common",   "weight": 20, "description": "Instantly hire professional soldiers",             "command": "hiremercs"},
            # Uncommon
            "Spy Network":      {"rarity": "uncommon",  "weight": 18, "description": "Elite espionage mission with high success rate",   "command": "superspy"},
            "Ancient Scroll":   {"rarity": "uncommon",  "weight": 18, "description": "Instantly advance technology level",               "command": "boosttech"},
            "Gold Mint":        {"rarity": "uncommon",  "weight": 18, "description": "Generate large amounts of gold instantly",         "command": "mintgold"},
            "Harvest Engine":   {"rarity": "uncommon",  "weight": 18, "description": "Massive instant food production",                  "command": "superharvest"},
            # Rare
            "Nuclear Warhead":  {"rarity": "rare",      "weight": 12, "description": "Devastating nuclear attack on enemy cities",       "command": "nuke"},
            "Dagger":           {"rarity": "rare",      "weight": 12, "description": "Assassination: zeroes target happiness, steals gold", "command": "backstab"},
            "Missiles":         {"rarity": "rare",      "weight": 12, "description": "Mid-tier military strike capability",               "command": "bomb"},
            "Mirror":           {"rarity": "rare",      "weight": 10, "description": "Reflects the next attack back at the attacker",    "command": "mirror"},
            # Epic
            "Anti-Nuke Shield": {"rarity": "epic",      "weight": 10, "description": "Blocks one attack completely",                     "command": "shield"},
            # Legendary
            "HyperLaser":       {"rarity": "legendary", "weight": 4,  "description": "Complete civilization obliteration weapon",        "command": "obliterate"},
            "Tech Core":        {"rarity": "legendary", "weight": 4,  "description": "Advance multiple technology levels instantly",     "command": "megainvent"},
            "Sacrifice":        {"rarity": "legendary", "weight": 3,  "description": "Mutual destruction — destroy both civs",           "command": "sacrifice"},
        }

    # ---------- ENTRY FEE (does NOT compound) ----------
    def _calculate_entry_fee(self, civ: dict) -> int:
        """Fee is 20% of the civ's PEAK gold, not current gold.

        This means spending 200K doesn't make the next fee drop to 160K —
        it stays at 20% of your all-time high. Prevents the shrinking-fee
        problem where repeated purchases get progressively cheaper.
        """
        current_gold = civ['resources']['gold']
        peak = civ.get('black_market_peak_gold', 0)
        if current_gold > peak:
            peak = current_gold
            self.db.update_civilization(civ['user_id'], {"black_market_peak_gold": peak})
            civ['black_market_peak_gold'] = peak

        # Minimum 1,000; cap the fee at 20% of peak
        fee = max(1000, int(peak * 0.20))
        return min(fee, current_gold)

    # ---------- RNG ----------
    def _roll_hyperitem(self) -> str:
        weighted_items = []
        for item_name, item_data in self.hyperitem_pool.items():
            weighted_items.extend([item_name] * item_data['weight'])
        return random.choice(weighted_items)

    # =================================================================
    # STORE
    # =================================================================

    def _store_embed(self, civ=None):
        resources = (civ or {}).get("resources") or {}
        bonuses = (civ or {}).get("bonuses") or {}
        wallet = ""
        if civ:
            wallet = ("\nYour stockpile: " + " · ".join(
                f"{resources.get(r, 0):,} {r}"
                for r in ("gold", "wood", "stone", "food")) + ".")
        embed = create_embed(
            "🏪 Civilization Store",
            "Purchase permanent upgrades for your civilization! "
            "Pick an item below, then hit Buy." + wallet,
            discord.Color.blue())
        categories = {
            "🌾 Economic": ["farm_upgrade", "marketplace", "granary"],
            "⛏️ Industrial": ["mine_upgrade", "library"],
            "⚔️ Military": ["barracks", "walls", "spy_network"],
        }
        for category, items in categories.items():
            lines = []
            for key in items:
                data = self.store_items[key]
                cost = ", ".join(f"{amt:,} {res}"
                                 for res, amt in data["cost"].items())
                if any(k in bonuses for k in data["effect"]):
                    lines.append(f"✅ **{data['name']}** — owned")
                elif civ and all(resources.get(r, 0) >= amt
                                 for r, amt in data["cost"].items()):
                    lines.append(f"**{data['name']}** - {cost} "
                                 f"· {data['description']}")
                elif civ:
                    missing = ", ".join(
                        f"{amt - resources.get(r, 0):,} more {r}"
                        for r, amt in data["cost"].items()
                        if resources.get(r, 0) < amt)
                    lines.append(f"**{data['name']}** - {cost} "
                                 f"(need {missing})")
                else:
                    lines.append(f"**{data['name']}** - {cost}")
            embed.add_field(name=category, value="\n".join(lines), inline=False)
        embed.add_field(
            name="Usage",
            value="Select + Buy below, or `.store <item_name>` "
                  "(e.g. `.store walls`). Owned upgrades can't be "
                  "bought twice; nothing is charged if you can't "
                  "afford an item.",
            inline=False)
        return embed

    def _cannot_afford_text(self, item_data, resources):
        missing = ", ".join(
            f"{amt - (resources or {}).get(r, 0):,} more {r} "
            f"(have {(resources or {}).get(r, 0):,}, need {amt:,})"
            for r, amt in item_data["cost"].items()
            if (resources or {}).get(r, 0) < amt)
        return (f"❌ Cannot afford {item_data['name']} — need "
                f"{missing}. Nothing was charged.")

    def _purchase_embed(self, item_data, before):
        embed = create_embed(
            "🏪 Purchase Successful!",
            f"You have purchased **{item_data['name']}**!",
            discord.Color.green())
        embed.add_field(name="Description",
                        value=item_data["description"], inline=False)
        icons = {"gold": "🪙", "food": "🌾", "stone": "🪨", "wood": "🪵"}
        embed.add_field(
            name="Cost paid",
            value="\n".join(
                f"{icons.get(res, '📦')} {format_number(amt)} "
                f"{res.capitalize()}: {before.get(res, 0):,} → "
                f"{before.get(res, 0) - amt:,}"
                for res, amt in item_data["cost"].items()),
            inline=True)
        embed.add_field(name="Status", value="✅ Upgrade Active",
                        inline=True)
        return embed

    async def purchase_upgrade(self, user_id, item):
        """Single purchase path for .store and the Buy button.

        Payment + bonus grant happen in ONE Firestore transaction with
        an already-owned guard, so double-clicking Buy can't charge
        twice. Returns (ok, embed_or_error_text).
        """
        item_data = self.store_items.get(item)
        if not item_data:
            return False, (f"❌ Item '{item}' not found in store! "
                           "Run `.store` to browse (e.g. `.store walls`).")
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(user_id):
                return await self._purchase_upgrade_locked(user_id, item, item_data)
        return await self._purchase_upgrade_locked(user_id, item, item_data)

    async def _purchase_upgrade_locked(self, user_id, item, item_data):
        civ = await self.bot.aciv.get_civilization(user_id)
        members = ((civ or {}).get("union") or {}).get("members") or []
        if len(members) >= 2:
            # Union shared bookkeeping goes through civ_manager hooks;
            # single-doc transaction would corrupt shared totals.
            bonuses = (civ or {}).get("bonuses") or {}
            if any(k in bonuses for k in item_data["effect"]):
                return False, (f"❌ You already own {item_data['name']} "
                               f"or a similar upgrade!")
            before = dict((civ or {}).get("resources") or {})
            if not await self.bot.aciv.spend_resources(user_id, item_data["cost"]):
                return False, self._cannot_afford_text(item_data, before)
            new_bonuses = dict(bonuses); new_bonuses.update(item_data["effect"])
            await self.bot.adb.update_civilization(
                user_id, {"bonuses": new_bonuses})
            self.db.invalidate_bulk_cache("civilizations")
            embed = self._purchase_embed(item_data, before)
            await self.bot.adb.log_event(
                user_id, "store_purchase", "Store Purchase",
                f"Purchased {item_data['name']}")
            return True, embed

        def _guard(civ):
            bonuses = civ.get("bonuses") or {}
            return not any(k in bonuses for k in item_data["effect"])

        def _extra(civ):
            bonuses = dict(civ.get("bonuses") or {})
            bonuses.update(item_data["effect"])
            return {"bonuses": bonuses}

        before = dict((civ or {}).get("resources") or {})
        ok, reason = await self.bot.adb.spend_resources_transactional(
            user_id, item_data["cost"], extra_updates=_extra, guard=_guard)
        if not ok:
            if reason == "guard":
                return False, (f"❌ You already own {item_data['name']} "
                               f"or a similar upgrade! Nothing was "
                               f"charged.")
            if reason == "no_civilization":
                return False, "❌ You need to start a civilization first! Use `.start <name>`"
            return False, self._cannot_afford_text(item_data, before)
        self.civ_manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        embed = self._purchase_embed(item_data, before)
        await self.bot.adb.log_event(
            user_id, "store_purchase", "Store Purchase",
            f"Purchased {item_data['name']}")
        return True, embed


    @commands.hybrid_command(name='store')
    @app_commands.describe(item="Upgrade to purchase (optional)")
    @app_commands.choices(item=[
        app_commands.Choice(name="farm_upgrade", value="farm_upgrade"),
        app_commands.Choice(name="mine_upgrade", value="mine_upgrade"),
        app_commands.Choice(name="barracks", value="barracks"),
        app_commands.Choice(name="walls", value="walls"),
        app_commands.Choice(name="marketplace", value="marketplace"),
        app_commands.Choice(name="library", value="library"),
        app_commands.Choice(name="granary", value="granary"),
        app_commands.Choice(name="spy_network", value="spy_network"),
    ])
    async def view_store(
        self,
        ctx,
        item: Optional[
            Literal[
                "farm_upgrade", "mine_upgrade", "barracks", "walls",
                "marketplace", "library", "granary", "spy_network"
            ]
        ] = None
    ):
        user_id = str(ctx.author.id if not isinstance(ctx, discord.Interaction) else ctx.user.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return

        if not item:
            view = StoreView(self, ctx.author.id)
            view.message = await ctx.send(embed=self._store_embed(civ), view=view)
            return

        ok, result = await self.purchase_upgrade(user_id, item)
        if ok:
            await ctx.send(embed=result)
        else:
            await ctx.send(result)

    # =================================================================
    # BLACK MARKET (no pity, non-compounding 20% fee)
    # =================================================================

    async def buy_black_market(self, user_id, expected_fee):
        """Execute one confirmed Black Market roll.

        The item is rolled only here (never in the preview, so
        cancelling can't be used to fish for a better roll), and if
        the fee has risen since the preview nothing is charged.
        Returns (ok, embed_or_error_text, legendary_item_or_None).
        """
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(user_id):
                return await self._buy_black_market_locked(
                    user_id, expected_fee)
        return await self._buy_black_market_locked(user_id, expected_fee)

    async def _buy_black_market_locked(self, user_id, expected_fee):
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            return False, ("❌ You need to start a civilization first! "
                           "Use `.start <name>`"), None
        gold_before = civ['resources']['gold']
        if gold_before < 1000:
            return False, (f"❌ You need at least **1,000 gold** to "
                           f"enter the Black Market — you have "
                           f"{gold_before:,}. Nothing was charged."), None
        fee = await asyncio.to_thread(self._calculate_entry_fee, civ)
        if fee > expected_fee:
            return False, (f"⚠️ The entry fee rose to "
                           f"{format_number(fee)} gold since the "
                           f"preview — nothing was charged. Run "
                           f"`.blackmarket` again to confirm the new "
                           f"fee."), None
        hyper_item = self._roll_hyperitem()
        item_data = self.hyperitem_pool[hyper_item]

        async def _buy():
            members = ((civ or {}).get("union") or {}).get("members") or []
            if len(members) >= 2:
                if not await self.bot.aciv.spend_resources(
                        user_id, {"gold": fee}):
                    return False, "insufficient"
                await self.bot.aciv.add_hyper_item(user_id, hyper_item)
                return True, {}
            return await self.bot.adb.adjust_resources_transactional(
                user_id, {"gold": -fee},
                extra_updates=lambda c: {
                    "hyper_items": list(c.get("hyper_items") or []) + [hyper_item]},
                require_nonnegative=True)

        ok, _reason = await _buy()
        if not ok:
            return False, (f"❌ Black Market entry fee: "
                           f"{format_number(fee)} gold — you have "
                           f"{gold_before:,}. Nothing was charged."), None
        self.civ_manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        rarity_colors = {
            "common": discord.Color.green(),
            "uncommon": discord.Color.blue(),
            "rare": discord.Color.purple(),
            "epic": discord.Color.magenta(),
            "legendary": discord.Color.gold()}
        rarity_emojis = {
            "common": "🟢", "uncommon": "🔵", "rare": "🟣",
            "epic": "🟪", "legendary": "🟡"}
        embed = create_embed(
            "🕴️ Black Market Transaction",
            f"The shadowy dealer hands you a mysterious package... "
            f"(Entry fee: {format_number(fee)} gold)",
            rarity_colors.get(item_data['rarity'],
                              discord.Color.dark_gray()))
        embed.add_field(
            name=f"{rarity_emojis.get(item_data['rarity'], '🟢')} {hyper_item}",
            value=f"**Rarity**: {item_data['rarity'].capitalize()}\n"
                  f"**Description**: {item_data['description']}\n"
                  f"**Use it with**: `.{item_data['command']}` "
                  f"(see `.inventory`)",
            inline=False)
        if item_data['rarity'] == 'legendary':
            embed.add_field(name="🌟 LEGENDARY ITEM!",
                            value="You have obtained an extremely rare "
                                  "and powerful artifact!", inline=False)
        elif item_data['rarity'] == 'epic':
            embed.add_field(name="💠 Epic Find!",
                            value="A powerful relic that will turn the "
                                  "tide of battle!", inline=False)
        elif item_data['rarity'] == 'rare':
            embed.add_field(name="💎 Rare Find!",
                            value="This powerful item will serve you "
                                  "well in battle!", inline=False)
        embed.add_field(
            name="Gold",
            value=f"🪙 {gold_before:,} → {gold_before - fee:,} "
                  f"(fee {format_number(fee)})", inline=True)
        embed.add_field(
            name="Item Obtained",
            value=f"{rarity_emojis.get(item_data['rarity'], '🟢')} "
                  f"{hyper_item}", inline=True)
        embed.set_footer(text="Fee = 20% of your peak gold. Does not "
                              "shrink with each purchase.")
        await self.bot.adb.log_event(
            user_id, "black_market", "Black Market Purchase",
            f"Obtained {hyper_item} ({item_data['rarity']}) for "
            f"{fee} gold")
        legendary = hyper_item if item_data['rarity'] == 'legendary' \
            else None
        return True, embed, legendary

    @commands.hybrid_command(name='blackmarket')
    async def black_market(self, ctx):
        user_id = str(ctx.author.id if not isinstance(ctx, discord.Interaction) else ctx.user.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return
        gold = civ['resources']['gold']
        if gold < 1000:
            await ctx.send(
                f"❌ You need at least **1,000 gold** to enter the "
                f"Black Market — you have {gold:,}. Earn gold with "
                f"`.tax` / `.gather`, then come back.")
            return
        # Confirm first: the fee is 20% of PEAK gold (capped at your
        # current gold), so it can be far more than players expect —
        # nobody should discover that after being charged.
        fee = await asyncio.to_thread(self._calculate_entry_fee, civ)
        embed = create_embed(
            "🕴️ Black Market",
            f"One random HyperItem, no choice, all sales final.\n"
            f"**Entry fee: {format_number(fee)} gold** "
            f"(20% of your peak gold, minimum 1,000)\n"
            f"🪙 Your gold: {gold:,} → {gold - fee:,} if you confirm.\n"
            f"Drop rates and item list: `.marketinfo`.",
            discord.Color.dark_gray())
        view = BlackMarketView(self, ctx.author.id, fee,
                               civ.get('name', 'Unknown'))
        view.message = await ctx.send(embed=embed, view=view)

    # =================================================================
    # INVENTORY
    # =================================================================

    @commands.hybrid_command(name='inventory', aliases=['inv'])
    async def view_inventory(self, ctx):
        user_id = str(ctx.author.id if not isinstance(ctx, discord.Interaction) else ctx.user.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return

        hyper_items = civ.get('hyper_items', []) or []
        bonuses = civ.get('bonuses', {}) or {}

        embed = create_embed(
            f"🎒 {civ.get('name','Unknown')} Inventory",
            f"Leader: {ctx.author.name if not isinstance(ctx, discord.Interaction) else ctx.user.name}",
            discord.Color.blue()
        )
        rarity_emoji = {"common": "🟢", "uncommon": "🔵", "rare": "🟣",
                        "epic": "🟪", "legendary": "🟡"}
        counts = {}
        for item in hyper_items:
            counts[item] = counts.get(item, 0) + 1
        item_list = []
        for item, count in counts.items():
            suffix = f" ×{count}" if count > 1 else ""
            if item in self.hyperitem_pool:
                data = self.hyperitem_pool[item]
                item_list.append(
                    f"{rarity_emoji.get(data['rarity'], '🟢')} "
                    f"**{item}**{suffix} - `.{data['command']}`")
            else:
                item_list.append(f"📦 **{item}**{suffix}")
        embed.add_field(
            name=f"🎁 HyperItems ({len(hyper_items)})",
            value="\n".join(item_list) if item_list else
                  "None yet — try `.blackmarket` (confirm shows the "
                  "fee first).",
            inline=False)
        upgrades = []
        for item_data in self.store_items.values():
            if any(k in bonuses for k in item_data['effect']):
                upgrades.append(f"✅ {item_data['name']} — "
                                f"{item_data['description']}")
        embed.add_field(
            name=f"🏪 Store Upgrades ({len(upgrades)}/"
                 f"{len(self.store_items)})",
            value="\n".join(upgrades) if upgrades else
                  "None yet — browse `.store`.",
            inline=False)
        embed.set_footer(text=".store for upgrades · .blackmarket "
                              "for HyperItems · .marketinfo for rates")
        await ctx.send(embed=embed)

    # =================================================================
    # MARKET INFO
    # =================================================================

    @commands.hybrid_command(name='marketinfo')
    async def market_info(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        embed = create_embed(
            "🕴️ Black Market Information",
            "A shadowy organization dealing in rare and powerful artifacts...",
            discord.Color.dark_gray()
        )
        embed.add_field(
            name="💰 Entry Fee",
            value="**20% of your PEAK gold (minimum 1,000)**\n*Does not compound — the fee stays the same for every purchase, no shrinking.*",
            inline=False
        )
        embed.add_field(
            name="⏰ Cooldown",
            value="No cooldown! Purchase as often as you can afford!",
            inline=True
        )
        total_weight = sum(d['weight']
                           for d in self.hyperitem_pool.values())
        rates = []
        for rarity, emoji in (("common", "🟢"), ("uncommon", "🔵"),
                              ("rare", "🟣"), ("epic", "🟪"),
                              ("legendary", "🟡")):
            weight = sum(d['weight'] for d in self.hyperitem_pool.values()
                         if d['rarity'] == rarity)
            rates.append(f"{emoji} {rarity.capitalize()}: "
                         f"{weight / total_weight * 100:.1f}%")
        embed.add_field(name="🎲 Drop Rates",
                        value="\n".join(rates), inline=False)
        embed.add_field(
            name="🎁 HyperItem Types",
            value=("• **Weapons**: Nuclear Warhead, HyperLaser, Missiles, Dagger\n"
                   "• **Tools**: Lucky Charm, Ancient Scroll, Gold Mint, Harvest Engine\n"
                   "• **Support**: Anti-Nuke Shield, Mirror, Spy Network, Propaganda Kit, Mercenary Contract, Sacrifice"),
            inline=False
        )
        embed.add_field(
            name="⚠️ Warning",
            value="All sales are final! No choice in what you receive — it's all RNG!",
            inline=False
        )
        if civ:
            fee = await asyncio.to_thread(
                self._calculate_entry_fee, civ)
            gold = civ['resources']['gold']
            embed.add_field(
                name="🪙 Your next entry fee",
                value=f"**{format_number(fee)} gold** "
                      f"(you have {gold:,}; confirming in "
                      f"`.blackmarket` shows {gold:,} → "
                      f"{gold - fee:,} before any charge)",
                inline=False)
        else:
            embed.add_field(
                name="Getting started",
                value="You need a civilization first — "
                      "`.start <name>`, then `.blackmarket`.",
                inline=False)
        embed.add_field(
            name="Usage",
            value="`.blackmarket` — preview the fee, then confirm\n"
                  "`.inventory` — check your items",
            inline=False
        )
        await ctx.send(embed=embed)



class BlackMarketView(AuthorOnlyView):
    """Confirm/Cancel for one Black Market roll (author only)."""

    def __init__(self, cog, author_id, fee, civ_name):
        super().__init__(author_id, timeout=120)
        self.cog = cog
        self.fee = fee
        self.civ_name = civ_name
        self.decided = False
        self.confirm_button.label = f"Pay {fee:,} gold & roll"

    @discord.ui.button(label="Pay & roll", style=discord.ButtonStyle.danger,
                       emoji="🕴️")
    async def confirm_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        if self.decided:
            await interaction.response.send_message(
                "Already decided — run `.blackmarket` for another roll.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        ok, result, legendary = await self.cog.buy_black_market(
            str(interaction.user.id), self.fee)
        if ok:
            await interaction.edit_original_response(
                content=None, embed=result, view=self)
            if legendary:
                await interaction.followup.send(embed=create_embed(
                    "🌟 LEGENDARY DISCOVERY!",
                    f"**{self.civ_name}** has obtained the legendary "
                    f"**{legendary}** from the Black Market!",
                    discord.Color.gold()))
        else:
            await interaction.edit_original_response(
                content=result, embed=None, view=self)
        self.stop()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        if self.decided:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.edit_message(
            content="🛑 Black Market cancelled — nothing was charged.",
            embed=None, view=self)
        self.stop()


class StoreView(AuthorOnlyView):
    """Item select + Buy button for .store (no argument)."""

    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.selected = None
        self.decided = False
        options = []
        for key, data in cog.store_items.items():
            cost = ", ".join(f"{amt} {res}" for res, amt in data["cost"].items())
            options.append(discord.SelectOption(
                label=data["name"], value=key,
                description=f"{cost} — {data['description']}"[:100]))
        self.item_select.options = options
        self.buy_button.disabled = True

    @discord.ui.select(placeholder="Choose an upgrade…", min_values=1,
                       max_values=1)
    async def item_select(self, interaction: discord.Interaction,
                          select: discord.ui.Select):
        self.selected = select.values[0]
        self.buy_button.disabled = False
        data = self.cog.store_items[self.selected]
        embed = self.cog._store_embed()
        embed.add_field(
            name=f"Selected: {data['name']}",
            value=data["description"], inline=False)
        await interaction.response.edit_message(embed=embed, view=self)

    @discord.ui.button(label="Buy", style=discord.ButtonStyle.success,
                       emoji="🛒")
    async def buy_button(self, interaction: discord.Interaction,
                         button: discord.ui.Button):
        if not self.selected:
            await interaction.response.send_message(
                "Pick an item first.", ephemeral=True)
            return
        if self.decided:
            await interaction.response.send_message(
                "Already bought — run `.store` again for another item.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        ok, result = await self.cog.purchase_upgrade(
            str(interaction.user.id), self.selected)
        self.disable_all()
        if ok:
            await interaction.edit_original_response(
                content=None, embed=result, view=self)
        else:
            await interaction.edit_original_response(
                content=result, embed=None, view=self)
        self.stop()


async def setup(bot):
    await bot.add_cog(StoreCommands(bot))
