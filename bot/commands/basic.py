import random
import discord
import os
import aiohttp
import asyncio
import logging
import json
from typing import List, Optional, Literal
from datetime import datetime, timedelta, timezone
from collections import defaultdict, deque
from discord.ext import commands
from discord import app_commands
from bot.utils import format_number, get_ascii_art, create_embed
from bot import config
from bot.views import AuthorOnlyView, ConfirmView, PaginatorView

# Import subregion data from territory.py
from bot.commands.territory import PROVINCES, SUBREGION_TO_CONTINENT, ALL_SUBREGIONS, FORBIDDEN_START_PROVINCES

logger = logging.getLogger(__name__)

MAX_CONVERSATION_HISTORY = 100
CONVERSATION_TIMEOUT = 1800


# =====================================================================
# WARHELP EMBEDS + SELECT MENU
# =====================================================================
def _chunk_lines(lines, limit=1000):
    chunks, current = [], ""
    for line in lines:
        if current and len(current) + len(line) + 1 > limit:
            chunks.append(current)
            current = line
        else:
            current = (current + "\n" + line) if current else line
    if current:
        chunks.append(current)
    return chunks


def help_overview_embed(categories):
    embed = discord.Embed(
        title="🤖 NationBot – Command Categories",
        description="Pick a category from the menu below, or use "
                    "`.warhelp <category>`.",
        color=discord.Color.blue(),
    )
    lines = [f"**{d['name']}** – *{d['description']}*"
             for d in categories.values()]
    for i, chunk in enumerate(_chunk_lines(lines), 1):
        embed.add_field(name="Categories" if i == 1 else f"Categories (Part {i})",
                        value=chunk, inline=False)
    embed.set_footer(text="Example: .warhelp military")
    return embed


def help_category_embeds(cat):
    lines = [f"`{cmd}` – {desc}" for cmd, desc in cat["commands"].items()]
    chunks = _chunk_lines(lines)
    embeds = []
    for i, chunk in enumerate(chunks, 1):
        title = cat["name"] if len(chunks) == 1 else f"{cat['name']} (Part {i})"
        embed = discord.Embed(title=title, description=f"*{cat['description']}*",
                              color=discord.Color.green())
        embed.add_field(name="Commands", value=chunk, inline=False)
        embed.set_footer(text="Use .warhelp for categories")
        embeds.append(embed)
    return embeds


class HelpView(AuthorOnlyView):
    """Category select menu for .warhelp."""

    def __init__(self, author_id, categories):
        super().__init__(author_id, timeout=180)
        self.categories = categories
        select = discord.ui.Select(
            placeholder="Choose a command category…",
            options=[
                discord.SelectOption(label=data["name"][:100], value=key,
                                     description=data["description"][:100])
                for key, data in categories.items()
            ],
        )
        select.callback = self._on_select
        self.add_item(select)

    async def _on_select(self, interaction: discord.Interaction):
        key = interaction.data["values"][0]
        embeds = help_category_embeds(self.categories[key])
        await interaction.response.edit_message(embed=embeds[0], view=self)
        for extra in embeds[1:]:
            await interaction.followup.send(embed=extra)



# Every registered command (198 top-level + 20 group subcommands) in
# exactly one category. tests/test_polish_phase3.py asserts coverage
# against the real bot assembly, so adding a command without a
# warhelp entry fails CI. Aliases shown in parentheses.
HELP_CATEGORIES = {
    "basic": {"name": "🏛️ Basic", "description": "Start and manage your civilization", "commands": {
        "start": "Found a new civilization (cinematic intro)",
        "status": "Your profile hub: resources, streak, wonders, prestige (alias: .profile)",
        "rename": "Rename your civilization",
        "color": "Set your map colour (.color #ff0000 / red / reset)",
        "flag": "Set your flag image (attach an image, URL, or reset)",
        "ideology": "Choose your government ideology",
        "regions": "View or select your region",
        "reset": "Reset your civilization (confirm buttons; irreversible)",
        "overview": "Public AI country overview page link",
        "victory": "Progress toward victory conditions",
        "warhelp": "This help menu (alias: .commands)",
        "help": "Default discord.py help",
        "updates": "Roadmap and update log",
        "sv": "Start a saved AI chat (no timeout)",
        "svc": "Close and delete your saved AI chat",
    }},
    "progression": {"name": "📈 Progression", "description": "Quests, streaks, seasons, wonders, prestige", "commands": {
        "tutorial": "Guided 8-step tutorial with rewards",
        "daily": "Daily login streak calendar and reward",
        "quests": "Today's 3 daily quests and progress",
        "questclaim": "Claim completed daily quest rewards (+streak bonus)",
        "achievements": "Achievements, progress and title (alias: .ach)",
        "leaderboard": "Top civilizations by power, paginated (alias: .lb)",
        "wonders": "Browse/build 8 wonders for permanent buffs (.wonders <id>)",
        "event": "Choice event: pick 1 of 3 button outcomes (6h cooldown)",
        "season": "Weekly season standings (power gained this week)",
        "seasonclaim": "Claim last week's top-3 season reward",
        "techtree": "Tech tiers: view/research general, ground, naval, air",
        "prestige": "Reset civ for permanent prestige points (+1%/pt, cap +25%)",
    }},
    "economy": {"name": "💰 Economy", "description": "Gather, tax, trade goods, grow", "commands": {
        "advertise": "Campaigns to attract citizens",
        "burn": "Burn excess resources down to 1000 each",
        "census": "Gold and population snapshot",
        "cheer": "Boost happiness (50 gold)",
        "cheerup": "Boost happiness toward 100 (2000 gold)",
        "drill": "Extract rare minerals (Tech 2+)",
        "drive": "Unemploy citizens, freeing them from work",
        "farm": "Farm food for your civilization",
        "festival": "Grand festival to boost happiness",
        "gather": "Gather random resources from your territory",
        "globaltrade": "Trade on the global market",
        "harvest": "Large harvest",
        "immigration": "Open borders for citizens (protest/riot risk)",
        "invest": "Invest gold for delayed profit",
        "investmentbank": "Bank deposits earning hourly interest",
        "labor": "Forced labor for wood/stone (Tech 3+; alias: .labour)",
        "lottery": "Gamble gold for the jackpot",
        "mine": "Mine stone and wood",
        "raidcaravan": "Raid NPC merchant caravans",
        "sell": "Sell hyper items to wandering merchants",
        "tax": "Collect taxes (happiness risk; capped)",
        "work": "Employ citizens for immediate gold",
    }},
    "empire": {"name": "🏗️ Empire Building", "description": "Corporations, megaprojects, policies", "commands": {
        "corporation": "Corporations hub (build/upgrade/list)",
        "corporation build": "Build a corporation (hourly income)",
        "corporation upgrade": "Upgrade a corporation",
        "corporation list": "List your corporations",
        "megaproject": "Megaprojects hub (presets/build/preset)",
        "megaproject presets": "List megaproject presets",
        "megaproject build": "Build a custom megaproject",
        "megaproject preset": "Build a preset megaproject",
        "policieshelp": "Show all available policies",
        "policy": "Policies hub (enable/upgrade/disable/list)",
        "policy enable": "Enable a policy",
        "policy upgrade": "Upgrade a policy",
        "policy disable": "Disable a policy",
        "policy list": "List your policies",
        "revolution": "Start a revolution for bonuses (risky)",
    }},
    "jobs": {"name": "🎲 Jobs & Gambling", "description": "Side jobs, crime and games of chance", "commands": {
        "jobs": "List job categories",
        "job": "Apply for a job (bank/police/security/government/military)",
        "extrawork": "Work your job for salary",
        "code": "Coding projects for gold (virus/website/messenger)",
        "extrastore": "Extra store: weapons and crypto miners",
        "darkweb": "Dark web items (scam risk)",
        "extrainventory": "Your extra-economy inventory",
        "slots": "Slot machine",
        "blackjack": "Blackjack vs the house",
        "extracards": "Card gambling",
        "extragamble": "Coin-flip style gamble",
        "rob": "Rob another player (arrest risk)",
        "arrest": "Arrest a player and seize gold",
    }},
    "military": {"name": "⚔️ Military & War", "description": "Armies, navy, airforce, wars and peace", "commands": {
        "recruit": "Convert citizens into soldiers",
        "buysoldiers": "Buy soldiers (20 gold each)",
        "buytech": "Buy a general tech level, 2000 gold, max 10 (alias: .buylevel)",
        "tech": "Upgrade branch tech: ground/naval/air (500 gold/level)",
        "train": "Train military units (2min cooldown)",
        "trainboost": "Soldier training level up (max 3)",
        "find": "Search for wandering soldiers (1min cooldown)",
        "declare": "Declare war on a civilization",
        "attack": "Direct attack (3min cooldown; battle report image)",
        "siege": "Lay siege to an enemy (10min cooldown)",
        "stealthbattle": "Spy-based stealth attack (4min cooldown)",
        "wars": "Your wars, war score, peace/tribute buttons",
        "lastbattle": "Battle report image of your last battle",
        "peace": "Offer peace to an enemy (military channel)",
        "accept_peace": "Accept a peace offer",
        "addborder": "Build a defensive border (5min cooldown)",
        "borderinfo": "Border status (1min cooldown)",
        "rectract": "Assign soldiers to the border (alias: .retract)",
        "retrieve": "Retrieve soldiers from the border",
        "removeborder": "Remove border, retrieve soldiers (2min cooldown)",
        "navy": "Your navy fleet",
        "buildship": "Build navy ships",
        "navalattack": "Naval attack on an enemy",
        "navalblockade": "Blockade an enemy's coast",
        "airforce": "Your airforce fleet",
        "buildplane": "Build airforce planes",
        "airattack": "Air strike on an enemy",
        "cards": "View or use your purchased cards",
    }},
    "diplomacy": {"name": "🤝 Diplomacy", "description": "Alliances, trade, peace deals, mail", "commands": {
        "ally": "Propose an alliance",
        "acceptally": "Accept an alliance proposal",
        "rejectally": "Reject an alliance proposal",
        "break": "Break your alliance",
        "coalition": "Form a coalition against an alliance",
        "trade": "Propose a resource trade",
        "accepttrade": "Accept a trade proposal",
        "rejecttrade": "Reject a trade proposal",
        "myoffers": "Your pending outgoing offers",
        "send": "Send resources to an ally",
        "mail": "Send a diplomatic message",
        "inbox": "Pending proposals and diplomatic messages",
        "peacedraft": "Draft a peace deal (territory/resources/ceasefire)",
        "peaceinfo": "Details of a peace offer",
        "acceptpeace": "Accept a peace offer (diplomacy)",
        "rejectpeace": "Reject a peace offer",
        "simplepeace": "Simple permanent peace, no terms (alias: .sp)",
        "ceasefire": "Propose a ceasefire",
        "breakceasefire": "Break a ceasefire",
        "ceasefires": "List active ceasefires",
    }},
    "unions": {"name": "🔗 Unions & Espionage", "description": "Merge nations; spy on rivals", "commands": {
        "unite": "Propose a union: .unite @player [name] (24h expiry)",
        "acceptunite": "Accept a union request (buttons work too)",
        "declineunite": "Decline a union request",
        "leave": "Leave union: 500 gold, equal split, names restored",
        "annex": "Request peaceful annexation of a territory",
        "acceptannex": "Accept an annexation request",
        "declineannex": "Decline an annexation request",
        "spy": "Espionage vs a player: scout/sabotage/steal (buttons or direct)",
        "spyname": "Espionage by civilization name",
    }},
    "store": {"name": "🏪 Store & Market", "description": "Upgrades, black market, player trading", "commands": {
        "store": "Civilization store: select + Buy upgrades",
        "inventory": "HyperItems and store upgrades (alias: .inv)",
        "blackmarket": "Buy random HyperItems",
        "marketinfo": "Black market information",
        "buycard": "Buy a random card (500 gold)",
        "market": "Player marketplace: browse listings (select + Buy)",
        "market list": "List food/wood/stone for gold (escrowed)",
        "market buy": "Buy a listing by ID (5% tax burned)",
        "market cancel": "Cancel your listing (escrow refunded)",
        "market mine": "Your active listings",
        "market help": "Marketplace rules and usage",
        "auction": "Resource auctions: browse, ending soonest first",
        "auction create": "Create an auction (escrowed, 1-48h, optional buyout)",
        "auction bid": "Bid on an auction (outbid = instant refund)",
        "auction cancel": "Cancel your auction (seller, before any bid)",
        "auction mine": "Auctions you're selling or winning",
        "auction help": "Auction rules and usage",
    }},
    "hyperitems": {"name": "💎 HyperItems", "description": "Powerful one-time items (see .inventory)", "commands": {
        "backstab": "Dagger: zero target happiness, steal 30% gold (60% if allied)",
        "bomb": "Missiles: mid-tier military strike",
        "boosttech": "Ancient Scroll: instantly advance technology",
        "clone": "Bio-Replicator: shadow army mirroring your military",
        "fakeflag": "Decoy Banner: next attack blamed on another country",
        "glitch_protocol": "Corrupted: randomize next attack's outcome",
        "hiremercs": "Mercenary Contract: hire professional soldiers",
        "laststand": "Last Stand: emergency aid under 500 gold",
        "luckystrike": "Lucky Charm: guaranteed critical success",
        "megainvent": "Tech Core: advance multiple tech levels",
        "mintgold": "Gold Mint: generate large gold",
        "mirror": "Mirror status: reflects ANY attack",
        "nuke": "Nuclear attack (Warhead required)",
        "obliterate": "HyperLaser: obliterate a civilization",
        "propaganda": "Propaganda Kit: steal enemy soldiers",
        "sacrifice": "Destroy your civ and another (mutual destruction)",
        "shield": "Anti-Nuke Shield status",
        "superharvest": "Harvest Engine: massive food",
        "superspy": "Spy Network: elite espionage",
    }},
    "territory": {"name": "🗺️ Territory & Countryballs", "description": "Expansion, maps, collection", "commands": {
        "expand": "Claim a province (overseas needs navy)",
        "rapidexpansion": "Claim a province with soldiers only (2x cost)",
        "reclaim": "Fight rebel-held territory in a civil war (+30%)",
        "civilwar": "Your civil war status",
        "territories": "Your owned provinces",
        "states": "Global state ownership",
        "map": "World map (Refresh button)",
        "packs": "Countryball collection and progress",
        "openpacks": "Unlock countryballs for completed subregions",
        "activate": "Activate a countryball manager",
        "deactivate": "Deactivate a countryball manager",
        "evolve": "Check countryball evolution",
        "synergies": "Active countryball synergy bonuses",
    }},
    "industrial": {"name": "🏭 Industrial Revolution", "description": "Micromanagement challenge (once per player)", "commands": {
        "industrial_start": "Begin the revolution (confirmation required)",
        "industrial_status": "View all 25+ stats",
        "industrial_build": "Build a factory",
        "industrial_tech": "Research technology",
        "industrial_workers": "Train workers",
        "industrial_cleanup": "Reduce pollution",
        "industrial_railway": "Build railways",
        "industrial_transport": "Improve transport",
        "industrial_army": "Raise military protection",
        "industrial_policy": "Enact a new policy",
        "industrial_import": "Import raw materials",
        "industrial_export": "Export goods",
        "industrial_steam": "Research steam power",
        "industrial_mine": "Build a mine",
        "industrial_hospital": "Build a hospital",
        "industrial_school": "Build a school",
        "industrial_law": "Enforce law and order",
        "industrial_trade": "Diplomatic trade",
        "industrial_aid": "Request foreign aid",
        "industrial_suppress": "Suppress revolts",
        "industrial_bribe": "Bribe workers",
        "industrial_automate": "Automate factories",
        "industrial_upgrade": "Upgrade factories",
        "industrial_relief": "Disaster relief",
        "industrial_expand": "Expand cities",
        "industrial_banking": "Invest in banking (max 5 uses)",
        "industrial_nationalize": "Nationalize industry",
        "indushelp": "All Industrial Revolution commands",
    }},
    "admin": {"name": "🛡️ Admin", "description": "Owner/admin only", "commands": {
        "sync": "Sync slash commands (owner only)",
        "exportdb": "Export the legacy database file",
        "alliancecheck": "Check if two users share an alliance (owner only)",
        "fullreset": "New-season wipe of all game data (admin only)",
        "setbalance": "Set your civ gold (ADMIN_ALLOWED_IDS only)",
        "rust": "Toggle experimental Rust mode for this server (admin only)",
        "py": "Switch this server back to Python engine (admin only)",
    }},
}

class BasicCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self.groq_key = os.getenv('GROQ_API_KEY')
        self.openrouter_key = os.getenv('OPENROUTER')
        self.openai_key = os.getenv('OPENAI_API_KEY')
        # Groq uses short model IDs; OpenRouter uses org-prefixed paths
        self.groq_model = "qwen/qwen3-32b"
        self.openrouter_model = "meta-llama/llama-3.3-70b-instruct"
        self.model_switch_time = None
        self.rate_limited = False
        self.conversations = defaultdict(deque)
        self.last_interaction = {}
        self.saved_chats = set()

    # ---- Firestore-based territory helper ----
    def _get_all_owned_provinces(self) -> list:
        territories = self.db.get_all_territories()
        all_provinces = []
        for territory_name, data in territories.items():
            owner = data.get("owner_id")
            if owner:
                all_provinces.append(territory_name)
        return all_provinces

    def _get_conversation_history(self, user_id):
        history = []
        for msg in self.conversations[user_id]:
            history.append({
                "role": "user" if msg['is_user'] else "assistant",
                "content": msg['content']
            })
        return history

    def _update_conversation(self, user_id, is_user, content):
        now = datetime.now()
        self.last_interaction[user_id] = now
        self.conversations[user_id].append({
            "is_user": is_user,
            "content": content,
            "timestamp": now
        })
        if len(self.conversations[user_id]) > MAX_CONVERSATION_HISTORY:
            self.conversations[user_id].clear()
            return False
        if user_id not in self.saved_chats:
            expired_users = []
            for uid, last_time in list(self.last_interaction.items()):
                if (now - last_time).total_seconds() > CONVERSATION_TIMEOUT:
                    expired_users.append(uid)
            for uid in expired_users:
                try:
                    del self.conversations[uid]
                    del self.last_interaction[uid]
                except KeyError:
                    pass
        return True

    # =================================================================
    # RESET
    # =================================================================
    @commands.command(name='reset')
    async def reset_civilization(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You don't have a civilization to reset!")
            return
        embed = discord.Embed(
            title="⚠️ CIVILIZATION RESET CONFIRMATION",
            description="**This action is PERMANENT and cannot be undone!**",
            color=0xff0000
        )
        embed.add_field(
            name="You will lose:",
            value="• All resources and progress\n• Your military and population\n• Your territory and items\n• Your region and ideology",
            inline=False
        )
        embed.add_field(
            name="Confirmation Required:",
            value="Press **Reset my civilization** below within 60 seconds.",
            inline=False
        )
        embed.set_footer(text="This action cannot be reversed!")
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label="Reset my civilization",
                           cancel_label="Keep it")
        view.message = await ctx.send(embed=embed, view=view)
        await view.wait()
        try:
            if view.confirmed:
                if await self.bot.aciv.reset_civilization(user_id):
                    if user_id in self.saved_chats:
                        self.saved_chats.remove(user_id)
                    if user_id in self.conversations:
                        del self.conversations[user_id]
                    if user_id in self.last_interaction:
                        del self.last_interaction[user_id]
                    success_embed = discord.Embed(
                        title="🗑️ Civilization Reset",
                        description="Your civilization has been completely reset.",
                        color=0x00ff00
                    )
                    success_embed.add_field(
                        name="What's Next?",
                        value="Use `.start <name>` to create a new civilization and begin your journey again!",
                        inline=False
                    )
                    await ctx.send(embed=success_embed)
                else:
                    await ctx.send("❌ Failed to reset civilization. Please try again later.")
            else:
                await ctx.send("🛑 Reset cancelled. Your civilization is safe.")
        except Exception:
            logger.exception("Reset failed")
            await ctx.send("❌ Failed to reset civilization. Please try again later.")

    # =================================================================
    # SAVED CHAT
    # =================================================================
    @commands.command(name='sv')
    async def start_saved_chat(self, ctx):
        user_id = str(ctx.author.id)
        if user_id in self.saved_chats:
            await ctx.send("💾 You already have a saved chat running! Use `.svc` to close it.")
            return
        self.saved_chats.add(user_id)
        if user_id not in self.conversations:
            self.conversations[user_id] = deque()
            self.last_interaction[user_id] = datetime.now()
        embed = discord.Embed(
            title="💾 Saved Chat Started",
            description="Your conversation will now be saved until you use `.svc` to close it.",
            color=0x00ff00
        )
        embed.add_field(
            name="Features:",
            value="• No 30-minute timeout\n• Persistent across bot restarts\n• Up to 100 messages\n• Use `.svc` to close and delete",
            inline=False
        )
        await ctx.send(embed=embed)

    @commands.command(name='svc')
    async def close_saved_chat(self, ctx):
        user_id = str(ctx.author.id)
        if user_id not in self.saved_chats:
            await ctx.send("❌ You don't have a saved chat running! Use `.sv` to start one.")
            return
        if user_id in self.conversations:
            del self.conversations[user_id]
        if user_id in self.last_interaction:
            del self.last_interaction[user_id]
        self.saved_chats.remove(user_id)
        embed = discord.Embed(
            title="🗑️ Saved Chat Closed",
            description="Your saved chat has been closed and all conversation history deleted.",
            color=0x00ff00
        )
        await ctx.send(embed=embed)

    # =================================================================
    # AI LISTENER
    # =================================================================
    @commands.Cog.listener()
    async def on_message(self, message):
        if message.author.bot:
            return
        user_id = str(message.author.id)
        content = (message.content or "").strip()

        is_reply = False
        replied_message = None
        if getattr(message, "reference", None) and getattr(message.reference, "message_id", None):
            try:
                replied_message = await message.channel.fetch_message(message.reference.message_id)
                if replied_message and replied_message.author.id == self.bot.user.id:
                    is_reply = True
            except Exception as e:
                logger.error(f"Error fetching replied message: {e}")

        bot_mentioned = False
        try:
            mentions = getattr(message, "mentions", []) or []
            bot_mentioned = any((getattr(u, "id", None) == self.bot.user.id) for u in mentions)
        except Exception:
            bot_mentioned = False

        if not (bot_mentioned or is_reply):
            return

        if bot_mentioned:
            try:
                content = content.replace(f'<@{self.bot.user.id}>', '').strip()
            except Exception:
                pass

        if is_reply and user_id in self.conversations and len(self.conversations[user_id]) >= MAX_CONVERSATION_HISTORY:
            try:
                await message.reply("Chat limit reached! Starting new conversation.", mention_author=False)
            except Exception:
                logger.error("Failed to send chat limit message")
            if user_id in self.conversations:
                del self.conversations[user_id]
            if user_id in self.last_interaction:
                del self.last_interaction[user_id]
            return

        if bot_mentioned and not is_reply and user_id not in self.saved_chats:
            self.conversations[user_id] = deque()
            self.last_interaction[user_id] = datetime.now()

        if not content:
            if bot_mentioned:
                try:
                    await message.reply(embed=create_embed(
                        "🤖 NationBot Assistant",
                        "Hello! I'm here to help you with NationBot. Ask me about:\n"
                        "- Starting your civilization (`.start`)\n"
                        "- Managing resources (`.status`)\n"
                        "- Military commands (`.warhelp`)\n"
                        "- Victory conditions (`.victory`)\n"
                        "- Ideologies and strategies\n\n"
                        "Try asking: 'How do I declare war?' or 'What are the victory conditions?'",
                        discord.Color.blue()
                    ), mention_author=False)
                    self._update_conversation(user_id, False, "Hello! How can I assist with NationBot today?")
                except Exception:
                    logger.exception("Failed to send default mention reply")
            return

        civ = None
        try:
            civ = (await self.bot.aciv.get_civilization(user_id))
        except Exception:
            logger.exception("Failed to fetch civ for context")
            civ = None

        civ_status = ""
        if civ:
            try:
                civ_status = (
                    f"Player's Civilization: {civ['name']} (Ideology: {civ.get('ideology', 'none')})\n"
                    f"Resources: 🪙{format_number(civ['resources'].get('gold',0))} "
                    f"🌾{format_number(civ['resources'].get('food',0))} "
                    f"🪨{format_number(civ['resources'].get('stone',0))} "
                    f"🪵{format_number(civ['resources'].get('wood',0))}\n"
                    f"Military: ⚔️{format_number(civ['military'].get('soldiers',0))} "
                    f"🕵️{format_number(civ['military'].get('spies',0))}\n"
                )
            except Exception:
                civ_status = ""

        system_prompt = f"""You are NationBot, an AI assistant for a nation simulation game.
Players build civilizations, manage resources, wage wars, and form alliances.
Your role is to help players understand game mechanics and strategies.

{civ_status}

**CURRENT BALANCE (from config.py):**
- Economy gains use config.ECONOMY (gather base 5-20, cap 500k; tax nerfed).
- Soldier cost: 20 gold each.
- Expansion: large provinces (≥1M km²) cost 1 soldier per 2000 km² (small: 1 per 595 km²). Navy gives 25% off, airforce gives 50% off (land only).
- Territory factor: max 2.0x, coefficient 0.4.
- Tax has a HARD CAP of 150,000 per collection.
- Civil war triggers when happiness is low; rebels split your territories in half. You get +30% offensive boost when reclaiming.
- Victory conditions: Domination (80% of territories), Economic (500M gold & 100k GDP/citizen), Industrial (3 megaprojects & 6 policies), Conquest (all provinces), United Nations (alliance with 5 members). Use `.victory` to track your progress.

**FULL COMMAND LIST:**
- Basic: .start, .status, .rename, .color, .flag, .ideology, .regions, .reset, .sv, .svc, .warhelp, .updates, .victory
- Economy: .gather, .work, .farm, .mine, .harvest, .drill, .labor, .raidcaravan, .tax, .lottery, .invest, .advertise, .census, .recruit, .buysoldiers, .buytech, .cheerup, .cheer, .festival, .burn, .immigration, .buycard, .corporation, .megaproject, .policy, .policieshelp
- Military: .train, .find, .declare, .attack, .siege, .stealthbattle, .peace, .accept_peace, .addborder, .removeborder, .rectract, .retrieve, .borderinfo, .buildship, .buildplane, .tech, .trainboost, .navy, .airforce, .cards
- Diplomacy: .ally, .acceptally, .rejectally, .break, .send, .trade, .accepttrade, .rejecttrade, .mail, .inbox, .coalition
- Store: .store, .blackmarket, .inventory, .market, .auction
- HyperItems: .laststand, .sacrifice, .mirror, .nuke, .obliterate, .shield, .luckystrike, .propaganda, .hiremercs, .boosttech, .mintgold, .superharvest, .superspy, .megainvent, .backstab, .bomb
- Territory: .territories, .expand, .rapidexpansion, .states, .reclaim
- Countryballs: .openpacks, .evolve, .packs, .activate, .deactivate, .synergies
- Industrial: .industrial_start, .industrial_status, and 20+ industrial_* commands

**STRATEGY TIPS:**
- Build a navy before expanding overseas – it gives 25% off and is required for non-neighbour provinces.
- Airforce gives 50% off for land expansions.
- Use .buysoldiers to quickly raise an army (20 gold each).
- .immigration gives citizens but can trigger riots.
- Tax is capped – focus on active gathering and raids.
- Complete subregions to unlock countryballs for passive bonuses and synergies.
- Civil war splits your nation if happiness goes too low. Reclaim territories with `.reclaim`.
- Victory conditions: track progress with `.victory`.

You are helpful, encouraging, and strategic. Keep responses concise and focused on gameplay.
Address the player as 'President'.

IMPORTANT: Use Discord markdown formatting. Keep responses engaging but focused on the game.
"""

        try:
            messages = [{"role": "system", "content": system_prompt}]
            if user_id in self.conversations and self.conversations[user_id]:
                history = self._get_conversation_history(user_id)
                messages.extend(history)
            messages.append({"role": "user", "content": content})

            response = await self.generate_ai_response(messages)

            update_success = self._update_conversation(user_id, True, content)
            if not update_success:
                response += "\n\n💬 *Note: Chat history limit reached. Starting a new conversation.*"
                if user_id not in self.saved_chats:
                    self.conversations[user_id] = deque()
                    self.last_interaction[user_id] = datetime.now()

            self._update_conversation(user_id, False, response)

            try:
                await message.reply(response, mention_author=False)
            except Exception:
                try:
                    await message.channel.send(response)
                except Exception:
                    logger.exception("Failed to send AI response to channel")
        except Exception as e:
            logger.error(f"AI response error: {e}", exc_info=True)
            try:
                await message.reply("I'm having trouble thinking right now. Please try again later!", mention_author=False)
            except Exception:
                pass

    async def generate_ai_response(self, messages):
        # --- GROQ ---
        if self.groq_key:
            headers = {
                "Authorization": f"Bearer {self.groq_key}",
                "Content-Type": "application/json"
            }
            payload = {
                "model": self.groq_model,
                "messages": messages,
                "max_tokens": 500,
                "temperature": 0.7
            }
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        "https://api.groq.com/openai/v1/chat/completions",
                        headers=headers,
                        json=payload,
                        timeout=60
                    ) as response:
                        text = await response.text()
                        if response.status == 200:
                            data = await response.json()
                            return data['choices'][0]['message']['content']
                        raise Exception(f"Groq API error {response.status}: {text}")
            except Exception:
                logger.exception("Groq request failed")

        # --- OPENROUTER ---
        if self.openrouter_key:
            headers = {
                "Authorization": f"Bearer {self.openrouter_key}",
                "Content-Type": "application/json"
            }
            if self.rate_limited and self.model_switch_time and datetime.now() < self.model_switch_time:
                model = "moonshotai/kimi-k2:free"
            else:
                model = self.openrouter_model
                self.rate_limited = False

            payload = {
                "model": model,
                "messages": messages,
                "max_tokens": 500
            }

            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        "https://openrouter.ai/api/v1/chat/completions",
                        headers=headers, json=payload, timeout=60
                    ) as response:
                        text = await response.text()
                        if response.status == 200:
                            data = await response.json()
                            return data['choices'][0]['message']['content']
                        elif response.status == 429:
                            self.rate_limited = True
                            self.model_switch_time = datetime.now() + timedelta(hours=24)
                            logger.warning("OpenRouter rate limited; switching to fallback model for 24 hours")
                            payload["model"] = "moonshotai/kimi-k2:free"
                            async with session.post(
                                "https://openrouter.ai/api/v1/chat/completions",
                                headers=headers, json=payload, timeout=60
                            ) as fallback_response:
                                if fallback_response.status == 200:
                                    data = await fallback_response.json()
                                    return data['choices'][0]['message']['content']
                                errtxt = await fallback_response.text()
                                raise Exception(f"Fallback model failed: {fallback_response.status} - {errtxt}")
                        else:
                            raise Exception(f"OpenRouter API error {response.status}: {text}")
            except Exception:
                logger.exception("OpenRouter failed, will try OpenAI if available")

        # --- OPENAI ---
        if self.openai_key:
            headers = {
                "Authorization": f"Bearer {self.openai_key}",
                "Content-Type": "application/json"
            }
            payload = {
                "model": "gpt-3.5-turbo",
                "messages": messages,
                "max_tokens": 500,
                "temperature": 0.7
            }
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        "https://api.openai.com/v1/chat/completions",
                        headers=headers, json=payload, timeout=60
                    ) as response:
                        text = await response.text()
                        if response.status == 200:
                            data = await response.json()
                            return data['choices'][0]['message']['content']
                        raise Exception(f"OpenAI API error {response.status}: {text}")
            except Exception:
                logger.exception("OpenAI request failed")

        logger.error("No configured AI provider available or all providers failed")
        return ("AI is unavailable right now. Please make sure the bot has an API key set "
                "via GROQ_API_KEY, OPENROUTER, or OPENAI_API_KEY, and try again later.")

    # =================================================================
    # =================================================================
    # RENAME
    # =================================================================
    @commands.command(name='rename')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(new_name="New name for your civilization")
    async def rename_civilization(self, ctx, *, new_name: str = None):
        """Rename your civilization without changing any other game progress."""
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use .start <name>")
            return
        new_name = (new_name or "").strip()
        if not new_name:
            await ctx.send("❌ Usage: .rename <new civilization name>")
            return
        if len(new_name) > 64:
            await ctx.send("❌ Civilization names must be 64 characters or fewer.")
            return
        if any(ord(ch) < 32 for ch in new_name):
            await ctx.send("❌ That name contains invalid control characters.")
            return
        if new_name == civ.get("name"):
            await ctx.send("❌ Your civilization already has that name.")
            return
        old_name = civ.get("name", "Unknown")
        if (await self.bot.adb.update_civilization(user_id, {"name": new_name})):
            # If this nation is in a union, status/map use the shared union name.
            union = civ.get("union") or {}
            members = union.get("members") or []
            if len(members) >= 2:
                union_id = union.get("id")
                if union_id:
                    await self.bot.adb.update_document(
                        "unions", union_id, {"name": new_name})
                for member_id in members:
                    await self.bot.adb.update_document(
                        "civilizations", member_id,
                        {"union.name": new_name, "name": new_name})
                    self.civ_manager._invalidate_civ(str(member_id))
            else:
                self.civ_manager._invalidate_civ(user_id)
            await ctx.send(f"✅ Your civilization has been renamed from **{old_name}** to **{new_name}**.")
        else:
            await ctx.send("❌ Failed to rename your civilization. Please try again.")

    # =================================================================
    # COLOR + FLAG (nation customization)
    # =================================================================
    @commands.hybrid_command(name='color', aliases=['colour'])
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(value="Hex code (#ff0000), colour name (red), or reset")
    async def set_color(self, ctx, value: str = None):
        """Set your nation's colour on the map and status."""
        from bot.customize import NAMED_COLORS, civ_color, parse_color
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use .start <name>")
            return
        text = (value or "").strip()
        if not text:
            current = civ_color(civ)
            shown = f"`{current}`" if current else "auto (palette)"
            await ctx.send(
                f"🎨 **{civ.get('name', 'Your nation')}** map colour: {shown}\n"
                "Set it with `.color #ff0000`, `.color red`, or "
                "`.color reset` for the auto palette colour.\n"
                f"Names: {', '.join(sorted(NAMED_COLORS))}")
            return
        # In a union the colour is shared: setting it changes the
        # whole union's map colour (same rule as .rename/.flag).
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        targets = members if len(members) >= 2 else [user_id]
        union_note = " (union-wide)" if len(targets) > 1 else ""
        if text.lower() in ("reset", "auto", "clear", "none"):
            ok = True
            for target in targets:
                ok = await self.bot.adb.update_civilization(
                    target, {"map_color": None}) and ok
                self.civ_manager._invalidate_civ(target)
            if ok:
                await ctx.send("🎨 Map colour reset — back on the auto "
                               f"palette{union_note}. Check `.map`!")
            else:
                await ctx.send("❌ Failed to reset your colour. Try again.")
            return
        parsed = parse_color(text)
        if not parsed:
            await ctx.send(
                "❌ I don't know that colour. Use a hex code like "
                "`.color #ff0000`, a name like `.color purple`, or "
                "`.color reset`.")
            return
        ok = True
        for target in targets:
            ok = await self.bot.adb.update_civilization(
                target, {"map_color": parsed}) and ok
            self.civ_manager._invalidate_civ(target)
        if not ok:
            await ctx.send("❌ Failed to set your colour. Try again.")
            return
        note = ""
        try:
            others = await asyncio.to_thread(
                self.db.get_all_civilizations, 300)
            clash = [c.get("name") for c in others or []
                     if str(c.get("user_id")) not in targets
                     and civ_color(c) == parsed]
            if clash:
                note = (f"\n⚠️ Heads up: **{clash[0]}** uses the exact "
                        "same colour — the map may get confusing.")
        except Exception:
            pass
        await ctx.send(
            f"🎨 **{civ.get('name', 'Your nation')}** is now `{parsed}` "
            f"on the map{union_note}. Check `.map`!{note}")

    async def _download_flag_url(self, url):
        """Fetch an image URL with SSRF/size guards; returns raw bytes."""
        from bot.customize import MAX_FLAG_DOWNLOAD, FlagError, check_public_url
        await asyncio.to_thread(check_public_url, url)
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, allow_redirects=False) as resp:
                if resp.status in (301, 302, 303, 307, 308):
                    raise FlagError(
                        "That URL redirects — link the image directly, "
                        "or attach it to your message instead.")
                if resp.status != 200:
                    raise FlagError(
                        f"Couldn't download that image (HTTP {resp.status}).")
                if (resp.content_length or 0) > MAX_FLAG_DOWNLOAD:
                    raise FlagError("That image is too big (max 8 MB).")
                body = bytearray()
                async for chunk in resp.content.iter_chunked(65536):
                    body += chunk
                    if len(body) > MAX_FLAG_DOWNLOAD:
                        raise FlagError("That image is too big (max 8 MB).")
                return bytes(body)

    @commands.hybrid_command(name='flag')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(image="Flag image to upload",
                           url="…or a public image URL, or 'reset'")
    async def set_flag(self, ctx, image: Optional[discord.Attachment] = None,
                       *, url: str = None):
        """Set your flag: attach an image, give a URL, or reset."""
        from io import BytesIO

        from bot.customize import (MAX_FLAG_DOWNLOAD, FlagError, flag_bytes,
                                   process_flag_image)
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use .start <name>")
            return
        text = (url or "").strip()
        # Prefix use: the image rides on the message itself.
        attachment = image if isinstance(image, discord.Attachment) else None
        if attachment is None:
            atts = getattr(getattr(ctx, "message", None), "attachments", None) or []
            attachment = atts[0] if atts else None

        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        targets = members if len(members) >= 2 else [user_id]
        union_note = " (union-wide)" if len(targets) > 1 else ""
        if text.lower() in ("reset", "remove", "clear", "none"):
            ok = True
            for target in targets:
                ok = await self.bot.adb.update_civilization(target, {
                    "flag_image_b64": None, "flag_format": None,
                    "flag_updated_at": None}) and ok
                self.civ_manager._invalidate_civ(target)
            if ok:
                await ctx.send("🏳️ Flag removed — territory goes back "
                               f"to the map colour{union_note}.")
            else:
                await ctx.send("❌ Failed to remove your flag. Try again.")
            return

        if attachment is None and not text:
            raw, fmt = flag_bytes(civ)
            if raw:
                await ctx.send(
                    f"🚩 Current flag of **{civ.get('name', 'your nation')}**. "
                    "Attach a new image to change it, or `.flag reset`.",
                    file=discord.File(BytesIO(raw), filename=f"flag.{fmt}"))
            else:
                await ctx.send(
                    "🚩 No flag yet. Attach an image to `.flag` (PNG/JPG/"
                    "WebP/GIF), or `.flag <image-url>`. It fills your "
                    "territory on `.map` and shows on `.status`.")
            return

        try:
            if attachment is not None:
                if (attachment.size or 0) > MAX_FLAG_DOWNLOAD:
                    raise FlagError("That image is too big (max 8 MB).")
                if (attachment.filename or "").lower().endswith(".svg"):
                    raise FlagError(
                        "SVG flags aren't allowed — upload a PNG, JPG, "
                        "WebP or GIF instead.")
                raw = await attachment.read()
            else:
                raw = await self._download_flag_url(text)
            b64, fmt, size = await asyncio.to_thread(process_flag_image, raw)
        except FlagError as problem:  # message is user-facing by design
            await ctx.send(f"❌ {problem}")
            return
        except Exception:
            logger.exception("Flag download/process failed")
            await ctx.send("❌ Couldn't fetch/process that image. "
                           "Try attaching it directly.")
            return

        ok = True
        for target in targets:
            ok = await self.bot.adb.update_civilization(target, {
                "flag_image_b64": b64, "flag_format": fmt,
                "flag_updated_at": datetime.now(timezone.utc).isoformat()}
            ) and ok
            self.civ_manager._invalidate_civ(target)
        if not ok:
            await ctx.send("❌ Failed to save your flag. Try again.")
            return
        import base64 as _b64
        await ctx.send(
            f"🚩 Flag set for **{civ.get('name', 'your nation')}**"
            f"{union_note} ({size // 1024} KB stored). "
            "See it on `.map` and `.status`!",
            file=discord.File(BytesIO(_b64.b64decode(b64)),
                              filename=f"flag.{fmt}"))

    # FULL RESET
    @commands.command(name='fullreset')
    async def full_reset(self, ctx):
        """Admin-only new-season wipe."""
        allowed = {"1221063035842727998", "1477923077244457044"}
        if str(ctx.author.id) not in allowed:
            await ctx.send("❌ You are not authorized to start a new season.")
            return

        await ctx.send("⚠️ **FULL SEASON RESET** will wipe **ALL** persistent game data. Type **CONFIRM NEW SEASON** within 30 seconds.")

        def check(m):
            return m.author.id == ctx.author.id and m.channel.id == ctx.channel.id

        try:
            msg = await self.bot.wait_for("message", timeout=30, check=check)
            if msg.content.strip() != "CONFIRM NEW SEASON":
                await ctx.send("🛑 New-season reset cancelled.")
                return

            if not await self.bot.adb.full_reset():
                await ctx.send("❌ Full reset failed. Check the bot logs for the database error.")
                return

            # CivilizationManager only has _civ_cache. The old code referenced
            # a nonexistent _cache_timestamps attribute, which crashed AFTER
            # Firestore had already been wiped.
            self.civ_manager._civ_cache.clear()
            # Tutorial progress was wiped too; drop the listener's
            # recorded-tags memory or it would skip re-recording.
            tutorial_cog = self.bot.get_cog("TutorialCog")
            if tutorial_cog is not None:
                tutorial_cog.clear_recorded_cache()

            await ctx.send("🆕 **NEW SEASON STARTED.** All persistent NationBot game data has been wiped.")
        except asyncio.TimeoutError:
            await ctx.send("🕒 Confirmation timed out. Nothing was reset.")

    # OVERVIEW
    @commands.hybrid_command(name='overview')
    @commands.cooldown(1, 15, commands.BucketType.user)
    async def country_overview(self, ctx):
        """Create/open the public AI country overview page."""
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id, force=True)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use .start <name>")
            return

        # The web server owns the generated page. Keep the Discord command fast
        # by only returning the stable public slug URL.
        import re
        slug = re.sub(r'[^a-z0-9]+', '-', civ['name'].lower()).strip('-')[:48]
        if not slug:
            slug = user_id[-12:]

        base_url = os.getenv("WEBSITE_URL", "").rstrip("/")
        if not base_url:
            await ctx.send("❌ The website URL is not configured. Set WEBSITE_URL in the bot environment.")
            return

        await ctx.send(
            f"🌐 **{civ['name']} overview:** {base_url}/{slug}\n"
            f"Anyone with the link can view the AI-generated country overview."
        )

    # WARHELP
    # =================================================================
    @commands.hybrid_command(name='warhelp', aliases=['commands'])
    async def warhelp(self, ctx, category: str = None):
        categories = HELP_CATEGORIES

        if category is None:
            view = HelpView(ctx.author.id, categories)
            view.message = await ctx.send(
                embed=help_overview_embed(categories), view=view)
            return

        category_key = category.lower()
        if category_key not in categories:
            await ctx.send(f"❌ Unknown category `{category}`. Use `.warhelp` to see all categories.")
            return

        view = HelpView(ctx.author.id, categories)
        embeds = help_category_embeds(categories[category_key])
        view.message = await ctx.send(embed=embeds[0], view=view)
        for extra in embeds[1:]:
            await ctx.send(embed=extra)

    # =================================================================
    # UPDATES
    # =================================================================
    @commands.command(name='updates')
    async def show_updates(self, ctx):
        embed = discord.Embed(title="📅 NationBot Roadmap & Updates", color=discord.Color.blue())
        roadmap = (
            "**Phase 1: Core Stabilisation** (✅ Done)\n"
            "• Complete Firestore migration\n"
            "• Centralised config.py\n"
            "• Fix economy balance\n"
            "• Add corporation, megaproject, policy systems\n\n"
            "**Phase 2: Expansion & War Rework** (✅ Done)\n"
            "• State-based expansion\n"
            "• Navy/airforce integration\n"
            "• `.states` global ownership map\n\n"
            "**Phase 3: Victory Conditions** (✅ Done)\n"
            "• Domination, Economic, Industrial, Conquest, United Nations\n"
            "• `.victory` command to track progress\n\n"
            "**Phase 4: Civil War** (✅ Done)\n"
            "• Territory splits when happiness is low\n"
            "• AI-generated news articles\n"
            "• +30% offensive boost for the player"
        )
        embed.add_field(name="🗺️ Roadmap", value=roadmap, inline=False)

        updates = (
            "**v2.6.0**\n"
            "• Added full civil war system with territory splits\n"
            "• AI-generated news + Pollinations images on war outbreak\n"
            "• `.reclaim` command with +30% offensive boost\n"
            "• Happiness can go negative (-100)\n"
            "• Passive income scales down with negative happiness\n"
            "• Tax hard-capped at 150,000 per collection\n"
            "• AI models fixed (Groq + OpenRouter)\n"
            "• 5-second civ cache for speed\n\n"
            "**v2.5.0**\n"
            "• Added Victory Conditions system\n"
            "• Added `.victory` command\n"
            "• Added `.states` global map\n"
            "• Expansion has 25% repel chance\n"
            "• Added `.rapidexpansion`"
        )
        embed.add_field(name="📝 Update Log", value=updates, inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # VICTORY
    # =================================================================
    @commands.command(name='victory')
    async def show_victory_progress(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`.")
            return

        progress = (await self.bot.adb.get_victory_progress(user_id))
        if not progress:
            await ctx.send("❌ Victory conditions not available. Please try again later.")
            return

        embed = discord.Embed(
            title="🏆 Victory Progress",
            description=f"Progress toward victory for **{civ['name']}**\nComplete any one condition to win!",
            color=discord.Color.gold()
        )

        d = progress["domination"]
        bar = self._create_bar(d["progress"], d["target"])
        embed.add_field(
            name="⚔️ Domination",
            value=f"{bar} {d['owned']}/{d['threshold']} provinces ({d['progress']*100:.1f}%)",
            inline=False
        )

        e = progress["economic"]
        gold_bar = self._create_bar(e["gold"], e["target_gold"])
        gdp_bar = self._create_bar(e["gdp"], e["target_gdp"])
        embed.add_field(
            name="💰 Economic",
            value=f"{gold_bar} Gold: {format_number(e['gold'])}/{format_number(e['target_gold'])}\n"
                  f"{gdp_bar} GDP/citizen: {format_number(e['gdp'])}/{format_number(e['target_gdp'])}",
            inline=False
        )

        ind = progress["industrial"]
        mega_bar = self._create_bar(ind["megaprojects"], ind["target_megaprojects"])
        policy_bar = self._create_bar(ind["policies"], ind["target_policies"])
        embed.add_field(
            name="🏭 Industrial",
            value=f"{mega_bar} Megaprojects: {ind['megaprojects']}/{ind['target_megaprojects']}\n"
                  f"{policy_bar} Policies: {ind['policies']}/{ind['target_policies']}",
            inline=False
        )

        c = progress["conquest"]
        status = "✅ Complete" if c["completed"] else f"❌ {c['owned']}/{c['total']} provinces"
        embed.add_field(name="🌍 Conquest", value=f"Own all provinces: {status}", inline=False)

        un = progress["united_nations"]
        un_status = "✅ In alliance" if un["in_alliance"] else "❌ No alliance"
        embed.add_field(
            name="🕊️ United Nations",
            value=f"{un_status}\nMembers in your alliance: {un['members']}/{un['target']}",
            inline=False
        )

        embed.set_footer(text="Complete any one of these conditions to achieve victory!")
        await ctx.send(embed=embed)

    def _create_bar(self, current: float, target: float, length: int = 10) -> str:
        if target <= 0:
            return "▓" * length
        progress = min(1.0, current / target)
        filled = int(progress * length)
        bar = "▓" * filled + "░" * (length - filled)
        return bar

    # =================================================================
    # REGIONS
    # =================================================================
    @commands.command(name='regions')
    @app_commands.describe(region_name="Subregion to select (e.g., 'western europe')")
    async def regions_command(self, ctx, *, region_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return

        if not region_name:
            embed = discord.Embed(
                title="🌍 Available Subregions",
                description=("Choose a subregion to start your civilization. Each subregion provides unique bonuses. "
                             "Provinces are **unique** – once taken, no one else can claim it.\n\n"
                             "To select one, use `.regions <subregion_name>`."),
                color=0x00ff00
            )
            grouped = {}
            for sub in ALL_SUBREGIONS:
                continent = SUBREGION_TO_CONTINENT.get(sub, "Unknown")
                grouped.setdefault(continent, []).append(sub)
            all_owned = (await asyncio.to_thread(self._get_all_owned_provinces))
            for continent, sublist in grouped.items():
                available_subregions = []
                for sub in sorted(sublist):
                    provinces = PROVINCES.get(sub, [])
                    available = [p for p in provinces if p not in all_owned and p not in FORBIDDEN_START_PROVINCES]
                    if available:
                        available_subregions.append(sub)
                if available_subregions:
                    embed.add_field(name=continent, value=", ".join(available_subregions), inline=False)
                else:
                    embed.add_field(name=continent, value="*All subregions in this continent are fully claimed or not startable.*", inline=False)
            embed.set_footer(text=f"Your current region: {civ.get('region', 'None')}")
            await ctx.send(embed=embed)
            return

        input_name = region_name.strip().lower()
        matched_subregion = None
        for sub in ALL_SUBREGIONS:
            if sub.lower() == input_name:
                matched_subregion = sub
                break
        if not matched_subregion:
            for sub in ALL_SUBREGIONS:
                if input_name in sub.lower():
                    matched_subregion = sub
                    break
        if not matched_subregion:
            await ctx.send(f"❌ Unknown subregion: `{region_name}`. Use `.regions` to see available subregions.")
            return

        if civ.get('region'):
            await ctx.send(f"❌ You've already selected the **{civ['region']}** region. Region selection cannot be changed.")
            return

        provinces_in_subregion = PROVINCES.get(matched_subregion, [])
        if not provinces_in_subregion:
            await ctx.send(f"❌ Subregion **{matched_subregion}** has no provinces.")
            return

        all_owned = (await asyncio.to_thread(self._get_all_owned_provinces))
        available_provinces = [p for p in provinces_in_subregion if p not in all_owned and p not in FORBIDDEN_START_PROVINCES]

        if not available_provinces:
            await ctx.send(f"❌ All startable provinces in **{matched_subregion}** have already been claimed.")
            return

        chosen_province = random.choice(available_provinces)
        continent = SUBREGION_TO_CONTINENT.get(matched_subregion, "Unknown")
        continent_bonuses = {
            "Europe": {"gold": 300, "tech_level": 1},
            "Asia": {"food": 200, "population": 50},
            "Africa": {"stone": 150, "wood": 150},
            "North America": {"gold": 200, "food": 200},
            "South America": {"food": 300, "wood": 100},
            "Oceania": {"food": 250, "happiness": 15},
            "Antarctica": {"research": 25},
            "Unknown": {"gold": 100, "food": 100}
        }
        bonuses = continent_bonuses.get(continent, continent_bonuses["Unknown"])

        updated_resources = civ['resources'].copy()
        updated_population = civ['population'].copy()
        for resource, amount in bonuses.items():
            if resource in updated_resources:
                updated_resources[resource] += amount
            elif resource == "population":
                updated_population['citizens'] += amount
            elif resource == "happiness":
                updated_population['happiness'] = min(100, updated_population['happiness'] + amount)
            elif resource == "research":
                current_bonuses = civ.get('bonuses', {})
                current_bonuses['research_speed'] = current_bonuses.get('research_speed', 0) + amount
                (await self.bot.adb.update_civilization(user_id, {'bonuses': current_bonuses}))

        update_data = {
            'region': matched_subregion,
            'resources': updated_resources,
            'population': updated_population,
        }

        if (await self.bot.adb.update_civilization(user_id, update_data)):
            territory_cog = self.bot.get_cog("TerritoryCog")
            if territory_cog:
                success = territory_cog._add_province(user_id, chosen_province)
                if not success:
                    await ctx.send("❌ Failed to assign starting province. Please contact an admin.")
                    return
            else:
                await ctx.send("❌ Territory system not available. Please contact an admin.")
                return

            area = territory_cog.province_areas.get(chosen_province, 1000) if territory_cog else 1000
            bonus_text = ", ".join([f"+{amount} {resource}" for resource, amount in bonuses.items()])
            embed = discord.Embed(
                title=f"🌍 Region Selected: {matched_subregion}",
                description=f"Your civilization is now established in **{matched_subregion}** ({continent}).",
                color=0x00ff00
            )
            embed.add_field(name="Bonuses Applied", value=bonus_text, inline=False)
            embed.add_field(name="🏛️ Starting Province", value=f"You have been granted **{chosen_province}** (area: {area:,} km²).", inline=False)
            embed.add_field(name="🎉 Nation Complete!", value="Use `.status` to view your complete stats and `.warhelp` to see all available commands.", inline=False)
            await ctx.send(embed=embed)
        else:
            await ctx.send("❌ Failed to update your region. Please try again later.")

    # =================================================================
    # START
    # =================================================================
    @commands.command(name='start')
    @app_commands.describe(civ_name="Name of your civilization")
    async def start_civilization(self, ctx, *, civ_name: str = None):
        if not civ_name:
            await ctx.send("❌ Please provide a civilization name: `.start <civilization_name>`")
            return
        user_id = str(ctx.author.id)
        if (await self.bot.aciv.get_civilization(user_id)):
            await ctx.send("❌ You already have a civilization! Use `.status` to view it.")
            return
        intro_art = get_ascii_art("civilization_start")
        founding_events = [
            ("🏛️ **Golden Dawn**: Your people discovered ancient gold deposits!", {"gold": 200}),
            ("🌾 **Fertile Lands**: Blessed with rich soil for farming!", {"food": 300}),
            ("🏗️ **Master Builders**: Your citizens are natural architects!", {"stone": 150, "wood": 150}),
            ("👥 **Population Boom**: Word of your great leadership spreads!", {"population": 50}),
            ("⚡ **Lightning Strike**: A divine sign brings good fortune!", {"gold": 100, "happiness": 20})
        ]
        event_text, bonus_resources = random.choice(founding_events)
        name_bonuses = {}
        special_message = ""
        if "ink" in civ_name.lower():
            name_bonuses["luck_bonus"] = 5
            special_message = "🖋️ *The pen will never forget your work.* (+5% luck)"
        elif "pen" in civ_name.lower():
            name_bonuses["diplomacy_bonus"] = 5
            special_message = "🖋️ *The pen is mightier than the sword.* (+5% diplomacy success)"
        hyper_item = None
        if random.random() < 0.05:
            common_items = ["Lucky Charm", "Propaganda Kit", "Mercenary Contract"]
            hyper_item = random.choice(common_items)
        (await self.bot.aciv.create_civilization(
            user_id, civ_name, bonus_resources, name_bonuses, hyper_item,
            discord_username=getattr(ctx.author, "name", None),
            discord_display_name=getattr(ctx.author, "display_name", None)))
        embed = discord.Embed(title=f"🏛️ The Founding of {civ_name}", description=f"{intro_art}\n\n{event_text}\n{special_message}", color=0x00ff00)
        if hyper_item:
            embed.add_field(name="🎁 Rare Discovery!", value=f"Your scouts found a **{hyper_item}**! This powerful item unlocks special abilities.", inline=False)
        embed.add_field(name="📋 Next Steps", value="Choose your government ideology with `.ideology <type>`\nSelect your region with `.regions`\nView your status with `.status`\nTrack your victory progress with `.victory`", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # IDEOLOGY
    # =================================================================
    @commands.command(name='ideology')
    @app_commands.describe(ideology_type="Government ideology")
    @app_commands.choices(ideology_type=[
        app_commands.Choice(name="fascism", value="fascism"),
        app_commands.Choice(name="democracy", value="democracy"),
        app_commands.Choice(name="communism", value="communism"),
        app_commands.Choice(name="theocracy", value="theocracy"),
        app_commands.Choice(name="anarchy", value="anarchy"),
        app_commands.Choice(name="destruction", value="destruction"),
        app_commands.Choice(name="pacifist", value="pacifist"),
        app_commands.Choice(name="socialism", value="socialism"),
        app_commands.Choice(name="terrorism", value="terrorism"),
        app_commands.Choice(name="capitalism", value="capitalism"),
        app_commands.Choice(name="federalism", value="federalism"),
        app_commands.Choice(name="monarchy", value="monarchy"),
    ])
    async def choose_ideology(self, ctx, ideology_type: Optional[Literal["fascism", "democracy", "communism", "theocracy", "anarchy", "destruction", "pacifist", "socialism", "terrorism", "capitalism", "federalism", "monarchy"]] = None):
        if not ideology_type:
            ideologies = {
                "fascism": "+25% soldier training speed, -15% diplomacy success, -10% luck",
                "democracy": "+20% happiness, +10% trade profit, slower soldier training (-15%)",
                "communism": "Equal resource distribution (+10% citizen productivity), -10% tech speed",
                "theocracy": "+15% propaganda success, +5% happiness, -10% tech speed",
                "anarchy": "Random events happen twice as often, 0 soldier upkeep, -20% spy success",
                "destruction": "+35% combat strength, +40% soldier training, -25% resources, -30% happiness, -50% diplomacy",
                "pacifist": "+35% happiness, +25% population growth, +20% trade profit, -60% soldier training, -40% combat, +25% diplomacy",
                "socialism": "+15% citizen productivity, +10% happiness from welfare, -10% trade profit",
                "terrorism": "+40% guerrilla/raid effectiveness, +30% spy success, -50% diplomacy, increases unrest",
                "capitalism": "+20% trade profit, +15% gold generation, -10% happiness due to inequality",
                "federalism": "+10% stability, +10% diplomacy, +5% regional production, minor tech tradeoffs",
                "monarchy": "+10% loyalty/happiness, +10% soldier morale, -10% reform speed"
            }
            embed = discord.Embed(title="🏛️ Government Ideologies", color=0x0099ff)
            for name, description in ideologies.items():
                embed.add_field(name=name.capitalize(), value=description, inline=False)
            embed.add_field(name="Usage", value="`.ideology <type>`", inline=False)
            await ctx.send(embed=embed)
            return
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return
        if civ.get('ideology'):
            await ctx.send("❌ You have already chosen an ideology! It cannot be changed.")
            return
        ideology_type = ideology_type.lower()
        valid_ideologies = ["fascism", "democracy", "communism", "theocracy", "anarchy", "destruction", "pacifist", "socialism", "terrorism", "capitalism", "federalism", "monarchy"]
        if ideology_type not in valid_ideologies:
            await ctx.send(f"❌ Invalid ideology! Choose from: {', '.join(valid_ideologies)}")
            return
        (await self.bot.aciv.set_ideology(user_id, ideology_type))
        ideology_descriptions = {
            "fascism": "⚔️ **Fascism**: Your military grows strong, but diplomacy suffers.",
            "democracy": "🗳️ **Democracy**: Your people are happy and trade flourishes.",
            "communism": "🏭 **Communism**: Workers unite for the collective good.",
            "theocracy": "⛪ **Theocracy**: Divine blessing guides your civilization.",
            "anarchy": "💥 **Anarchy**: Chaos reigns, but freedom has no limits.",
            "destruction": "💥 **Destruction**: Y o u. m o n s t e r.",
            "pacifist": "🕊️ **Pacifist**: Your civilization thrives in peace and harmony.",
            "socialism": "🤝 **Socialism**: Welfare and shared prosperity — steady growth, modest trade penalties.",
            "terrorism": "🔥 **Terrorism**: Operates from the shadows — excels at raids and covert ops but ruins diplomacy.",
            "capitalism": "💹 **Capitalism**: Commerce and wealth generation reign; inequality can lower happiness.",
            "federalism": "🏛️ **Federalism**: Regions manage themselves well — improved stability and diplomacy.",
            "monarchy": "👑 **Monarchy**: Tradition and loyalty strengthen your rule; reforms are slower."
        }
        embed = discord.Embed(title=f"🏛️ Ideology Chosen: {ideology_type.capitalize()}", description=ideology_descriptions[ideology_type], color=0x00ff00)
        embed.add_field(name="🎉 Nation Almost Complete!", value="Your civilization is nearly ready! **Select your region with `.regions`** to complete your nation setup and receive regional bonuses.", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # LEADERBOARD
    # =================================================================
    def _leaderboard_rows_sync(self, civs):
        # Bulk power+prestige assembly: one prestige stream total.
        # This used to cost 3 doc reads per civ (civ doc, prestige
        # doc inside the power calc, prestige doc again for display).
        powers = self.civ_manager.get_powers_for_civs(civs)
        rows = []
        for civ in civs:
            uid = civ.get("user_id")
            if not uid:
                continue
            power, prestige_pts = powers.get(str(uid), (0, 0))
            rows.append((power, civ.get("name", "Unknown"),
                         len(civ.get("owned_territories") or []),
                         (civ.get("resources") or {}).get("gold", 0),
                         prestige_pts))
        rows.sort(reverse=True)
        return rows[:50]

    async def leaderboard_pages(self):
        civs = await self.bot.adb.get_all_civilizations()
        rows = await asyncio.to_thread(self._leaderboard_rows_sync, civs)
        if not rows:
            return [discord.Embed(
                title="👑 Leaderboard",
                description="No civilizations yet — be the first with `.start`!",
                color=discord.Color.gold())]
        medals = {0: "🥇", 1: "🥈", 2: "🥉"}
        pages = []
        for start in range(0, len(rows), 10):
            embed = discord.Embed(
                title="👑 Leaderboard — Top Civilizations",
                color=discord.Color.gold())
            lines = []
            for i, (power, name, territories, gold, prestige_pts) in enumerate(
                    rows[start:start + 10], start=start):
                lines.append(
                    f"{medals.get(i, f'#{i + 1}')} **{name}** — "
                    f"{format_number(power)} power · "
                    f"{territories} territories · "
                    f"🪙 {format_number(gold)}"
                    + (f" · 🌟 {prestige_pts}" if prestige_pts else ""))
            embed.description = "\n".join(lines)
            embed.set_footer(
                text=f"Page {start // 10 + 1}/{(len(rows) + 9) // 10}")
            pages.append(embed)
        return pages

    @commands.hybrid_command(name='leaderboard', aliases=['lb'])
    async def leaderboard(self, ctx):
        pages = await self.leaderboard_pages()
        view = PaginatorView(ctx.author.id, pages) if len(pages) > 1 else None
        msg = await ctx.send(embed=pages[0], view=view)
        if view is not None:
            view.message = msg

    # =================================================================
    # STATUS
    # =================================================================
    @commands.command(name='status')
    async def civilization_status(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You don't have a civilization yet! Use `.start <name>` to begin.")
            return
        embed = discord.Embed(
            title=f"🏛️ {civ['name']}",
            description=f"**Leader**: {ctx.author.name}\n**Ideology**: {civ['ideology'].capitalize() if civ.get('ideology') else 'None'}\n**Region**: {civ.get('region', 'Not selected')}",
            color=0x0099ff
        )
        resources = civ['resources']
        embed.add_field(
            name="💰 Resources",
            value=(f"🪙 Gold: {format_number(resources['gold'])}\n"
                   f"🌾 Food: {format_number(resources['food'])}\n"
                   f"🪨 Stone: {format_number(resources['stone'])}\n"
                   f"🪵 Wood: {format_number(resources['wood'])}"),
            inline=True
        )
        population = civ['population']
        military = civ['military']
        embed.add_field(
            name="👥 Population & Military",
            value=(f"👤 Citizens: {format_number(population['citizens'])}\n"
                   f"😊 Happiness: {population['happiness']}%\n"
                   f"🍽️ Hunger: {population['hunger']}%\n"
                   f"⚔️ Soldiers: {format_number(military['soldiers'])}\n"
                   f"🕵️ Spies: {format_number(military['spies'])}"),
            inline=True
        )
        territory = civ['territory']
        hyper_items = civ.get('hyper_items', [])
        embed.add_field(
            name="🗺️ Territory & Items",
            value=(f"🏞️ Land Size: {format_number(territory['land_size'])} km²\n"
                   f"🎁 HyperItems: {len(hyper_items)}\n" +
                   ("\n".join(f"• {item}" for item in hyper_items[:5]) + ("..." if len(hyper_items) > 5 else ""))),
            inline=True
        )

        # Civil war status
        cw = civ.get('civil_war') or {}
        if cw.get('active'):
            embed.add_field(
                name="⚠️ CIVIL WAR ACTIVE",
                value=(f"Rebel territories: {len(cw.get('rebel_territories', []))}\n"
                       f"Rebel strength: {cw.get('rebel_strength', 0)}\n"
                       f"Use `.reclaim <territory>` to fight back."),
                inline=False
            )
        await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(BasicCommands(bot))
