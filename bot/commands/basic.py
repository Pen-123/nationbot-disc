import random
import time
import math
import discord
import os
import aiohttp
import contextlib
import asyncio
import logging
import json
from typing import List, Optional
from datetime import datetime, timedelta, timezone
from collections import defaultdict, deque
from discord.ext import commands
from discord import app_commands
from bot.utils import format_number, get_ascii_art, create_embed
from bot import config
from bot.views import AuthorOnlyView, ConfirmView, PaginatorView

# Import subregion data from territory.py
from bot.commands.territory import PROVINCES, SUBREGION_TO_CONTINENT, FORBIDDEN_START_PROVINCES
from bot.regions import ALL_SUBREGIONS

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
        description="Dot commands are the main way to play "
                    "(`.attack`, `.move`, …). Every command also "
                    "works as grouped slash: `/war`, `/economy`, "
                    "`/diplomacy`, `/nation`, `/progress`, "
                    "`/info`, `/admin`, `/union`, `/industry`, "
                    "`/casino`, `/hyper`, `/military`, "
                    "`/commerce`, `/customize` "
                    "(e.g. `/war attack`, "
                    "`/hyper nuke`).\n"
                    "Pick a category from the menu below, or use "
                    "`.warhelp <category>`.",
        color=discord.Color.blue(),
    )
    lines = [f"**{d['name']}** ({len(d['commands'])}) – *{d['description']}*"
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



# Every registered command (199 top-level + 20 group subcommands) in
# exactly one category. tests/test_polish_phase3.py asserts coverage
# against the real bot assembly, so adding a command without a
# warhelp entry fails CI. Aliases shown in parentheses.
HELP_CATEGORIES = {
    "basic": {"name": "🏛️ Basic", "description": "Start and manage your civilization", "commands": {
        "start": "Found your civilization: .start <name> (names are unique)",
        "status": "Your profile hub: resources, streak, wonders, prestige (alias: .profile)",
        "card": "Shareable profile card image: .card (yours) or .card <nation/@user>",
        "rename": "Rename your civilization: .rename <new name> (union-wide in a union)",
        "color": "Set your map colour (.color #ff0000 / red / reset; union-wide)",
        "flag": "Set your flag image (attach an image, URL, or reset; union-wide)",
        "flageditor": "Design your flag in Discord: pattern + colours, live preview (.flag editor)",
        "ideology": "Choose your government ideology (one-time; .ideology lists options)",
        "regions": "View subregions / pick yours once: .regions <subregion>",
        "reset": "Delete YOUR civilization (confirm buttons; irreversible; leave union first)",
        "overview": "Public AI country overview page link for your nation",
        "link": "One-time website login code for /app (DM; alias .weblogin)",
        "dashboard": "Stable website link: interactive map + dashboard (alias .site)",
        "notifications": "Mute announcement pings: .notifications [wars|rebels|economy|all] on/off",
        "victory": "Your progress toward each victory condition",
        "warhelp": "This help menu: .warhelp [category] (alias: .commands)",
        "ping": "Latency check: gateway, REST, DB + event-loop lag (host vs code verdict)",
        "help": "Default discord.py help",
        "updates": "Roadmap and update log",
        "sv": "Start a saved AI chat (no 30-min timeout; in-memory only)",
        "svc": "Close and delete your saved AI chat (confirm buttons)",
    }},
    "progression": {"name": "📈 Progression", "description": "Quests, streaks, seasons, wonders, prestige", "commands": {
        "tutorial": "Guided 8-step tutorial: .tutorial claim / skip (skip forfeits rewards)",
        "daily": "Daily login streak: .daily claim (resets 00:00 UTC)",
        "quests": "Today's 3 daily quests and progress",
        "questclaim": "Claim completed daily quests (double-claim safe)",
        "achievements": "Achievements, progress and title (alias: .ach)",
        "leaderboard": "Top civilizations by power with @usernames, paginated (alias: .lb)",
        "wonders": "Browse/build 8 wonders for permanent buffs (.wonders <id>)",
        "event": "Choice event: pick 1 of 3 button outcomes (6h cooldown)",
        "season": "Weekly standings; .season info/archive = big season + soft reset (admin start/end)",
        "language": "Pick language en/ar/ur/es (buttons) for dashboard + season strings",
        "seasonclaim": "Claim last week's top-3 season reward (after Mon 00:00 UTC)",
        "techtree": "Tech tiers: select track + Research (.techtree ground preselects)",
        "research": "Tech BRANCHES: military/economy/naval/air/industry, RP + exclusive doctrines",
        "refugees": "Refugee flows: accept/reject arrivals, workforce bonus, return home",
        "crisis": "Era crisis (plague/famine/revolt/crash): pick a response",
        "prestige": "Reset civ for permanent prestige points (+1%/pt, cap +25%)",
    }},
    "economy": {"name": "💰 Economy", "description": "Gather, tax, trade goods, grow", "commands": {
        "advertise": "Campaigns to attract citizens",
        "burn": "Burn excess resources down to 1,000 each (yes-confirm)",
        "census": "Gold and population snapshot",
        "cheer": "Boost happiness (50 gold)",
        "cheerup": "Boost happiness toward 100 (2000 gold)",
        "drill": "Extract rare minerals (Tech 2+)",
        "drive": "Unemploy citizens, freeing them from work",
        "farm": "Farm food for your civilization",
        "festival": "Grand festival to boost happiness",
        "gather": "Gather random resources from your territory",
        "globaltrade": "Trade 10,000+ of a resource for a random other (Tech 3+)",
        "harvest": "Large harvest",
        "immigration": "Open borders for citizens (protest/riot risk)",
        "investmentbank": "Deposit/withdraw/balance — hourly interest",
        "labor": "Forced labor for wood/stone (Tech 3+; alias: .labour)",
        "lottery": "Gamble gold for the jackpot",
        "mine": "Mine stone and wood",
        "raidcaravan": "Raid NPC merchant caravans",
        "sell": "Sell a hyper item by name (see .inventory)",
        "tax": "🧾 Passive hourly tax: .tax summary/settle, .tax <0-30> rate",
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
        "code": "Coding projects for gold, one at a time (virus/website/messenger)",
        "extrastore": "Extra store: weapons and crypto miners (limited stock)",
        "darkweb": "Dark web items (scam risk)",
        "extrainventory": "Your extra-economy inventory",
        "slots": "Slot machine (stake only taken on a loss)",
        "blackjack": "Blackjack vs the house (stake only taken on a loss)",
        "extracards": "Card gambling (stake only taken on a loss)",
        "extragamble": "Coin-flip style gamble (stake only taken on a loss)",
        "rob": "Rob a player for 100-300 gold (50% success; no legit job)",
        "arrest": "Arrest a player, seize up to 200 gold (police job only)",
    }},
    "military": {"name": "⚔️ Military & War", "description": "Armies, navy, airforce, wars and peace", "commands": {
        "recruit": "Convert citizens into soldiers",
        "buysoldiers": "Soldier market: finite supply, +4,000/hour, price rises as it drains; bots buy too",
        "buytech": "Buy a general tech level, 2000 gold, max 10 (alias: .buylevel)",
        "tech": "Upgrade branch tech: ground/naval/air (500 gold/level)",
        "train": "Train military units (2min cooldown)",
        "trainboost": "Soldier training level up (max 3)",
        "find": "Search for wandering soldiers (1min cooldown)",
        "justify": "📜 Justify war FIRST: .justify <nation> pick conquest/liberation/puppet, 1 min, then declare",
        "declare": "Declare war (needs ready .justify; border them, or ⚓ port = anywhere)",
        "annexland": "🏆 Victory settlement: .annex <nation> annex land 50/prov (1k cap) OR puppet OR liberate",
        "puppet": "🎭 Puppet a losing nation: 500g, tribute ≤1,000/15min (less if rich; bots accept only losing)",
        "independence": "🕊️ Puppet: independence war vs overlord (+30 score = free)",
        "rivalry": "🔥 Head-to-head: .rivalry [nation] — wars, W-L-D, provinces, revenge",
        "cities": "🏙️ Cities & victory points: .cities [province|city|nation] — tax/manpower value",
        "rematch": "🔥 .rematch <nation> — lost last war? Revenge justify in 30s, then declare",
        "attack": "Attack nation OR province: .attack central mexico 10 naval (5s cooldown)",
        "autoattack": "🤖 Auto-attack nation/province: capped 12 repeats/30s, stop/status buttons",
        "buildport": "⚓ Build a port: 5,000 gold ONE-TIME, then attack overseas ANY country (alias: .port)",
        "stance": "Your defensive tactic stance (.stance flank)",
        "tactics": "AI tactics MENU + battle tactic matrix: exact battle simulation (same rolls/modifiers as .attack), launch",
        "formations": "List military formations/tactics for .tactics (land/sea/air)",
        "campaign": "Province capture meters 0/25/50/75/100 + direct strategy needed",
        "warfilm": "Render whole-war recap video from campaign story",
        "siege": "Lay siege to an enemy (10s cooldown)",
        "stealthbattle": "Spy-based stealth attack (15s cooldown)",
        "wars": "Your wars, war score, peace/tribute buttons",
        "warpreview": "War GIF: .warpreview = your war, all = picker, or [name|id|nation|@player|test]",
        "warname": "Rename your active war (principals/admins)",
        "lastbattle": "Battle report image of your last battle",
        "peace": "Offer plain peace (buttons/DM; terms via .wars/.peacedraft)",
        "accept_peace": "Accept a peace offer (no arg = latest incoming)",
        "addborder": "Build a defensive border (3min cooldown)",
        "borderinfo": "Border status and strength",
        "rectract": "Assign soldiers to the border (alias: .retract)",
        "retrieve": "Retrieve soldiers from the border",
        "removeborder": "Remove border, retrieve soldiers (1min cooldown)",
        "fleet": "🚢 Fleets: .fleet deploy/move <zone>/blockade|bombard <nation>/intercept/patrol/recall/zones",
        "squadron": "✈️ Squadrons: .squadron deploy/move <zone>/bombard <nation>/intercept/patrol/recall",
        "spectate": "👀 Watch a war live: .spectate [war|nation] · follow = updates + warpreview here",
        "livewar": "📺 Live war website link for a war (alias: .watchwar)",
        "navy": "Your navy fleet",
        "buildship": "Build navy ships",
        "navalattack": "Naval attack on an enemy (5s cooldown)",
        "navalblockade": "Blockade an enemy's coast",
        "airforce": "Your airforce fleet",
        "buildplane": "Build airforce planes",
        "airattack": "Air strike on an enemy (5s cooldown)",
        "cards": "View or use your purchased cards",
    }},
    "diplomacy": {"name": "🤝 Diplomacy", "description": "Alliances, trade, peace deals, mail", "commands": {
        "ally": "Ally with a nation: .ally <nation> [pact name] — many alliances at once, bots roll accept/reject (odds shown)",
        "allies": "List ALL your alliances/pacts + union partners (bot tiers shown)",
        "acceptally": "Accept an alliance proposal (no ID needed)",
        "rejectally": "Reject an alliance proposal (no ID needed)",
        "break": "Break one pact: .break <nation> (-10 happiness, other alliances untouched)",
        "leavealliance": "Leave a group alliance: .leavealliance [name] (-10 happiness)",
        "pact": "Faction: create/join/war/sneak/peace/aid/discuss — alliance wars; .pact discuss = leader menu + memory",
        "coalition": "Join ally's war .coalition @ally; call allies into yours .coalition call [ally]; leave = separate peace",
        "acceptcall": "Answer a call to war (join your ally's war)",
        "rejectcall": "Decline a call to war",
        "trade": "Propose a trade: .trade @player gold 500 food 300 (24h expiry)",
        "traderoute": "Standing caravan route: .traderoute <nation> — BOTH earn gold/day, paid hourly; break <nation> ends it",
        "acceptroute": "Accept a trade-route proposal (no ID needed if only one)",
        "rejectroute": "Reject a trade-route proposal (no ID needed if only one)",
        "traderoutes": "Your trade routes + embargoes and what they earn",
        "embargo": "Embargo a nation: blocks routes/.trade both ways (gold + daily upkeep; run again to lift)",
        "accepttrade": "Accept a trade (no ID needed; balances re-checked)",
        "rejecttrade": "Reject a trade (no ID needed)",
        "myoffers": "Your pending peace/ceasefire offers (sent + received)",
        "send": "Send resources: .send @player gold 500 (90% arrives, 95% allied)",
        "mail": "Send a diplomatic message: .mail @player <message>",
        "inbox": "Pending proposals and diplomatic messages",
        "peacedraft": "Draft a peace deal (territory/resources/ceasefire)",
        "peaceinfo": "Details of a peace offer (no ID needed if only one)",
        "acceptpeace": "Accept a peace/ceasefire offer (no ID needed)",
        "rejectpeace": "Reject a peace/ceasefire offer (no ID needed)",
        "simplepeace": "Simple permanent peace, no terms (alias: .sp)",
        "forcepeace": "🏳️ Force peace: captured ≥60% of their start land + lead +30, no consent, vs bots too",
        "force": "🏳️ .force peace <nation> — two-word spelling of .forcepeace",
        "ceasefire": "Propose a ceasefire: .ceasefire @player 24",
        "breakceasefire": "Break a ceasefire (-15 happiness, war resumes)",
        "ceasefires": "List active ceasefires",
    }},
    "unions": {"name": "🔗 Unions & Espionage", "description": "Merge nations; spy on rivals", "commands": {
        "unite": "Propose a union: .unite @player [name] (24h expiry)",
        "acceptunite": "Accept a union request (buttons work too)",
        "declineunite": "Decline a union request",
        "leave": "Leave union: 500 gold, equal split, names restored",
        "annex": "Propose annexing a province: .annex Spain (buttons, 24h expiry)",
        "acceptannex": "Accept an annex request (buttons or no-arg)",
        "declineannex": "Decline an annex request (buttons or no-arg)",
        "spy": "🕵️ Espionage: .spy <nation> scout/sabotage/steal/stealtech/propaganda (buttons or direct)",
        "spyname": "Espionage by civilization name",
        "counterintel": "🛡️ .counterintel — 24h shield vs enemy spies (200g, −15% their success)",
        "duel": "🥊 .duel <nation> [wager] — wagered exhibition battle, no land lost; .duel record",
        "tournament": "🏆 .tournament join/fill/start — 4–8 nation bracket, champion takes pool + title",
        "congress": "🏛️ .congress propose sanctions/embargo/aid/condemn <nation>; .congress vote yes/no",
        "focus": "🎯 .focus — national focus tree (military/economy/statecraft); .focus <id> starts a timed focus",
        "decisions": "📋 .decisions — timed decision missions; .decisions <id> take, .decisions claim",
        "bonds": "💸 .bonds issue <amount> — war bonds/loans (+25% due in 7d); .bonds repay",
        "loan": "🏦 .loan offer <nation> <amt> [days] [interest%] / .loan un <amt> [days≤3, max 500k] / .loan repay [amt]",
        "loans": "🏦 .loans — loan ledger, credit score, due-soon warnings",
        "bank": "🏦 .bank — Nationsbank account + credit cards Normal→Black, gold-back cashback",
        "advisor": "🤖 .advisor rich/expand/defend — advice only; confirm ONE action, no loop",
        "dynasty": "👑 .dynasty — ruler/heir, succession; .dynasty marry <nation> alliance",
        "company": "🏢 .company charter <province> — trade company gold/day; .company claim",
    }},
    "store": {"name": "🏪 Store & Market", "description": "Upgrades, black market, player trading", "commands": {
        "store": "Civilization store: select + Buy upgrades",
        "inventory": "HyperItems and store upgrades (alias: .inv)",
        "blackmarket": "Random HyperItem — fee preview + confirm first",
        "marketinfo": "Black market information",
        "buycard": "Buy a random card (500 gold)",
        "market": "📈 Stock market chart; .market buy/sell/ipo/dividends/chart",
        "printgold": "🖨️ Print gold — inflation rises, prices bite",
        "inflation": "Your inflation + world inflation board",
        "forge": "🎭 Forge counterfeit resources, sell them (risk!)",
        "appraiser": "🔍 Hire appraiser (500g) — catches forgeries/fronts",
        "appraise": "Appraise incoming lots / hunt front companies",
        "frontcompany": "🕵️ Spy front company in a host nation; intel reports",
        "buildings": "🏛️ Capital buildings: treasury/walls/mint/market hall...",
        "timelapse": "🎬 Map timelapse GIF of empire growth",
        "worldevents": "🌍 Living-world events: droughts, booms, shocks",
        "dropship": "🛒 .dropship — AI-judged products, upgrades, sponsors, passive gold/hour",
        "corp": "🏢 .corp — niche companies, factories, staff, IPO, tax/tariff, trade wars",
    }},
    "hyperitems": {"name": "💎 HyperItems", "description": "One-time items from .blackmarket; offensive ones confirm first, no union partners", "commands": {
        "backstab": "Dagger vs @user: 60% success; ally loses 60% gold to you + happiness 0, non-ally 10%",
        "bomb": "Missiles vs @user: 10-25% citizens, 20-40% soldiers, resource damage (confirm first)",
        "boosttech": "Ancient Scroll: +2-4 tech levels (not usable at tech 10)",
        "clone": "Bio-Replicator: +50% soldiers / +40% spies (tech-scaled), -15 happiness",
        "fakeflag": "Decoy Banner: .fakeflag @user frames them for your next attack (.fakeflag status/clear)",
        "glitch_protocol": "Corrupted: randomize next attack on you (.glitch_protocol status/clear)",
        "hiremercs": "Mercenary Contract: hire scaled soldiers + spies instantly",
        "laststand": "Last Stand: only under 500 gold — huge soldier/spy/tech surge, +40 happiness",
        "luckystrike": "Lucky Charm: your next action critically succeeds (one pending at a time)",
        "megainvent": "Tech Core: +5-10 tech levels (not usable at tech 10)",
        "mintgold": "Gold Mint: generate scaled gold (cap 100M)",
        "mirror": "Mirror status: reflects the next ANY attack back (auto, consumed on reflect)",
        "nuke": "Nuclear Warhead vs @user: massive % losses (confirm first; shield/mirror can stop it)",
        "obliterate": "HyperLaser vs @user: weakened target (stat at 0) dies; else random stat zeroed, 30% backfire",
        "propaganda": "Propaganda Kit vs @user: steal 15-35% of their soldiers",
        "sacrifice": "Sacrifice vs @user: destroys BOTH civilizations (typed confirm; irreversible)",
        "shield": "Anti-Nuke Shield status: auto-blocks the next ANY attack (consumed on block)",
        "superharvest": "Harvest Engine: massive food, +15 happiness, hunger cleared",
        "superspy": "Spy Network vs @user: 90% success — steal tech/gold, sabotage soldiers",
    }},
    "territory": {"name": "🗺️ Territory & Countryballs", "description": "Expansion, maps, collection", "commands": {
        "expand": "Claim an unowned province bordering your land (⚓ port = anywhere)",
        "move": "Relocate your nation: region 15,000 gold, specific country (.move Japan) 25,000",
        "rapidexpansion": "Claim a province with soldiers only (2x cost)",
        "reclaim": "Fight rebel-held territory in a civil war (+30%)",
        "civilwar": "Your civil war status",
        "rebels": "🏴 .rebels join <nation> — play the rebel side; attack/fund/leave/amnesty",
        "return": "🏠 .return — leave the rebels, back to your original country (preserved)",
        "territories": "Your owned provinces",
        "states": "Global state ownership",
        "map": "World map (.map flags/colors, toggle + interactive-map buttons)",
        "packs": "Countryball collection and progress",
        "openpacks": "Unlock countryballs for completed subregions",
        "activate": "Activate a countryball manager (max 3)",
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
        "sync": "Sync slash commands (bot admin only)",
        "exportdb": "DM yourself the legacy local DB file (bot admin only)",
        "alliancecheck": "Check if two users share an alliance (bot admin only)",
        "revokefakevictory": "Remove phantom Victory achievement + 5k gold: .revokefakevictory @user (bot admin only)",
        "dbping": "DB backend/host/latency/cache diagnostics (send output if laggy)",
        "bots": "🤖 36 bot countries by tier 🟢🟡🔴 + ideology + your conquer odds (admin: on/off/reseed/count)",
        "aiagents": "🤖 AI council: top-3 bot agents act every 2 min (13:00–01:00 GST), hunt human nations too — thinking/plans/log",
        "scout": "Intel card on any nation: army, land, gold, your conquer odds + advice",
        "fullreset": "New-season wipe of ALL game data (bot admin; button + typed confirm)",
        "era": "Bot-country era roster: .era lists; .era <era> switches seeding/respawns (bot admin)",
        "rust": "Toggle experimental Rust mode for this server (server admin; /rust status for anyone)",
        "py": "Switch this server back to Python engine (server admin only)",
    }},
}

_PROCESS_START = time.monotonic()


def _ms(seconds):
    return None if seconds is None else max(0.0, seconds * 1000)


def ping_verdict(gateway_ms, rest_ms, db_ms, lag_ms):
    """Host vs DB vs code verdict from ping timings (ms, None=unknown)."""
    if lag_ms is not None and lag_ms > 200:
        return ("🐌 **Code/event-loop:** loop lag is high — something "
                "is blocking the event loop (sync DB/render/AI work).")
    if db_ms is not None and db_ms > 800:
        return ("🗄️ **Database/host:** DB read is slow while the loop "
                "is fine — database or host network to it.")
    if (gateway_ms is not None and gateway_ms > 300) or \
            (rest_ms is not None and rest_ms > 800):
        return ("🌐 **Host/network:** Discord gateway/REST is slow "
                "while DB + loop are fine — host region/network or "
                "Discord itself.")
    if lag_ms is not None and lag_ms > 50:
        return "⚠️ **Code:** mild event-loop lag — watch for blocking work."
    if db_ms is not None and db_ms > 300:
        return "⚠️ **Database:** DB read is sluggish, everything else fine."
    return ("✅ **Bot looks fine:** gateway, REST, DB and loop all "
            "healthy — slowness is elsewhere (specific command, "
            "Discord client, or a transient spike).")


def _fmt_ms(value):
    return "n/a" if value is None else f"{value:.0f}ms"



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
        self._ai_session = None  # shared, see _http_session()

    # ---- Firestore-based territory helper ----
    def _get_all_owned_provinces(self) -> list:
        territories = self.db.get_all_territories()
        all_provinces = []
        for territory_name, data in territories.items():
            owner = data.get("owner_id")
            if owner:
                all_provinces.append(territory_name)
        return all_provinces

    @staticmethod
    def _validate_civ_name(name):
        """Shared .start/.rename name rules. Returns error text or None."""
        if not name:
            return "❌ Give your civilization a name, e.g. `.start Testland`."
        if len(name) > 64:
            return "❌ Civilization names must be 64 characters or fewer."
        if any(ord(ch) < 32 for ch in name):
            return "❌ That name contains invalid control characters."
        if "@everyone" in name.lower() or "@here" in name.lower():
            return "❌ That name would ping everyone — pick another."
        return None

    async def _name_taken(self, name, exclude_ids=()):
        """Case-insensitive duplicate-name check vs other civs.

        Names are unique (leaderboard/overview/map all key off them),
        so .start and .rename both reject a name another nation has.
        Fails open on a DB hiccup rather than blocking the player."""
        exclude = {str(x) for x in exclude_ids}
        try:
            others = await asyncio.to_thread(
                self.db.get_all_civilizations, 300)
        except Exception:
            logger.exception("Duplicate-name check failed")
            return False
        wanted = name.strip().lower()
        return any(
            str(c.get("user_id")) not in exclude
            and (c.get("name") or "").strip().lower() == wanted
            for c in others or [])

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
    @commands.hybrid_command(name='reset')
    async def reset_civilization(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You don't have a civilization to reset! "
                           "Start one with `.start <name>`.")
            return
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        if len(members) >= 2:
            await ctx.send(
                "❌ You're in a union — resetting would strand your "
                "partner. `.leave` the union first, then `.reset`.")
            return
        resources = civ.get("resources") or {}
        embed = discord.Embed(
            title="⚠️ CIVILIZATION RESET CONFIRMATION",
            description=f"**{civ.get('name', 'Your civilization')}** will be "
                        "deleted. **This is PERMANENT and cannot be undone!**",
            color=0xff0000
        )
        embed.add_field(
            name="You will lose:",
            value=(f"• 🪙 {format_number(resources.get('gold', 0))} gold and "
                   "all other resources\n"
                   f"• ⚔️ {format_number((civ.get('military') or {}).get('soldiers', 0))} soldiers, "
                   f"👤 {format_number((civ.get('population') or {}).get('citizens', 0))} citizens\n"
                   f"• 🗺️ {len(civ.get('owned_territories') or [])} territories and "
                   f"{len(civ.get('hyper_items') or [])} HyperItems\n"
                   f"• Ideology ({civ.get('ideology') or 'none'}) and "
                   f"region ({civ.get('region') or 'none'})\n"
                   "Prestige points are kept."),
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
                await ctx.send("🛑 Reset cancelled (or timed out). "
                               "Your civilization is safe.")
        except Exception:
            logger.exception("Reset failed")
            await ctx.send("❌ Failed to reset civilization. Please try again later.")

    # =================================================================
    # SAVED CHAT
    # =================================================================
    @commands.hybrid_command(name='sv')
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
            value="• No 30-minute timeout\n• Kept in memory only — a bot restart clears it\n• Up to 100 messages\n• Use `.svc` to close and delete",
            inline=False
        )
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='svc')
    async def close_saved_chat(self, ctx):
        user_id = str(ctx.author.id)
        if user_id not in self.saved_chats:
            await ctx.send("❌ You don't have a saved chat running! Use `.sv` to start one.")
            return
        count = len(self.conversations.get(user_id) or [])
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label="Delete saved chat",
                           cancel_label="Keep it")
        view.message = await ctx.send(
            f"🗑️ Delete your saved chat ({count} messages)? "
            "This cannot be undone.", view=view)
        await view.wait()
        if not view.confirmed:
            await ctx.send("🛑 Saved chat kept.")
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

        # Advisor Agent: "@NationBot make me rich" DOES stuff.
        try:
            from bot import advisor_agent as _agent
            if _agent.is_action_request(content):
                import asyncio as _aio
                goal = _agent.parse_goal(content)
                r = await _aio.to_thread(
                    _agent.advise, self.bot.db, str(user_id), goal)
                if r.get("status") == "advice":
                    lines = "\n".join(f"• {x}" for x in r["log"])
                    await message.reply(
                        f"🤖 **Advisor advice ({goal})** — nothing "
                        f"executed, you run your country:\n{lines}\n"
                        f"{r.get('confirm_hint', '')}",
                        mention_author=False)
                    return
        except Exception:
            logger.exception("advisor agent action failed")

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
                    f"PLAYER STATE (teach from this): Nation: {civ['name']} "
                    f"(Ideology: {civ.get('ideology', 'none')}), "
                    f"provinces: {len(civ.get('owned_territories') or [])}, "
                    f"capital: {civ.get('capital_province') or 'none'}\n"
                    f"Resources: 🪙{format_number(civ['resources'].get('gold',0))} "
                    f"🌾{format_number(civ['resources'].get('food',0))} "
                    f"🪨{format_number(civ['resources'].get('stone',0))} "
                    f"🪵{format_number(civ['resources'].get('wood',0))}\n"
                    f"Military: ⚔️{format_number(civ['military'].get('soldiers',0))} "
                    f"🕵️{format_number(civ['military'].get('spies',0))}\n"
                )
            except Exception:
                civ_status = ""

        from bot.advisor import build_system_prompt
        # War status for teaching context (best-effort).
        if civ:
            try:
                _wars = await self.bot.adb.get_wars(
                    status="ongoing", resolve_names=False)
                _mine = [w for w in _wars
                         if str(user_id) in (str(w.get("attacker_id")),
                                             str(w.get("defender_id")))]
                civ_status += (
                    f"Wars: {len(_mine)} ongoing"
                    + (" — suggest .wars/.forcepeace when winning"
                       if _mine else
                       " — safe to expand/economy") + "\n")
            except Exception:
                pass
        else:
            civ_status = ("PLAYER STATE: no nation yet — walk "
                          "them through .start then .tutorial.\n")
        system_prompt = build_system_prompt(civ_status, bot=self.bot)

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

    def _http_session(self):
        """Shared aiohttp session for AI providers: connection reuse
        instead of a fresh TCP+TLS handshake on every AI call.
        Recreated if closed (e.g. after a loop restart)."""
        if self._ai_session is None or self._ai_session.closed:
            self._ai_session = aiohttp.ClientSession()
        return self._ai_session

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
                async with contextlib.nullcontext(
                        self._http_session()) as session:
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
                async with contextlib.nullcontext(
                        self._http_session()) as session:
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
                async with contextlib.nullcontext(
                        self._http_session()) as session:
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
    @commands.hybrid_command(name='rename')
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
            await ctx.send(f"❌ Usage: `.rename <new name>` — currently "
                           f"**{civ.get('name', 'Unknown')}**.")
            return
        problem = self._validate_civ_name(new_name)
        if problem:
            await ctx.send(problem)
            return
        if new_name == civ.get("name"):
            await ctx.send("❌ Your civilization already has that name.")
            return
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        if await self._name_taken(new_name, exclude_ids=[user_id] + members):
            await ctx.send(f"❌ Another civilization is already called "
                           f"**{new_name}** — names are unique. Pick another.")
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
            union_note = (" (union-wide — your partner's nation was "
                          "renamed too)" if len(members) >= 2 else "")
            await ctx.send(f"✅ Your civilization has been renamed from "
                           f"**{old_name}** to **{new_name}**{union_note}.")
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
            from bot.customize import (NEAR_DUPLICATE_DE,
                                       nearest_color_clash,
                                       suggest_free_colors)
            others = await asyncio.to_thread(
                self.db.get_all_civilizations, 300)
            used = [(c.get("name"), civ_color(c)) for c in others or []
                    if str(c.get("user_id")) not in targets
                    and civ_color(c)]
            clash = nearest_color_clash(parsed, used)
            if clash and clash[2] < NEAR_DUPLICATE_DE:
                free = suggest_free_colors(
                    [h for _n, h in used] + [parsed])
                note = (f"\n⚠️ Heads up: that's very close to "
                        f"**{clash[0]}**'s colour (`{clash[1]}`) — "
                        "hard to tell apart on the map. Distinct "
                        f"free colours: {', '.join('`' + c + '`' for c in free)}")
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

    async def _open_flag_editor(self, ctx, civ, targets):
        """Send the interactive flag editor for this civ.

        Apply persists the design (rendered PNG + design dict) to
        every target — union members share one flag, same rule as
        .flag/.color/.rename."""
        from bot.customize import default_flag_design, flag_design_fields
        from bot.flag_editor import FlagEditorView

        async def apply_design(design):
            fields = flag_design_fields(
                design,
                updated_at=datetime.now(timezone.utc).isoformat())
            ok = True
            for target in targets:
                ok = await self.bot.adb.update_civilization(
                    target, fields) and ok
                self.civ_manager._invalidate_civ(target)
            return ok

        view = FlagEditorView(
            ctx.author.id, default_flag_design(civ), apply_design,
            nation_name=civ.get("name", "your nation"))
        view.message = await ctx.send(
            embed=view.embed(), view=view, file=view.preview_file())
        return view

    @commands.hybrid_command(name='flageditor')
    @commands.cooldown(1, 10, commands.BucketType.user)
    async def flag_editor(self, ctx):
        """Design your flag in Discord: pattern + colours, live
        preview, Apply to save. Same as `.flag editor`."""
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use .start <name>")
            return
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        targets = members if len(members) >= 2 else [user_id]
        await self._open_flag_editor(ctx, civ, targets)

    @commands.hybrid_command(name='flag')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(image="Flag image to upload",
                           url="…or a public image URL, 'reset', or 'editor'")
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
        if text.lower() in ("editor", "edit", "design", "customize"):
            await self._open_flag_editor(ctx, civ, targets)
            return
        if text.lower() in ("reset", "remove", "clear", "none"):
            ok = True
            for target in targets:
                ok = await self.bot.adb.update_civilization(target, {
                    "flag_image_b64": None, "flag_format": None,
                    "flag_design": None,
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
                    "Attach a new image to change it, design one with "
                    "`.flag editor`, or `.flag reset`.",
                    file=discord.File(BytesIO(raw), filename=f"flag.{fmt}"))
            else:
                await ctx.send(
                    "🚩 No flag yet. Design one with `.flag editor` "
                    "(pattern + colours, live preview), attach an image "
                    "to `.flag` (PNG/JPG/WebP/GIF), or `.flag "
                    "<image-url>`. It fills your territory on `.map` "
                    "and shows on `.status`.")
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
                # An uploaded image replaces any editor design, so
                # the editor doesn't reopen on a stale design.
                "flag_design": None,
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
    @commands.hybrid_command(name='fullreset')
    async def full_reset(self, ctx):
        """Admin-only new-season wipe (bot owner / ADMIN_ALLOWED_IDS /
        the long-standing fallback pair — fallback never removed)."""
        from bot.commands.admin import is_bot_admin
        if not await is_bot_admin(self.bot, ctx.author):
            await ctx.send("❌ You are not authorized to start a new season. "
                           "(`.fullreset` is bot-admin only.)")
            return

        try:
            civ_count = len(await self.bot.adb.get_all_civilizations())
        except Exception:
            civ_count = "?"
        embed = discord.Embed(
            title="⚠️ FULL SEASON RESET",
            description="This wipes **ALL** persistent NationBot game data "
                        "for **every player** and cannot be undone.",
            color=0xff0000)
        embed.add_field(
            name="Scope",
            value=(f"• {civ_count} civilizations (resources, military, "
                   "items, flags)\n"
                   "• Territories, alliances, unions, wars, peace/trade "
                   "offers\n"
                   "• Quests, streaks, achievements, seasons, prestige, "
                   "market/auction listings, countryballs\n"
                   "Kept: bot config and per-server engine settings."),
            inline=False)
        embed.add_field(
            name="Two-step confirmation",
            value="1. Press **Wipe everything** below.\n"
                  "2. Then type **CONFIRM NEW SEASON** within 30 seconds.",
            inline=False)
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label="Wipe everything",
                           cancel_label="Cancel")
        view.message = await ctx.send(embed=embed, view=view)
        await view.wait()
        if not view.confirmed:
            await ctx.send("🛑 New-season reset cancelled. Nothing was wiped.")
            return
        await ctx.send("⚠️ Last step: type **CONFIRM NEW SEASON** within "
                       "30 seconds to wipe everything.")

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
            if hasattr(self.db, "invalidate_bulk_cache"):
                self.db.invalidate_bulk_cache()
            # Tutorial progress was wiped too; drop the listener's
            # recorded-tags memory or it would skip re-recording.
            tutorial_cog = self.bot.get_cog("TutorialCog")
            if tutorial_cog is not None:
                tutorial_cog.clear_recorded_cache()
            map_cog = self.bot.get_cog("MapCog")
            if map_cog is not None:
                map_cog._ownership_cache = None
                map_cog._map_cache.clear()

            # Clean slate: reseed historic bot countries right away
            # (they claim their historic territory on the empty map).
            seeded = []
            try:
                from bot import bot_countries as _bc
                seeded = await asyncio.to_thread(
                    _bc.seed_bots, self.db)
            except Exception:
                logger.exception("post-fullreset bot reseed failed")
            await ctx.send(
                "🆕 **NEW SEASON STARTED.** All persistent NationBot "
                "game data has been wiped."
                + (f"\n🌱 {len(seeded)} historic bot countries "
                   f"reseeded: {', '.join(seeded)}"
                   if seeded else
                   "\n🤖 Bots will reseed on next tick "
                   "(or `.bots reseed`)."))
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

        # Stable URL resolution (configured > Cloudflare Worker
        # hostname > quick tunnel), same as the .map button.
        from bot.tunnel import public_dashboard_url
        base_url = public_dashboard_url() or ""
        if not base_url:
            logger.warning("overview used but no dashboard URL yet "
                           "(WEBSITE_URL unset, tunnel not up)")
            await ctx.send("❌ The overview website isn't available right "
                           "now — ask a bot admin to check the hosting.")
            return

        await ctx.send(
            f"🌐 **{civ['name']}** (@{ctx.author.name}) overview: "
            f"{base_url}/{slug}\n"
            f"Anyone with the link can view the AI-generated country overview."
        )


    # LINK — website login code (tunnel-URL-proof)
    @commands.hybrid_command(name='link', aliases=['weblogin'])
    @commands.cooldown(1, 30, commands.BucketType.user)
    async def web_login_link(self, ctx):
        """One-time code to log in on the website /app map."""
        from bot import web_login as _web_login
        code = await asyncio.to_thread(
            _web_login.issue_code, self.db, str(ctx.author.id),
            ctx.author.name,
            getattr(ctx.author, "display_name", None))
        if not code:
            await ctx.send("❌ Couldn't issue a login code — "
                           "try again in a moment.",
                           ephemeral=True)
            return
        from bot.tunnel import public_dashboard_url
        base = public_dashboard_url()
        where = (f"Open {base}/app" if base else
                 "Open the NationBot website /app page")
        text = (f"🔐 **Website login code: `{code}`**\n"
                f"{where} and enter it in the **.link code** box. "
                f"One-time use, expires in "
                f"{_web_login.CODE_TTL_SECONDS // 60} minutes. "
                f"Never share it — it logs in as you.")
        # Code goes ONLY to the owner: ephemeral slash reply or DM.
        if ctx.interaction is not None:
            await ctx.send(text, ephemeral=True)
            return
        try:
            await ctx.author.send(text)
        except discord.Forbidden:
            await ctx.send("❌ I can't DM you — enable DMs from "
                           "server members, then run `.link` "
                           "again. (Codes are never posted "
                           "publicly.)")
            return
        await ctx.send("🔐 Login code sent to your DMs — "
                       "enter it on the website `/app` page.")

    # DASHBOARD — stable website link (never the tunnel backend)
    @commands.hybrid_command(name='dashboard', aliases=['site', 'website'])
    @commands.cooldown(1, 5, commands.BucketType.user)
    async def dashboard_link(self, ctx):
        """Stable link to the interactive map + dashboard."""
        from bot.tunnel import public_dashboard_url
        base = public_dashboard_url()
        if not base:
            await ctx.send(
                "🌐 The website link is warming up — try again in "
                "a few seconds. (`.link` gets you a login code.)")
            return
        view = discord.ui.View(timeout=None)
        view.add_item(discord.ui.Button(
            label="Interactive Map", emoji="🗺️",
            style=discord.ButtonStyle.link, url=f"{base}/app"))
        view.add_item(discord.ui.Button(
            label="Dashboard", emoji="🌐",
            style=discord.ButtonStyle.link, url=f"{base}/map"))
        await ctx.send(
            f"🌐 **NationBot website:** {base}/app\n"
            f"Interactive map, command centre, wars and stats — "
            f"same link forever. Log in with `.link`.",
            view=view)

    # TOS / PP — legal pages on the stable website
    @commands.hybrid_command(name='tos', aliases=['terms'])
    @commands.cooldown(1, 5, commands.BucketType.user)
    async def tos_link(self, ctx):
        """Terms of Service for NationBot."""
        from bot.tunnel import public_dashboard_url
        base = public_dashboard_url()
        url = f"{base}/tos" if base else None
        view = discord.ui.View(timeout=None)
        if url:
            view.add_item(discord.ui.Button(
                label="Terms of Service", emoji="📜",
                style=discord.ButtonStyle.link, url=url))
            view.add_item(discord.ui.Button(
                label="Privacy Policy", emoji="🔒",
                style=discord.ButtonStyle.link, url=f"{base}/pp"))
        await ctx.send(
            "📜 **NationBot Terms of Service:** "
            + (url or "ask an admin for the website link")
            + "\nFree game, virtual gold only (no real money), "
              "fair play, Discord's rules apply.",
            view=view if url else None)

    @commands.hybrid_command(name='pp', aliases=['privacy'])
    @commands.cooldown(1, 5, commands.BucketType.user)
    async def pp_link(self, ctx):
        """Privacy Policy for NationBot."""
        from bot.tunnel import public_dashboard_url
        base = public_dashboard_url()
        url = f"{base}/pp" if base else None
        view = discord.ui.View(timeout=None)
        if url:
            view.add_item(discord.ui.Button(
                label="Privacy Policy", emoji="🔒",
                style=discord.ButtonStyle.link, url=url))
            view.add_item(discord.ui.Button(
                label="Terms of Service", emoji="📜",
                style=discord.ButtonStyle.link, url=f"{base}/tos"))
        await ctx.send(
            "🔒 **NationBot Privacy Policy:** "
            + (url or "ask an admin for the website link")
            + "\nDiscord ID + game data only, essential cookies, "
              "never sold.",
            view=view if url else None)

    # NOTIFICATIONS — per-user pings / per-server announcement mutes
    @commands.hybrid_command(name='notifications', aliases=['notify'])
    @commands.cooldown(1, 3, commands.BucketType.user)
    async def notifications_cmd(self, ctx, category: str = None,
                                state: str = None):
        """Mute announcement pings by category (wars/rebels/economy).

        .notifications — your status
        .notifications wars off — stop war pings for you
        .notifications all off — mute every announcement ping
        .notifications server wars off — admins: don't post war
        announcements in this server at all
        Capital-fall warnings always ping. Direct replies,
        proposals and mail are never muted."""
        from bot import notifications as notif
        args = [a.lower() for a in (category, state) if a]
        server = bool(args and args[0] == "server")
        if server:
            args = args[1:]
        cat = args[0] if args and args[0] in (
            notif.CATEGORIES + ("all",)) else None
        action = args[1] if len(args) > 1 else (
            args[0] if args and args[0] in ("on", "off", "status")
            else None)
        if args and cat is None and action is None:
            await ctx.send(
                "Usage: `.notifications [wars|rebels|economy|all] "
                "on/off` · `.notifications` for status · admins: "
                "`.notifications server [category] on/off`")
            return
        if server:
            if ctx.guild is None:
                await ctx.send("❌ Server settings need a server.")
                return
            perms = getattr(ctx.author, "guild_permissions", None)
            from bot.commands.admin import is_bot_admin
            if not (perms and perms.administrator) and not \
                    await is_bot_admin(self.bot, ctx.author):
                await ctx.send(
                    "❌ Only server admins can mute announcements "
                    "for the whole server. Your own pings: "
                    "`.notifications wars off`")
                return
            if action in ("on", "off"):
                prefs = await asyncio.to_thread(
                    notif.set_server_pref, self.db, ctx.guild.id,
                    cat or "all", action == "on")
            else:
                prefs = await asyncio.to_thread(
                    notif.server_prefs, self.db, ctx.guild.id)
            await ctx.send(
                "🔔 **Server announcements** (muted categories "
                "don't post here; capital falls always do):\n"
                + "\n".join(notif.status_lines(prefs)))
            return
        if action in ("on", "off"):
            prefs = await asyncio.to_thread(
                notif.set_user_pref, self.db, str(ctx.author.id),
                cat or "all", action == "on")
        else:
            prefs = await asyncio.to_thread(
                notif.user_prefs, self.db, str(ctx.author.id))
        await ctx.send(
            "🔔 **Your announcement pings** (muted = posts still "
            "show, you just aren't pinged; capital falls always "
            "ping):\n" + "\n".join(notif.status_lines(prefs))
            + "\nChange: `.notifications wars off`")

    # PING — host vs code diagnosis
    @commands.hybrid_command(name='ping')
    @commands.cooldown(1, 5, commands.BucketType.user)
    async def ping(self, ctx):
        """Latency breakdown: gateway / REST / DB / event-loop lag."""
        t0 = time.monotonic()
        msg = await ctx.send("🏓 Pinging…")
        rest_ms = _ms(time.monotonic() - t0)

        async def _db_probe():
            start = time.monotonic()
            try:
                adb = getattr(self.bot, "adb", None)
                if adb is not None:
                    await asyncio.wait_for(
                        adb.get_civilization(str(ctx.author.id)),
                        timeout=5)
                else:
                    await asyncio.wait_for(asyncio.to_thread(
                        self.db.get_civilization, str(ctx.author.id)),
                        timeout=5)
            except Exception:
                return None
            return _ms(time.monotonic() - start)

        async def _lag_probe():
            start = time.monotonic()
            await asyncio.sleep(0.1)
            return max(0.0, (time.monotonic() - start - 0.1) * 1000)

        db_ms, lag_ms = await asyncio.gather(_db_probe(), _lag_probe())
        latency = getattr(self.bot, "latency", None)
        gateway_ms = (_ms(latency) if latency is not None
                      and math.isfinite(latency) else None)
        uptime = int(time.monotonic() - _PROCESS_START)
        extra = f"uptime {uptime // 3600}h {(uptime % 3600) // 60}m"
        try:
            load = os.getloadavg()[0]
            extra += f" · load {load:.2f}"
        except (OSError, AttributeError):
            pass
        try:
            import resource
            rss_mb = resource.getrusage(
                resource.RUSAGE_SELF).ru_maxrss / 1024
            extra += f" · RSS {rss_mb:.0f}MB"
        except Exception:
            pass
        verdict = ping_verdict(gateway_ms, rest_ms, db_ms, lag_ms)
        text = (
            "🏓 **Pong!**\n"
            f"🌐 Gateway (websocket): **{_fmt_ms(gateway_ms)}**\n"
            f"📨 REST round-trip (send): **{_fmt_ms(rest_ms)}**\n"
            f"🗄️ Database read: **{_fmt_ms(db_ms)}**\n"
            f"🔁 Event-loop lag: **{_fmt_ms(lag_ms)}**\n"
            f"🖥️ Process: {extra}\n"
            f"{verdict}")
        try:
            t1 = time.monotonic()
            await msg.edit(content=text)
            edit_ms = _ms(time.monotonic() - t1)
            await msg.edit(content=text + f"\n📨 REST edit: **{_fmt_ms(edit_ms)}**")
        except Exception:
            await ctx.send(text)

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

        category_key = category.lower().strip()
        if category_key not in categories:
            # Accept a unique prefix, e.g. .warhelp hyper / .warhelp mil
            matches = [k for k in categories if k.startswith(category_key)]
            if len(matches) == 1:
                category_key = matches[0]
            else:
                await ctx.send(
                    f"❌ Unknown category `{category}`. Categories: "
                    f"{', '.join(categories)} — or just `.warhelp` for the menu.")
                return

        view = HelpView(ctx.author.id, categories)
        embeds = help_category_embeds(categories[category_key])
        view.message = await ctx.send(embed=embeds[0], view=view)
        for extra in embeds[1:]:
            await ctx.send(embed=extra)

    # =================================================================
    # UPDATES
    # =================================================================
    @commands.hybrid_command(name='updates')
    async def show_updates(self, ctx):
        """Paginated changelog + roadmap (Prev/Next buttons)."""
        from bot.updates_pages import build_embeds
        from bot.views import PaginatorView
        pages = build_embeds()
        view = PaginatorView(ctx.author.id, pages)
        view.message = await ctx.send(embed=pages[0], view=view)

    # =================================================================
    # VICTORY
    # =================================================================
    @commands.hybrid_command(name='victory')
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
            description=f"Progress toward victory for **{civ['name']}** "
                        f"(@{ctx.author.name})\nComplete any one condition to win!",
            color=discord.Color.gold()
        )

        d = progress.get("domination") or {}
        bar = self._create_bar(d.get("progress", 0), d.get("target", 1))
        embed.add_field(
            name="⚔️ Domination",
            value=f"{bar} {format_number(d.get('owned', 0))}/{format_number(d.get('threshold', 0))} provinces ({d.get('progress', 0)*100:.1f}%)",
            inline=False
        )

        e = progress.get("economic") or {}
        gold_bar = self._create_bar(e.get("gold", 0), e.get("target_gold", 1))
        gdp_bar = self._create_bar(e.get("gdp", 0), e.get("target_gdp", 1))
        embed.add_field(
            name="💰 Economic",
            value=f"{gold_bar} Gold: {format_number(e.get('gold', 0))}/{format_number(e.get('target_gold', 0))}\n"
                  f"{gdp_bar} GDP/citizen: {format_number(e.get('gdp', 0))}/{format_number(e.get('target_gdp', 0))}",
            inline=False
        )

        ind = progress.get("industrial") or {}
        mega_bar = self._create_bar(ind.get("megaprojects", 0), ind.get("target_megaprojects", 1))
        policy_bar = self._create_bar(ind.get("policies", 0), ind.get("target_policies", 1))
        embed.add_field(
            name="🏭 Industrial",
            value=f"{mega_bar} Megaprojects: {ind.get('megaprojects', 0)}/{ind.get('target_megaprojects', 0)}\n"
                  f"{policy_bar} Policies: {ind.get('policies', 0)}/{ind.get('target_policies', 0)}",
            inline=False
        )

        c = progress.get("conquest") or {}
        status = "✅ Complete" if c.get("completed") else f"❌ {format_number(c.get('owned', 0))}/{format_number(c.get('total', 0))} provinces"
        embed.add_field(name="🌍 Conquest", value=f"Own all provinces: {status}", inline=False)

        un = progress.get("united_nations") or {}
        un_status = "✅ In alliance" if un.get("in_alliance") else "❌ No alliance (use `.ally @player`)"
        embed.add_field(
            name="🕊️ United Nations",
            value=f"{un_status}\nMembers in your alliance: {un.get('members', 0)}/{un.get('target', 0)}",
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
    @commands.hybrid_command(name='regions')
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
            import difflib
            close = difflib.get_close_matches(
                input_name, [sub.lower() for sub in ALL_SUBREGIONS], n=3)
            hint = (f" Did you mean: {', '.join(close)}?" if close else "")
            await ctx.send(f"❌ Unknown subregion: `{region_name}`.{hint} "
                           "Use `.regions` to see available subregions.")
            return

        if civ.get('region'):
            await ctx.send(f"❌ You've already selected the **{civ['region']}** region. "
                           "Region selection is one-time and cannot be changed "
                           "(only `.reset` + `.start` begins again).")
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

        research_bonuses = None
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
                # Folded into update_data below — writing it here
                # (before the confirm) let players farm +25 research
                # by repeatedly starting and cancelling region select.
                current_bonuses = dict(civ.get('bonuses') or {})
                current_bonuses['research_speed'] = current_bonuses.get('research_speed', 0) + amount
                research_bonuses = current_bonuses

        bonus_text = ", ".join([f"+{amount} {resource}" for resource, amount in bonuses.items()])
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label=f"Settle in {matched_subregion}",
                           cancel_label="Not yet")
        view.message = await ctx.send(
            f"🌍 Settle **{civ.get('name', 'your nation')}** in "
            f"**{matched_subregion}** ({continent})?\n"
            f"Bonuses: {bonus_text}. Your starting province is picked "
            f"at random from {len(available_provinces)} unclaimed ones.\n"
            "⚠️ Region choice is **one-time** and cannot be changed.",
            view=view)
        await view.wait()
        if not view.confirmed:
            await ctx.send("🛑 Region not selected. Run `.regions` whenever "
                           "you're ready.")
            return

        territory_cog = self.bot.get_cog("TerritoryCog")
        if territory_cog is None:
            await ctx.send("❌ Territory system not available. Please contact an admin.")
            return
        # Assign the province BEFORE writing region/bonuses, so a
        # failure here doesn't leave a region-locked civ with no land.
        if not territory_cog._add_province(user_id, chosen_province):
            await ctx.send("❌ Failed to assign starting province — "
                           "nothing was changed. Try `.regions` again.")
            return
        update_data = {
            'region': matched_subregion,
            'resources': updated_resources,
            'population': updated_population,
        }
        if research_bonuses is not None:
            update_data['bonuses'] = research_bonuses
        if not (await self.bot.adb.update_civilization(user_id, update_data)):
            await ctx.send("⚠️ Province assigned but saving your region "
                           "failed — contact an admin before retrying.")
            return
        self.civ_manager._invalidate_civ(user_id)
        area = territory_cog.province_areas.get(chosen_province, 1000)
        embed = discord.Embed(
            title=f"🌍 Region Selected: {matched_subregion}",
            description=f"Your civilization is now established in **{matched_subregion}** ({continent}).",
            color=0x00ff00
        )
        embed.add_field(name="Bonuses Applied", value=bonus_text, inline=False)
        embed.add_field(name="🏛️ Starting Province", value=f"You have been granted **{chosen_province}** (area: {area:,} km²).", inline=False)
        embed.add_field(name="🎉 Nation Complete!", value="Use `.status` to view your complete stats and `.warhelp` to see all available commands.", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # START
    # =================================================================
    @commands.hybrid_command(name='start')
    @app_commands.describe(civ_name="Name of your civilization")
    async def start_civilization(self, ctx, *, civ_name: str = None):
        civ_name = (civ_name or "").strip()
        if not civ_name:
            await ctx.send("❌ Please provide a civilization name: "
                           "`.start <civilization_name>` (e.g. `.start Testland`)")
            return
        problem = self._validate_civ_name(civ_name)
        if problem:
            await ctx.send(problem)
            return
        user_id = str(ctx.author.id)
        existing = await self.bot.aciv.get_civilization(user_id)
        if existing:
            if not existing.get("owned_territories"):
                # Landless rescue: bots ate the map / war wiped
                # them — grant starter land free instead of a
                # dead end.
                from bot import starter_land
                result = await asyncio.to_thread(
                    starter_land.grant_starter_land, self.db, user_id)
                if result and not result.get("already"):
                    await ctx.send(starter_land.starter_text(
                        result, f"**{existing.get('name')}**"))
                    return
            await ctx.send(
                f"❌ You already lead **{existing.get('name', 'a civilization')}**! "
                "Use `.status` to view it, `.rename <new name>` to rename it, "
                "or `.reset` (irreversible) to start over.")
            return
        if await self._name_taken(civ_name, exclude_ids=[user_id]):
            await ctx.send(f"❌ Another civilization is already called "
                           f"**{civ_name}** — names are unique. Pick another name.")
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
        created = await self.bot.aciv.create_civilization(
            user_id, civ_name, bonus_resources, name_bonuses, hyper_item,
            discord_username=getattr(ctx.author, "name", None),
            discord_display_name=getattr(ctx.author, "display_name", None))
        if not created:
            await ctx.send("❌ Couldn't found your civilization — you may "
                           "already have one (`.status`) or the database "
                           "hiccuped. Nothing was created; try again.")
            return
        # Starter land guarantee: 3 provinces, carved from the
        # weakest bot if bots already ate the whole map.
        from bot import starter_land
        starter = await asyncio.to_thread(
            starter_land.grant_starter_land, self.db, user_id)
        embed = discord.Embed(title=f"🏛️ The Founding of {civ_name}", description=f"{intro_art}\n\n{event_text}\n{special_message}", color=0x00ff00)
        if starter and not starter.get("already"):
            embed.add_field(
                name="🗺️ Starter Land",
                value=starter_land.starter_text(
                    starter, f"**{civ_name}**"),
                inline=False)
        if hyper_item:
            embed.add_field(name="🎁 Rare Discovery!", value=f"Your scouts found a **{hyper_item}**! This powerful item unlocks special abilities.", inline=False)
        embed.add_field(name="📋 Next Steps", value="1️⃣ `.tutorial` — 8 quick steps, 1,200 gold total\n2️⃣ `.gather` + `.tax` to earn, `.buysoldiers` to grow your army\n3️⃣ `.expand <country>` to claim land (e.g. `.expand Cyprus`)\n4️⃣ `.bots` — 🤖 bot countries: start with a 🟢 (EASY) one, `.declare <name>` then `.attack <name> 5` (must border you — `.bots` shows who does)\nAlso: `.ideology <type>`, `.status`, `.victory`", inline=False)
        await ctx.send(embed=embed)

    # =================================================================
    # IDEOLOGY
    # =================================================================
    @commands.hybrid_command(name='ideology')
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
    async def choose_ideology(self, ctx, ideology_type: str = None):
        # str (not Literal) so a mistyped prefix command gets the
        # friendly option list below instead of a raw converter error;
        # slash still gets the choices dropdown above.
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
            embed.add_field(name="Usage", value="`.ideology <type>` — one-time choice, cannot be changed later", inline=False)
            await ctx.send(embed=embed)
            return
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start <name>`")
            return
        ideology_type = str(ideology_type).strip().lower()
        valid_ideologies = ["fascism", "democracy", "communism", "theocracy", "anarchy", "destruction", "pacifist", "socialism", "terrorism", "capitalism", "federalism", "monarchy"]
        if ideology_type not in valid_ideologies:
            await ctx.send(f"❌ `{ideology_type}` isn't an ideology. Choose one of: "
                           f"{', '.join(valid_ideologies)} — or `.ideology` "
                           "with no argument to see what each does.")
            return
        if civ.get('ideology'):
            await ctx.send(f"❌ **{civ.get('name', 'Your nation')}** already follows "
                           f"**{civ['ideology']}**. Ideology is a one-time choice "
                           "and cannot be changed (only `.reset` + `.start` "
                           "begins again).")
            return
        if not (await self.bot.aciv.set_ideology(user_id, ideology_type)):
            await ctx.send("❌ Failed to set your ideology. Please try again.")
            return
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
        seen_unions = set()
        for civ in civs:
            uid = civ.get("user_id")
            if not uid:
                continue
            # Union partners share one nation (mirrored docs) — list
            # it once, not once per member.
            union = civ.get("union") or {}
            if len(union.get("members") or []) >= 2 and union.get("id"):
                if union["id"] in seen_unions:
                    continue
                seen_unions.add(union["id"])
            power, prestige_pts = powers.get(str(uid), (0, 0))
            from bot import bot_countries as _bc
            display_name = (_bc.bot_label(civ) if _bc.is_bot(civ)
                            else civ.get("name", "Unknown"))
            rows.append((power, display_name,
                         len(civ.get("owned_territories") or []),
                         (civ.get("resources") or {}).get("gold", 0),
                         prestige_pts,
                         civ.get("discord_username")))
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
            for i, (power, name, territories, gold, prestige_pts,
                    username) in enumerate(
                    rows[start:start + 10], start=start):
                lines.append(
                    f"{medals.get(i, f'#{i + 1}')} **{name}**"
                    + (f" (@{username})" if username else "")
                    + f" — {format_number(power)} power · "
                    f"{format_number(territories)} territories · "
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
        # Fallback status: UnionCommands replaces this with the full
        # profile hub when loaded. Keep it crash-safe on partial docs.
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You don't have a civilization yet! Use `.start <name>` to begin.")
            return
        try:
            from bot import rebels as _rebels
            _view = await asyncio.to_thread(
                _rebels.active_view_for, self.db, user_id, civ)
        except Exception:
            _view = None
        if _view:
            await ctx.send(embed=discord.Embed(
                title=f"🏴 {_view['rebel_name']}",
                description=_rebels.status_text(_view),
                color=int(_view["rebel_color"].lstrip("#"), 16)))
            return
        resources = civ.get('resources') or {}
        population = civ.get('population') or {}
        military = civ.get('military') or {}
        territory = civ.get('territory') or {}
        hyper_items = civ.get('hyper_items') or []
        union = civ.get('union') or {}
        in_union = len(union.get('members') or []) >= 2
        embed = discord.Embed(
            title=f"🏛️ {civ.get('name', 'Unknown')}",
            description=(
                f"**Leader**: @{ctx.author.name}\n"
                f"**Ideology**: {civ['ideology'].capitalize() if civ.get('ideology') else 'None — pick with `.ideology`'}\n"
                f"**Region**: {civ.get('region') or 'Not selected — pick with `.regions`'}"
                + ("\n🔗 **Union nation** (shared with your partner)" if in_union else "")),
            color=0x0099ff
        )
        embed.add_field(
            name="💰 Resources",
            value=(f"🪙 Gold: {format_number(resources.get('gold', 0))}\n"
                   f"🌾 Food: {format_number(resources.get('food', 0))}\n"
                   f"🪨 Stone: {format_number(resources.get('stone', 0))}\n"
                   f"🪵 Wood: {format_number(resources.get('wood', 0))}"),
            inline=True
        )
        embed.add_field(
            name="👥 Population & Military",
            value=(f"👤 Citizens: {format_number(population.get('citizens', 0))}\n"
                   f"😊 Happiness: {population.get('happiness', 0)}%\n"
                   f"🍽️ Hunger: {population.get('hunger', 0)}%\n"
                   f"⚔️ Soldiers: {format_number(military.get('soldiers', 0))} "
                   f"(tech {military.get('tech_level', 1)})\n"
                   f"🕵️ Spies: {format_number(military.get('spies', 0))}"),
            inline=True
        )
        embed.add_field(
            name="🗺️ Territory & Items",
            value=(f"🏞️ Land Size: {format_number(territory.get('land_size', 0))} km² "
                   f"({len(civ.get('owned_territories') or [])} territories)\n"
                   f"🏛️ Capital: **{civ.get('capital_province') or 'none'}** "
                   f"(+25% defence — if it falls, your nation crumbles!)\n"
                   f"🎁 HyperItems: {len(hyper_items)}" +
                   (("\n" + "\n".join(f"• {item}" for item in hyper_items[:5])
                     + ("..." if len(hyper_items) > 5 else ""))
                    if hyper_items else " — try `.blackmarket`")),
            inline=True
        )
        from bot.port import status_line as _port_line
        embed.add_field(name="⚓ Port", value=_port_line(civ),
                        inline=False)
        cw = civ.get('civil_war') or {}
        if cw.get('active'):
            embed.add_field(
                name="⚠️ CIVIL WAR ACTIVE",
                value=(f"Rebel territories: {len(cw.get('rebel_territories', []))}\n"
                       f"Rebel strength: {format_number(cw.get('rebel_strength', 0))}\n"
                       f"Use `.reclaim <territory>` to fight back."),
                inline=False
            )
        embed.set_footer(text=".warhelp for commands · .color/.flag to customise")
        await ctx.send(embed=embed)

async def setup(bot):
    await bot.add_cog(BasicCommands(bot))
