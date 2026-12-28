import random
import json
import logging
import math
import os
import asyncio
from functools import wraps
from typing import List, Optional, Set, Dict
import discord
from discord.ext import commands
from discord import app_commands

from bot.utils import format_number
from bot import config

logger = logging.getLogger(__name__)

# =====================================================================
# HARDCODED COUNTRY AREAS (km²)
# Includes all Natural Earth variants + modern country names.
# These are used as fallbacks if province_areas.json is missing.
# =====================================================================
AREA_OVERRIDES: Dict[str, float] = {
    # ----- Africa -----
    "Algeria": 2381741,
    "Angola": 1246700,
    "Benin": 112622,
    "Botswana": 581730,
    "Burkina Faso": 274200,
    "Burundi": 27834,
    "Cabo Verde": 4033,
    "Cape Verde": 4033,
    "Cameroon": 475442,
    "Central African Republic": 622984,
    "Central African Rep.": 622984,
    "C.A.R.": 622984,
    "Chad": 1284000,
    "Comoros": 2235,
    "Congo": 342000,
    "Republic of the Congo": 342000,
    "Republic of Congo": 342000,
    "Congo (Brazzaville)": 342000,
    "DR Congo": 2344858,
    "Democratic Republic of the Congo": 2344858,
    "Dem. Rep. Congo": 2344858,
    "Congo (Kinshasa)": 2344858,
    "Djibouti": 23200,
    "Egypt": 1002450,
    "Equatorial Guinea": 28051,
    "Eq. Guinea": 28051,
    "Eritrea": 117600,
    "Eswatini": 17364,
    "eSwatini": 17364,
    "Swaziland": 17364,
    "Ethiopia": 1104300,
    "Gabon": 267668,
    "Gambia": 11295,
    "Ghana": 238533,
    "Guinea": 245857,
    "Guinea-Bissau": 36125,
    "Ivory Coast": 322463,
    "Côte d'Ivoire": 322463,
    "Kenya": 580367,
    "Lesotho": 30355,
    "Liberia": 111369,
    "Libya": 1759540,
    "Madagascar": 587041,
    "Malawi": 118484,
    "Mali": 1240192,
    "Mauritania": 1030700,
    "Mauritius": 2040,
    "Morocco": 446550,
    "Mozambique": 801590,
    "Namibia": 824292,
    "Niger": 1267000,
    "Nigeria": 923768,
    "Rwanda": 26338,
    "Sao Tome and Principe": 964,
    "Senegal": 196722,
    "Seychelles": 455,
    "Sierra Leone": 71740,
    "Somalia": 637657,
    "Somaliland": 137600,
    "South Africa": 1221037,
    "South Sudan": 644329,
    "S. Sudan": 644329,
    "Sudan": 1861484,
    "Tanzania": 947300,
    "United Republic of Tanzania": 947300,
    "Togo": 56785,
    "Tunisia": 163610,
    "Uganda": 241038,
    "Western Sahara": 266000,
    "W. Sahara": 266000,
    "Zambia": 752612,
    "Zimbabwe": 390757,

    # ----- Asia -----
    "Afghanistan": 652230,
    "Armenia": 29743,
    "Azerbaijan": 86600,
    "Bahrain": 765,
    "Bangladesh": 147570,
    "Bhutan": 38394,
    "Brunei": 5765,
    "Cambodia": 181035,
    "China": 9596961,
    "Cyprus": 9251,
    "N. Cyprus": 3355,
    "Georgia": 69700,
    "India": 3287263,
    "Indonesia": 1904569,
    "Iran": 1648195,
    "Iraq": 438317,
    "Israel": 20770,
    "Japan": 377930,
    "Jordan": 89342,
    "Kazakhstan": 2724900,
    "Kuwait": 17818,
    "Kyrgyzstan": 199951,
    "Laos": 236800,
    "Lebanon": 10452,
    "Malaysia": 329847,
    "Maldives": 298,
    "Mongolia": 1564116,
    "Myanmar": 676578,
    "Nepal": 147181,
    "North Korea": 120538,
    "Dem. Rep. Korea": 120538,
    "Korea": 100210,
    "South Korea": 100210,
    "Oman": 309500,
    "Pakistan": 881913,
    "Palestine": 6020,
    "Philippines": 300000,
    "Qatar": 11586,
    "Saudi Arabia": 2149690,
    "Singapore": 728,
    "Sri Lanka": 65610,
    "Syria": 185180,
    "Taiwan": 36193,
    "Tajikistan": 143100,
    "Thailand": 513120,
    "Timor-Leste": 14874,
    "Turkey": 783562,
    "Turkmenistan": 488100,
    "United Arab Emirates": 83600,
    "UAE": 83600,
    "Uzbekistan": 447400,
    "Vietnam": 331212,
    "Yemen": 527968,

    # ----- Europe -----
    "Albania": 28748,
    "Andorra": 468,
    "Austria": 83871,
    "Belarus": 207600,
    "Belgium": 30528,
    "Bosnia and Herzegovina": 51197,
    "Bosnia and Herz.": 51197,
    "Bulgaria": 110879,
    "Croatia": 56594,
    "Czechia": 78867,
    "Czech Republic": 78867,
    "Denmark": 43094,
    "Estonia": 45228,
    "Faroe Is.": 1393,
    "Finland": 338424,
    "France": 551695,
    "Germany": 357022,
    "Greece": 131957,
    "Greenland": 2166086,
    "Hungary": 93028,
    "Iceland": 103000,
    "Ireland": 70273,
    "Italy": 301340,
    "Kosovo": 10908,
    "Latvia": 64589,
    "Liechtenstein": 160,
    "Lithuania": 65300,
    "Luxembourg": 2586,
    "Malta": 316,
    "Moldova": 33851,
    "Monaco": 2,
    "Montenegro": 13812,
    "Netherlands": 41850,
    "North Macedonia": 25713,
    "Macedonia": 25713,
    "Norway": 323802,
    "Poland": 312696,
    "Portugal": 92090,
    "Romania": 238397,
    "Russia": 17098242,
    "San Marino": 61,
    "Serbia": 77474,
    "Slovakia": 49035,
    "Slovenia": 20273,
    "Spain": 505990,
    "Sweden": 450295,
    "Switzerland": 41284,
    "Ukraine": 603500,
    "United Kingdom": 242495,
    "Vatican": 0.44,
    "Vatican City": 0.44,

    # ----- North America -----
    "Bahamas": 13880,
    "Barbados": 430,
    "Belize": 22966,
    "Canada": 9984670,
    "Costa Rica": 51100,
    "Cuba": 109884,
    "Dominica": 751,
    "Dominican Republic": 48671,
    "Dominican Rep.": 48671,
    "El Salvador": 21041,
    "Grenada": 344,
    "Guatemala": 108889,
    "Haiti": 27750,
    "Honduras": 112492,
    "Jamaica": 10991,
    "Mexico": 1964375,
    "Nicaragua": 130373,
    "Panama": 75417,
    "Saint Kitts and Nevis": 261,
    "Saint Lucia": 616,
    "St. Lucia": 616,
    "Saint Vincent and the Grenadines": 389,
    "St. Vincent": 389,
    "Trinidad and Tobago": 5130,
    "United States": 9833517,
    "United States of America": 9833517,
    "USA": 9833517,
    "US": 9833517,

    # ----- South America -----
    "Argentina": 2780400,
    "Bolivia": 1098581,
    "Brazil": 8515767,
    "Chile": 756102,
    "Colombia": 1141748,
    "Ecuador": 283561,
    "Falkland Is.": 12173,
    "French Guiana": 83534,
    "Guyana": 214969,
    "Paraguay": 406752,
    "Peru": 1285216,
    "Suriname": 163820,
    "Uruguay": 176215,
    "Venezuela": 912050,

    # ----- Oceania -----
    "Australia": 7741220,
    "Fiji": 18274,
    "Kiribati": 811,
    "Marshall Islands": 181,
    "Marshall Is.": 181,
    "Micronesia": 702,
    "Nauru": 21,
    "New Zealand": 268838,
    "Palau": 459,
    "Papua New Guinea": 462840,
    "Samoa": 2842,
    "Solomon Islands": 28896,
    "Solomon Is.": 28896,
    "Tonga": 747,
    "Tuvalu": 26,
    "Vanuatu": 12189,

    # ----- Caribbean + misc small states -----
    "Antigua and Barbuda": 442,
    "St. Kitts and Nevis": 261,

    # ----- Antarctica (no fixed owner) -----
    "Antarctica": 14000000,
}

# Load province_areas.json for any overrides it provides (usually the
# geojson generator writes more accurate values). Otherwise fall back to
# the hardcoded dict above.
PROVINCE_AREAS: Dict[str, float] = dict(AREA_OVERRIDES)
try:
    with open('province_areas.json', 'r') as f:
        loaded = json.load(f)
        PROVINCE_AREAS.update(loaded)
        logger.info(f"Loaded {len(loaded)} areas from province_areas.json (merged with {len(AREA_OVERRIDES)} hardcoded)")
except FileNotFoundError:
    logger.info(f"province_areas.json not found; using {len(AREA_OVERRIDES)} hardcoded area overrides.")
except Exception as e:
    logger.error(f"Failed to load province_areas.json: {e}; using hardcoded overrides.")

FORBIDDEN_START_PROVINCES = {"Western Sahara"}

from bot.regions import (ALL_PROVINCES, PROVINCES,
                         PROVINCE_TO_SUBREGION, SUBREGION_TO_CONTINENT)

REGION_TO_COUNTRYBALL: Dict[str, Optional[str]] = {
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


def _user_locked(func):
    """Serialize one player's territory mutations (economy precedent):
    a double-invoke can't pay twice for the same expansion."""
    @wraps(func)
    async def wrapper(self, ctx, *args, **kwargs):
        locks = getattr(getattr(self, "bot", None), "user_locks", None)
        if locks is None:
            return await func(self, ctx, *args, **kwargs)
        async with locks.lock(str(ctx.author.id)):
            return await func(self, ctx, *args, **kwargs)
    return wrapper


class TerritoryCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self.province_areas = PROVINCE_AREAS
        self._recent_expansions = {}

    # ---- Firestore-based territory helpers ----
    def _get_owned_provinces(self, user_id: str) -> List[str]:
        return self.db.get_player_territories(user_id)

    def _add_province(self, user_id: str, province: str, ctx=None) -> bool:
        owned = self._get_owned_provinces(user_id)
        if province in owned:
            return True
        owner = self.db.get_territory_owner(province)
        if owner and owner != user_id:
            return False
        success = self.db.conquer_territory(user_id, None, province)
        if success:
            area = self.province_areas.get(province, 1000)
            self.civ_manager.update_territory(user_id, {"land_size": area})
            return True
        return False

    def _calculate_base_soldier_cost(self, area: int) -> int:
        if area >= 1_000_000:
            base = max(config.EXPANSION["min_soldier_cost"], area // config.EXPANSION["soldier_per_area_large"])
        else:
            base = max(config.EXPANSION["min_soldier_cost"], area // config.EXPANSION["soldier_per_area_small"])
        return min(base, config.EXPANSION["max_soldier_cost"])

    def _has_port(self, user_id: str) -> bool:
        try:
            civ = self.db.get_civilization(str(user_id)) or {}
        except Exception:
            civ = {}
        return bool(civ.get("has_port"))

    def _get_navy_and_airforce(self, user_id: str):
        navy = self.db.get_navy(user_id)
        air = self.db.get_airforce(user_id)
        return sum(navy.values()) > 0, sum(air.values()) > 0

    def _invalidate(self, *user_ids):
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        for uid in user_ids:
            if callable(invalidate):
                invalidate(str(uid))
        bulk = getattr(self.db, "invalidate_bulk_cache", None)
        if callable(bulk):
            bulk("civilizations", "territories")

    @staticmethod
    def _match_country(country):
        """Region-aware: "Bavaria" -> "Bavaria (Germany)",
        "Germany" -> capital region Brandenburg (expand regions
        one by one from there)."""
        from bot.regions import resolve_province
        return resolve_province(country)
        needle = country.strip().lower()
        for prov in ALL_PROVINCES:
            if prov.lower() == needle:
                return prov
        for prov in ALL_PROVINCES:
            if needle in prov.lower():
                return prov
        return None

    def _owner_guard_text(self, user_id, country):
        """Sync: message if `country` is owned by someone else, else
        None. Expansion used to charge full price and then fail in
        _add_province when the target already had an owner."""
        owner = self.db.get_territory_owner(country)
        if owner and str(owner) != str(user_id):
            owner_civ = self.db.get_civilization(str(owner)) or {}
            return (f"❌ **{country}** is already owned by "
                    f"**{owner_civ.get('name', 'another nation')}** — "
                    f"you can't expand into it. Declare war "
                    f"(`.declare @user`) and take it by `.attack`, or "
                    f"pick an unowned country with `.expand`. "
                    f"Nothing was charged.")
        return None

    def _get_owned_continents(self, user_id: str) -> Set[str]:
        owned = self._get_owned_provinces(user_id)
        continents = set()
        for p in owned:
            sub = PROVINCE_TO_SUBREGION.get(p)
            if sub:
                cont = SUBREGION_TO_CONTINENT.get(sub)
                if cont:
                    continents.add(cont)
        return continents

    def _is_overseas(self, user_id: str, target_subregion: str) -> bool:
        owned_continents = self._get_owned_continents(user_id)
        if not owned_continents:
            return False
        target_continent = SUBREGION_TO_CONTINENT.get(target_subregion)
        return target_continent not in owned_continents

    def _apply_expansion_reductions(self, user_id: str, target_subregion: str, resource_cost: dict, soldier_cost: int):
        has_navy, has_airforce = self._get_navy_and_airforce(user_id)
        is_overseas = self._is_overseas(user_id, target_subregion)
        if is_overseas:
            if self._has_port(user_id):
                reduction = 0.75
                reason = "⚓ Port expedition (25% off – overseas)"
            elif has_navy:
                reduction = 0.75
                reason = "🛳️ Navy (25% off – overseas)"
            else:
                return resource_cost, soldier_cost, "🌊 Narrow-sea crossing (no navy discount)"
        else:
            if has_airforce:
                reduction = 0.5
                reason = "✈️ Airforce (50% off – land)"
            elif has_navy:
                reduction = 0.75
                reason = "🛳️ Navy (25% off – land)"
            else:
                reduction = 1.0
                reason = "No reduction (land)"
        new_resource_cost = {res: max(1, int(round(cost * reduction))) for res, cost in resource_cost.items()}
        new_soldier_cost = max(1, int(round(soldier_cost * reduction)))
        return new_resource_cost, new_soldier_cost, reason

    def _get_expansion_options(self, user_id: str) -> List[str]:
        """Land-bordering provinces; overseas (sea-link) provinces
        only with a navy — air force never substitutes."""
        from bot import adjacency
        owned = set(self._get_owned_provinces(user_id))
        if not owned:
            return sorted(ALL_PROVINCES)
        options = adjacency.frontier(owned, sea=False)
        try:
            ships = sum((self.db.get_navy(str(user_id))
                         or {}).values())
        except Exception:
            ships = 0
        if ships > 0:
            options |= adjacency.frontier(owned, sea=True)
        return sorted(options)

    def _get_countries_available(self, user_id: str) -> Set[str]:
        owned = self._get_owned_provinces(user_id)
        if not owned:
            # Unowned only — listing bot/player land as
            # "available" sent new players into owner-guard
            # dead ends (2026-12-28 full-map bug).
            return {p for p in ALL_PROVINCES
                    if not self.db.get_territory_owner(p)}
        # Unowned frontier only.
        options = set(self._get_expansion_options(user_id))
        return {p for p in options
                if not self.db.get_territory_owner(p)}

    def _no_border_text(self, user_id, country):
        from bot import adjacency
        owned = self._get_owned_provinces(user_id)
        step, path = adjacency.nearest_approach(owned, [country])
        route = " → ".join(path[1:5]) if path and len(path) > 1 else ""
        from bot import adjacency as _adj
        if _adj.sea_borders(owned, [country]):
            return (f"🚢 **{country}** is overseas — expansion "
                    "across the sea needs a NAVY "
                    "(`.buildship frigate 1`) or a ⚓ port "
                    "(`.buildport`, 5,000 gold one-time, expand "
                    "anywhere). Air force never "
                    "substitutes. Nothing was charged.")
        return (f"🗺️ **{country}** doesn't land-border your land — "
                f"you can only expand into neighbouring provinces "
                f"(or anywhere with a ⚓ port: `.buildport`, "
                f"5,000 gold one-time)."
                + (f" Nearest approach: **{route}**"
                   + (f" — start with `.expand {step}`." if step else ".")
                   if route else "")
                + " Nothing was charged.")

    # =================================================================
    # LIST TERRITORIES
    # =================================================================

    @commands.hybrid_command(name='territories')
    async def list_territories(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start`")
            return
        owned = (await asyncio.to_thread(self._get_owned_provinces, user_id))
        if not owned:
            await ctx.send(f"🌍 **{civ['name']}** doesn't own any provinces yet! "
                           f"Use `.expand <country>` — e.g. `.expand Italy` — to claim your first.")
            return

        embed = discord.Embed(title=f"🗺️ {civ['name']}'s Provinces (States)", color=discord.Color.green())
        embed.add_field(name="Total States", value=f"{len(owned)}", inline=True)

        # Total land size
        total_area = sum(self.province_areas.get(p, 1000) for p in owned)
        embed.add_field(name="Total Land", value=f"{total_area:,.0f} km²", inline=True)

        # Civil war state
        cw = (civ or {}).get('civil_war') or {}
        if cw.get('active'):
            embed.add_field(
                name="⚠️ Civil War",
                value=(f"Loyalist: {len(cw.get('loyalist_territories', []))} | "
                       f"Rebel: {len(cw.get('rebel_territories', []))}"),
                inline=True
            )

        # Show up to 20 territories with their areas
        shown = owned[:20]
        lines = []
        for p in shown:
            area = self.province_areas.get(p, 1000)
            lines.append(f"• **{p}** ({area:,.0f} km²)")
        value = "\n".join(lines)
        if len(owned) > 20:
            value += f"\n*...and {len(owned) - 20} more*"
        embed.add_field(name="Owned States", value=value[:1024], inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='states')
    @app_commands.describe(country="Country to list provinces for")
    async def list_all_states(self, ctx, *, country: str = None):
        territories = (await self.bot.adb.get_all_territories())
        if country:
            matched = self._match_country(country)
            if not matched:
                await ctx.send(f"❌ No country/state named `{country}`. "
                               f"Usage: `.states <country>` — e.g. `.states Italy`, "
                               f"or `.states` for the global list.")
                return
            country = matched
            owner_id = territories.get(country, {}).get("owner_id")
            if not owner_id:
                from bot.regions import parent_of
                parent = parent_of(country)
                if parent:
                    owner_id = territories.get(
                        parent, {}).get("owner_id")
            area = self.province_areas.get(country, 1000)
            if owner_id:
                civ = (await self.bot.aciv.get_civilization(owner_id))
                owner_name = civ['name'] if civ else "Unknown"
                username = (civ or {}).get("discord_username")
                who = f"{owner_name} (@{username})" if username else owner_name
                await ctx.send(f"**{country}** ({area:,.0f} km²) is owned by **{who}**.")
            else:
                await ctx.send(f"**{country}** ({area:,.0f} km²) is unowned — claim it with `.expand {country}`.")
            return

        embed = discord.Embed(title="🌍 Global State Map", color=discord.Color.blue())
        by_country: Dict[str, List[str]] = {}
        for province, data in territories.items():
            owner_id = data.get("owner_id")
            if owner_id:
                civ = (await self.bot.aciv.get_civilization(owner_id))
                owner_name = civ['name'] if civ else "Unknown"
            else:
                owner_name = "Unowned"
            by_country.setdefault(owner_name, []).append(province)
        if not by_country:
            embed.description = "No provinces are owned yet. Claim one with `.expand <country>`."
        for owner, states in list(by_country.items())[:24]:
            if owner == "Unowned":
                embed.add_field(
                    name="🌍 Unowned",
                    value=", ".join(states[:10]) + ("..." if len(states) > 10 else ""),
                    inline=False
                )
            else:
                embed.add_field(
                    name=f"👑 {owner} ({len(states)} states)",
                    value=", ".join(states[:10]) + ("..." if len(states) > 10 else ""),
                    inline=False
                )
        if len(by_country) > 24:
            embed.set_footer(text=f"…and {len(by_country) - 24} more owners. "
                             "Use `.states <country>` or `.map`.")
        await ctx.send(embed=embed)

    # =================================================================
    # EXPAND
    # =================================================================

    async def _province_autocomplete(self, interaction, current: str):
        from bot.autocomplete import province_autocomplete
        return await province_autocomplete(interaction, current)

    @commands.hybrid_command(name='expand')
    @app_commands.describe(country="Name of the country to expand into (e.g., 'India', 'Germany')")
    @app_commands.autocomplete(country=_province_autocomplete)
    @_user_locked
    async def expand(self, ctx, *, country: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start`.")
            return
        if not civ.get("owned_territories"):
            # Landless rescue (full map / wiped): free starter
            # land instead of "no available countries".
            from bot import starter_land
            result = await asyncio.to_thread(
                starter_land.grant_starter_land, self.db, user_id)
            if result and not result.get("already"):
                self._invalidate(user_id)
                await ctx.send(starter_land.starter_text(
                    result, f"**{civ.get('name')}**"))
                return

        if not country:
            available = (await asyncio.to_thread(self._get_countries_available, user_id))
            if not available:
                await ctx.send("❌ No available countries to expand into.")
                return
            subregion_map: Dict[str, List[str]] = {}
            for subregion, provinces in PROVINCES.items():
                avail = sorted([p for p in provinces if p in available])
                if avail:
                    subregion_map[subregion] = avail
            items = list(subregion_map.items())
            page_size = 20
            pages = [items[i:i + page_size] for i in range(0, len(items), page_size)] or [[]]
            for idx, page in enumerate(pages, 1):
                embed = discord.Embed(
                    title=f"🌍 Available Countries (Page {idx}/{len(pages)})",
                    description=("Use `.expand <country_name>` to claim a country.\n"
                                 "Only provinces bordering your land (incl. narrow-sea crossings)."),
                    color=discord.Color.blue()
                )
                for subregion, countries in page:
                    value = ", ".join(countries)
                    if len(value) > 1024:
                        value = value[:1021] + "..."
                    embed.add_field(name=f"📍 {subregion} ({len(countries)})", value=value, inline=False)
                embed.set_footer(text="Tip: .rapidexpansion <country> uses soldiers only (2× cost)")
                await ctx.send(embed=embed)
            return

        country_match = self._match_country(country)
        if not country_match:
            await ctx.send(f"❌ Unknown country: `{country}`. Usage: `.expand <country>` — "
                           f"e.g. `.expand Italy`. Use `.expand` alone to list available countries.")
            return

        raw_country = country
        country = country_match
        owned = (await asyncio.to_thread(self._get_owned_provinces, user_id))
        # ".expand Italy" = claim a bordering Italian state (the
        # capital if reachable, else the frontier state), not a
        # teleport to the capital.
        from bot.regions import PARENT_STATES, states_of
        if raw_country.strip() in PARENT_STATES or \
                raw_country.strip().title() in PARENT_STATES:
            parent = raw_country.strip() if raw_country.strip() in \
                PARENT_STATES else raw_country.strip().title()
            available0 = (await asyncio.to_thread(
                self._get_countries_available, user_id))
            frontier_states = [st for st in states_of(parent)
                               if st in available0]
            if frontier_states:
                country = frontier_states[0]
        if country in owned:
            await ctx.send(f"❌ **{civ['name']}** already owns **{country}**.")
            return
        owner_text = (await asyncio.to_thread(
            self._owner_guard_text, user_id, country))
        if owner_text:
            await ctx.send(owner_text)
            return
        available = (await asyncio.to_thread(self._get_countries_available, user_id))
        # A port reaches unclaimed land anywhere overseas (owner
        # guard above already proved the province is unowned).
        if country not in available and not (await asyncio.to_thread(
                self._has_port, user_id)):
            await ctx.send(await asyncio.to_thread(
                self._no_border_text, user_id, country))
            return

        target_state = country
        target_subregion = PROVINCE_TO_SUBREGION.get(target_state)
        if not target_subregion:
            await ctx.send("❌ State has no subregion mapping. Contact admin.")
            return

        is_overseas = (await asyncio.to_thread(self._is_overseas, user_id, target_subregion))
        # Narrow-sea neighbours (Cyprus->Turkey etc.) are expandable
        # without a navy so island starts aren't trapped; a navy
        # still discounts the cost via _apply_expansion_reductions.

        area = self.province_areas.get(target_state, 1000)
        cost_multiplier = min(math.sqrt(area / 1000), 20.0)
        province_count = len(PROVINCES.get(target_subregion, []))
        base_cost = {
            "gold": config.EXPANSION["base_gold_per_province"] + (100 // max(1, province_count)),
            "food": config.EXPANSION["base_food_per_province"] + (50 // max(1, province_count)),
            "wood": config.EXPANSION["base_wood_per_province"] + (10 // max(1, province_count)),
            "stone": config.EXPANSION["base_stone_per_province"] + (10 // max(1, province_count)),
        }
        resource_cost = {k: int(v * cost_multiplier * config.EXPANSION["resource_cost_multiplier"]) for k, v in base_cost.items()}
        soldier_cost = self._calculate_base_soldier_cost(area)
        resource_cost, soldier_cost, reduction_reason = (await asyncio.to_thread(self._apply_expansion_reductions, user_id, target_subregion, resource_cost, soldier_cost))
        owned_count = len(owned)
        if owned_count > 0:
            scale_factor = 1 + owned_count * 0.05
            resource_cost = {k: max(1, int(v * scale_factor)) for k, v in resource_cost.items()}
            soldier_cost = max(1, int(soldier_cost * scale_factor))

        if not (await self.bot.aciv.can_afford(user_id, resource_cost)):
            res = civ.get("resources") or {}
            cost_str = ", ".join([f"{amt:,} {r} (have {res.get(r, 0):,})"
                                  for r, amt in resource_cost.items()])
            await ctx.send(f"❌ Can't afford to claim **{target_state}** — nothing was charged. "
                           f"Requires: {cost_str}, plus {soldier_cost:,} soldiers.")
            return
        if civ['military']['soldiers'] < soldier_cost:
            await ctx.send(f"❌ You need at least {soldier_cost:,} soldiers to claim **{target_state}** "
                           f"(you have {civ['military']['soldiers']:,}) — nothing was charged. "
                           f"Train with `.train soldiers {soldier_cost}`.")
            return

        repel_chance = 0.25
        if random.random() < repel_chance:
            lost_resources = {k: int(v * 0.3) for k, v in resource_cost.items()}
            lost_soldiers = max(1, int(soldier_cost * 0.3))
            (await self.bot.aciv.spend_resources(user_id, lost_resources))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -lost_soldiers}))
            embed = discord.Embed(
                title="🛡️ Expansion Repelled!",
                description=f"The defenders of **{target_state}** have repelled your invasion!",
                color=discord.Color.red()
            )
            embed.add_field(
                name="Lost Resources",
                value="\n".join([
                    f"{'🪙' if res=='gold' else '🌾' if res=='food' else '🪵' if res=='wood' else '🪨'} {format_number(amt)} {res.capitalize()}"
                    for res, amt in lost_resources.items()
                ]),
                inline=True
            )
            embed.add_field(name="Lost Soldiers", value=f"⚔️ {format_number(lost_soldiers)} "
                            f"({civ['military']['soldiers']:,} → {civ['military']['soldiers'] - lost_soldiers:,})", inline=True)
            embed.set_footer(text="You only lost 30% of the cost — the rest was never charged.")
            await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "expansion_repelled", "Expansion Repelled", f"Repelled from {target_state}"))
            return

        if not (await self.bot.aciv.spend_resources(user_id, resource_cost)):
            await ctx.send("❌ Expansion failed — you were **not** charged.")
            return
        if not (await self.bot.aciv.update_military(user_id, {"soldiers": -soldier_cost})):
            await self.bot.aciv.update_resources(user_id, resource_cost)
            await ctx.send("❌ Expansion failed — your payment was refunded.")
            return

        if (await asyncio.to_thread(self._add_province, user_id, target_state, ctx)):
            embed = discord.Embed(
                title="🏹 Expansion Successful!",
                description=f"**{civ['name']}** has conquered **{target_state}**!",
                color=discord.Color.green()
            )
            cost_display = ", ".join([f"{amt} {res}" for res, amt in resource_cost.items()])
            embed.add_field(name="Cost", value=cost_display + f"\n⚔️ {soldier_cost:,} soldiers "
                            f"({civ['military']['soldiers']:,} → {civ['military']['soldiers'] - soldier_cost:,})", inline=True)
            embed.add_field(name="Area Added", value=f"+{area:,.0f} km² "
                            f"({len(owned)} → {len(owned) + 1} provinces)", inline=True)
            embed.add_field(name="Reduction Applied", value=reduction_reason, inline=False)
            embed.add_field(name="Overseas", value="✅" if is_overseas else "❌", inline=True)
            self._invalidate(user_id)
            await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "expansion", "State Claimed", f"Claimed {target_state} (overseas: {is_overseas})"))
        else:
            # Lost the race for the province after paying: full refund.
            await self.bot.aciv.update_resources(user_id, resource_cost)
            await self.bot.aciv.update_military(user_id, {"soldiers": soldier_cost})
            await ctx.send(f"❌ **{target_state}** was claimed by someone else first — "
                           f"your full payment and soldiers were refunded.")

    @commands.hybrid_command(name='rapidexpansion')
    @app_commands.describe(country="Name of the country to expand into")
    @_user_locked
    async def rapid_expansion(self, ctx, *, country: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start`.")
            return

        if not country:
            available = (await asyncio.to_thread(self._get_countries_available, user_id))
            if not available:
                await ctx.send("❌ No available countries to expand into.")
                return
            embed = discord.Embed(
                title="⚡ Rapid Expansion",
                description="Use `.rapidexpansion <country_name>` to expand using only soldiers (2x cost).",
                color=discord.Color.orange()
            )
            embed.add_field(
                name="Available Countries",
                value=", ".join(sorted(available)[:25]) + ("..." if len(available) > 25 else ""),
                inline=False
            )
            await ctx.send(embed=embed)
            return

        country_match = self._match_country(country)
        if not country_match:
            await ctx.send(f"❌ Unknown country: `{country}`. Usage: `.rapidexpansion <country>` — "
                           f"e.g. `.rapidexpansion Italy`.")
            return

        raw_country = country
        country = country_match
        owned = (await asyncio.to_thread(self._get_owned_provinces, user_id))
        # ".expand Italy" = claim a bordering Italian state (the
        # capital if reachable, else the frontier state), not a
        # teleport to the capital.
        from bot.regions import PARENT_STATES, states_of
        if raw_country.strip() in PARENT_STATES or \
                raw_country.strip().title() in PARENT_STATES:
            parent = raw_country.strip() if raw_country.strip() in \
                PARENT_STATES else raw_country.strip().title()
            available0 = (await asyncio.to_thread(
                self._get_countries_available, user_id))
            frontier_states = [st for st in states_of(parent)
                               if st in available0]
            if frontier_states:
                country = frontier_states[0]
        if country in owned:
            await ctx.send(f"❌ **{civ['name']}** already owns **{country}**.")
            return
        owner_text = (await asyncio.to_thread(
            self._owner_guard_text, user_id, country))
        if owner_text:
            await ctx.send(owner_text)
            return
        available = (await asyncio.to_thread(self._get_countries_available, user_id))
        # A port reaches unclaimed land anywhere overseas (owner
        # guard above already proved the province is unowned).
        if country not in available and not (await asyncio.to_thread(
                self._has_port, user_id)):
            await ctx.send(await asyncio.to_thread(
                self._no_border_text, user_id, country))
            return

        target_state = country
        target_subregion = PROVINCE_TO_SUBREGION.get(target_state)
        if not target_subregion:
            await ctx.send("❌ State has no subregion mapping.")
            return
        is_overseas = (await asyncio.to_thread(self._is_overseas, user_id, target_subregion))

        area = self.province_areas.get(target_state, 1000)
        soldier_cost = self._calculate_base_soldier_cost(area) * 2
        soldier_cost = min(soldier_cost, config.EXPANSION["rapid_max_soldier_cost"])
        owned_count = len(owned)
        if owned_count > 0:
            scale_factor = 1 + owned_count * 0.05
            soldier_cost = max(1, int(soldier_cost * scale_factor))

        if civ['military']['soldiers'] < soldier_cost:
            await ctx.send(f"❌ You need {soldier_cost:,} soldiers for **{target_state}** "
                           f"(you have {civ['military']['soldiers']:,}) — nothing was charged.")
            return

        if random.random() < 0.25:
            lost_soldiers = max(1, int(soldier_cost * 0.3))
            (await self.bot.aciv.update_military(user_id, {"soldiers": -lost_soldiers}))
            embed = discord.Embed(
                title="🛡️ Expansion Repelled!",
                description=f"The defenders of **{target_state}** repelled your rapid invasion!",
                color=discord.Color.red()
            )
            embed.add_field(name="Lost Soldiers", value=f"⚔️ {format_number(lost_soldiers)} "
                            f"({civ['military']['soldiers']:,} → {civ['military']['soldiers'] - lost_soldiers:,})", inline=True)
            embed.set_footer(text="You only lost 30% of the soldier cost.")
            await ctx.send(embed=embed)
            return

        if not (await self.bot.aciv.update_military(user_id, {"soldiers": -soldier_cost})):
            await ctx.send("❌ Rapid expansion failed — no soldiers were spent.")
            return

        if (await asyncio.to_thread(self._add_province, user_id, target_state, ctx)):
            embed = discord.Embed(
                title="⚡ Rapid Expansion Successful!",
                description=f"**{civ['name']}** has rapidly conquered **{target_state}** using {soldier_cost} soldiers!",
                color=discord.Color.gold()
            )
            embed.add_field(name="Soldiers Spent", value=f"⚔️ {format_number(soldier_cost)} "
                            f"({civ['military']['soldiers']:,} → {civ['military']['soldiers'] - soldier_cost:,})", inline=True)
            embed.add_field(name="Area Added", value=f"+{area:,.0f} km² "
                            f"({len(owned)} → {len(owned) + 1} provinces)", inline=True)
            embed.add_field(name="Overseas", value="✅" if is_overseas else "❌", inline=True)
            self._invalidate(user_id)
            await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "rapid_expansion", "Rapid Expansion", f"Rapidly claimed {target_state}"))
        else:
            await self.bot.aciv.update_military(user_id, {"soldiers": soldier_cost})
            await ctx.send(f"❌ **{target_state}** was claimed by someone else first — "
                           f"your soldiers were refunded.")

    # =================================================================
    # CIVIL WAR — RECLAIM & STATUS
    # =================================================================

    @commands.hybrid_command(name='reclaim')
    @app_commands.describe(territory="Specific rebel territory to attack (optional)")
    @_user_locked
    async def reclaim_territory(self, ctx, *, territory: str = None):
        """Fight a rebel-held territory during a civil war. +30% offensive boost applies."""
        user_id = str(ctx.author.id)
        civ = (await self.bot.adb.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start`")
            return

        # Civil-war state is read directly from Firestore so an older manager
        # cache can never make an active war look inactive.
        state = (civ.get('civil_war') or {})
        if not state.get('active'):
            state = None
        if not state:
            await ctx.send(f"✅ **{civ['name']}** is not in a civil war — nothing to reclaim. "
                           f"(`.civilwar` shows status; `.reclaim <territory>` fights rebels during one.)")
            return

        rebel_territories = state.get('rebel_territories', [])
        if not rebel_territories:
            await ctx.send("✅ No rebel territories remain! The war is essentially over.")
            return

        target = None
        if territory:
            for r in rebel_territories:
                if r.lower() == territory.lower():
                    target = r
                    break
            if not target:
                for r in rebel_territories:
                    if territory.lower() in r.lower():
                        target = r
                        break
            if not target:
                await ctx.send(
                    f"❌ **{territory}** is not a rebel-held territory.\n"
                    f"Rebel territories: {', '.join(rebel_territories[:10])}"
                )
                return

        result = (await self.bot.aciv.fight_civil_war_battle(user_id, target))

        if result.get("error") == "not_enough_soldiers":
            have = (civ.get("military") or {}).get("soldiers", 0)
            await ctx.send(f"❌ You need at least **{result['min']}** soldiers to fight the rebels "
                           f"(you have {have:,}) — nothing was spent. Train with `.train soldiers 50`.")
            return
        if result.get("error"):
            logger.error("reclaim failed for %s: %s", user_id, result["error"])
            await ctx.send("❌ The reclaim battle couldn't be resolved — try again, "
                           "or check `.civilwar` for the current state.")
            return

        if result.get("victory"):
            embed = discord.Embed(
                title="⚔️ Loyalist Victory!",
                description=f"Your forces reclaimed **{result['territory']}** from the rebels!",
                color=discord.Color.green()
            )
            _have = (civ.get("military") or {}).get("soldiers", 0)
            embed.add_field(name="Soldier Losses", value=f"⚔️ {format_number(result['soldier_losses'])} "
                            f"({_have:,} → {_have - result['soldier_losses']:,})", inline=True)
            embed.add_field(name="Rebel Strength Now", value=f"🏴 {result['rebel_strength']}", inline=True)
            embed.add_field(name="Remaining Rebel Territories", value=f"{len(result['remaining_rebel_territories'])}", inline=True)
            self._invalidate(user_id)
            embed.set_footer(text="+30% offensive bonus applied")

            if result.get("war_over") or result.get("victory_final"):
                embed.add_field(
                    name="🏆 CIVIL WAR WON",
                    value="All rebel territories have been reclaimed! The nation is whole again.",
                    inline=False
                )
            await ctx.send(embed=embed)
        else:
            embed = discord.Embed(
                title="💥 Assault Repelled!",
                description=f"The rebels held **{result['territory']}** against your assault.",
                color=discord.Color.red()
            )
            embed.add_field(name="Soldier Losses", value=f"⚔️ {format_number(result['soldier_losses'])}", inline=True)
            embed.add_field(name="Rebel Strength Now", value=f"🏴 {result['rebel_strength']}", inline=True)
            if result.get("captured"):
                embed.add_field(name="😱 Territory Lost!", value=f"Rebels captured **{result['captured']}**!", inline=False)
            embed.set_footer(text="Rebel strength increased. Try again with more soldiers.")
            await ctx.send(embed=embed)

    @commands.hybrid_command(name='civilwar')
    async def civil_war_status(self, ctx):
        """Show your current civil war status."""
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! Use `.start`")
            return

        state = (await self.bot.aciv.get_civil_war_state(user_id))
        if not state:
            await ctx.send(f"✅ **{civ['name']}** is not currently in a civil war.")
            return

        embed = discord.Embed(
            title="💥 CIVIL WAR STATUS",
            description=f"**{civ['name']}** is at war with itself.",
            color=discord.Color.dark_red()
        )
        embed.add_field(
            name="🏛️ Loyalist Territories",
            value=f"{len(state.get('loyalist_territories', []))}\n" +
                  ", ".join(state.get('loyalist_territories', [])[:10]),
            inline=False
        )
        embed.add_field(
            name="🏴 Rebel Territories",
            value=f"{len(state.get('rebel_territories', []))}\n" +
                  ", ".join(state.get('rebel_territories', [])[:10]),
            inline=False
        )
        embed.add_field(name="Rebel Strength", value=f"⚔️ {state.get('rebel_strength', 0)}", inline=True)
        embed.add_field(name="Player Wins", value=f"🏆 {state.get('player_wins', 0)}", inline=True)
        embed.add_field(name="Rebel Wins", value=f"💀 {state.get('rebel_wins', 0)}", inline=True)
        embed.set_footer(text="Use .reclaim <territory> to fight. You have a +30% offensive bonus.")
        await ctx.send(embed=embed)

    # =================================================================
    # MOVE NATION
    # =================================================================

    @commands.hybrid_command(name='move')
    @app_commands.describe(
        destination="Region (Europe, Asia... 15,000 gold) or a "
                    "specific country (Japan, Germany... 25,000 "
                    "gold). Leave empty for the region menu.")
    @_user_locked
    async def move_nation(self, ctx, *, destination: str = None):
        """Relocate your nation: region 15k gold, country 25k."""
        from bot import move_nation as mv
        from bot.views import AuthorOnlyView, ConfirmView
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start`.")
            return
        if not civ.get("owned_territories"):
            # Landless: rescue is FREE, no 15k/25k move fee.
            from bot import starter_land
            result = await asyncio.to_thread(
                starter_land.grant_starter_land, self.db, user_id)
            if result and not result.get("already"):
                self._invalidate(user_id)
                await ctx.send(
                    "🆓 Landless rescue — no move fee!\n"
                    + starter_land.starter_text(
                        result, f"**{civ.get('name')}**"))
                return
        if not destination:
            class _RegionView(AuthorOnlyView):
                def __init__(self, author_id):
                    super().__init__(author_id, timeout=120)
                    self.chosen = None
                    select = discord.ui.Select(
                        placeholder="🌍 Pick a region — 15,000 gold",
                        options=[discord.SelectOption(
                            label=c, value=c,
                            description="Relocate somewhere in "
                                        f"{c} — 15,000 gold")
                            for c in mv.CONTINENTS])
                    select.callback = self._picked
                    self.add_item(select)

                async def _picked(self, interaction):
                    self.chosen = interaction.data["values"][0]
                    self.disable_all()
                    await interaction.response.edit_message(view=self)
                    self.stop()

            view = _RegionView(ctx.author.id)
            msg = await ctx.send(
                "🚚 **Move your nation**\n"
                "Pick a **region** below for **15,000 gold** — "
                "or run `.move <country>` (e.g. `.move Japan`) "
                "for a **specific country: 25,000 gold**.\n"
                "You keep your stats/army and the same number "
                "of provinces; your old land becomes unclaimed. "
                "Blocked while at war, 7-day cooldown.",
                view=view)
            view.message = msg
            await view.wait()
            if not view.chosen:
                return
            destination = view.chosen
        plan = await asyncio.to_thread(
            mv.plan_move, self.db, user_id, destination)
        errors = {
            "unknown_destination":
                f"❌ Unknown destination `{destination}`. Use a "
                "region (`.move Europe`, 15,000 gold) or a "
                "country (`.move Japan`, 25,000 gold).",
            "insufficient_land":
                f"❌ Not enough free land in **{plan.get('label')}** "
                f"for your {plan.get('needed')} province(s) — "
                "nothing was charged. Try another destination.",
            "no_civilization":
                "❌ You need a civilization first! Use `.start`.",
        }
        if not plan["ok"]:
            await ctx.send(errors.get(
                plan["error"], "❌ Move failed — nothing charged."))
            return
        gold = (civ.get("resources") or {}).get("gold", 0)
        embed = discord.Embed(
            title="🚚 Move your nation?",
            description=(
                f"**{civ['name']}** → **{plan['label']}** "
                f"({'region' if plan['kind'] == 'region' else 'specific country'})\n"
                f"Cost: **{plan['cost']:,} gold** "
                f"(you have {gold:,})\n"
                f"New land ({len(plan['new_provinces'])} "
                f"province(s)): "
                f"{', '.join(plan['new_provinces'][:10])}\n"
                "Your old land becomes unclaimed. Stats and "
                "army move with you. 7-day cooldown after."),
            color=discord.Color.orange())
        view = ConfirmView(ctx.author.id, timeout=60,
                           confirm_label=f"Move — {plan['cost']:,} gold",
                           cancel_label="Stay")
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg
        await view.wait()
        if not view.confirmed:
            await ctx.send("🚚 Move cancelled — nothing charged.")
            return
        result = await asyncio.to_thread(
            mv.execute_move, self.db, user_id, destination)
        if result["ok"]:
            self._invalidate(user_id)
            await ctx.send(
                f"🚚 **{civ['name']}** has relocated to "
                f"**{result['label']}**! New capital: "
                f"**{result['new_provinces'][0]}** "
                f"({len(result['new_provinces'])} province(s): "
                f"{', '.join(result['new_provinces'][:10])}). "
                f"Paid {result['cost']:,} gold "
                f"({result['gold_after']:,} left). Check `.map`!")
            return
        fail = {
            "at_war": "❌ You can't move while at war — finish "
                      "or peace your wars first. Nothing charged.",
            "civil_war": "❌ You can't move during a civil war. "
                         "Nothing charged.",
            "in_union": "❌ You can't move while in a union — "
                        "`.leave` first. Nothing charged.",
            "cooldown": "❌ Move cooldown — you can relocate "
                        f"again after {result.get('ready_at', 'the cooldown')}. "
                        "Nothing charged.",
            "insufficient_gold":
                f"❌ Moving to **{result.get('label')}** costs "
                f"{result.get('cost', 0):,} gold, you have "
                f"{result.get('gold', 0):,} — nothing charged.",
            "insufficient_land":
                f"❌ Not enough free land in "
                f"**{result.get('label')}** anymore — "
                "nothing was charged.",
        }
        await ctx.send(fail.get(result["error"],
                                "❌ Move failed — nothing charged."))

    # =================================================================
    # HELPERS
    # =================================================================

    def _get_owned_subregions(self, user_id: str) -> Set[str]:
        owned = self._get_owned_provinces(user_id)
        fully_owned = set()
        for subregion, province_list in PROVINCES.items():
            if province_list and all(p in owned for p in province_list):
                fully_owned.add(subregion)
        return fully_owned


async def start_civil_war_ai_news(bot, channel, civ_name, state):
    """Helper exposed for the civil war AI news generation from economy.py."""
    try:
        openrouter_key = os.getenv("OPENROUTER")
        article = await asyncio.to_thread(
            bot.civ_manager.generate_civil_war_article,
            civ_name, state, openrouter_key
        )
        if article:
            for i in range(0, len(article), 1800):
                chunk = article[i:i + 1800]
                await channel.send(f"📰 **BREAKING NEWS**\n\n{chunk}")
                await asyncio.sleep(1)
        image_url = bot.civ_manager.generate_civil_war_image_url(civ_name, state)
        await channel.send(image_url)
    except Exception as e:
        logger.error(f"start_civil_war_ai_news error: {e}")


async def setup(bot):
    await bot.add_cog(TerritoryCog(bot))
