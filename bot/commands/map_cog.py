import asyncio
import hashlib
import json
import logging
import os
import time
from io import BytesIO

import discord
from discord import app_commands
from discord.ext import commands

from bot.map_render import (MAP_REGIONS, is_map_region,
                            map_data_available, normalize_map_mode,
                            normalize_map_region, render_map_png)
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

# (value, label) for the region dropdown / slash choices.
REGION_OPTIONS = [("world", "World")] + [
    (key, spec[0]) for key, spec in MAP_REGIONS.items()]

MAP_USAGE = (
    "🗺️ Usage: `.map`, `.map europe`, `.map north america`, "
    "`.map flags africa`, `.map middle east` — regions: europe, "
    "africa, north america, south america, asia, middle east, "
    "oceania, world. Add `flags`/`pact` for the mode and "
    "`nolines` to hide province borders, or use the dropdown "
    "and buttons under the map.")


def parse_map_args(*parts):
    """Free-form .map arguments -> (mode, region, province_lines)
    or None if unrecognised.

    Accepts any order: "europe", "flags africa", "north america",
    "middle east nolines", slash values ("north_america"), etc.
    region is a MAP_REGIONS key or None for the world."""
    text = " ".join(str(p) for p in parts if p).casefold() \
        .replace("-", " ").replace("_", " ")
    text = text.replace("no lines", "nolines")
    mode, province_lines, rest = "colors", True, []
    for token in text.split():
        if normalize_map_mode(token):
            mode = normalize_map_mode(token)
        elif token in ("nolines", "clean", "off"):
            province_lines = False
        elif token in ("lines", "on"):
            province_lines = True
        else:
            rest.append(token)
    region_text = " ".join(rest)
    if region_text and not is_map_region(region_text):
        return None
    return mode, normalize_map_region(region_text), province_lines


def map_content(mode, region, province_lines=True, nations=None,
                provinces=None):
    where = MAP_REGIONS[region][0] if region else "world"
    mode_tag = ("🏳️ flags" if mode == "flags"
                else "🛡️ pacts" if mode == "pact" else "🎨 colors")
    lines_tag = "" if province_lines else ", province lines off"
    counts = (f" — {nations} nation(s) holding {provinces} "
              f"province(s)" if nations is not None else "")
    return (f"🗺️ Here's the current {where} map "
            f"({mode_tag}{lines_tag}){counts}. "
            f"Switch region, toggle mode/lines or Refresh below.")


class MapCog(commands.Cog):
    """World-map command. Rendering is Pillow-only (bot.map_render) over the
    committed data/map_polygons.json — no geopandas/matplotlib on the host."""
    OWNERSHIP_CACHE_TTL = 3.0

    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self._ownership_cache = None
        self._ownership_cache_at = 0.0
        self._map_cache = {}
        self._map_cache_limit = 24  # modes x regions x lines x viewers
        self._map_lock = asyncio.Lock()
        if not map_data_available():
            logger.error(
                "data/map_polygons.json missing/unreadable. "
                "Regenerate it locally with tools/generate_geojson.py."
            )

    def get_ownership_data(self, force=False):
        """Bulk-read territory ownership and civilization names."""
        now = time.monotonic()
        if (not force and self._ownership_cache is not None
                and now - self._ownership_cache_at < self.OWNERSHIP_CACHE_TTL):
            return self._ownership_cache

        if force:
            # The DB bulk cache (12s TTL) would otherwise serve the
            # pre-conquest ownership even on a forced map refresh.
            invalidate = getattr(self.db, "invalidate_bulk_cache", None)
            if callable(invalidate):
                invalidate("territories", "civilizations")
        territories = self.db.get_all_territories()
        try:
            civs = self.db.get_all_civilizations()
        except Exception:
            civs = []
        civ_by_id = {str(c.get("user_id")): c for c in civs if c.get("user_id")}
        try:
            from bot import pacts as _pacts
            pact_by_member = _pacts.pact_info_by_member(self.db)
        except Exception:
            pact_by_member = {}

        ownership = {}
        for province_name, data in territories.items():
            owner_id = data.get("owner_id")
            if not owner_id:
                continue
            owner_id = str(owner_id)
            civ = civ_by_id.get(owner_id)
            union = (civ or {}).get("union")

            if union and union.get("members"):
                members = tuple(sorted(str(m) for m in union.get("members", [])))
                map_id = "union:" + ":".join(members)
                name = union.get("name") or (civ or {}).get("name") or owner_id[:6]
            else:
                map_id = owner_id
                name = (civ or {}).get("name") or owner_id[:6]

            info = ownership.setdefault(
                map_id, {"provinces": [], "name": name, "rebel_provinces": [],
                         "color": None, "flag_image_b64": None,
                         "pact": pact_by_member.get(owner_id),
                         "capital_province": (civ or {}).get(
                             "capital_province"),
                         "at_war_with": []}
            )
            # Customization: first member with a colour/flag wins
            # (union members share one map identity).
            if civ:
                if not info["color"] and civ.get("map_color"):
                    info["color"] = civ["map_color"]
                if not info["flag_image_b64"] and civ.get("flag_image_b64"):
                    info["flag_image_b64"] = civ["flag_image_b64"]
                if civ.get("puppet_of"):
                    over = civ_by_id.get(str(civ["puppet_of"])) or {}
                    info["puppet_of"] = str(civ["puppet_of"])
                    info["overlord_name"] = over.get("name")
                    info["overlord_color"] = over.get("map_color")
                    info["overlord_flag_image_b64"] = over.get(
                        "flag_image_b64")
            info["provinces"].append(province_name)
            if civ and province_name in ((civ.get("civil_war") or {}).get("rebel_territories") or []):
                info["rebel_provinces"].append(province_name)

        # HOI4 frontlines: who is at war with whom (principal ids;
        # union map_ids matched by member where possible).
        try:
            id_to_map = {}
            for map_id in ownership:
                if map_id.startswith("union:"):
                    for member in map_id.split(":")[1:]:
                        id_to_map[member] = map_id
                else:
                    id_to_map[map_id] = map_id
            pairs = []
            for war in self.db.get_wars(
                    status="ongoing", resolve_names=False) or []:
                pairs.append((str(war.get("attacker_id")),
                              str(war.get("defender_id"))))
            # Pact wars: every member vs every enemy member.
            try:
                from bot import alliance_wars as _aw
                pairs.extend(_aw.all_member_pairs(self.db))
            except Exception:
                pass
            for a_id, d_id in pairs:
                a = id_to_map.get(a_id)
                d = id_to_map.get(d_id)
                if a and d and a != d:
                    if d not in ownership[a]["at_war_with"]:
                        ownership[a]["at_war_with"].append(d)
                    if a not in ownership[d]["at_war_with"]:
                        ownership[d]["at_war_with"].append(a)
        except Exception:
            pass
        self._ownership_cache = ownership
        self._ownership_cache_at = now
        return ownership

    def _task_force_markers(self):
        try:
            from bot import task_forces
            return task_forces.map_markers(
                self.db.get_all_civilizations() or [])
        except Exception:
            return []

    @staticmethod
    def _signature(ownership_data):
        return hashlib.md5(
            json.dumps(ownership_data, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    def _rebel_focus(self, ownership, highlight_id):
        """(ownership, highlight_id, view): if viewer rides with
        rebels, split rebel provinces into their own highlighted
        faction entry (copy — shared cache untouched)."""
        if highlight_id is None:
            return ownership, highlight_id, None
        try:
            from bot import rebels as _rebels
            view = _rebels.active_view_for(
                self.db, str(highlight_id))
        except Exception:
            return ownership, highlight_id, None
        if not view:
            return ownership, highlight_id, None
        import copy
        ownership = copy.deepcopy(ownership)
        gov_id = view["gov_id"]
        # gov entry may be union:... containing gov_id
        gov_key = gov_id if gov_id in ownership else next(
            (k for k in ownership
             if k.startswith("union:")
             and gov_id in k.split(":")[1:]), None)
        rebel_key = f"rebels:{gov_id}"
        rebel_provs = []
        if gov_key:
            entry = ownership[gov_key]
            rebel_provs = [p for p in entry.get("provinces") or []
                           if p in view["rebel_provinces"]]
            entry["provinces"] = [
                p for p in entry.get("provinces") or []
                if p not in view["rebel_provinces"]]
            entry["rebel_provinces"] = []
        if not rebel_provs:
            rebel_provs = list(view["rebel_provinces"])
        ownership[rebel_key] = {
            "provinces": rebel_provs, "name": view["rebel_name"],
            "rebel_provinces": [], "color": view["rebel_color"],
            "flag_image_b64": None, "pact": None,
            "capital_province": rebel_provs[0] if rebel_provs else None,
            "at_war_with": [gov_key] if gov_key else []}
        if gov_key and rebel_key not in (
                ownership[gov_key].get("at_war_with") or []):
            ownership[gov_key].setdefault(
                "at_war_with", []).append(rebel_key)
        return ownership, rebel_key, view

    async def render_current_map(self, force=True, highlight_id=None,
                                 mode="colors", region=None,
                                 province_lines=True):
        """Ownership -> PNG bytes, with signature cache + render dedup."""
        mode = normalize_map_mode(mode) or "colors"
        region = normalize_map_region(region)
        suffix = (f":{highlight_id}:{mode}:{region or 'world'}:"
                  f"{'lines' if province_lines else 'nolines'}")
        ownership = await asyncio.to_thread(self.get_ownership_data, force)
        ownership, highlight_id, _view = await asyncio.to_thread(
            self._rebel_focus, ownership, highlight_id)
        markers = await asyncio.to_thread(self._task_force_markers)
        key = self._signature(ownership) + suffix + ":" + \
            hashlib.md5(json.dumps(
                markers, sort_keys=True,
                default=str).encode()).hexdigest()
        png_bytes = self._map_cache.get(key)
        if png_bytes is None:
            async with self._map_lock:
                ownership = await asyncio.to_thread(self.get_ownership_data, force)
                ownership, highlight_id, _view = \
                    await asyncio.to_thread(
                        self._rebel_focus, ownership, highlight_id)
                key = self._signature(ownership) + suffix
                png_bytes = self._map_cache.get(key)
                if png_bytes is None:
                    markers = await asyncio.to_thread(
                        self._task_force_markers)
                    png_bytes = await asyncio.to_thread(
                        lambda: render_map_png(
                            ownership, highlight_id, mode, region,
                            province_lines, markers=markers))
                    self._map_cache[key] = png_bytes
                    while len(self._map_cache) > self._map_cache_limit:
                        self._map_cache.pop(next(iter(self._map_cache)), None)
        return png_bytes

    @commands.hybrid_command(name="map")
    @app_commands.describe(
        mode="colors, flags (clipped into territory) or pact (faction colours)",
        region="zoom to a region (default: world)",
        lines="province borders on or off")
    @app_commands.choices(
        mode=[
            app_commands.Choice(name="colors", value="colors"),
            app_commands.Choice(name="flags", value="flags"),
            app_commands.Choice(name="pact", value="pact"),
        ],
        region=[app_commands.Choice(name=label, value=value)
                for value, label in REGION_OPTIONS],
        lines=[
            app_commands.Choice(name="province lines on", value="on"),
            app_commands.Choice(name="province lines off", value="off"),
        ])
    async def show_map(self, ctx, mode: str = None,
                       region: str = None, lines: str = None):
        # Prefix form is free-form (".map north america",
        # ".map flags europe nolines"): the three slots are just
        # recombined and parsed; slash choices land in the same
        # parser as canonical values.
        parsed = parse_map_args(mode, region, lines)
        if parsed is None:
            await ctx.send(MAP_USAGE)
            return
        chosen, chosen_region, province_lines = parsed
        if not map_data_available():
            await ctx.send(
                "❌ Map data is not available. "
                "data/map_polygons.json needs to be generated and committed "
                "(tools/generate_geojson.py, run locally)."
            )
            return

        try:
            png_bytes = await self.render_current_map(
                force=False, highlight_id=ctx.author.id, mode=chosen,
                region=chosen_region, province_lines=province_lines)
            ownership = await asyncio.to_thread(
                self.get_ownership_data, False)
        except Exception:
            logger.exception("map render failed")
            await ctx.send("❌ The map couldn't be rendered just now — "
                           "try `.map` again in a moment.")
            return
        _rebel_note = ""
        try:
            from bot import rebels as _rebels
            _view = await asyncio.to_thread(
                _rebels.active_view_for, self.db, str(ctx.author.id))
            if _view:
                _rebel_note = (
                    f"🏴 You're with **{_view['rebel_name']}** "
                    f"({_view['share']:.0%}, victory at "
                    f"{_view['victory_share']:.0%}) vs "
                    f"**{_view['gov_name']}** — highlighted. "
                    + _rebels.home_line(_view) + "\n")
        except Exception:
            pass
        nations = len(ownership)
        provinces = sum(len(v.get("provinces") or [])
                        for v in ownership.values())
        view = MapRefreshView(self, ctx.author.id, mode=chosen,
                              region=chosen_region,
                              province_lines=province_lines)
        view.message = await ctx.send(
            _rebel_note + map_content(
                chosen, chosen_region, province_lines,
                nations, provinces),
            file=discord.File(
                BytesIO(png_bytes),
                filename=f"{chosen_region or 'world'}_map.png"),
            view=view,
        )


async def setup(bot):
    await bot.add_cog(MapCog(bot))


def dashboard_map_url():
    """Public interactive-map URL, or None when unknown.

    Resolves through bot.tunnel.public_dashboard_url: configured
    stable URL, else the stable Cloudflare Worker hostname
    (nationbot.multibots.workers.dev), else the quick tunnel on
    hosts with no stable front door. Points at /app, the HOI4
    interactive map."""
    from bot.tunnel import public_dashboard_url
    base = public_dashboard_url()
    return base + "/app" if base else None


class MapRefreshView(AuthorOnlyView):
    """Controls under .map: region dropdown, Refresh, 🏳️/🎨 mode
    toggle, province-lines toggle, and a 🌐 Interactive Map link
    when the dashboard URL is known. Every control edits the same
    message and preserves the other state (mode/region/lines).
    Author-only, consistent with the previous Refresh-only view."""

    def __init__(self, cog, author_id, mode="colors", region=None,
                 province_lines=True):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.mode = normalize_map_mode(mode) or "colors"
        self.region = normalize_map_region(region)
        self.province_lines = bool(province_lines)
        self._last_refresh = 0.0
        self._render_lock = asyncio.Lock()
        self._sync_toggle()
        self._sync_lines()
        self.region_select = discord.ui.Select(
            placeholder="🌍 Switch region…",
            options=[discord.SelectOption(label=label, value=value)
                     for value, label in REGION_OPTIONS],
            row=1)
        self.region_select.callback = self._on_region_select
        self._sync_region_select()
        self.add_item(self.region_select)
        url = dashboard_map_url()
        if url:
            self.add_item(discord.ui.Button(
                label="Interactive Map", emoji="🌐",
                style=discord.ButtonStyle.link, url=url))

    _NEXT = {"colors": ("flags", "Flags", "🏳️"),
             "flags": ("pact", "Pacts", "🛡️"),
             "pact": ("colors", "Colors", "🎨")}

    def _sync_toggle(self):
        _next, label, emoji = self._NEXT[self.mode]
        self.toggle_button.label = label
        self.toggle_button.emoji = emoji

    def _sync_lines(self):
        self.lines_button.label = (
            "Lines: On" if self.province_lines else "Lines: Off")

    def _sync_region_select(self):
        current = self.region or "world"
        for option in self.region_select.options:
            option.default = option.value == current

    async def _rerender(self, interaction):
        async with self._render_lock:
            await self._rerender_locked(interaction)

    async def _rerender_locked(self, interaction):
        png_bytes = await self.cog.render_current_map(
            force=True, highlight_id=interaction.user.id,
            mode=self.mode, region=self.region,
            province_lines=self.province_lines)
        await interaction.edit_original_response(
            content=map_content(self.mode, self.region,
                                self.province_lines),
            attachments=[discord.File(
                BytesIO(png_bytes),
                filename=f"{self.region or 'world'}_map.png")],
            view=self,
        )

    async def _on_region_select(self, interaction):
        values = interaction.data.get("values") or []
        _prev = self.region
        self.region = normalize_map_region(values[0]) if values else None
        self._sync_region_select()
        await interaction.response.defer()
        try:
            await self._rerender(interaction)
        except Exception:
            self.region = _prev
            self._sync_region_select()
            logger.exception("map region switch failed")
            await interaction.followup.send(
                "❌ Region switch failed — try `.map europe`.",
                ephemeral=True)

    @discord.ui.button(label="Refresh map", style=discord.ButtonStyle.primary,
                       emoji="🔄")
    async def refresh_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        now = time.monotonic()
        if now - self._last_refresh < 10:
            await interaction.response.send_message(
                "⏳ Map was just refreshed — give it a few seconds.",
                ephemeral=True)
            return
        self._last_refresh = now
        await interaction.response.defer()
        try:
            await self._rerender(interaction)
        except Exception:
            logger.exception("map refresh failed")
            await interaction.followup.send(
                "❌ Refresh failed — the map above may be stale. "
                "Try `.map` again.", ephemeral=True)

    @discord.ui.button(label="Flags", style=discord.ButtonStyle.secondary,
                       emoji="🏳️")
    async def toggle_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        _prev = self.mode
        self.mode = self._NEXT[self.mode][0]
        self._sync_toggle()
        await interaction.response.defer()
        try:
            await self._rerender(interaction)
        except Exception:
            self.mode = _prev
            self._sync_toggle()
            logger.exception("map mode toggle failed")
            await interaction.followup.send(
                "❌ Toggle failed — try `.map flags` / `.map pact`.",
                ephemeral=True)

    @discord.ui.button(label="Lines: On",
                       style=discord.ButtonStyle.secondary, emoji="🧭")
    async def lines_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        self.province_lines = not self.province_lines
        self._sync_lines()
        await interaction.response.defer()
        try:
            await self._rerender(interaction)
        except Exception:
            self.province_lines = not self.province_lines
            self._sync_lines()
            logger.exception("map lines toggle failed")
            await interaction.followup.send(
                "❌ Toggle failed — try `.map nolines`.",
                ephemeral=True)
