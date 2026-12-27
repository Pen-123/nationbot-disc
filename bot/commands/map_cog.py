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

from bot.map_render import (map_data_available, normalize_map_mode,
                            render_map_png)
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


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
        self._map_cache_limit = 6  # colors+flags x viewers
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
                         "pact": pact_by_member.get(owner_id)}
            )
            # Customization: first member with a colour/flag wins
            # (union members share one map identity).
            if civ:
                if not info["color"] and civ.get("map_color"):
                    info["color"] = civ["map_color"]
                if not info["flag_image_b64"] and civ.get("flag_image_b64"):
                    info["flag_image_b64"] = civ["flag_image_b64"]
            info["provinces"].append(province_name)
            if civ and province_name in ((civ.get("civil_war") or {}).get("rebel_territories") or []):
                info["rebel_provinces"].append(province_name)

        self._ownership_cache = ownership
        self._ownership_cache_at = now
        return ownership

    @staticmethod
    def _signature(ownership_data):
        return hashlib.md5(
            json.dumps(ownership_data, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    async def render_current_map(self, force=True, highlight_id=None,
                                 mode="colors"):
        """Ownership -> PNG bytes, with signature cache + render dedup."""
        mode = normalize_map_mode(mode) or "colors"
        ownership = await asyncio.to_thread(self.get_ownership_data, force)
        key = self._signature(ownership) + f":{highlight_id}:{mode}"
        png_bytes = self._map_cache.get(key)
        if png_bytes is None:
            async with self._map_lock:
                ownership = await asyncio.to_thread(self.get_ownership_data, force)
                key = self._signature(ownership) + f":{highlight_id}:{mode}"
                png_bytes = self._map_cache.get(key)
                if png_bytes is None:
                    png_bytes = await asyncio.to_thread(
                        render_map_png, ownership, highlight_id, mode)
                    self._map_cache[key] = png_bytes
                    if len(self._map_cache) > self._map_cache_limit:
                        self._map_cache.pop(next(iter(self._map_cache)), None)
        return png_bytes

    @commands.hybrid_command(name="map")
    @app_commands.describe(
        mode="colors, flags (clipped into territory) or pact (faction colours)")
    @app_commands.choices(mode=[
        app_commands.Choice(name="colors", value="colors"),
        app_commands.Choice(name="flags", value="flags"),
        app_commands.Choice(name="pact", value="pact"),
    ])
    async def show_map(self, ctx, mode: str = None):
        chosen = normalize_map_mode(mode) if mode else "colors"
        if mode and chosen is None:
            await ctx.send(
                "🗺️ Usage: `.map`, `.map colors`, `.map flags` or "
                "`.map pact` (or use the toggle button under the map).")
            return
        if not map_data_available():
            await ctx.send(
                "❌ Map data is not available. "
                "data/map_polygons.json needs to be generated and committed "
                "(tools/generate_geojson.py, run locally)."
            )
            return

        try:
            png_bytes = await self.render_current_map(
                force=True, highlight_id=ctx.author.id, mode=chosen)
            ownership = await asyncio.to_thread(
                self.get_ownership_data, False)
        except Exception:
            logger.exception("map render failed")
            await ctx.send("❌ The map couldn't be rendered just now — "
                           "try `.map` again in a moment.")
            return
        nations = len(ownership)
        provinces = sum(len(v.get("provinces") or [])
                        for v in ownership.values())
        view = MapRefreshView(self, ctx.author.id, mode=chosen)
        view.message = await ctx.send(
            f"🗺️ Here's the current world map "
            f"({'🏳️ flags' if chosen == 'flags' else '🛡️ pacts' if chosen == 'pact' else '🎨 colors'}) — "
            f"{nations} nation(s) holding {provinces} province(s). "
            f"Toggle mode or Refresh below.",
            file=discord.File(BytesIO(png_bytes), filename="world_map.png"),
            view=view,
        )


async def setup(bot):
    await bot.add_cog(MapCog(bot))


def dashboard_map_url():
    """Public interactive-map URL, or None when unknown.

    Priority: DASHBOARD_URL env, WEBSITE_URL env, then the live
    Cloudflare quick-tunnel URL (bot.tunnel) — so on hosts with no
    public link (X Systems) the button appears once the tunnel is
    up and always points at the current tunnel."""
    from bot.tunnel import public_dashboard_url
    base = public_dashboard_url()
    return base + "/map" if base else None


class MapRefreshView(AuthorOnlyView):
    """Buttons under .map: Refresh (keeps mode), 🏳️/🎨 mode toggle,
    and a 🌐 Interactive Map link when the dashboard URL is known.
    Author-only, consistent with the previous Refresh-only view."""

    def __init__(self, cog, author_id, mode="colors"):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.mode = normalize_map_mode(mode) or "colors"
        self._last_refresh = 0.0
        self._sync_toggle()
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

    async def _rerender(self, interaction):
        png_bytes = await self.cog.render_current_map(
            force=True, highlight_id=interaction.user.id, mode=self.mode)
        await interaction.edit_original_response(
            content=("🗺️ Here's the current world map "
                     f"({'🏳️ flags' if self.mode == 'flags' else '🛡️ pacts' if self.mode == 'pact' else '🎨 colors'}):"),
            attachments=[discord.File(BytesIO(png_bytes),
                                      filename="world_map.png")],
            view=self,
        )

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
        self.mode = self._NEXT[self.mode][0]
        self._sync_toggle()
        await interaction.response.defer()
        try:
            await self._rerender(interaction)
        except Exception:
            logger.exception("map mode toggle failed")
            await interaction.followup.send(
                "❌ Toggle failed — try `.map flags` / `.map pact`.",
                ephemeral=True)
