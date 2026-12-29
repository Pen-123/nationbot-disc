"""Roadmap-round cog: .timelapse / .buildings / .worldevents.

Dot-first, HOI4-simple. Logic lives in bot/timelapse.py,
bot/capital_buildings.py and bot/living_world.py; this cog is
only parsing + presentation. Parent integration: register
RoadmapRoundCog, wire timelapse.take_snapshot_if_due +
living_world.maybe_world_event into the periodic tick (the
.timelapse command also snapshots lazily, so history accrues
even before the tick is wired), add slash/help/updates entries
(slash names: timelapse, buildings, worldevents).
"""
import asyncio
import logging
from io import BytesIO
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import capital_buildings as _buildings
from bot import living_world as _world
from bot import timelapse as _timelapse
from bot.utils import create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


class _RefreshView(AuthorOnlyView):
    """Single refresh button; cog supplies async payload fn."""
    def __init__(self, cog, author_id, kind):
        super().__init__(author_id, timeout=180)
        self.cog, self.kind = cog, kind
        b = discord.ui.Button(label="🔄 Refresh",
                              style=discord.ButtonStyle.primary)
        b.callback = self._refresh
        self.add_item(b)

    async def _refresh(self, interaction):
        if not await self.begin(interaction):
            return
        try:
            await interaction.response.defer()
            if self.kind == "timelapse":
                note, gif = await self.cog._timelapse_payload()
                await interaction.edit_original_response(
                    content=note, view=self,
                    attachments=[discord.File(
                        BytesIO(gif), filename="timelapse.gif")])
            else:
                await interaction.edit_original_response(
                    embed=await self.cog._worldevents_embed(),
                    view=self)
        finally:
            self.end()


class BuildingsView(AuthorOnlyView):
    def __init__(self, cog, author_id, civ):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.selected = _buildings.BUILDINGS[0]["id"]
        self._build(civ)

    def _build(self, civ=None):
        self.clear_items()
        levels = _buildings.levels_of(civ) if civ else {}
        sel = discord.ui.Select(
            placeholder="🏛️ Pick a building…", row=0,
            options=[discord.SelectOption(
                label=f"{b['emoji']} {b['name']} "
                      f"lv{levels.get(b['id'], 0)}/"
                      f"{_buildings.MAX_LEVEL}",
                value=b["id"], description=b["description"][:100],
                default=b["id"] == self.selected)
                for b in _buildings.BUILDINGS])
        sel.callback = self._pick
        self.add_item(sel)
        for label, style, cb in (
                ("🏗️ Build / upgrade",
                 discord.ButtonStyle.success, self._build_it),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = discord.ui.Button(label=label, style=style, row=1)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        embed, civ = await self.cog._buildings_embed(self.uid)
        self._build(civ)
        await interaction.edit_original_response(
            embed=embed, view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _pick(self, interaction):
        self.selected = interaction.data["values"][0]
        self._build()
        await interaction.response.edit_message(view=self)

    async def _refresh(self, interaction):
        if not await self.begin(interaction):
            return
        try:
            await interaction.response.defer()
            await self._show(interaction)
        finally:
            self.end()

    async def _build_it(self, interaction):
        if not await self.begin(interaction):
            return
        try:
            await interaction.response.defer()
            result = await asyncio.to_thread(
                _buildings.build, self.cog.db, self.uid,
                self.selected)
            await self._show(
                interaction,
                self.cog._build_message(result))
        finally:
            self.end()


class RoadmapRoundCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = getattr(bot, "db", None)

    # ------------------------------------------------------ timelapse
    @commands.hybrid_command(
        name="timelapse",
        description="Animated GIF of how the world map changed")
    async def timelapse(self, ctx):
        """🎞️ .timelapse — watch borders move (hourly snapshots)"""
        if self.db is None:
            await ctx.send("❌ The map archive is unavailable "
                           "right now.")
            return
        try:
            await ctx.defer()
        except Exception:
            pass

        try:
            note, gif = await self._timelapse_payload()
        except Exception:
            logger.exception("timelapse render failed")
            await ctx.send("❌ The timelapse couldn't be rendered "
                           "just now — try again in a moment.")
            return
        view = _RefreshView(self, ctx.author.id, "timelapse")
        view.message = await ctx.send(
            note, file=discord.File(BytesIO(gif),
                                    filename="timelapse.gif"),
            view=view)

    async def _timelapse_payload(self):
        def _render():
            _timelapse.take_snapshot_if_due(self.db)
            snaps, seeded = _timelapse.ensure_snapshots(self.db)
            gif = _timelapse.render_timelapse(
                self.db, snapshots=snaps)
            return gif, snaps, seeded
        gif, snaps, seeded = await asyncio.to_thread(_render)
        if len(snaps) < 2 or seeded:
            note = ("🎞️ **Map timelapse** — history starts now: "
                    "this is the first snapshot. A new frame is "
                    "recorded every hour, so come back later and "
                    "watch the borders move!")
        else:
            first, last = snaps[0], snaps[-1]
            note = (f"🎞️ **Map timelapse** — {len(snaps)} hourly "
                    f"snapshots, {str(first.get('ts'))[:16]} → "
                    f"{str(last.get('ts'))[:16]} UTC.")
        return note, gif

    # ------------------------------------------------------ buildings
    @commands.hybrid_command(
        name="buildings",
        description="Capital buildings: list, or build <id> "
                    "(treasury/granary/barracks/walls/market_hall/"
                    "observatory/mint)")
    @app_commands.describe(
        query="blank = list · build <id> to build/upgrade")
    async def buildings(self, ctx, *, query: Optional[str] = None):
        """🏛️ .buildings — list. .buildings build <id> — build/upgrade"""
        uid = str(ctx.author.id) if ctx.author else None
        if self.db is None or uid is None:
            await ctx.send("❌ Buildings are unavailable right now.")
            return
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, target = head.lower(), rest.strip()
        if action in ("build", "upgrade", "buy"):
            if not target:
                await ctx.send(
                    "🏛️ Usage: `.buildings build <id>` — ids: "
                    + ", ".join(f"`{b['id']}`"
                                for b in _buildings.BUILDINGS))
                return
            result = await asyncio.to_thread(
                _buildings.build, self.db, uid, target)
            await ctx.send(self._build_message(result))
            return
        if text and action not in ("list", "info", "show"):
            # ".buildings walls" reads as build intent.
            result = await asyncio.to_thread(
                _buildings.build, self.db, uid, text)
            await ctx.send(self._build_message(result))
            return
        embed, civ = await self._buildings_embed(uid)
        if civ is None:
            await ctx.send("❌ You don't have a civilization yet — "
                           "`.start` first, then build up your "
                           "capital.")
            return
        view = BuildingsView(self, ctx.author.id, civ)
        view.message = await ctx.send(embed=embed, view=view)

    async def _buildings_embed(self, uid):
        civ = await asyncio.to_thread(
            self.db.get_civilization, uid)
        if not civ:
            return None, None
        capital = civ.get("capital_province") or "your capital"
        embed = create_embed(
            f"🏛️ Capital buildings — {capital}",
            "\n".join(_buildings.list_lines(civ))
            + "\n\n👇 Pick a building, then Build/upgrade "
              "(instant, levels 1-3).")
        return embed, civ

    @staticmethod
    def _build_message(result):
        result = result or {}
        building = result.get("building") or {}
        name = (f"{building.get('emoji', '🏛️')} "
                f"**{building.get('name', 'Building')}**")
        if result.get("status") == "ok":
            return (f"🏗️ {name} is now **level "
                    f"{result.get('level')}/"
                    f"{_buildings.MAX_LEVEL}** "
                    f"(paid {_buildings.cost_text(result.get('cost'))}). "
                    f"{building.get('description', '')}")
        reason = result.get("reason")
        if reason == "unknown":
            return ("❌ Unknown building "
                    f"`{result.get('query')}` — ids: "
                    + ", ".join(f"`{b['id']}`"
                                for b in _buildings.BUILDINGS))
        if reason == "max_level":
            return f"✅ {name} is already max level."
        if reason == "insufficient":
            return (f"❌ Can't afford {name} yet — needs "
                    f"{_buildings.cost_text(result.get('cost'))}, "
                    f"you're short "
                    f"{_buildings.cost_text(result.get('missing'))}.")
        if reason == "no_civilization":
            return ("❌ You don't have a civilization yet — "
                    "`.start` first.")
        return "❌ The build failed — try again in a moment."

    # --------------------------------------------------- world events
    @commands.hybrid_command(
        name="worldevents",
        description="Recent living-world events (droughts, booms, "
                    "plagues...)")
    async def worldevents(self, ctx):
        """🌍 .worldevents — recent droughts/booms/plagues"""
        if self.db is None:
            await ctx.send("❌ World events are unavailable "
                           "right now.")
            return
        view = _RefreshView(self, ctx.author.id, "worldevents")
        view.message = await ctx.send(
            embed=await self._worldevents_embed(), view=view)

    async def _worldevents_embed(self):
        events, shocks = await asyncio.to_thread(
            lambda: (_world.recent_events(self.db, limit=5),
                     _world.pending_shocks(self.db)))
        if not events:
            return create_embed(
                "🌍 Living world — recent events",
                "No world events yet — droughts, floods, booms, "
                "plagues and gold rushes strike a region every "
                "so often. Check back later!")
        lines = []
        for event in events:
            when = str(event.get("at") or "")[:16].replace("T", " ")
            affected = ", ".join(event.get("affected") or [])
            lines.append(
                f"{event.get('emoji', '🌍')} **{event.get('name')} "
                f"in {event.get('region')}** ({when} UTC)\n"
                f"{event.get('text', '')}"
                + (f"\nAffected: {affected}" if affected else ""))
        if shocks:
            lines.append(
                "📊 Pending commodity shocks: " + ", ".join(
                    f"{s.get('resource')} ×{s.get('multiplier')}"
                    for s in shocks[-5:]))
        return create_embed("🌍 Living world — recent events",
                            "\n\n".join(lines))

async def setup(bot):
    await bot.add_cog(RoadmapRoundCog(bot))
