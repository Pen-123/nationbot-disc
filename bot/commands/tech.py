"""Tech tiers cog: .techtree (hybrid).

`.tech` is taken by the military cog (flat branch upgrades), and
there is no branching tree to draw -- see bot/tech_tree.py for the
audit. This presents the four real tracks as tiers (owned ✅ /
next ▶️ / locked 🔒 with the previous level as prerequisite) and
researches the next level at the existing .tech/.buytech prices.
"""
import asyncio
import logging
from typing import Literal, Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import tech_tree
from bot.utils import create_embed, format_number
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


class TechCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager

    async def _levels(self, user_id):
        civ = await self.bot.adb.get_civilization(user_id)
        if not civ:
            return None, None
        tech = await asyncio.to_thread(
            self.db.get_military_tech, user_id)
        return civ, tech_tree.current_levels(civ, tech)

    def _embed(self, civ, levels):
        embed = create_embed(
            f"🔬 Tech Tiers — {civ.get('name', 'Unknown')}",
            "Four flat tracks, levels 1–10; each level needs the "
            "previous one. ✅ owned · ▶️ next · 🔒 locked. "
            "Pick a track below and hit Research.",
            discord.Color.blue())
        gold = (civ.get("resources") or {}).get("gold", 0)
        for track in tech_tree.TRACKS:
            current = levels[track["id"]]
            if current >= tech_tree.MAX_LEVEL:
                nxt = "MAXED"
            else:
                nxt = (f"next: level {current + 1} for "
                       f"🪙 {format_number(track['cost'])} gold"
                       + ("" if gold >= track["cost"]
                          else f" (you have {format_number(gold)})"))
            embed.add_field(
                name=f"{track['emoji']} {track['name']} — "
                     f"level {current}/10",
                value=f"{tech_tree.tier_line(current)}\n"
                      f"{track['blurb']}\n{nxt}",
                inline=False)
        embed.set_footer(text="Select a track + Research below "
                              "(`.techtree ground` just preselects it) · "
                              "general tech: .buytech · branch tech: "
                              ".tech <branch> · same prices here · branching tree: .research")
        return embed

    async def research(self, user_id, track_id, target_level):
        """Returns (ok, embed_or_error_text). Re-checks everything at
        click time; stale views / double-clicks charge at most once."""
        track = tech_tree.BY_ID.get(track_id)
        if track is None:
            return False, "❌ Unknown tech track. Use `.techtree`."
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(user_id):
                return await self._research_locked(
                    user_id, track, target_level)
        return await self._research_locked(user_id, track, target_level)

    async def _research_locked(self, user_id, track, target_level):
        civ, levels = await self._levels(user_id)
        if not civ:
            return False, ("❌ You need to start a civilization first! "
                           "Use `.start <name>`")
        current = levels[track["id"]]
        if current >= tech_tree.MAX_LEVEL:
            return False, (f"✅ {track['emoji']} **{track['name']}** "
                           "is already maxed (level 10)!")
        if current >= target_level:
            return False, (f"✅ {track['emoji']} **{track['name']}** "
                           f"level {target_level} is already "
                           "researched — no charge.")
        if current < target_level - 1:
            return False, (f"🔒 Level {target_level} is locked: "
                           f"research level {target_level - 1} first "
                           f"(you are level {current}).")
        members = ((civ.get("union") or {}).get("members")) or []
        if len(members) >= 2:
            ok, text = await self._research_union(
                user_id, track, target_level)
            if not ok:
                return False, text
        else:
            result = await asyncio.to_thread(
                tech_tree.research, self.db, user_id, track["id"],
                target_level)
            if not result["ok"]:
                return False, self._reason_text(track, result)
        self.civ_manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        gold_before = (civ.get("resources") or {}).get("gold", 0)
        embed = create_embed(
            f"{track['emoji']} {track['name']} level "
            f"{target_level} researched!",
            track["blurb"], discord.Color.green())
        embed.add_field(
            name="Level",
            value=f"{current} → {target_level} / {tech_tree.MAX_LEVEL}",
            inline=True)
        embed.add_field(
            name="Cost paid",
            value=f"🪙 {format_number(track['cost'])} gold "
                  f"({gold_before:,} → "
                  f"{gold_before - track['cost']:,})",
            inline=True)
        embed.add_field(name="Progress",
                        value=tech_tree.tier_line(target_level),
                        inline=False)
        return True, embed

    async def _research_union(self, user_id, track, target_level):
        """Union shared-state path (like wonders/store): spend through
        civ_manager hooks so shared totals stay consistent, grant via
        the existing update functions."""
        if track["field"]:
            # Ensure the doc exists first: update_military_tech's
            # no-doc branch would set level=amount instead of +1.
            await asyncio.to_thread(
                lambda: self.db.client.collection("military_tech")
                .document(user_id).set(
                    {"ground_tech": 1, "naval_tech": 1, "air_tech": 1},
                    merge=True))
        if not await self.bot.aciv.spend_resources(
                user_id, {"gold": track["cost"]}):
            return False, (f"❌ Not enough gold! Need "
                           f"{format_number(track['cost'])} gold. "
                           f"Nothing was charged.")
        if track["field"]:
            await asyncio.to_thread(
                self.db.update_military_tech, user_id,
                {track["field"]: 1})
        else:
            await self.bot.aciv.update_military(
                user_id, {"tech_level": 1})
        return True, ""

    @staticmethod
    def _reason_text(track, result):
        reason = result.get("reason")
        if reason == "insufficient":
            have = result.get("gold")
            have_text = (f" You have {format_number(have)}."
                         if have is not None else "")
            return (f"❌ Not enough gold! Need "
                    f"{format_number(result['cost'])} gold.{have_text} "
                    f"Nothing was charged.")
        if reason == "already":
            return (f"✅ {track['emoji']} **{track['name']}** level "
                    f"{result['level']} is already researched — "
                    "no charge.")
        if reason == "locked":
            return (f"🔒 That level is locked: research level "
                    f"{result['level'] + 1} first.")
        if reason == "maxed":
            return f"✅ {track['emoji']} **{track['name']}** is maxed!"
        if reason == "no_civilization":
            return ("❌ You need to start a civilization first! "
                    "Use `.start <name>`")
        return "❌ Research failed. Please try again."

    @commands.hybrid_command(name="techtree")
    @app_commands.describe(
        track="Track to preselect (omit to browse all four)")
    @app_commands.choices(track=[
        app_commands.Choice(name=t["name"], value=t["id"])
        for t in tech_tree.TRACKS
    ])
    async def techtree(
            self, ctx,
            track: Optional[Literal["general", "ground", "naval",
                                    "air"]] = None):
        user_id = str(ctx.author.id)
        civ, levels = await self._levels(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization "
                           "first! Use `.start <name>`")
            return
        view = TechView(self, ctx.author.id, levels, preselect=track)
        msg = await ctx.send(embed=self._embed(civ, levels), view=view)
        view.message = msg


class TechView(AuthorOnlyView):
    """Track select + Research button. Target level is captured from
    the levels shown; the cog re-validates at click time."""

    def __init__(self, cog, author_id, levels, preselect=None):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.levels = levels
        self.selected = preselect
        self.decided = False
        options = []
        for track in tech_tree.TRACKS:
            current = levels[track["id"]]
            if current >= tech_tree.MAX_LEVEL:
                desc = "Level 10 — maxed"
            else:
                desc = (f"Level {current} → {current + 1} · "
                        f"{format_number(track['cost'])} gold")
            options.append(discord.SelectOption(
                label=track["name"], value=track["id"],
                emoji=track["emoji"], description=desc[:100],
                default=(track["id"] == preselect)))
        self.track_select.options = options
        self._sync_button()

    def _sync_button(self):
        if not self.selected or \
                self.levels[self.selected] >= tech_tree.MAX_LEVEL:
            self.research_button.disabled = True
            self.research_button.label = "Research"
            return
        track = tech_tree.BY_ID[self.selected]
        target = self.levels[self.selected] + 1
        self.research_button.disabled = False
        self.research_button.label = (
            f"Research {track['name']} {target} "
            f"({format_number(track['cost'])}g)")

    @discord.ui.select(placeholder="Choose a tech track…",
                       min_values=1, max_values=1)
    async def track_select(self, interaction: discord.Interaction,
                           select: discord.ui.Select):
        self.selected = select.values[0]
        self._sync_button()
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Research", style=discord.ButtonStyle.success,
                       emoji="🔬")
    async def research_button(self, interaction: discord.Interaction,
                              button: discord.ui.Button):
        if not self.selected:
            await interaction.response.send_message(
                "Pick a tech track first.", ephemeral=True)
            return
        if self.decided:
            await interaction.response.send_message(
                "Already researched from this menu — run `.techtree` "
                "again for the next level.", ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        target = self.levels[self.selected] + 1
        await interaction.response.defer()
        ok, result = await self.cog.research(
            str(interaction.user.id), self.selected, target)
        self.disable_all()
        if ok:
            await interaction.edit_original_response(
                content=None, embed=result, view=self)
        else:
            await interaction.edit_original_response(
                content=result, embed=None, view=self)
        self.stop()


async def setup(bot):
    await bot.add_cog(TechCog(bot))
