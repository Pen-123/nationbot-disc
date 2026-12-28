"""Prestige cog: .prestige (hybrid), two-step confirm.

Preview shows exactly what is lost/kept and the points on offer;
step 1 button arms step 2 ("Yes, prestige for real"), Cancel at
either step changes nothing. Execution is bot.prestige.
perform_prestige (claim-then-delete, idempotent) under the per-user
lock. See bot/prestige.py for formula, cap and safety protocol.
"""
import asyncio
import logging

import discord
from discord.ext import commands

from bot import prestige as prestige_mod
from bot.utils import create_embed, format_number
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

LOST = ("• Your civilization itself (name, ideology, region)\n"
        "• All resources, population and land\n"
        "• All military: soldiers, spies, tech levels, branch tech, "
        "navy, airforce, training\n"
        "• All owned territories (released for anyone to claim)\n"
        "• Wonders, HyperItems, cards, bonuses/revolution\n"
        "• Alliances, wars and pending trades")
KEPT = ("• 🌟 Prestige points (permanent, +1% gather & power each, "
        "buff capped at +25%)\n"
        "• 🏆 Achievements and your title\n"
        "• Daily-quest profile/streak")


class PrestigeCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager

    async def _preview(self, user_id):
        power = await self.bot.aciv.get_civilization_power(user_id)
        preview = await asyncio.to_thread(
            prestige_mod.preview, self.db, user_id, power)
        preview["power"] = power
        return preview

    def _embed(self, preview):
        prestige = preview["prestige"]
        civ = preview["civ"]
        embed = create_embed(
            "🌟 Prestige",
            "Reset your civilization for permanent prestige points: "
            "**+1% gather yield and +1% power per point**, buff "
            f"capped at **+{prestige_mod.BUFF_CAP_POINTS}%**.",
            discord.Color.purple())
        embed.add_field(
            name="Your prestige",
            value=(f"{prestige['points']} pts "
                   f"(+{prestige_mod.prestige_pct(prestige['points'])}% "
                   f"gather & power) · {prestige['prestiges']} "
                   "prestige(s)"),
            inline=False)
        if civ:
            embed.add_field(
                name=f"This prestige: **{civ.get('name', 'Unknown')}**",
                value=(f"Power {format_number(preview['power'])} · "
                       f"{preview['territories']} territories · "
                       f"{preview['wonders']} wonders\n"
                       f"→ **+{preview['points']} prestige points** "
                       f"(new total {prestige['points'] + preview['points']}, "
                       f"buff +{prestige_mod.prestige_pct(prestige['points'] + preview['points'])}%)"),
                inline=False)
            embed.add_field(name="❌ You will lose", value=LOST,
                            inline=False)
            embed.add_field(name="✅ You keep", value=KEPT, inline=False)
            if preview["reason"] == "union":
                embed.add_field(
                    name="🚫 Blocked: union",
                    value="You are in a union — prestige would tear "
                          "the shared country apart. Leave first "
                          "with `.leave`, then prestige.",
                    inline=False)
            elif preview["reason"] == "pending":
                embed.add_field(
                    name="⏳ Already granted",
                    value="These points were already granted but the "
                          "reset didn't finish. Confirming completes "
                          "the reset (no double grant).",
                    inline=False)
            elif preview["reason"] == "ineligible":
                embed.add_field(
                    name="🔒 Not yet",
                    value="This civilization would earn 0 points. "
                          "Grow your power, territories or wonders "
                          "first (points = ⌊√(power/35000)⌋ + "
                          "territories/10 + wonders).",
                    inline=False)
        embed.set_footer(text="Nothing changes until you confirm "
                              "twice · points show on .status")
        return embed

    async def execute(self, user_id, expected_token):
        """Returns (ok, embed_or_error_text). Idempotent: a second
        confirm grants nothing (no civ left / already claimed)."""
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(user_id):
                return await self._execute_locked(user_id, expected_token)
        return await self._execute_locked(user_id, expected_token)

    async def _execute_locked(self, user_id, expected_token):
        power = await self.bot.aciv.get_civilization_power(user_id)
        result = await asyncio.to_thread(
            prestige_mod.perform_prestige, self.db, user_id, power,
            expected_token)
        if not result["ok"]:
            reason = result.get("reason")
            if reason == "no_civilization":
                return False, ("❌ No civilization to prestige — it "
                               "may already be done. Use "
                               "`.start <name>` to begin again.")
            if reason == "union":
                return False, ("🚫 You are in a union. Leave with "
                               "`.leave` first, then prestige.")
            if reason == "ineligible":
                return False, ("🔒 This civilization would earn 0 "
                               "prestige points — grow it first.")
            if reason == "changed":
                return False, ("⚠️ Your civilization changed since "
                               "the preview. Run `.prestige` again.")
            if reason == "delete_failed":
                return False, ("⚠️ Points granted but the reset "
                               "didn't finish. Run `.prestige` again "
                               "to complete it (no double grant).")
            return False, "❌ Prestige failed. Please try again."
        self.civ_manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache()
        await self.bot.adb.log_event(
            user_id, "prestige", "Prestiged",
            f"+{result['points']} prestige points "
            f"(total {result['total_points']})")
        embed = create_embed(
            "🌟 Prestige complete!",
            f"+{result['points']} prestige points. New total: "
            f"**{result['total_points']} pts** "
            f"(+{prestige_mod.prestige_pct(result['total_points'])}% "
            "gather & power, permanent). Achievements and title kept.",
            discord.Color.purple())
        embed.add_field(
            name="What's next",
            value="Use `.start <name>` to found your next "
                  "civilization — stronger from day one.",
            inline=False)
        return True, embed

    @commands.hybrid_command(name="prestige")
    async def prestige(self, ctx):
        user_id = str(ctx.author.id)
        preview = await self._preview(user_id)
        if not preview["civ"]:
            points = preview["prestige"]["points"]
            if points:
                await ctx.send(
                    f"🌟 You have **{points} prestige pts** "
                    f"(+{prestige_mod.prestige_pct(points)}% gather & "
                    "power). Start a civilization with `.start <name>` "
                    "to use them — prestige again once it grows.")
            else:
                await ctx.send(
                    "❌ You need a civilization first! Use "
                    "`.start <name>`, grow it, then `.prestige` to "
                    "reset it for permanent +1%/point gather & power.")
            return
        view = None
        if preview["eligible"]:
            view = PrestigeView(self, ctx.author.id, preview)
        msg = await ctx.send(embed=self._embed(preview), view=view)
        if view is not None:
            view.message = msg


class PrestigeView(AuthorOnlyView):
    """Two-step confirm: Prestige -> 'Yes, prestige for real'.
    Cancel at either step = no change."""

    def __init__(self, cog, author_id, preview):
        super().__init__(author_id, timeout=120)
        self.cog = cog
        self.preview = preview
        self.armed = False
        self.done = False
        self.final_button.disabled = True
        self.final_button.label = "…"

    @discord.ui.button(label="Prestige my civilization",
                       style=discord.ButtonStyle.danger, emoji="🌟")
    async def arm_button(self, interaction: discord.Interaction,
                         button: discord.ui.Button):
        if self.done:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self.armed = True
        button.disabled = True
        button.label = "Are you sure? This deletes your civilization"
        self.final_button.disabled = False
        self.final_button.label = (
            f"Yes, prestige for real "
            f"(+{self.preview['points']} pts)")
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Yes, prestige for real",
                       style=discord.ButtonStyle.danger, emoji="⚠️")
    async def final_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        if self.done or not self.armed:
            await interaction.response.send_message(
                "Press **Prestige my civilization** first.",
                ephemeral=True)
            return
        self.done = True
        self.disable_all()
        await interaction.response.defer()
        ok, result = await self.cog.execute(
            str(interaction.user.id), self.preview["token"])
        if ok:
            await interaction.edit_original_response(
                content=None, embed=result, view=self)
        else:
            await interaction.edit_original_response(
                content=result, embed=None, view=self)
        self.stop()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        if self.done:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self.done = True
        self.disable_all()
        await interaction.response.edit_message(
            content="🛑 Prestige cancelled. Your civilization is safe.",
            embed=None, view=self)
        self.stop()


async def setup(bot):
    await bot.add_cog(PrestigeCog(bot))
