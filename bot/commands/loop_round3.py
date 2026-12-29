"""Roadmap loop round 3 cog: .language picker (en/ar/ur/es).

Seasonal resets live in bot/commands/seasons.py (.season info /
start / end / archive) on bot/season_reset.py; the mobile/i18n
dashboard half is web/dashboard.py + web/templates/_nav.html.
This cog is the in-Discord language picker: buttons or
`.language <en|ar|ur|es>`, stored on the civ doc (survives the
seasonal soft reset).
"""
import asyncio
import logging

import discord
from discord.ext import commands

from bot import i18n
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

FLAGS = {"en": "🇬🇧", "ar": "🇦🇪", "ur": "🇵🇰", "es": "🇪🇸"}


class LanguageView(AuthorOnlyView):
    def __init__(self, cog, author_id, current):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        for code, meta in i18n.LANGUAGES.items():
            button = discord.ui.Button(
                label=f"{meta['native']} ({code})",
                emoji=FLAGS.get(code),
                style=(discord.ButtonStyle.success
                       if code == current
                       else discord.ButtonStyle.secondary),
                custom_id=f"nb_lang_{code}")
            button.callback = self._make_callback(code)
            self.add_item(button)

    def _make_callback(self, code):
        async def _callback(interaction):
            text = await self.cog.set_language_text(
                str(interaction.user.id), code)
            await interaction.response.edit_message(
                content=text, embed=None, view=None)
            self.stop()
        return _callback


class LoopRound3Cog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def set_language_text(self, user_id, code):
        result = await asyncio.to_thread(
            i18n.set_language, self.db, user_id, code)
        if result["status"] != "ok":
            if result.get("reason") == "no_civilization":
                return ("❌ Start a civilization first: "
                        "`.start <name>`")
            return ("❌ Unknown language — pick one of: "
                    + ", ".join(f"`{c}`" for c in
                                sorted(i18n.LANGUAGES)))
        lang = result["language"]
        return "🌐 " + i18n.t(
            lang, "language_set",
            name=i18n.LANGUAGES[lang]["native"])

    @commands.hybrid_command(
        name="language",
        description="Pick your language (en/ar/ur/es) for key "
                    "dashboard + season strings")
    async def language(self, ctx, code: str = None):
        if code:
            await ctx.send(await self.set_language_text(
                str(ctx.author.id), code))
            return
        civ = await asyncio.to_thread(
            self.db.get_civilization, str(ctx.author.id))
        if not civ:
            await ctx.send("❌ Start a civilization first: "
                           "`.start <name>`")
            return
        current = i18n.language_of(civ)
        embed = discord.Embed(
            title="🌐 " + i18n.t(current, "choose_language"),
            description=(
                f"{i18n.t(current, 'language')}: "
                f"**{i18n.LANGUAGES[current]['native']}** "
                f"(`{current}`)\n"
                "English · العربية · اردو · Español — dashboard "
                "nav/headlines + `.season info` follow this. "
                "Or `.language ar` directly."),
            color=discord.Color.blurple())
        view = LanguageView(self, ctx.author.id, current)
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg


async def setup(bot):
    await bot.add_cog(LoopRound3Cog(bot))
