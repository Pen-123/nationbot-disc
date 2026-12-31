"""Advisor cog: advice + one confirmed action. No loop."""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import advisor_agent as _agent
from bot.utils import create_embed
from bot.views import AuthorOnlyView

HELP = ("`.advisor rich/expand/defend/happy` advice only · "
        "`.advisor confirm <action>` ONE action · `.advisor log`")


class AdvisorView(AuthorOnlyView):
    def __init__(self, cog, author_id, goal="rich", plan=None):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.goal = goal
        self.plan = plan or []

    async def _run(self, interaction, goal):
        if not await self.begin(interaction):
            return
        try:
            r = await asyncio.to_thread(
                _agent.advise, self.cog.db,
                str(interaction.user.id), goal)
            self.goal, self.plan = goal, r.get("plan") or []
            await interaction.response.send_message(
                self.cog._text(r), ephemeral=True)
        finally:
            self.end()

    @discord.ui.button(label="✅ Confirm first suggestion",
                       style=discord.ButtonStyle.green)
    async def confirm(self, interaction, button):
        if not await self.begin(interaction):
            return
        try:
            if not self.plan:
                await interaction.response.send_message(
                    "No suggestion to confirm — pick a goal first.",
                    ephemeral=True)
                return
            r = await asyncio.to_thread(
                _agent.execute, self.cog.db,
                str(interaction.user.id), self.goal,
                confirmed_action=self.plan[0]["action"])
            await interaction.response.send_message(
                self.cog._text(r), ephemeral=True)
        finally:
            self.end()

    @discord.ui.button(label="💰 Rich advice",
                       style=discord.ButtonStyle.green)
    async def rich(self, interaction, button):
        await self._run(interaction, "rich")

    @discord.ui.button(label="🗺️ Expand", style=discord.ButtonStyle.blurple)
    async def expand(self, interaction, button):
        await self._run(interaction, "expand")

    @discord.ui.button(label="🛡️ Defend", style=discord.ButtonStyle.grey)
    async def defend(self, interaction, button):
        await self._run(interaction, "defend")



class AdvisorAgentCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    def _text(self, r):
        if r.get("status") not in ("ok", "advice"):
            return f"❌ Advisor: {r.get('reason')}"
        lines = "\n".join(f"• {x}" for x in r["log"]) or "• nothing to do"
        head = ("🤖 **Advisor advice** (nothing executed)"
                if r.get("status") == "advice" else
                f"🤖 **Advisor ({r['goal']})** spent {r['spent']:,}g")
        hint = ("\n" + r["confirm_hint"]) if r.get("confirm_hint") else ""
        return f"{head}\n{lines}{hint}"

    @commands.hybrid_command(
        name="advisor",
        description="Advisor: advice, one confirmed action")
    @app_commands.describe(query="rich/expand/defend/happy · confirm <action> · log")
    async def advisor_cmd(self, ctx, *, query: Optional[str] = None):
        uid = str(ctx.author.id)
        text = (query or "").strip().lower()
        if text.startswith("loop"):
            parts = text.split()
            on = len(parts) > 1 and parts[1] == "on"
            goal = parts[2] if len(parts) > 2 else "rich"
            r = await asyncio.to_thread(
                _agent.set_loop, self.db, uid, on, goal)
            await ctx.send(
                "🛑 Advisor loop removed — advisor only advises, "
                "you confirm one action at a time.")
            return
        if text == "log":
            civ = await asyncio.to_thread(
                self.db.get_civilization, uid) or {}
            state = civ.get("advisor_agent") or {}
            entries = state.get("log") or []
            body = "\n".join(
                f"**{e['at'][:16]}** ({e['goal']}): "
                + "; ".join(e["actions"]) for e in entries[-5:]
            ) or "No advisor actions yet — `.advisor rich`"
            await ctx.send(embed=create_embed(
                "🤖 Advisor log",
                f"Loop: **OFF (removed)**\n{body}"))
            return
        if text.startswith("confirm"):
            parts = text.split()
            action = parts[1] if len(parts) > 1 else ""
            r = await asyncio.to_thread(
                _agent.execute, self.db, uid, "rich",
                confirmed_action=action)
            await ctx.send(self._text(r))
            return
        goal = _agent.parse_goal(text) if text else "rich"
        r = await asyncio.to_thread(_agent.advise, self.db, uid, goal)
        view = AdvisorView(self, ctx.author.id, goal, r.get("plan"))
        msg = await ctx.send(self._text(r), view=view)
        view.message = msg
