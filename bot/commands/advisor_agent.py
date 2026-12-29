"""Advisor Agent cog: .advisor do/loop/log + loop tick."""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands, tasks

from bot import advisor_agent as _agent
from bot.utils import create_embed
from bot.views import AuthorOnlyView

HELP = ("`.advisor rich/expand/defend/happy` do it now · "
        "`.advisor loop on [goal]` / `loop off` · `.advisor log` · "
        "or mention: @NationBot make me rich")


class AdvisorView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog

    async def _run(self, interaction, goal):
        if not await self.begin(interaction):
            return
        try:
            r = await asyncio.to_thread(
                _agent.execute, self.cog.db,
                str(interaction.user.id), goal)
            await interaction.response.send_message(
                self.cog._text(r), ephemeral=True)
        finally:
            self.end()

    @discord.ui.button(label="💰 Make me rich",
                       style=discord.ButtonStyle.green)
    async def rich(self, interaction, button):
        await self._run(interaction, "rich")

    @discord.ui.button(label="🗺️ Expand", style=discord.ButtonStyle.blurple)
    async def expand(self, interaction, button):
        await self._run(interaction, "expand")

    @discord.ui.button(label="🛡️ Defend", style=discord.ButtonStyle.grey)
    async def defend(self, interaction, button):
        await self._run(interaction, "defend")

    @discord.ui.button(label="🛑 Loop off", style=discord.ButtonStyle.red)
    async def stop(self, interaction, button):
        await asyncio.to_thread(
            _agent.set_loop, self.cog.db,
            str(interaction.user.id), False)
        await interaction.response.send_message(
            "🛑 Advisor loop OFF.", ephemeral=True)


class AdvisorAgentCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def cog_load(self):
        if not self.loop_task.is_running():
            self.loop_task.start()

    def cog_unload(self):
        self.loop_task.cancel()

    @tasks.loop(minutes=10)
    async def loop_task(self):
        try:
            await asyncio.to_thread(_agent.loop_tick, self.db)
        except Exception:
            pass

    @loop_task.before_loop
    async def _before(self):
        await self.bot.wait_until_ready()

    def _text(self, r):
        if r.get("status") != "ok":
            return f"❌ Advisor: {r.get('reason')}"
        lines = "\n".join(f"• {x}" for x in r["log"]) or "• nothing to do"
        return (f"🤖 **Advisor ({r['goal']})** spent {r['spent']:,}g\n"
                f"{lines}")

    @commands.hybrid_command(
        name="advisor",
        description="Advisor agent: does stuff (rich/expand/loop)")
    @app_commands.describe(query="rich/expand/defend/happy · loop on [goal]/off · log")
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
                f"🤖 Advisor loop **{'ON' if on else 'OFF'}**"
                + (f" goal={r.get('goal')}, acts every ~10 min, "
                   f"caps/cooldowns apply, `.advisor loop off` stops"
                   if on else ""))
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
                f"Loop: **{'ON '+str(state.get('goal')) if state.get('loop') else 'OFF'}**\n{body}"))
            return
        goal = _agent.parse_goal(text) if text else "rich"
        r = await asyncio.to_thread(_agent.execute, self.db, uid, goal)
        view = AdvisorView(self, ctx.author.id)
        msg = await ctx.send(self._text(r), view=view)
        view.message = msg
