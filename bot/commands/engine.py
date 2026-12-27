"""Engine toggle commands: /rust (toggle) and /py (back to Python).

Guild only. Toggling is server-admin (or bot-admin) only; anyone in
the server may run `/rust status`. Rust mode is experimental: supported
prefix commands (.status .gather .leaderboard/.lb .map .attack .start
.daily .census .tax .overview .conquer) route to the Rust binary,
everything else stays Python. See bot/engine.py.
"""
import logging

import discord
from discord import app_commands
from discord.ext import commands

from bot.commands.admin import is_bot_admin
from bot.engine import (SUPPORTED_COMMANDS, EngineRouter, default_engine,
                        rust_availability)

logger = logging.getLogger(__name__)


def get_router(bot):
    router = getattr(bot, "engine_router", None)
    if router is None:
        router = EngineRouter(bot)
        bot.engine_router = router
    return router


def _is_admin(ctx):
    author = getattr(ctx, "author", None)
    perms = getattr(author, "guild_permissions", None)
    return bool(perms and perms.administrator)


class EngineCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.router = get_router(bot)

    async def _guard(self, ctx, toggle=True):
        """True if the caller may proceed; sends the denial otherwise.

        Status is readable by anyone in the server; toggling needs a
        server admin (administrator permission) or a bot admin."""
        if getattr(ctx, "guild", None) is None:
            await ctx.send("❌ Engine toggle is server-only — use it in a "
                           "server channel, not DMs.")
            return False
        if toggle and not _is_admin(ctx) and not await is_bot_admin(
                self.bot, ctx.author):
            await ctx.send("❌ Only server admins can switch this server's "
                           "engine (`/rust` / `/py`). Anyone can check "
                           "with `/rust status`.")
            return False
        return True

    def _embed(self, engine, note):
        available, reason = rust_availability()
        if engine == "rust":
            title = "🦀 Rust mode ON (experimental)"
            color = 0xDEA584
            state = (f"Rust engine ready: {reason}." if available else
                     f"⚠️ Rust engine not available yet ({reason}) — "
                     "commands will run Python with a notice until the "
                     "host is configured.")
        else:
            title = "🐍 Python mode"
            color = 0x3776AB
            state = "All commands run the normal Python engine."
        embed = discord.Embed(title=title, description=note, color=color)
        embed.add_field(
            name="Routed to Rust in Rust mode (prefix commands)",
            value=", ".join(f"`.{c}`" for c in SUPPORTED_COMMANDS)
                  + "\nEverything else (and slash versions) stays Python.",
            inline=False)
        embed.add_field(name="Engine state", value=state, inline=False)
        embed.set_footer(
            text=f"Default for new servers: {default_engine()} · "
                 "Admins: /rust toggles · /py = Python · anyone: /rust status")
        return embed

    @commands.hybrid_command(name="rust")
    @app_commands.default_permissions(administrator=True)
    @app_commands.describe(
        action="toggle (default) flips Rust mode; status just reports it")
    @app_commands.choices(action=[
        app_commands.Choice(name="toggle", value="toggle"),
        app_commands.Choice(name="status", value="status"),
    ])
    async def rust(self, ctx, action: str = None):
        """Toggle experimental Rust mode for this server (admin only);
        `/rust status` is readable by anyone in the server."""
        action = (action or "toggle").strip().lower()
        if action not in ("toggle", "status"):
            await ctx.send("❌ Usage: `/rust` to toggle Rust mode, "
                           "`/rust status` to check, `/py` for Python.")
            return
        if not await self._guard(ctx, toggle=(action == "toggle")):
            return
        current = await self.router.get_engine(ctx.guild.id)
        if action == "status":
            await ctx.send(embed=self._embed(
                current,
                f"This server is currently on the **{current}** engine "
                f"(default for new servers: {default_engine()})."))
            return
        new_engine = "python" if current == "rust" else "rust"
        await self.router.set_engine(ctx.guild.id, new_engine, ctx.author.id)
        note = ("Supported prefix commands now route to the Rust engine. "
                "Run `/rust` again (or `/py`) to switch back."
                if new_engine == "rust" else
                "Rust mode off — back to the Python engine.")
        await ctx.send(embed=self._embed(new_engine, note))

    @commands.hybrid_command(name="py")
    @app_commands.default_permissions(administrator=True)
    async def py(self, ctx):
        """Switch this server back to the Python engine (admin only)."""
        if not await self._guard(ctx):
            return
        current = await self.router.get_engine(ctx.guild.id)
        if current == "python":
            await ctx.send(embed=self._embed(
                "python", "Already on the Python engine — nothing changed."))
            return
        await self.router.set_engine(ctx.guild.id, "python", ctx.author.id)
        await ctx.send(embed=self._embed(
            "python", "Switched back to the Python engine. "
                      "Admins can re-enable Rust mode with `/rust`."))
