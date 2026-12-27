"""Slash-command budget: Discord allows 100 global chat-input
commands; the tree must stay <=95 top-level, with /ping and /tactics
present, while every command remains available via '.' prefix.

Audit (2026-12-27): 56 top-level app commands (incl. auction/market
groups, 5 nested subcommands each) from 201 prefix commands — the
100 limit was not exceeded in code. These tests keep it that way.
"""
import asyncio
import importlib

import discord
from discord import app_commands
from discord.ext import commands

from conftest import FakeFirestoreClient
from bot.database import Database
from bot.slash_commands import (MAX_SLASH_COMMANDS, describe_sync_error,
                                prune_app_commands)
from test_command_smoke import COG_IMPORTS
from test_integration_local import FakeBot


def _real_bot(tmp_path):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    fake = FakeBot(db)
    bot = commands.Bot(command_prefix=".",
                       intents=discord.Intents.default(),
                       case_insensitive=True)
    for key, value in vars(fake).items():
        if key == "_cogs":
            continue
        try:
            setattr(bot, key, value)
        except Exception:
            pass

    async def load():
        for mod, name in COG_IMPORTS:
            cls = getattr(importlib.import_module(mod), name)
            cog = (cls(bot, db=db, storage_dir=str(tmp_path))
                   if name == "EconomyCog" else cls(bot))
            await bot.add_cog(cog)

    asyncio.run(load())
    return bot


def test_app_command_count_within_discord_limit(tmp_path):
    bot = _real_bot(tmp_path)
    app_names = [c.name for c in bot.tree.get_commands()]
    assert len(app_names) <= MAX_SLASH_COMMANDS <= 100, (
        f"{len(app_names)} top-level slash commands exceeds safe "
        f"cap {MAX_SLASH_COMMANDS}: {sorted(app_names)}")
    # The two commands users reported missing must be in the tree.
    assert "ping" in app_names
    assert "tactics" in app_names
    # ...and as prefix commands.
    prefix_names = [c.name for c in bot.commands]
    assert "ping" in prefix_names
    assert "tactics" in prefix_names
    # Pruning at the real count is a no-op: nothing loses slash.
    kept, pruned = prune_app_commands(bot.tree)
    assert pruned == []
    assert len(kept) == len(app_names)


def test_prune_keeps_priority_and_caps_at_95():
    bot = commands.Bot(command_prefix=".",
                       intents=discord.Intents.default())

    async def _noop(interaction):
        pass

    # 120 dummy slash commands, incl. priority names buried late.
    # discord.py itself refuses add_command past 100
    # (CommandLimitReached), so inject directly to simulate a tree
    # that somehow exceeded the budget (e.g. future discord.py /
    # dynamic registration changes).
    for i in range(118):
        cmd = app_commands.Command(
            name=f"dummy{i:03d}", description="x", callback=_noop)
        bot.tree._global_commands[cmd.name] = cmd
    for name in ("ping", "tactics"):
        cmd = app_commands.Command(
            name=name, description="x", callback=_noop)
        bot.tree._global_commands[cmd.name] = cmd
    assert len(bot.tree.get_commands()) == 120

    kept, pruned = prune_app_commands(bot.tree)
    assert len(kept) == MAX_SLASH_COMMANDS == 95
    assert len(bot.tree.get_commands()) == 95
    assert "ping" in kept and "tactics" in kept
    assert len(pruned) == 25
    assert "ping" not in pruned and "tactics" not in pruned


def test_describe_sync_error_calls_out_limit():
    class FakeHTTPError(Exception):
        code = 30032

    msg = describe_sync_error(FakeHTTPError("Maximum number of "
                                            "application commands"))
    assert "100" in msg and "30032" in msg
    assert "prefix" in msg
    assert "boom" in describe_sync_error(RuntimeError("boom"))
