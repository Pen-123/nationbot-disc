"""Slash groups + budget (2026-12-28): '.' commands are primary;
slash is secondary, grouped (/war, /economy, ...) so top-level app
commands stay ~7, far under Discord's 100 limit / 25-per-group cap.
Every hybrid command must resolve as a group subcommand and as a
'.' prefix command.
"""
import asyncio
import importlib
import logging

import discord
from discord import app_commands
from discord.ext import commands

from conftest import FakeFirestoreClient
from bot.database import Database
from bot.slash_commands import (COMMAND_GROUPS, MAX_DESCRIPTION_LENGTH,
                                MAX_SLASH_COMMANDS, SLASH_GROUPS,
                                describe_sync_error,
                                organize_app_commands,
                                prune_app_commands,
                                sanitize_description)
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
            # Mirror WarBot.add_cog: organize after each cog or
            # >100 top-level hybrids trip CommandLimitReached.
            organize_app_commands(bot.tree)

    asyncio.run(load())
    return bot


def test_slash_grouped_dot_primary(tmp_path):
    bot = _real_bot(tmp_path)
    # Already grouped by the per-cog organize in _real_bot.
    assert len(COMMAND_GROUPS) == 271  # +dashboard/notifications/tos/pp
    groups, moved = organize_app_commands(bot.tree)
    assert moved == []  # idempotent on the grouped tree
    top = bot.tree.get_commands()
    assert sorted(groups) == sorted(SLASH_GROUPS)
    assert len(top) == len(SLASH_GROUPS) <= 15
    for group in top:
        subs = group.commands
        assert 0 < len(subs) <= 25, group.name
        assert sorted(c.name for c in subs) == sorted(
            SLASH_GROUPS[group.name][1])
        # Payload Discord would receive on sync.
        payload = group.to_dict(bot.tree)
        assert payload["name"] == group.name
        assert len(payload["options"]) == len(subs)
    # Spot-check resolution + nested hybrid groups.
    assert bot.tree.get_command("war").get_command("tactics")
    assert bot.tree.get_command("info").get_command("ping")
    assert bot.tree.get_command("info").get_command("link")
    assert bot.tree.get_command("economy").get_command("move")
    # 2026-12-28 promotions resolve as group subcommands...
    assert bot.tree.get_command("war").get_command("declare")
    assert bot.tree.get_command("war").get_command("attack")
    assert bot.tree.get_command("war").get_command("peace")
    assert bot.tree.get_command("economy").get_command("recruit")
    assert bot.tree.get_command("nation").get_command("start")
    assert bot.tree.get_command("nation").get_command("expand")
    assert bot.tree.get_command("progress").get_command("packs")
    assert bot.tree.get_command("customize").get_command("flageditor")
    # ...with slash params (attack: target/level/tactic options).
    attack = bot.tree.get_command("war").get_command("attack")
    assert [p.name for p in attack.parameters][:3] == [
        "target", "level", "tactic"]
    stance = bot.tree.get_command("war").get_command("stance")
    assert stance.parameters[0].choices
    assert bot.tree.get_command("economy").get_command("market")
    assert bot.tree.get_command("economy").get_command("printgold")
    # Rest-in-slash round: new groups resolve too.
    assert bot.tree.get_command("union").get_command("unite")
    assert bot.tree.get_command("industry").get_command(
        "industrial_build")
    assert bot.tree.get_command("casino").get_command("slots")
    assert bot.tree.get_command("hyper").get_command("nuke")
    assert bot.tree.get_command("military").get_command("train")
    assert bot.tree.get_command("commerce").get_command("code")
    assert bot.tree.get_command("admin").get_command("fullreset")
    assert bot.tree.get_command("war").get_command("civilwar")
    # No prefix-only commands left except the shadowed fallback
    # .status (its hybrid twin is in /nation).
    hybrid_names = set(COMMAND_GROUPS)
    # 'help' is discord.py's built-in prefix help.
    assert {c.name for c in bot.commands} - hybrid_names == {"help"}
    # Dot commands untouched: every hybrid still a prefix command.
    prefix_names = {c.name for c in bot.commands}
    assert set(COMMAND_GROUPS) <= prefix_names
    # Idempotent + prune no-op.
    assert organize_app_commands(bot.tree)[1] == []
    kept, pruned = prune_app_commands(bot.tree)
    assert pruned == [] and len(kept) == len(SLASH_GROUPS)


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
    for name in ("war", "economy"):
        cmd = app_commands.Command(
            name=name, description="x", callback=_noop)
        bot.tree._global_commands[cmd.name] = cmd
    assert len(bot.tree.get_commands()) == 120

    kept, pruned = prune_app_commands(bot.tree)
    assert len(kept) == MAX_SLASH_COMMANDS == 95
    assert len(bot.tree.get_commands()) == 95
    assert "war" in kept and "economy" in kept
    assert len(pruned) == 25
    assert "war" not in pruned and "economy" not in pruned


def test_describe_sync_error_calls_out_limit():
    class FakeHTTPError(Exception):
        code = 30032

    msg = describe_sync_error(FakeHTTPError("Maximum number of "
                                            "application commands"))
    assert "100" in msg and "30032" in msg
    assert "prefix" in msg
    assert "boom" in describe_sync_error(RuntimeError("boom"))


def test_organize_per_cog_is_not_info_log_spam(caplog):
    # WarBot.add_cog organizes after every cog; that must not
    # emit an INFO line per cog (one summary is logged at the
    # end of startup instead).
    bot = commands.Bot(command_prefix=".",
                       intents=discord.Intents.default())

    async def _noop(ctx):
        pass

    async def load():
        for name in ("ping", "tactics", "market"):
            cmd = commands.HybridCommand(
                _noop, name=name, description="x")
            bot.add_command(cmd)
            organize_app_commands(bot.tree)

    with caplog.at_level(logging.DEBUG, logger="bot.slash_commands"):
        asyncio.run(load())
    info = [r for r in caplog.records
            if r.levelno >= logging.INFO
            and "Slash groups:" in r.getMessage()]
    assert info == []
    assert "Slash groups:" in caplog.text  # still at DEBUG


def test_all_slash_descriptions_within_discord_limit(tmp_path):
    # Regression 2026-12-31: /customize buildings description was
    # 101 chars; Discord 400/50035 rejected the WHOLE auto-sync.
    bot = _real_bot(tmp_path)

    def walk(cmd, path):
        assert 1 <= len(cmd.description) <= MAX_DESCRIPTION_LENGTH, \
            (path, len(cmd.description), cmd.description)
        for param in getattr(cmd, "parameters", []) or []:
            assert 1 <= len(param.description) \
                <= MAX_DESCRIPTION_LENGTH, \
                (path, param.name, len(param.description))
            for choice in param.choices or []:
                assert len(choice.name) <= MAX_DESCRIPTION_LENGTH
        for sub in getattr(cmd, "commands", []) or []:
            walk(sub, f"{path} {sub.name}")

    for top in bot.tree.get_commands():
        walk(top, top.name)
    buildings = bot.tree.get_command("customize").get_command(
        "buildings")
    assert len(buildings.description) <= 100


def test_organize_clamps_overlong_descriptions():
    bot = commands.Bot(command_prefix=".",
                       intents=discord.Intents.default())

    async def _noop(ctx, query: str = ""):
        pass

    cmd = commands.HybridCommand(
        _noop, name="ping", description="x " * 80)
    bot.add_command(cmd)
    organize_app_commands(bot.tree)
    grouped = bot.tree.get_command("info").get_command("ping")
    assert 1 <= len(grouped.description) <= 100
    assert sanitize_description("") == "NationBot command"
    assert len(sanitize_description("word " * 40)) <= 100


def test_sync_preserves_entry_point_command():
    # Regression 2026-12-31: Activities enabled -> Discord made a
    # type-4 "launch" Entry Point; plain tree.sync() bulk
    # overwrite omitted it -> 400/50240, whole sync rejected.
    from bot.slash_commands import entry_point_payload, sync_app_commands

    entry = {"id": "123", "application_id": "999", "version": "7",
              "name": "launch", "description": "Launch NationBot",
              "type": 4, "handler": 2, "integration_types": [0],
              "contexts": [0, 1, 2], "options": []}
    assert entry_point_payload([{"name": "war", "type": 1}]) is None
    payload = entry_point_payload([entry])
    assert payload["id"] == "123" and payload["type"] == 4
    assert payload["handler"] == 2
    assert "application_id" not in payload
    assert "version" not in payload and "options" not in payload

    class FakeHTTP:
        def __init__(self, existing):
            self.existing = existing
            self.bulk_payload = None

        async def get_global_commands(self, application_id):
            assert application_id == 999
            return self.existing

        async def bulk_upsert_global_commands(self, application_id,
                                              payload):
            self.bulk_payload = payload
            return payload

    class FakeCmd:
        name = "war"

        def to_dict(self, tree):
            return {"name": "war", "description": "War",
                    "type": 1, "options": []}

    class FakeTree:
        translator = None

        def __init__(self, existing):
            self._http = FakeHTTP(existing)
            self.client = type("C", (), {"application_id": 999})()
            self.plain_syncs = []

        def get_commands(self):
            return [FakeCmd()]

        async def sync(self, guild=None):
            self.plain_syncs.append(guild)
            return ["plain"]

    # Entry Point exists: raw bulk upsert re-includes it.
    tree = FakeTree([{"name": "war", "type": 1}, entry])
    synced = asyncio.run(sync_app_commands(tree))
    assert tree.plain_syncs == []
    names = [(c["name"], c["type"]) for c in tree._http.bulk_payload]
    assert names == [("war", 1), ("launch", 4)]
    kept = tree._http.bulk_payload[-1]
    assert kept["id"] == "123" and kept["handler"] == 2
    assert len(synced) == 2

    # No Entry Point: plain tree.sync(), no raw bulk call.
    tree = FakeTree([{"name": "war", "type": 1}])
    assert asyncio.run(sync_app_commands(tree)) == ["plain"]
    assert tree._http.bulk_payload is None

    # Guild sync never touches the global Entry Point.
    tree = FakeTree([entry])
    guild = discord.Object(id=42)
    assert asyncio.run(sync_app_commands(tree, guild=guild)) == ["plain"]
    assert tree.plain_syncs == [guild]
    assert tree._http.bulk_payload is None

    class Fake50240(Exception):
        code = 50240

    assert "50240" in describe_sync_error(Fake50240("bulk update"))
