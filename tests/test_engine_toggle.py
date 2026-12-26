"""Per-server Rust/Python engine toggle (/rust, /py) + routing matrix."""
import asyncio
import json
import os
import stat

import discord
import pytest

from conftest import FakeFirestoreClient
from bot.database import Database
from bot.engine import (EngineRouter, default_engine, parse_routed_command,
                        rust_availability)
from bot.commands.engine import EngineCog
from test_integration_local import FakeBot, FakeChannel, FakeCtx, FakeUser


def run(coro):
    return asyncio.run(coro)


class Member(FakeUser):
    def __init__(self, uid, admin=False):
        super().__init__(uid)
        self.guild_permissions = discord.Permissions(
            administrator=admin, send_messages=True)


class Guild:
    def __init__(self, gid=555):
        self.id = gid
        self.name = "Test Guild"


def make_cog():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    bot = FakeBot(db)
    cog = EngineCog(bot)
    return client, db, bot, cog


def ctx_for(author, guild=Guild()):
    ctx = FakeCtx(author)
    ctx.guild = guild
    return ctx


# ---- toggle semantics ----
def test_admin_rust_toggles_on_then_off():
    client, _db, _bot, cog = make_cog()
    admin = Member(111, admin=True)

    async def scenario():
        ctx = ctx_for(admin)
        await cog.rust.callback(cog, ctx)
        assert client.data["guild_settings"]["555"]["engine"] == "rust"
        assert ctx.sent[-1]["embed"].title.startswith("🦀 Rust mode ON")
        await cog.rust.callback(cog, ctx)
        assert client.data["guild_settings"]["555"]["engine"] == "python"
        assert "Python" in ctx.sent[-1]["embed"].title
    run(scenario())


def test_py_sets_python_and_is_idempotent():
    client, _db, _bot, cog = make_cog()
    admin = Member(111, admin=True)

    async def scenario():
        ctx = ctx_for(admin)
        await cog.py.callback(cog, ctx)  # already python (default)
        assert "Already on the Python" in ctx.sent[-1]["embed"].description
        assert not client.data.get("guild_settings")
        await cog.rust.callback(cog, ctx)
        await cog.py.callback(cog, ctx)
        assert client.data["guild_settings"]["555"]["engine"] == "python"
        await cog.py.callback(cog, ctx)
        assert "Already on the Python" in ctx.sent[-1]["embed"].description
    run(scenario())


def test_non_admin_denied_no_state_change():
    client, _db, _bot, cog = make_cog()

    async def scenario():
        ctx = ctx_for(Member(222, admin=False))
        await cog.rust.callback(cog, ctx)
        assert "Only server admins" in ctx.sent[-1]["content"]
        await cog.py.callback(cog, ctx)
        assert "Only server admins" in ctx.sent[-1]["content"]
        assert not client.data.get("guild_settings")
    run(scenario())


def test_dm_denied():
    client, _db, _bot, cog = make_cog()

    async def scenario():
        ctx = ctx_for(Member(111, admin=True), guild=None)
        await cog.rust.callback(cog, ctx)
        assert "server-only" in ctx.sent[-1]["content"]
        assert not client.data.get("guild_settings")
    run(scenario())


def test_rust_status_does_not_toggle():
    client, _db, _bot, cog = make_cog()

    async def scenario():
        ctx = ctx_for(Member(111, admin=True))
        await cog.rust.callback(cog, ctx, action="status")
        assert "currently on the **python**" in ctx.sent[-1]["embed"].description
        assert not client.data.get("guild_settings")
        await cog.rust.callback(cog, ctx, action="bogus")
        assert "Usage" in ctx.sent[-1]["content"]
        assert not client.data.get("guild_settings")
    run(scenario())


def test_persistence_round_trip_and_cache():
    client, db, bot, cog = make_cog()

    async def scenario():
        assert await cog.router.get_engine(555) == "python"
        await cog.router.set_engine(555, "rust", 111)
        doc = client.data["guild_settings"]["555"]
        assert doc["engine"] == "rust" and doc["updated_by"] == "111"
        assert doc["updated_at"]
        # Cache serves without another doc read.
        reads = client.doc_reads
        assert await cog.router.get_engine(555) == "rust"
        assert client.doc_reads == reads
        # A fresh router (restart) reads the persisted value.
        fresh = EngineRouter(bot)
        assert await fresh.get_engine(555) == "rust"
        # full_reset keeps guild_settings (server config).
        assert db.full_reset() is True
        assert client.data["guild_settings"]["555"]["engine"] == "rust"
    run(scenario())


def test_default_engine_parsing(monkeypatch):
    assert default_engine({}) == "python"
    assert default_engine({"DEFAULT_ENGINE": "rust"}) == "rust"
    assert default_engine({"DEFAULT_ENGINE": " RUST "}) == "rust"
    assert default_engine({"DEFAULT_ENGINE": "banana"}) == "python"
    monkeypatch.setenv("DEFAULT_ENGINE", "rust")
    _client, _db, _bot, cog = make_cog()
    assert run(cog.router.get_engine(999)) == "rust"


# ---- routing ----
class Msg:
    def __init__(self, content, guild=Guild(), author=None):
        self.content = content
        self.guild = guild
        self.author = author or Member(111)
        self.channel = FakeChannel()


def fake_binary(tmp_path):
    path = tmp_path / "nationbot-rs"
    path.write_text("#!/bin/sh\n")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return str(path)


def router_with(bot, runner):
    router = EngineRouter(bot, runner=runner)
    bot.engine_router = router
    return router


def test_parse_routed_command():
    assert parse_routed_command(".status") == ("status", None)
    assert parse_routed_command(".LB") == ("lb", None)
    assert parse_routed_command(".attack <@222>") == ("attack", "222")
    assert parse_routed_command(".attack <@!222>") == ("attack", "222")
    assert parse_routed_command(".tax") is None
    assert parse_routed_command("hello") is None
    assert parse_routed_command("") is None


def test_routing_matrix(tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_BOT_BINARY", fake_binary(tmp_path))
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "shared.db"))
    monkeypatch.delenv("DATABASE_BACKEND", raising=False)
    _client, _db, bot, cog = make_cog()
    calls = []

    async def runner(argv, env):
        calls.append(argv)
        return 0, json.dumps({"ok": True, "title": "🏛️ Testland",
                               "description": "⚡ Power: 1", "fields": [],
                               "error_kind": None, "fallback_safe": False})
    router = router_with(bot, runner)

    async def scenario():
        # Python mode: no routing.
        assert await router.maybe_route(Msg(".status")) is False
        await router.set_engine(555, "rust", 111)
        # Supported + rust: routed, embed sent, Python suppressed.
        msg = Msg(".status")
        assert await router.maybe_route(msg) is True
        assert calls[-1][1:3] == ["--exec", "status"]
        embed = msg.channel.sent[-1]["embed"]
        assert embed.title == "🏛️ Testland"
        assert "Rust mode (experimental)" in embed.footer.text
        # Unsupported command stays Python.
        assert await router.maybe_route(Msg(".tax")) is False
        # Attack passes target id.
        assert await router.maybe_route(Msg(".attack <@222>")) is True
        assert calls[-1][-2:] == ["--target-id", "222"]
        # DM never routes.
        assert await router.maybe_route(Msg(".status", guild=None)) is False
    run(scenario())


def test_binary_missing_falls_back_with_throttled_notice(tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_BOT_BINARY", str(tmp_path / "nope"))
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "shared.db"))
    _client, _db, bot, _cog = make_cog()
    router = router_with(bot, runner=None)

    async def scenario():
        await router.set_engine(555, "rust", 111)
        msg = Msg(".gather")
        assert await router.maybe_route(msg) is False  # Python runs
        assert len(msg.channel.sent) == 1
        assert "ran Python instead" in msg.channel.sent[0]["content"]
        msg2 = Msg(".gather")
        assert await router.maybe_route(msg2) is False
        assert msg2.channel.sent == []  # notice throttled 1/hour/guild
    run(scenario())


def test_firestore_without_sqlite_falls_back(monkeypatch):
    monkeypatch.delenv("RUST_BOT_BINARY", raising=False)
    monkeypatch.delenv("SQLITE_DATABASE_PATH", raising=False)
    monkeypatch.delenv("DATABASE_BACKEND", raising=False)
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    available, reason = rust_availability()
    assert not available and "RUST_BOT_BINARY" in reason


def test_rust_game_error_suppresses_python(tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_BOT_BINARY", fake_binary(tmp_path))
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "shared.db"))
    _client, _db, bot, _cog = make_cog()

    async def runner(argv, env):
        return 0, json.dumps({"ok": False, "title": "⏳ Gather on cooldown",
                               "description": "Try again in 42s.", "fields": [],
                               "error_kind": "game_cooldown",
                               "fallback_safe": False})
    router = router_with(bot, runner)

    async def scenario():
        await router.set_engine(555, "rust", 111)
        msg = Msg(".gather")
        assert await router.maybe_route(msg) is True  # no Python re-run
        assert "cooldown" in msg.channel.sent[-1]["embed"].title
    run(scenario())


def test_rust_infra_error_falls_back(tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_BOT_BINARY", fake_binary(tmp_path))
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "shared.db"))
    _client, _db, bot, _cog = make_cog()

    async def runner(argv, env):
        return 1, json.dumps({"ok": False, "title": "🦀 unavailable",
                               "description": "turso todo", "fields": [],
                               "error_kind": "infra_turso_not_implemented",
                               "fallback_safe": True})
    router = router_with(bot, runner)

    async def scenario():
        await router.set_engine(555, "rust", 111)
        assert await router.maybe_route(Msg(".status")) is False
    run(scenario())


def test_timeout_and_malformed_do_not_fall_back(tmp_path, monkeypatch):
    monkeypatch.setenv("RUST_BOT_BINARY", fake_binary(tmp_path))
    monkeypatch.setenv("SQLITE_DATABASE_PATH", str(tmp_path / "shared.db"))
    _client, _db, bot, _cog = make_cog()

    async def timeout_runner(argv, env):
        raise asyncio.TimeoutError()
    router = router_with(bot, timeout_runner)

    async def scenario():
        await router.set_engine(555, "rust", 111)
        msg = Msg(".gather")
        assert await router.maybe_route(msg) is True
        assert "did **not** re-run" in msg.channel.sent[-1]["content"]

        async def garbage(argv, env):
            return 0, "not json at all"
        router._runner = garbage
        msg = Msg(".gather")
        assert await router.maybe_route(msg) is True
        assert "unreadable" in msg.channel.sent[-1]["content"]

        async def spawn_fail(argv, env):
            raise OSError("exec format error")
        router._runner = spawn_fail
        assert await router.maybe_route(Msg(".gather")) is False
    run(scenario())
