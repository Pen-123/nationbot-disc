"""Phase 4 polish: friendly command errors + interactive /map dashboard.

Error formatting is tested through the pure helpers in bot.utils (main.py
is not imported: it opens a log file and imports every cog/dashboard).
Dashboard tests reuse the integration pattern: real Database over the
fake Firestore from conftest, injected into web.dashboard.
"""
import pytest
from discord import app_commands
from discord.ext import commands

from bot.utils import (NoCivilizationError, describe_app_command_error,
                       describe_command_error, humanize_cooldown)

USAGE = ".pay <amount> [note]"


def describe(error, **kwargs):
    kwargs.setdefault("usage", USAGE)
    return describe_command_error(error, **kwargs)


# ------------------------------------------------------------- cooldowns

@pytest.mark.parametrize("seconds,expected", [
    (0.4, "1s"), (45, "45s"), (60, "1m"), (65.2, "1m 6s"),
    (600, "10m"), (3661, "1h 1m"), (7200, "2h"),
])
def test_humanize_cooldown(seconds, expected):
    assert humanize_cooldown(seconds) == expected


def test_cooldown_message_humanized():
    error = commands.CommandOnCooldown(
        commands.Cooldown(1, 60), 65.2, commands.BucketType.user)
    message, unexpected = describe(error)
    assert "1m 6s" in message and not unexpected


# ---------------------------------------------------------- input errors

def test_missing_argument_shows_param_and_usage():
    @commands.command()
    async def pay(ctx, amount: int):
        pass

    message, unexpected = describe(
        commands.MissingRequiredArgument(pay.params["amount"]))
    assert "`amount`" in message and USAGE in message and not unexpected


def test_too_many_arguments_shows_usage():
    message, _ = describe(commands.TooManyArguments())
    assert "Too many arguments" in message and USAGE in message


def test_bad_argument_generic_with_usage_no_echo():
    message, _ = describe(commands.BadArgument("secret converter detail"))
    assert "couldn't understand" in message and USAGE in message
    assert "secret converter detail" not in message


def test_member_not_found_names_kind_and_input():
    message, _ = describe(commands.MemberNotFound("bob"))
    assert "member" in message and "`bob`" in message


def test_channel_and_user_not_found():
    assert "channel" in describe(commands.ChannelNotFound("general"))[0]
    assert "user" in describe(commands.UserNotFound("bob"))[0]


def test_conversion_error_never_leaks_original():
    class FakeConverter(commands.Converter):
        async def convert(self, ctx, argument):
            raise ValueError("db password hunter2")

    error = commands.ConversionError(FakeConverter(),
                                     ValueError("db password hunter2"))
    message, unexpected = describe(error)
    assert "hunter2" not in message and not unexpected


def test_range_error_bounds():
    message, _ = describe(commands.RangeError(999, 1, 100))
    assert "between 1 and 100" in message


# ------------------------------------------------------- permission etc.

def test_missing_permissions_user_vs_bot():
    user_msg, _ = describe(commands.MissingPermissions(["manage_messages"]))
    bot_msg, _ = describe(commands.BotMissingPermissions(["send_messages"]))
    assert "You need" in user_msg and "manage messages" in user_msg
    assert "I need" in bot_msg and "send messages" in bot_msg


def test_check_failure_disabled_and_dm():
    assert "permission" in describe(commands.CheckFailure())[0]
    assert "disabled" in describe(commands.DisabledCommand())[0]
    assert "server" in describe(commands.NoPrivateMessage())[0]


def test_command_not_found_suggestions_kept():
    message, unexpected = describe(
        commands.CommandNotFound(), usage=None,
        suggestions=["pay", "play"], invoked_with="py")
    assert "`.py`" in message and "`/pay`" in message and "`.play`" in message
    assert not unexpected


# ------------------------------------------------------------ no-civ etc.

def test_no_civilization_direct_and_wrapped():
    message, unexpected = describe(NoCivilizationError())
    assert ".start <name>" in message and not unexpected
    wrapped = commands.CommandInvokeError(NoCivilizationError())
    assert describe(wrapped)[0] == message
    target, _ = describe(NoCivilizationError(target=True))
    assert "That player" in target


def test_unexpected_error_generic_and_flagged_for_logging():
    secret = "postgres://user:hunter2@host/db"
    message, unexpected = describe(
        commands.CommandInvokeError(RuntimeError(secret)))
    assert secret not in message and "hunter2" not in message
    assert unexpected is True
    message, unexpected = describe(RuntimeError(secret))
    assert secret not in message and unexpected is True


# ------------------------------------------------------------- app errors

def test_app_cooldown_and_permissions():
    message, _ = describe_app_command_error(
        app_commands.CommandOnCooldown(app_commands.Cooldown(1, 60), 125))
    assert "2m 5s" in message
    message, _ = describe_app_command_error(
        app_commands.BotMissingPermissions(["embed_links"]))
    assert "I need" in message and "embed links" in message
    message, _ = describe_app_command_error(
        app_commands.MissingPermissions(["administrator"]))
    assert "You need" in message


def test_app_no_civ_unwrapped_and_unexpected_hidden():
    @app_commands.command(name="pay")
    async def pay(interaction, amount: int):
        pass

    message, unexpected = describe_app_command_error(
        app_commands.CommandInvokeError(pay, NoCivilizationError()))
    assert ".start <name>" in message and not unexpected
    message, unexpected = describe_app_command_error(
        app_commands.CommandInvokeError(pay, RuntimeError("hunter2")))
    assert "hunter2" not in message and unexpected is True


def test_app_transformer_error_shows_usage():
    from types import SimpleNamespace

    from discord.enums import AppCommandOptionType
    error = app_commands.TransformerError(
        "x", AppCommandOptionType.integer,
        SimpleNamespace(_error_display_name="integer"))
    message, unexpected = describe_app_command_error(error, usage="/pay <amount>")
    assert "couldn't understand" in message and "/pay <amount>" in message
    assert not unexpected


# --------------------------------------------------------------- dashboard

def _seed_civ(fake_client, uid, name, territories, **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": 5000, "food": 1000},
        "population": {"citizens": 1000, "happiness": 80},
        "military": {"soldiers": 100, "spies": 5},
        "territory": {"land_size": 600_000},
        "owned_territories": list(territories), "union": None,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    for province in territories:
        fake_client.seed("territories", province, {"owner_id": str(uid)})


@pytest.fixture
def dashboard_client(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager

    _seed_civ(fake_client, 111, "Testland", ("France", "Germany"))
    _seed_civ(fake_client, 222, "Other Empire", ("Spain",),
              union={"name": "Iberian Union", "members": ["222", "333"]})
    _seed_civ(fake_client, 333, "Poorland", ("Italy",),
              union={"name": "Iberian Union", "members": ["222", "333"]})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager", CivilizationManager(db))
    monkeypatch.setattr(dashboard, "_MAP_CACHE",
                        {"key": None, "png": None, "ts": 0.0})
    return dashboard, dashboard.app.test_client()


def test_map_page_and_ownership_api_seeded(dashboard_client):
    dashboard, client = dashboard_client

    page = client.get("/map")
    assert page.status_code == 200
    assert b"Testland" in page.data
    assert b'href="/testland"' in page.data          # legend -> /<slug>
    assert b'id="world-map"' in page.data
    assert b"(France)" in page.data                 # state geometry embedded
    # Geometry is projected/compact, not the raw polygon file.
    # Canvas map embeds finer geometry (~170KB raw) but gzip
    # (served over the tunnel) keeps the wire size small.
    assert len(page.data) < 320_000
    import gzip as _gzip
    gz = client.get("/map", headers={"Accept-Encoding": "gzip"})
    assert gz.headers.get("Content-Encoding") == "gzip"
    assert len(gz.data) < 175_000
    assert b"Testland" in _gzip.decompress(gz.data)

    payload = client.get("/api/ownership").get_json()
    assert payload["database_available"] is True
    owners = {o["name"]: o for o in payload["owners"]}
    assert owners["Testland"]["slug"] == "testland"
    assert owners["Testland"]["province_count"] == 29  # France 13 + Germany 16 states
    assert owners["Testland"]["color"].startswith("#")
    # Union members share one legend entry; slug points at a member civ.
    assert owners["Iberian Union"]["province_count"] == 39  # Spain 19 + Italy 20 states
    assert owners["Iberian Union"]["slug"] in {"other-empire", "poorland"}
    france = payload["provinces"]["Île-de-France (France)"]
    assert france["owner_name"] == "Testland" and france["slug"] == "testland"
    assert france["rebel"] is False

    # Seasons hall of fame (bot.seasons.hall_of_fame) renders when present.
    assert b"Hall of Fame" not in page.data  # none seeded yet

    # Click target actually resolves.
    assert client.get("/testland").status_code == 200
    # Static PNG route still works after the ownership refactor.
    png = client.get("/map.png")
    assert png.status_code == 200 and png.data[:8] == b"\x89PNG\r\n\x1a\n"


def test_map_and_ownership_no_db_graceful(monkeypatch):
    import web.dashboard as dashboard

    monkeypatch.setattr(dashboard, "db", None)
    monkeypatch.setattr(dashboard, "civ_manager", None)
    monkeypatch.setattr(dashboard, "initialize_services", lambda: (None, None))
    client = dashboard.app.test_client()

    page = client.get("/map")
    assert page.status_code == 200
    assert b"Database unavailable" in page.data
    payload = client.get("/api/ownership").get_json()
    assert payload["owners"] == [] and payload["provinces"] == {}
    assert payload["database_available"] is False


def test_map_db_error_graceful(monkeypatch):
    import web.dashboard as dashboard

    class BrokenDB:
        def get_all_territories(self):
            raise RuntimeError("firestore down: hunter2")

    monkeypatch.setattr(dashboard, "db", BrokenDB())
    monkeypatch.setattr(dashboard, "civ_manager", object())
    client = dashboard.app.test_client()
    page = client.get("/map")
    assert page.status_code == 200 and b"hunter2" not in page.data
    payload = client.get("/api/ownership").get_json()
    assert payload["owners"] == []


def test_map_hall_of_fame_seeded(dashboard_client, fake_client):
    dashboard, client = dashboard_client
    fake_client.seed("season_results", "2026-W51", {
        "week_id": "2026-W51", "participants": 3,
        "rows": [{"rank": 1, "user_id": "111", "name": "Testland",
                  "delta": 4200, "final_power": 9000,
                  "snapshot_power": 4800, "claimed": True}],
    })
    page = client.get("/map")
    assert page.status_code == 200
    assert b"Hall of Fame" in page.data and b"2026-W51" in page.data
    assert b"+4,200 power" in page.data
