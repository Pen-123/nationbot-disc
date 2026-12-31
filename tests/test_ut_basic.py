"""Union-treatment pass: basic/admin/engine/hyperitems guards.

Simulated callbacks against the fake Firestore, same pattern as
test_customize.py / test_engine_toggle.py.
"""
import asyncio
from types import SimpleNamespace

import discord
import pytest

import bot.commands.basic as basic_mod
import bot.commands.hyperitems as hyper_mod
from bot.commands.admin import AdminCommands, is_bot_admin
from bot.commands.basic import HELP_CATEGORIES, BasicCommands
from bot.commands.engine import EngineCog
from bot.commands.hyperitems import HyperItemCommands
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


def run(coro):
    return asyncio.run(coro)


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", territories=("Spain",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222")]:
        client.seed("territories", province, {"owner_id": owner})
    return client, db, FakeBot(db)


def _confirm(confirmed):
    class FakeConfirm:
        def __init__(self, *args, **kwargs):
            self.confirmed = confirmed
            self.message = None

        async def wait(self):
            return True
    return FakeConfirm


def _reseed(client, bot, uid, name, **extra):
    # Re-seeding bypasses the manager's 5s civ cache; drop it.
    make_civ(client, uid, name, **extra)
    bot.civ_manager._invalidate_civ(str(uid))


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


# ------------------------------------------------------------------ start
def test_start_duplicate_civ_and_name_guards():
    _client, _db, bot = _world()
    cog = BasicCommands(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111, "Tester"))  # already has Testland
        await cog.start_civilization.callback(cog, ctx, civ_name="Newland")
        assert "already lead **Testland**" in _last(ctx)
        assert ".rename" in _last(ctx)

        ctx = FakeCtx(FakeUser(999, "Newbie"))
        await cog.start_civilization.callback(cog, ctx, civ_name="testland")
        assert "already called" in _last(ctx)  # duplicate name, any case

        ctx = FakeCtx(FakeUser(999, "Newbie"))
        await cog.start_civilization.callback(cog, ctx, civ_name="x" * 65)
        assert "64 characters" in _last(ctx)

        ctx = FakeCtx(FakeUser(999, "Newbie"))
        await cog.start_civilization.callback(cog, ctx, civ_name="Freshland")
        assert ctx.sent[-1]["embed"].title.startswith("🏛️ The Founding")
    run(scenario())


def test_rename_duplicate_name_rejected():
    _client, db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.rename_civilization.callback(cog, ctx, new_name="Other Empire"))
    assert "already called" in _last(ctx)
    assert db.get_civilization("111")["name"] == "Testland"


# ------------------------------------------------------------------ reset
def test_reset_cancel_keeps_civ_confirm_deletes(monkeypatch):
    client, db, bot = _world()
    cog = BasicCommands(bot)

    monkeypatch.setattr(basic_mod, "ConfirmView", _confirm(False))
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.reset_civilization.callback(cog, ctx))
    assert "cancelled" in _last(ctx)
    assert db.get_civilization("111") is not None
    # confirmation showed the actual numbers at stake
    embed = ctx.sent[0]["embed"]
    assert "Testland" in embed.description

    monkeypatch.setattr(basic_mod, "ConfirmView", _confirm(True))
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.reset_civilization.callback(cog, ctx))
    assert db.get_civilization("111") is None


def test_reset_blocked_in_union():
    client, db, bot = _world()
    make_civ(client, 111, "Testland",
             union={"id": "u1", "members": ["111", "222"], "name": "Testland"})
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.reset_civilization.callback(cog, ctx))
    assert ".leave" in _last(ctx)
    assert db.get_civilization("111") is not None


# -------------------------------------------------------------- fullreset
def test_fullreset_non_admin_rejected_admin_cancel(monkeypatch):
    _client, db, bot = _world()
    cog = BasicCommands(bot)

    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.full_reset.callback(cog, ctx))
    assert "not authorized" in _last(ctx)
    assert db.get_civilization("111") is not None

    # Fallback admin reaches the button confirm; cancelling wipes nothing.
    monkeypatch.setattr(basic_mod, "ConfirmView", _confirm(False))
    ctx = FakeCtx(FakeUser(1221063035842727998, "Admin"))
    run(cog.full_reset.callback(cog, ctx))
    assert "cancelled" in _last(ctx)
    assert db.get_civilization("111") is not None
    scope = ctx.sent[0]["embed"].fields[0].value
    assert "2 civilizations" in scope


def test_admin_allowed_ids_env_extends_fallback(monkeypatch):
    _client, _db, bot = _world()
    monkeypatch.setenv("ADMIN_ALLOWED_IDS", "424242, 555")
    assert run(is_bot_admin(bot, FakeUser(424242)))
    assert run(is_bot_admin(bot, FakeUser(1221063035842727998)))  # fallback
    assert not run(is_bot_admin(bot, FakeUser(111)))


# --------------------------------------------------------------- ideology
def test_ideology_invalid_lists_options_and_already_chosen():
    client, _db, bot = _world()
    make_civ(client, 999, "Freshland", ideology=None)
    cog = BasicCommands(bot)

    ctx = FakeCtx(FakeUser(999, "Newbie"))
    run(cog.choose_ideology.callback(cog, ctx, ideology_type="banana"))
    assert "isn't an ideology" in _last(ctx)
    assert "democracy" in _last(ctx) and "monarchy" in _last(ctx)

    ctx = FakeCtx(FakeUser(111, "Tester"))  # already democracy
    run(cog.choose_ideology.callback(cog, ctx, ideology_type="fascism"))
    assert "already follows **democracy**" in _last(ctx)


# ------------------------------------------------------------------ admin
def test_exportdb_sync_alliancecheck_admin_only():
    _client, _db, bot = _world()
    cog = AdminCommands(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.export_database.callback(cog, ctx)
        assert "bot-admin only" in _last(ctx)
        assert not any("file" in m for m in ctx.sent)

        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.sync_commands.callback(cog, ctx)
        assert "bot-admin only" in _last(ctx)

        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.alliance_check.callback(
            cog, ctx, FakeUser(111), FakeUser(222))
        assert "bot-admin only" in _last(ctx)
    run(scenario())


# ------------------------------------------------------------------- nuke
def test_nuke_without_item_and_self_guard_consume_nothing():
    client, db, bot = _world()
    cog = HyperItemCommands(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111, "Tester"))  # no Nuclear Warhead
        await cog.nuclear_strike.callback(cog, ctx, target=FakeUser(222, "Other"))
        assert "don't have a **Nuclear Warhead**" in _last(ctx)
        assert ".blackmarket" in _last(ctx)

        _reseed(client, bot, 111, "Testland",
                 hyper_items=["Nuclear Warhead"])
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.nuclear_strike.callback(cog, ctx, target=FakeUser(111, "Tester"))
        assert "cannot nuke yourself" in _last(ctx)
        assert db.get_civilization("111")["hyper_items"] == ["Nuclear Warhead"]

        # union partner is also protected
        _reseed(client, bot, 111, "Testland", hyper_items=["Nuclear Warhead"],
                 union={"id": "u1", "members": ["111", "222"],
                        "name": "Testland"})
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.nuclear_strike.callback(cog, ctx, target=FakeUser(222, "Other"))
        assert "union partner" in _last(ctx)
        assert db.get_civilization("111")["hyper_items"] == ["Nuclear Warhead"]
    run(scenario())


def test_nuke_cancel_keeps_warhead_confirm_consumes(monkeypatch):
    client, db, bot = _world()
    make_civ(client, 111, "Testland", hyper_items=["Nuclear Warhead"])
    cog = HyperItemCommands(bot)

    monkeypatch.setattr(hyper_mod, "ConfirmView", _confirm(False))
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.nuclear_strike.callback(cog, ctx, target=FakeUser(222, "Other")))
    assert "not consumed" in _last(ctx)
    assert db.get_civilization("111")["hyper_items"] == ["Nuclear Warhead"]

    monkeypatch.setattr(hyper_mod, "ConfirmView", _confirm(True))
    ctx = FakeCtx(FakeUser(111, "Tester"))
    run(cog.nuclear_strike.callback(cog, ctx, target=FakeUser(222, "Other")))
    assert db.get_civilization("111")["hyper_items"] == []
    assert db.get_civilization("222")["population"]["citizens"] < 1000


def test_hyperitem_no_waste_guards():
    client, db, bot = _world()
    cog = HyperItemCommands(bot)

    async def scenario():
        # boosttech at tech cap: item kept
        make_civ(client, 111, "Testland", hyper_items=["Ancient Scroll"],
                 military={"soldiers": 100, "spies": 5, "tech_level": 10})
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.boost_technology.callback(cog, ctx)
        assert "tech level 10" in _last(ctx)
        assert db.get_civilization("111")["hyper_items"] == ["Ancient Scroll"]

        # propaganda vs zero soldiers: item kept
        _reseed(client, bot, 111, "Testland", hyper_items=["Propaganda Kit"])
        _reseed(client, bot, 222, "Other Empire", soldiers=0)
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.propaganda_campaign.callback(cog, ctx, target=FakeUser(222))
        assert "no soldiers" in _last(ctx)
        assert db.get_civilization("111")["hyper_items"] == ["Propaganda Kit"]

        # no civ at all points at .start
        ctx = FakeCtx(FakeUser(999, "Nobody"))
        await cog.mint_gold.callback(cog, ctx)
        assert ".start <name>" in _last(ctx)
    run(scenario())


def test_fakeflag_and_glitch_status_clear_no_double_consume():
    client, db, bot = _world()
    make_civ(client, 111, "Testland",
             hyper_items=["Decoy Banner", "Corrupted"])
    cog = HyperItemCommands(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.decoy_banner.callback(cog, ctx, target="status")
        assert "No decoy banner set" in _last(ctx)

        await cog.decoy_banner.callback(cog, ctx, target=FakeUser(222, "Other"))
        assert db.get_civilization("111")["hyper_items"] == ["Corrupted"]
        ctx2 = FakeCtx(FakeUser(111, "Tester"))
        await cog.decoy_banner.callback(cog, ctx2, target="status")
        assert "Other Empire" in _last(ctx2)
        await cog.decoy_banner.callback(cog, ctx2, target="clear")
        assert "cleared" in _last(ctx2)
        assert not (db.get_civilization("111").get("hyperitem_flags")
                    or {}).get("decoy_banner_attacker")

        ctx3 = FakeCtx(FakeUser(111, "Tester"))
        await cog.glitch_protocol.callback(cog, ctx3)
        assert db.get_civilization("111")["hyper_items"] == []
        # second activation attempt spends nothing (none left to spend,
        # and state is reported instead of an item error)
        ctx4 = FakeCtx(FakeUser(111, "Tester"))
        await cog.glitch_protocol.callback(cog, ctx4)
        assert "already ACTIVE" in _last(ctx4)
        await cog.glitch_protocol.callback(cog, ctx4, "clear")
        assert "cleared" in _last(ctx4)
    run(scenario())


# ----------------------------------------------------------------- engine
class _Member(FakeUser):
    def __init__(self, uid, admin=False):
        super().__init__(uid)
        self.guild_permissions = discord.Permissions(
            administrator=admin, send_messages=True)


def test_rust_non_admin_toggle_rejected_status_allowed():
    _client, _db, bot = _world()
    cog = EngineCog(bot)

    async def scenario():
        ctx = FakeCtx(_Member(222, admin=False))
        ctx.guild = SimpleNamespace(id=555)
        await cog.rust.callback(cog, ctx)  # toggle attempt
        assert "Only server admins" in _last(ctx)

        ctx = FakeCtx(_Member(222, admin=False))
        ctx.guild = SimpleNamespace(id=555)
        await cog.rust.callback(cog, ctx, action="status")
        embed = ctx.sent[-1]["embed"]
        assert "currently on the **python**" in embed.description
        assert "default for new servers" in embed.description

        ctx = FakeCtx(_Member(111, admin=True))
        ctx.guild = SimpleNamespace(id=555)
        await cog.rust.callback(cog, ctx, action="status")
        assert "Python mode" in ctx.sent[-1]["embed"].title
    run(scenario())


# ---------------------------------------------------------------- warhelp
def test_warhelp_covers_my_commands():
    listed = {name for cat in HELP_CATEGORIES.values()
              for name in cat["commands"]}
    mine = {
        # basic.py
        "reset", "sv", "svc", "rename", "color", "flag", "fullreset",
        "overview", "warhelp", "updates", "victory", "regions", "start",
        "ideology", "leaderboard", "status",
        # admin.py + engine.py
        "sync", "exportdb", "alliancecheck", "rust", "py",
        # hyperitems.py
        "laststand", "sacrifice", "mirror", "nuke", "obliterate",
        "shield", "luckystrike", "propaganda", "hiremercs", "boosttech",
        "mintgold", "superharvest", "superspy", "megainvent", "backstab",
        "bomb", "clone", "fakeflag", "glitch_protocol",
    }
    assert mine <= listed, f"missing from warhelp: {sorted(mine - listed)}"
    # every entry has a real description; total 261 entries
    assert all(len(desc) > 10 for cat in HELP_CATEGORIES.values()
               for desc in cat["commands"].values())
    assert sum(len(cat["commands"])
               for cat in HELP_CATEGORIES.values()) == 279  # + dashboard/notifications
