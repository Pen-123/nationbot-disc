"""Union-treatment flows for the ECONOMY category.

Simulated Discord (fake ctx/author) against the fake Firestore:
gather/work + cooldown, buytech/slots insufficient-funds no-charge,
rob self-guard, setbalance admin gate, industrial prerequisite +
build, countryballs activate usage, sell not-owned.
"""
import asyncio
import os

import pytest

from bot.commands.countryballs import CountryballCog
from bot.commands.economy import EconomyCommands
from bot.commands.ExtraEconomy import EconomyCog
from bot.commands.industrial import DEFAULT_STATS, IndustrialCog
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.mention = f"<@{uid}>"


def _world(gold=5000, **kw):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=gold, **kw)
    make_civ(client, 222, "Other Empire", gold=3000,
             territories=("Spain",))
    bot = FakeBot(db)
    bot.wait_for = None  # set per-test where a confirm is needed
    return client, db, bot


def _ctx(uid=111):
    ctx = FakeCtx(Member(uid))
    ctx.channel.id = 999
    return ctx


def _text(ctx):
    """All sent content + embed text, for substring assertions."""
    parts = []
    for sent in ctx.sent:
        if sent.get("content"):
            parts.append(sent["content"])
        embed = sent.get("embed")
        if embed is not None:
            parts.append(embed.title or "")
            parts.append(embed.description or "")
            for field in embed.fields:
                parts.append(f"{field.name} {field.value}")
    return "\n".join(parts)


def _gold(client, uid=111):
    return client.data["civilizations"][str(uid)]["resources"]["gold"]


# ---------------------------------------------------------------- economy

def test_gather_happy_then_cooldown_message():
    client, _db, bot = _world()
    cog = EconomyCommands(bot)

    async def run():
        ctx = _ctx()
        await cog.gather_resources.callback(cog, ctx)
        assert "Resource Gathering" in _text(ctx) or \
            "found nothing" in _text(ctx)
        ctx2 = _ctx()
        await cog.gather_resources.callback(cog, ctx2)
        assert "on cooldown" in _text(ctx2)
        assert "Nothing was charged" in _text(ctx2)

    asyncio.run(run())


def test_work_happy_before_after_then_cooldown_and_usage():
    client, _db, bot = _world()
    cog = EconomyCommands(bot)

    async def run():
        ctx = _ctx()
        await cog.work.callback(cog, ctx)  # missing amount -> usage
        assert "Usage: `.work <amount>`" in _text(ctx)
        ctx = _ctx()
        await cog.work.callback(cog, ctx, 50)
        text = _text(ctx)
        assert "Citizens Employed" in text
        assert "Employed: 500 → 550" in text
        assert "🪙 Gold:" in text and "→" in text
        assert _gold(client) > 5000
        # Immediate retry is a cooldown, not a second payout.
        gold_after = _gold(client)
        ctx = _ctx()
        await cog.work.callback(cog, ctx, 50)
        assert "on cooldown" in _text(ctx)
        assert _gold(client) == gold_after

    asyncio.run(run())


def test_no_civ_gets_start_hint():
    _client, _db, bot = _world()
    cog = EconomyCommands(bot)

    async def run():
        ctx = _ctx(999)
        await cog.gather_resources.callback(cog, ctx)
        assert ".start <name>" in _text(ctx)
        # Failed validation must not burn the cooldown: still the
        # no-civ message on retry, not a cooldown message.
        ctx = _ctx(999)
        await cog.gather_resources.callback(cog, ctx)
        assert ".start <name>" in _text(ctx)
        assert "on cooldown" not in _text(ctx)

    asyncio.run(run())


def test_buytech_insufficient_funds_no_charge():
    client, _db, bot = _world(gold=100)
    cog = EconomyCommands(bot)

    async def run():
        ctx = _ctx()
        await cog.buy_tech_level.callback(cog, ctx)
        text = _text(ctx)
        assert "2,000 gold" in text and "you have 100" in text
        assert "Nothing was charged" in text
        assert _gold(client) == 100
        civ = client.data["civilizations"]["111"]
        assert civ["military"]["tech_level"] == 2

    asyncio.run(run())


def test_sell_item_not_owned_lists_owned_and_sells_nothing():
    client, _db, bot = _world(hyper_items=["Lucky-Charm"])
    cog = EconomyCommands(bot)

    async def run():
        ctx = _ctx()
        await cog.sell_hyper_item.callback(cog, ctx, item_name="Dragon-Scale")
        text = _text(ctx)
        assert "don't own" in text
        assert "Lucky-Charm" in text  # owned list shown
        assert _gold(client) == 5000
        assert client.data["civilizations"]["111"]["hyper_items"] == \
            ["Lucky-Charm"]
        # Case-insensitive sell of the owned item works, gold before/after.
        ctx = _ctx()
        await cog.sell_hyper_item.callback(cog, ctx, item_name="lucky-charm")
        assert "Item Sold" in _text(ctx)
        assert _gold(client) > 5000
        assert client.data["civilizations"]["111"]["hyper_items"] == []

    asyncio.run(run())


# ------------------------------------------------------------ ExtraEconomy

def _extra(bot, db, tmp_path):
    return EconomyCog(bot, db=db, storage_dir=str(tmp_path))


def test_slots_bet_over_balance_rejected_no_charge(tmp_path):
    client, db, bot = _world(gold=100)
    cog = _extra(bot, db, tmp_path)

    async def run():
        ctx = _ctx()
        await cog.slots.callback(cog, ctx, 500)
        text = _text(ctx)
        assert "max bet is 100" in text
        assert "Nothing was charged" in text
        assert _gold(client) == 100
        # Usage on missing amount, still no charge / no cooldown burn.
        ctx = _ctx()
        await cog.slots.callback(cog, ctx)
        assert "Usage: `.slots <amount>`" in _text(ctx)
        assert _gold(client) == 100

    asyncio.run(run())


def test_rob_self_guard_and_no_civ_target(tmp_path):
    client, db, bot = _world()
    cog = _extra(bot, db, tmp_path)

    async def run():
        ctx = _ctx()
        await cog.rob.callback(cog, ctx, Member(111))
        assert "can't rob yourself" in _text(ctx)
        assert _gold(client) == 5000
        ctx = _ctx()
        await cog.rob.callback(cog, ctx, Member(999, "Ghost"))
        assert "doesn't have a civilization" in _text(ctx)
        assert _gold(client) == 5000

    asyncio.run(run())


def test_setbalance_non_admin_rejected_admin_works(tmp_path, monkeypatch):
    client, db, bot = _world()
    cog = _extra(bot, db, tmp_path)
    monkeypatch.setenv("ADMIN_ALLOWED_IDS", "424242")

    async def run():
        ctx = _ctx()  # 111 is not an admin
        await cog.setbalance.callback(cog, ctx, 999999)
        assert "admin-only" in _text(ctx)
        assert _gold(client) == 5000
        # Admin (own civ seeded) can set, with before -> after.
        make_civ(client, 424242, "Adminland", gold=10)
        ctx = _ctx(424242)
        await cog.setbalance.callback(cog, ctx, 7777)
        assert "10 → 7,777" in _text(ctx)
        assert _gold(client, 424242) == 7777

    asyncio.run(run())


def test_extrastore_stock_enforced(tmp_path):
    client, db, bot = _world(gold=100000)
    cog = _extra(bot, db, tmp_path)
    cog.manager.shop_items["ak"]["stock"] = 1

    async def run():
        ctx = _ctx()
        await cog.extrastore.callback(cog, ctx, "buy", "ak")
        assert "Purchased AK-47" in _text(ctx)
        assert "0 left in stock" in _text(ctx)
        gold_after = _gold(client)
        cog.cooldowns.clear()
        ctx = _ctx()
        await cog.extrastore.callback(cog, ctx, "buy", "ak")
        assert "out of stock" in _text(ctx)
        assert _gold(client) == gold_after

    asyncio.run(run())


# --------------------------------------------------------------- industrial

def test_industrial_prerequisite_message_then_build_happy_path():
    client, db, bot = _world()
    cog = IndustrialCog(bot)

    async def run():
        # No revolution yet: told exactly what to run first, and the
        # failed attempt does not burn the cooldown.
        for _ in range(2):
            ctx = _ctx()
            await cog.industrial_build.callback(cog, ctx)
            assert ".industrial_start" in _text(ctx)
            assert "on cooldown" not in _text(ctx)
        # Seed an active revolution and build.
        stats = dict(DEFAULT_STATS)
        client.seed("industrial_revolutions", "111", {
            "active": True, "completed": False,
            "started_at": None, "stats": stats})
        ctx = _ctx()
        await cog.industrial_build.callback(cog, ctx)
        text = _text(ctx)
        assert "Factory built" in text
        assert "💰 Reserves: 500 → 400" in text
        assert "📦 Stockpile: 200 → 150" in text
        saved = client.data["industrial_revolutions"]["111"]["stats"]
        assert saved["financial_reserves"] == 400
        assert saved["industrial_power"] >= 20

    asyncio.run(run())


def test_industrial_insufficient_shows_have_vs_need():
    client, _db, bot = _world()
    cog = IndustrialCog(bot)
    stats = dict(DEFAULT_STATS, financial_reserves=10)
    client.seed("industrial_revolutions", "111", {
        "active": True, "completed": False,
        "started_at": None, "stats": stats})

    async def run():
        ctx = _ctx()
        await cog.industrial_build.callback(cog, ctx)
        text = _text(ctx)
        assert "100 Reserves (industrial gold) (you have 10)" in text
        assert "Nothing was charged" in text
        saved = client.data["industrial_revolutions"]["111"]["stats"]
        assert saved["financial_reserves"] == 10

    asyncio.run(run())


# ------------------------------------------------------------- countryballs

class TerritoryCog:
    def _get_owned_provinces(self, user_id):
        return []


def test_countryballs_activate_invalid_name_usage():
    _client, _db, bot = _world()
    bot.add_cog(TerritoryCog())
    cog = CountryballCog(bot)

    async def run():
        ctx = _ctx()
        await cog.activate_manager.callback(cog, ctx)  # missing name
        assert "Usage: `.activate <name>`" in _text(ctx)
        ctx = _ctx()
        await cog.activate_manager.callback(cog, ctx, ball_name="Atlantis")
        text = _text(ctx)
        assert "No countryball named `Atlantis`" in text
        assert "France" in text  # valid options listed
        # Valid name but not owned: distinct reason.
        ctx = _ctx()
        await cog.activate_manager.callback(cog, ctx, ball_name="France")
        assert "don't own **France**" in _text(ctx)

    asyncio.run(run())


def test_countryballs_no_civ_start_hint():
    _client, _db, bot = _world()
    bot.add_cog(TerritoryCog())
    cog = CountryballCog(bot)

    async def run():
        ctx = _ctx(999)
        await cog.packs_list.callback(cog, ctx)
        assert ".start <name>" in _text(ctx)

    asyncio.run(run())
