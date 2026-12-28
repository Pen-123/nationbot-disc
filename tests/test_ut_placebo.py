"""HyperItem flags were placebos: .luckystrike/.fakeflag/.glitch_protocol
set state nothing read. They now resolve inside .attack."""
import random
from datetime import datetime, timezone

import pytest

from bot.commands.military import MilitaryCommands
from bot.commands.territory import TerritoryCog
from test_integration_local import FakeBot, FakeCtx, FakeMessage, FakeUser, \
    justify_ready, make_civ, run
from test_ut_war import Member, text_of


@pytest.fixture
def world(db, fake_client):
    for uid, name, terr in [(111, "Testland", "France"),
                            (222, "Other Empire", "Spain"),
                            (333, "Decoyland", "Italy")]:
        make_civ(fake_client, uid, name, gold=100_000, soldiers=500,
                 territories=(terr,))
        doc = fake_client.data["civilizations"][str(uid)]
        doc["last_civil_war_at"] = datetime.now(timezone.utc).isoformat()
        doc["population"]["happiness"] = 100
        fake_client.seed("territories", terr, {"owner_id": str(uid)})
    justify_ready(fake_client, 111, 222)
    bot = FakeBot(db)
    bot.add_cog(TerritoryCog(bot))
    return bot


def _declare(cog, ctx, target):
    run(cog.declare_war.callback(cog, ctx, target=target))


def test_lucky_crit_consumed_and_announced(world, fake_client):
    cog = world.add_cog(MilitaryCommands(world))
    fake_client.data["civilizations"]["111"]["bonuses"] = \
        {"next_action_critical": True}
    ctx = FakeCtx(Member(111, "alice"))
    target = Member(222, "bob")
    _declare(cog, ctx, target)
    ctx2 = FakeCtx(Member(111, "alice"))
    run(cog.attack_civilization.callback(cog, ctx2, target=target, level=1))
    assert "LUCKY CHARM CRIT" in text_of(ctx2)
    assert fake_client.data["civilizations"]["111"]["bonuses"][
        "next_action_critical"] is False


def test_glitch_protocol_fails_attack_harmlessly(world, fake_client,
                                                  monkeypatch):
    cog = world.add_cog(MilitaryCommands(world))
    fake_client.data["civilizations"]["222"]["hyperitem_flags"] = \
        {"glitch_protocol_active": True}
    ctx = FakeCtx(Member(111, "alice"))
    target = Member(222, "bob")
    _declare(cog, ctx, target)
    real_random = random.random
    calls = {"n": 0}

    def fake_random():
        calls["n"] += 1
        return 0.1  # glitch roll: harmless fail (also capture roll)
    monkeypatch.setattr(random, "random", fake_random)
    def_soldiers = fake_client.data["civilizations"]["222"]["military"][
        "soldiers"]
    ctx2 = FakeCtx(Member(111, "alice"))
    run(cog.attack_civilization.callback(cog, ctx2, target=target, level=1))
    assert "GLITCH PROTOCOL" in text_of(ctx2)
    assert "failed harmlessly" in text_of(ctx2)
    assert fake_client.data["civilizations"]["222"]["military"][
        "soldiers"] == def_soldiers
    assert not fake_client.data["civilizations"]["222"][
        "hyperitem_flags"].get("glitch_protocol_active")


def test_fakeflag_blames_decoy_and_is_consumed(world, fake_client):
    cog = world.add_cog(MilitaryCommands(world))
    fake_client.data["civilizations"]["111"]["hyperitem_flags"] = {
        "decoy_banner_attacker": "333",
        "decoy_banner_attacker_name": "Decoyland"}
    ctx = FakeCtx(Member(111, "alice"))
    target = Member(222, "bob")
    _declare(cog, ctx, target)
    ctx2 = FakeCtx(Member(111, "alice"))
    run(cog.attack_civilization.callback(cog, ctx2, target=target, level=1))
    assert any("Decoyland" in (d or "") for d in target.dms)
    flags = fake_client.data["civilizations"]["111"]["hyperitem_flags"]
    assert not flags.get("decoy_banner_attacker")
