"""⚓ Port: one-time 5,000-gold build, attack overseas anywhere.

Aahil (2026-12-27): "you can build port which is 1 time so you can
attack overseas to any country but it costs 5k but it's a long term
investment you can attack anywhere you want".
"""
import asyncio
import random
from datetime import datetime, timedelta, timezone

from bot import adjacency, bot_countries as bc
from bot.port import PORT_COST_GOLD, has_port, status_line
from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                    FakeUser, button, gold_of,
                                    justify_ready, make_civ, run)


def _texts(ctx):
    out = []
    for m in ctx.sent:
        if m.get("content"):
            out.append(m["content"])
        embed = m.get("embed")
        if embed is not None:
            out.append(embed.title or "")
            out.append(embed.description or "")
            out.extend(f"{f.name} {f.value}" for f in embed.fields)
    return " ".join(out)


def _military(bot):
    from bot.commands.military import MilitaryCommands
    cog = MilitaryCommands(bot)
    bot.add_cog(cog)
    return cog


# ------------------------------------------------------------ units

def test_range_ok_port_bypasses_everything_but_air():
    mine, theirs = ["Iceland"], ["Cairo (Egypt)"]
    for kind in ("land", "declare", "stealth", "siege", "naval",
                 "blockade"):
        ok, _ = adjacency.range_ok(kind, mine, theirs)
        assert not ok, kind
        ok, reason = adjacency.range_ok(kind, mine, theirs,
                                        has_port=True)
        assert ok and "port" in reason, kind
    # Air range is NOT extended by a port.
    ok, _ = adjacency.range_ok("air", mine, theirs, has_port=True)
    assert not ok


def test_port_landing_coastal_first_capital_last():
    landing = adjacency.port_landing_province(
        ["Cyprus", "Iceland", "Norway"], capital="Cyprus")
    assert landing in ("Iceland", "Norway")  # never the capital
    assert adjacency.port_landing_province(
        ["Cyprus"], capital="Cyprus") == "Cyprus"  # last province
    assert adjacency.port_landing_province([]) is None
    # Deterministic: same beachhead every attack.
    provinces = ["Giza (Egypt)", "Cairo (Egypt)",
                 "Alexandria (Egypt)"]
    first = adjacency.port_landing_province(
        provinces, capital="Cairo (Egypt)")
    assert first == adjacency.port_landing_province(
        provinces, capital="Cairo (Egypt)")
    assert first != "Cairo (Egypt)"


def test_campaign_profile_port_unblocks_strategies():
    from bot import province_campaign as pc
    blocked = pc.province_profile(
        "Cairo (Egypt)", ["Iceland"],
        ["Cairo (Egypt)", "Giza (Egypt)"],
        soldiers=1000, defender_soldiers=100)
    assert not blocked["acceptable"]
    with_port = pc.province_profile(
        "Cairo (Egypt)", ["Iceland"],
        ["Cairo (Egypt)", "Giza (Egypt)"],
        soldiers=1000, defender_soldiers=100, has_port=True)
    assert with_port["strategies"]["naval_landing"]["acceptable"]
    ok, _msg = pc.strategy_gate(with_port, "naval_landing")
    assert ok
    # Air suppression still captures nothing, port or not.
    assert not with_port["strategies"]["air_suppression"][
        "acceptable"]


def test_coalition_join_reach_with_port():
    from bot import coalition

    class _DB:
        def get_player_territories(self, uid):
            return {"1": ["Iceland"], "2": ["Norway"],
                    "3": ["Cairo (Egypt)"]}[str(uid)]

        def get_civilization(self, uid):
            return {"has_port": str(uid) == "1"}

    assert coalition.can_join_border(_DB(), "1", "2", "3") == \
        (True, True)
    assert coalition.can_join_border(_DB(), "2", "2", "3")[0] \
        is False


def test_status_line_and_warhelp():
    assert "No port" in status_line({"resources": {"gold": 10}})
    assert "Port built" in status_line(
        {"has_port": True, "port_built_at": "2026-12-27T00:00:00"})
    from bot.commands.basic import HELP_CATEGORIES
    military = HELP_CATEGORIES["military"]["commands"]
    assert "buildport" in military
    assert "5,000" in military["buildport"]


# ------------------------------------------------------------ build

def test_buildport_button_charges_5k_once(db, fake_client):
    make_civ(fake_client, 111, "Concrete", gold=9000, soldiers=500,
             territories=("Iceland",))
    fake_client.seed("territories", "Iceland", {"owner_id": "111"})
    bot = FakeBot(db)
    cog = _military(bot)
    alice = FakeUser(111, "alice")

    async def scenario():
        ctx = FakeCtx(alice)
        task = asyncio.create_task(
            cog.build_port.callback(cog, ctx))
        await asyncio.sleep(0.05)
        view = ctx.sent[0]["view"]
        assert "5,000" in _texts(ctx)
        await button(view, "Build port — 5,000 gold").callback(
            FakeInteraction(alice))
        await task
        assert "Port built" in _texts(ctx)

    run(scenario())
    assert gold_of(fake_client, 111) == 9000 - PORT_COST_GOLD
    civ = fake_client.data["civilizations"]["111"]
    assert civ["has_port"] is True and civ["port_built_at"]

    # Second build: free no-op, never charged again.
    ctx2 = FakeCtx(alice)
    run(cog.build_port.callback(cog, ctx2))
    assert "already have a **port**" in _texts(ctx2)
    assert gold_of(fake_client, 111) == 9000 - PORT_COST_GOLD


def test_buildport_insufficient_funds_no_charge(db, fake_client):
    make_civ(fake_client, 111, "Concrete", gold=4999, soldiers=500,
             territories=("Iceland",))
    bot = FakeBot(db)
    cog = _military(bot)
    ctx = FakeCtx(FakeUser(111, "alice"))
    run(cog.build_port.callback(cog, ctx))
    text = _texts(ctx)
    assert "5,000" in text and "4,999" in text
    assert "nothing was charged" in text.lower()
    assert gold_of(fake_client, 111) == 4999
    assert not has_port(fake_client.data["civilizations"]["111"])


# ------------------------------------------------- overseas warfare

def test_port_declare_and_attack_far_bot(db, fake_client):
    bc.seed_bots(db, rng=random.Random(1))
    egypt = bc.find_bot_by_name(db, "Kingdom of Egypt")
    assert egypt and egypt["owned_territories"]
    # Player starts in Iceland: no land/sea border with Egypt.
    make_civ(fake_client, 111, "Concrete", gold=20000,
             soldiers=3000, territories=("Iceland",))
    fake_client.seed("territories", "Iceland", {"owner_id": "111"})
    justify_ready(fake_client, 111, bc.bot_id("Kingdom of Egypt"))
    bot = FakeBot(db)
    cog = _military(bot)
    alice = FakeUser(111, "alice")

    async def scenario():
        # Without a port: declare is range-blocked, hints at port.
        ctx = FakeCtx(alice)
        await cog.declare_war.callback(
            cog, ctx, target="Kingdom of Egypt")
        assert "buildport" in _texts(ctx)
        assert "declared war" not in _texts(ctx).lower()

        # Build the port (confirm arg), then declare overseas.
        ctx = FakeCtx(alice)
        await cog.build_port.callback(cog, ctx, "confirm")
        assert "Port built" in _texts(ctx)
        ctx = FakeCtx(alice)
        await cog.declare_war.callback(
            cog, ctx, target="Kingdom of Egypt")
        assert "declared war" in _texts(ctx).lower(), _texts(ctx)

        # Attack with the naval tactic and ZERO ships: the port
        # expedition fleet satisfies it and the battle resolves.
        soldiers_before = fake_client.data["civilizations"][
            "111"]["military"]["soldiers"]
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        text = _texts(ctx)
        assert "needs ships" not in text, text
        assert "don't land-border" not in text, text
        # Attack soldier cost was charged = battle actually ran
        # (gold may net-rise from victory loot).
        assert fake_client.data["civilizations"]["111"][
            "military"]["soldiers"] < soldiers_before
        # Capture campaign started on the landing province.
        campaigns = fake_client.data.get("province_campaigns") or {}
        assert campaigns, "no capture campaign recorded"
        campaign = next(iter(campaigns.values()))
        assert campaign["province"] in egypt["owned_territories"]
        assert campaign["province"] != egypt.get(
            "capital_province")

    run(scenario())


def test_port_does_not_bypass_union_or_ceasefire(db, fake_client):
    union = {"members": ["111", "222"], "name": "Twin Union"}
    make_civ(fake_client, 111, "Concrete", gold=20000,
             soldiers=3000, territories=("Iceland",),
             has_port=True, union=union)
    make_civ(fake_client, 222, "Partner", gold=5000, soldiers=500,
             territories=("Cairo (Egypt)",), union=union)
    make_civ(fake_client, 333, "Faraway", gold=5000, soldiers=500,
             territories=("Giza (Egypt)",))
    for province, owner in (("Iceland", "111"),
                            ("Cairo (Egypt)", "222"),
                            ("Giza (Egypt)", "333")):
        fake_client.seed("territories", province,
                         {"owner_id": owner})
    bot = FakeBot(db)
    cog = _military(bot)
    alice = FakeUser(111, "alice")

    async def scenario():
        # Union partner: still blocked despite the port.
        ctx = FakeCtx(alice)
        await cog.declare_war.callback(cog, ctx, target=FakeUser(222))
        assert "union" in _texts(ctx).lower()
        # Ceasefire with a far nation: still blocked.
        fake_client.seed("ceasefires", "cf1", {
            "civ_a": "111", "civ_b": "333",
            "expires_at": (datetime.now(timezone.utc)
                           + timedelta(hours=5)).isoformat()})
        ctx = FakeCtx(alice)
        await cog.declare_war.callback(cog, ctx, target=FakeUser(333))
        assert "ceasefire" in _texts(ctx).lower()

    run(scenario())
    assert gold_of(fake_client, 111) == 20000  # nothing charged


# ------------------------------------------------------------ expand

def test_expand_overseas_with_port(db, fake_client, monkeypatch):
    from bot.commands import territory as territory_mod
    from bot.commands.territory import TerritoryCog
    monkeypatch.setattr(territory_mod.random, "random",
                        lambda: 0.99)  # never repelled
    make_civ(fake_client, 111, "Concrete", gold=50000, wood=50000,
             stone=50000, food=50000, soldiers=5000,
             territories=("Iceland",))
    fake_client.seed("territories", "Iceland", {"owner_id": "111"})
    bot = FakeBot(db)
    cog = TerritoryCog(bot)
    bot.add_cog(cog)
    alice = FakeUser(111, "alice")

    async def scenario():
        # Far unclaimed province, no port: blocked, no charge.
        gold_before = gold_of(fake_client, 111)
        ctx = FakeCtx(alice)
        await cog.expand.callback(cog, ctx, country="Texas")
        assert "buildport" in _texts(ctx), _texts(ctx)
        assert gold_of(fake_client, 111) == gold_before
        assert "Texas (United States)" not in (
            fake_client.data.get("territories") or {})

        # With a port: expand overseas anywhere.
        fake_client.data["civilizations"]["111"]["has_port"] = True
        bot.civ_manager._invalidate_civ("111")
        ctx = FakeCtx(alice)
        await cog.expand.callback(cog, ctx, country="Texas")
        assert "Expansion Successful" in _texts(ctx), _texts(ctx)

    run(scenario())
    owner = fake_client.data["territories"][
        "Texas (United States)"]["owner_id"]
    assert str(owner) == "111"
