"""Union-treatment WAR/TERRITORY: simulated two-player flows.

Real cogs + real callbacks against fake Firestore (conftest), fakes
from test_integration_local. Covers guards, no-charge-on-failure,
declare->attack->peace end-to-end, union/ceasefire blocks, the
navy/airforce loss-duplication regression, expand charge-then-fail
regressions, and wars-button identity/double-click.
"""
import asyncio
import random
from datetime import datetime, timedelta, timezone

import discord
import pytest

from bot.commands.map_cog import MapCog
from bot.commands.military import MilitaryCommands
from bot.commands.territory import TerritoryCog
from bot.commands.war_depth import WarDepthCog
from test_integration_local import FakeBot, FakeCtx, FakeInteraction, \
    FakeMessage, FakeUser, button, justify_ready, make_civ, run


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


def _civ(client, uid, name, **kw):
    kw.setdefault("territories", ("France",) if uid == 111 else ("Spain",))
    data = make_civ(client, uid, name, **kw)
    # Keep the random civil-war roll out of these tests.
    client.data["civilizations"][str(uid)]["last_civil_war_at"] = \
        datetime.now(timezone.utc).isoformat()
    client.data["civilizations"][str(uid)]["population"]["happiness"] = 100
    return data


@pytest.fixture
def world(db, fake_client):
    _civ(fake_client, 111, "Testland", gold=100_000, food=10_000,
         wood=10_000, stone=10_000, soldiers=500)
    _civ(fake_client, 222, "Other Empire", gold=50_000, soldiers=200)
    justify_ready(fake_client, 111, 222)
    for province, owner in [("France", "111"), ("Spain", "222")]:
        fake_client.seed("territories", province, {"owner_id": owner})
    bot = FakeBot(db)
    bot.add_cog(TerritoryCog(bot))
    return bot


def mil(world):
    return world.add_cog(MilitaryCommands(world))


def text_of(ctx):
    parts = []
    for sent in ctx.sent:
        if sent.get("content"):
            parts.append(sent["content"])
        embed = sent.get("embed")
        if embed is not None:
            parts.append(embed.title or "")
            parts.append(embed.description or "")
            parts.extend(f.value for f in embed.fields)
    return "\n".join(parts)


def civ_of(client, uid):
    return client.data["civilizations"][str(uid)]


# ------------------------------------------------------------------ train

def test_train_happy_before_after_and_insufficient_no_charge(
        world, fake_client):
    cog = mil(world)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.train_soldiers.callback(cog, ctx, "soldiers", 10))
    assert civ_of(fake_client, 111)["military"]["soldiers"] == 510
    assert civ_of(fake_client, 111)["resources"]["gold"] == 100_000 - 500
    assert "500 → 510" in text_of(ctx)

    # Insufficient: fresh cog (no cooldown), poor civ, zero charge and
    # the failed attempt must not burn the cooldown.
    civ_of(fake_client, 111)["resources"]["gold"] = 10
    cog2 = mil(world)
    ctx2 = FakeCtx(Member(111, "alice"))
    run(cog2.train_soldiers.callback(cog2, ctx2, "soldiers", 10))
    assert "nothing was charged" in text_of(ctx2)
    assert civ_of(fake_client, 111)["resources"]["gold"] == 10
    assert civ_of(fake_client, 111)["military"]["soldiers"] == 510
    assert cog2._get_cooldown_remaining("111", "train") == 0

    # Amount cap + usage example; no-civ hint.
    ctx3 = FakeCtx(Member(111, "alice"))
    run(cog2.train_soldiers.callback(cog2, ctx3, "soldiers", 999_999))
    assert "Usage: `.train soldiers 50`" in text_of(ctx3)
    ctx4 = FakeCtx(Member(999, "ghost"))
    run(cog2.train_soldiers.callback(cog2, ctx4, "soldiers", 1))
    assert ".start" in text_of(ctx4)


# ------------------------------------------------------- declare/attack/peace

def test_declare_attack_peace_end_to_end(world, fake_client, monkeypatch):
    monkeypatch.setattr(random, "random", lambda: 0.99)  # no capture roll
    cog = mil(world)
    alice, bob = Member(111, "alice"), Member(222, "bob")

    # Attack before declaring: clear not-at-war message, no charge.
    ctx = FakeCtx(alice)
    run(cog.attack_civilization.callback(cog, ctx, target=bob, level=5))
    assert "not at war" in text_of(ctx)
    assert civ_of(fake_client, 111)["resources"]["gold"] == 100_000

    ctx = FakeCtx(alice)
    run(cog.declare_war.callback(cog, ctx, target=bob))
    assert "The Testland-Other War" in text_of(ctx)
    assert "Other Empire (@bob)" in text_of(ctx)
    wars = [w for w in fake_client.data["wars"].values()
            if w["result"] == "ongoing"]
    assert len(wars) == 1

    # Re-declare: already-at-war, still exactly one war.
    ctx = FakeCtx(alice)
    run(cog.declare_war.callback(cog, ctx, target=bob))
    assert "already at war" in text_of(ctx)
    assert len([w for w in fake_client.data["wars"].values()
                if w["result"] == "ongoing"]) == 1

    gold_before = civ_of(fake_client, 111)["resources"]["gold"]
    soldiers_before = civ_of(fake_client, 111)["military"]["soldiers"]
    ctx = FakeCtx(alice)
    run(cog.attack_civilization.callback(cog, ctx, target=bob, level=5))
    assert ("Victory" in text_of(ctx)) or ("Defeat" in text_of(ctx))
    # Gold moves (cost paid, spoils may exceed it on victory).
    assert civ_of(fake_client, 111)["resources"]["gold"] != gold_before
    assert civ_of(fake_client, 111)["military"]["soldiers"] \
        < soldiers_before
    assert civ_of(fake_client, 111)["military"]["soldiers"] >= 0
    assert civ_of(fake_client, 222)["military"]["soldiers"] >= 0

    # Peace: proposal with recipient-only buttons + ping + DM attempt.
    ctx = FakeCtx(alice)
    run(cog.make_peace.callback(cog, ctx, target=bob))
    assert "Peace offer received" in text_of(ctx)
    assert bob.dms and "offered peace" in bob.dms[-1]
    view = ctx.sent[-1]["view"]
    # Offerer / stranger can't decide.
    assert run(view.interaction_check(FakeInteraction(alice))) is False
    assert run(view.interaction_check(FakeInteraction(Member(333)))) is False
    # Recipient accepts via button: war ends, happiness +15 both sides.
    happy = civ_of(fake_client, 222)["population"]["happiness"]
    click = FakeInteraction(bob)
    assert run(view.interaction_check(click)) is True
    run(button(view, "Accept").callback(click))
    assert "Peace achieved" in click.original_edits[-1]["content"]
    assert not [w for w in fake_client.data["wars"].values()
                if w["result"] == "ongoing"]
    assert civ_of(fake_client, 222)["population"]["happiness"] \
        == min(100, happy + 15)
    # Double-decide is a no-op message, war stays ended.
    again = run(cog._decide_peace(
        next(iter(fake_client.data["peace_offers"])), "222", True))
    assert "no longer exists" in again


def test_accept_peace_no_arg_and_terms_bypass_blocked(world, fake_client):
    cog = mil(world)
    alice, bob = Member(111, "alice"), Member(222, "bob")
    run(cog.declare_war.callback(cog, FakeCtx(alice), target=bob))
    run(cog.make_peace.callback(cog, FakeCtx(alice), target=bob))
    # No argument = latest incoming offer (no IDs to copy).
    ctx = FakeCtx(bob)
    run(cog.accept_peace.callback(cog, ctx))
    assert "Peace achieved" in text_of(ctx)
    assert not [w for w in fake_client.data["wars"].values()
                if w["result"] == "ongoing"]

    justify_ready(fake_client, 111, 222)  # re-justify after peace
    # A diplomacy offer carrying terms must not be accept-able for free
    # through the military path.
    run(cog.declare_war.callback(cog, FakeCtx(alice), target=bob))
    fake_client.seed("peace_offers", "terms1", {
        "offerer_id": "111", "receiver_id": "222", "status": "pending",
        "type": "peace", "terms": {"gold": 5000},
        "offered_at": datetime.now(timezone.utc).isoformat()})
    ctx = FakeCtx(bob)
    run(cog.accept_peace.callback(cog, ctx, target=alice))
    assert "has terms" in text_of(ctx)
    assert [w for w in fake_client.data["wars"].values()
            if w["result"] == "ongoing"]
    assert fake_client.data["peace_offers"]["terms1"]["status"] == "pending"


def test_attack_guards_self_union_no_civ_ceasefire(world, fake_client):
    cog = mil(world)
    alice, bob = Member(111, "alice"), Member(222, "bob")

    ctx = FakeCtx(alice)
    run(cog.attack_civilization.callback(cog, ctx, target=alice, level=5))
    assert "attack yourself" in text_of(ctx)
    ctx = FakeCtx(alice)
    run(cog.stealth_battle.callback(cog, ctx, target=alice))
    assert "stealth operation on yourself" in text_of(ctx)
    ctx = FakeCtx(alice)
    run(cog.siege_city.callback(cog, ctx, target=alice))
    assert "besiege yourself" in text_of(ctx)
    ctx = FakeCtx(alice)
    run(cog.attack_civilization.callback(cog, ctx, target=Member(999), level=5))
    assert "doesn't have a civilization" in text_of(ctx)
    ctx = FakeCtx(Member(999))
    run(cog.attack_civilization.callback(cog, ctx, target=bob, level=5))
    assert ".start" in text_of(ctx)

    # Union partners: declare/attack/stealth/siege/blockade all blocked.
    union = {"id": "u1", "name": "Unionland", "members": ["111", "222"]}
    civ_of(fake_client, 111)["union"] = dict(union)
    civ_of(fake_client, 222)["union"] = dict(union)
    for callback, args, kwargs in [
            (cog.declare_war, (), {"target": bob}),
            (cog.attack_civilization, (), {"target": bob, "level": 5}),
            (cog.stealth_battle, (), {"target": bob}),
            (cog.siege_city, (), {"target": bob}),
            (cog.naval_blockade, (), {"target": bob})]:
        ctx = FakeCtx(alice)
        run(callback.callback(cog, ctx, *args, **kwargs))
        assert "union" in text_of(ctx), callback
    assert not fake_client.data.get("wars")

    # Ceasefire: even with a war on the books, hostilities are blocked.
    civ_of(fake_client, 111)["union"] = None
    civ_of(fake_client, 222)["union"] = None
    world.civ_manager._invalidate_civ("111")
    world.civ_manager._invalidate_civ("222")
    fake_client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "declared_at": "2026-12-20T00:00:00+00:00"})
    fake_client.seed("ceasefires", "cf1", {
        "civ_a": "111", "civ_b": "222",
        "expires_at": (datetime.now(timezone.utc)
                       + timedelta(hours=5)).isoformat()})
    ctx = FakeCtx(alice)
    run(cog.attack_civilization.callback(cog, ctx, target=bob, level=5))
    assert "ceasefire" in text_of(ctx).lower()
    assert civ_of(fake_client, 111)["resources"]["gold"] == 100_000


# ------------------------------------------------------------ build / losses

def test_buildship_insufficient_no_charge_and_before_after(
        world, fake_client):
    cog = mil(world)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.build_ship.callback(cog, ctx, "frigate", 2))
    assert "0 → 2" in text_of(ctx)
    assert fake_client.data["navy"]["111"]["frigate"] == 2

    civ_of(fake_client, 111)["resources"]["gold"] = 5
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.build_ship.callback(cog, ctx, "battleship", 1))
    assert "nothing was charged" in text_of(ctx).lower()
    assert civ_of(fake_client, 111)["resources"]["gold"] == 5
    assert fake_client.data["navy"]["111"].get("battleship", 0) == 0

    ctx = FakeCtx(Member(111, "alice"))
    run(cog.build_ship.callback(cog, ctx, "frigate", 0))
    assert "Usage: `.buildship frigate 3`" in text_of(ctx)


def test_reduce_navy_airforce_actually_removes(world, fake_client):
    """Regression: losses used to ADD ships/planes (absolute counts
    passed to a delta updater)."""
    cog = mil(world)
    fake_client.seed("navy", "111", {"frigate": 5, "destroyer": 2})
    fake_client.seed("airforce", "111", {"fighter": 4})
    assert cog._reduce_navy("111", 3) == 3
    assert fake_client.data["navy"]["111"] == {"frigate": 2, "destroyer": 2}
    assert cog._reduce_navy("111", 99) == 4  # capped at fleet size
    assert sum(fake_client.data["navy"]["111"].values()) == 0
    assert cog._reduce_airforce("111", 2) == 2
    assert fake_client.data["airforce"]["111"]["fighter"] == 2


# ---------------------------------------------------------------- territory

def test_expand_happy_invalid_and_owned_no_charge(
        world, fake_client, monkeypatch):
    monkeypatch.setattr(random, "random", lambda: 0.99)  # no repel
    civ_of(fake_client, 111)["military"]["soldiers"] = 5_000
    cog = world.get_cog("TerritoryCog")
    alice = Member(111, "alice")

    ctx = FakeCtx(alice)
    run(cog.expand.callback(cog, ctx, country="Atlantis"))
    assert "Usage: `.expand <country>`" in text_of(ctx)

    # Owned by another player: friendly owner message, zero charge
    # (used to charge full price, then fail in _add_province).
    gold = civ_of(fake_client, 111)["resources"]["gold"]
    soldiers = civ_of(fake_client, 111)["military"]["soldiers"]
    ctx = FakeCtx(alice)
    run(cog.expand.callback(cog, ctx, country="Spain"))
    assert "already owned by **Other Empire**" in text_of(ctx)
    assert civ_of(fake_client, 111)["resources"]["gold"] == gold
    assert civ_of(fake_client, 111)["military"]["soldiers"] == soldiers

    ctx = FakeCtx(alice)
    run(cog.expand.callback(cog, ctx, country="Italy"))
    assert "Expansion Successful" in text_of(ctx)
    assert any(p.endswith("(Italy)") for p in civ_of(fake_client, 111)["owned_territories"])
    assert civ_of(fake_client, 111)["resources"]["gold"] < gold
    assert "provinces" in text_of(ctx)

    # Repel roll happens only after afford checks: a broke player is
    # told the price, not charged 30% for a repelled attempt.
    monkeypatch.setattr(random, "random", lambda: 0.0)  # would repel
    civ_of(fake_client, 111)["resources"]["gold"] = 0
    ctx = FakeCtx(alice)
    run(cog.expand.callback(cog, ctx, country="Austria"))
    assert "nothing was charged" in text_of(ctx).lower()
    assert civ_of(fake_client, 111)["resources"]["gold"] == 0


def test_territories_states_civilwar_guards(world, fake_client):
    cog = world.get_cog("TerritoryCog")
    ctx = FakeCtx(Member(999))
    run(cog.list_territories.callback(cog, ctx))
    assert ".start" in text_of(ctx)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.list_territories.callback(cog, ctx))
    assert "France" in text_of(ctx)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.list_all_states.callback(cog, ctx, country="Spain"))
    assert "Other Empire" in text_of(ctx)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.list_all_states.callback(cog, ctx, country="Atlantis"))
    assert "Usage: `.states <country>`" in text_of(ctx)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.civil_war_status.callback(cog, ctx))
    assert "not currently in a civil war" in text_of(ctx)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.reclaim_territory.callback(cog, ctx, territory="France"))
    assert "nothing to reclaim" in text_of(ctx)


# ---------------------------------------------------------------- wars view

def test_wars_buttons_wrong_clicker_and_double_click(world, fake_client):
    fake_client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": "222", "result": "ongoing",
        "declared_at": "2026-12-20T00:00:00+00:00"})
    cog = WarDepthCog(world)
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.wars.callback(cog, ctx))
    view = ctx.sent[-1]["view"]
    # Wrong clicker (not the menu owner) is rejected.
    assert run(view.interaction_check(
        FakeInteraction(Member(222, "bob")))) is False
    assert run(view.interaction_check(
        FakeInteraction(Member(333)))) is False
    # Owner sends white peace; second click on the same menu is a no-op.
    from test_integration_local import FakeChannel
    channel = FakeChannel()
    click = FakeInteraction(Member(111, "alice"), channel=channel)
    run(button(view, "White Peace").callback(click))
    assert len(fake_client.data["peace_offers"]) == 1
    click2 = FakeInteraction(Member(111, "alice"), channel=channel)
    run(button(view, "Offer Peace").callback(click2))
    assert len(fake_client.data["peace_offers"]) == 1
    assert "already sent an offer" in \
        click2.response.messages[-1]["content"]
    # Bad amount + no-civ guards.
    ctx = FakeCtx(Member(111, "alice"))
    run(cog.wars.callback(cog, ctx, amount=-5))
    assert "Usage: `.wars [amount]`" in text_of(ctx)
    ctx = FakeCtx(Member(999))
    run(cog.wars.callback(cog, ctx))
    assert ".start" in text_of(ctx)
    ctx = FakeCtx(Member(999))
    run(cog.lastbattle.callback(cog, ctx))
    assert ".start" in text_of(ctx)


def test_map_passes_custom_color_and_flag(world, fake_client):
    civ_of(fake_client, 111)["map_color"] = "#ff0000"
    civ_of(fake_client, 111)["flag_image_b64"] = "aGVsbG8="
    cog = MapCog(world)
    ownership = cog.get_ownership_data(force=True)
    info = ownership["111"]
    assert info["color"] == "#ff0000"
    assert info["flag_image_b64"] == "aGVsbG8="
    assert "France" in info["provinces"]
    # Ownership change is reflected on a forced re-read (no stale map).
    fake_client.data["territories"]["Spain"]["owner_id"] = "111"
    ownership = cog.get_ownership_data(force=True)
    assert "Spain" in ownership["111"]["provinces"]
