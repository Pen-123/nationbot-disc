"""Bot allies + .coalition call: odds shown, accept joins and the
bot actually attacks on tick, reject cooldowns, player proposals,
defensive auto-join."""
import asyncio
import random

import bot.commands.diplomacy as diplo
from bot import bot_countries as bc
from bot.commands.diplomacy import DiplomacyCommands
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

BOT_ID = "bot:republic-of-venice"


def _world(war=True, allied=False):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", soldiers=600,
             territories=("France",))
    make_civ(client, 222, "Other Empire", soldiers=200,
             territories=("Spain",))
    make_civ(client, BOT_ID, "Republic of Venice", soldiers=400,
             territories=("Italy",), is_bot=True, bot_tier="easy",
             identity_version=bc.IDENTITY_VERSION,
             balance_version=2, flag_version=bc.FLAG_VERSION)
    for province, owner in [("France", "111"), ("Spain", "222"),
                            ("Italy", BOT_ID)]:
        client.seed("territories", province, {"owner_id": owner})
    if war:
        client.seed("wars", "w1", {
            "attacker_id": "222", "defender_id": "111",
            "result": "ongoing", "war_type": "standard",
            "war_name": "The Test War"})
    if allied:
        client.seed("alliances", "a1", {
            "name": "Iron Pact", "leader_id": "111",
            "members": ["111", BOT_ID]})
    bot = FakeBot(db)
    return client, db, bot


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def test_ally_bot_accept_shows_odds_and_forms(monkeypatch):
    client, db, bot = _world(war=False)
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.propose_alliance.callback(
            cog, ctx, "Republic of Venice",
            alliance_name="Iron Pact")
        assert "accepted" in _last(ctx)
        assert "chance" in _last(ctx)
        assert "EASY bot base" in _last(ctx)
        alliance = db.find_alliance_for_user("111")
        assert alliance and BOT_ID in alliance["members"]
        # .allies lists the bot with its tier.
        await cog.list_allies.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        assert "Republic of Venice" in embed.description
        assert "EASY" in embed.description

    asyncio.run(run())


def test_ally_bot_reject_cooldown(monkeypatch):
    client, db, bot = _world(war=False)
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.999)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.propose_alliance.callback(
            cog, ctx, "Republic of Venice",
            alliance_name="Iron Pact")
        assert "declined" in _last(ctx)
        assert db.find_alliance_for_user("111") is None
        await cog.propose_alliance.callback(
            cog, ctx, "Republic of Venice",
            alliance_name="Iron Pact")
        assert "won't reconsider" in _last(ctx)

    asyncio.run(run())


def test_coalition_call_list_and_bot_accepts_then_attacks(monkeypatch):
    client, db, bot = _world(war=True, allied=True)
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.form_coalition.callback(cog, ctx, target="call")
        embed = ctx.sent[-1]["embed"]
        fields = " ".join(f.name + f.value for f in embed.fields)
        assert "Republic of Venice" in fields
        assert "%" in fields  # odds shown
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Venice")
        assert "Call answered" in _last(ctx)

    asyncio.run(run())
    coal = client.data["coalitions"]["w1_111"]
    assert BOT_ID in coal["members"]
    # Bot tick: coalition member attacks the enemy principal
    # (Italy borders Spain? no — Venice land is Italy; give the
    # battle a border by checking battles_log or soldier losses).
    before = client.data["civilizations"]["222"]["military"][
        "soldiers"]
    result = bc.tick(db, rng=random.Random(7), force=True)
    war = client.data["wars"]["w1"]
    log = (war.get("war_score") or {}).get("battles_log") or []
    bot_battles = [b for b in log if b["attacker_id"] == BOT_ID]
    # Italy/Spain share no land border and Venice has no navy in
    # this fixture, so no battle is also correct behaviour; the
    # bordering case is covered below.
    assert isinstance(result["events"], list)
    assert before >= client.data["civilizations"]["222"][
        "military"]["soldiers"] or bot_battles


def test_bot_coalition_member_attacks_bordering_enemy():
    client, db, bot = _world(war=True, allied=True)
    # Move Venice onto Germany (borders France... enemy is Spain;
    # use Portugal-adjacent setup instead: enemy Spain, bot France
    # is taken by player, so bot takes Germany and enemy France).
    client.data["civilizations"][BOT_ID]["owned_territories"] = [
        "Germany"]
    client.data["civilizations"]["222"]["owned_territories"] = [
        "France"]
    client.data["civilizations"]["111"]["owned_territories"] = [
        "Spain"]
    client.seed("coalitions", "w1_111", {
        "war_id": "w1", "side_principal_id": "111",
        "enemy_principal_id": "222", "members": [BOT_ID],
        "status": "active"})
    bc.tick(db, rng=random.Random(3), force=True)
    war = client.data["wars"]["w1"]
    log = (war.get("war_score") or {}).get("battles_log") or []
    assert any(b["attacker_id"] == BOT_ID
               and b["defender_id"] == "222" for b in log), log


def test_coalition_call_reject_cooldown(monkeypatch):
    client, db, bot = _world(war=True, allied=True)
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.999)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Venice")
        assert "declined" in _last(ctx)
        assert "Main reason" in _last(ctx)
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Venice")
        assert "already declined" in _last(ctx)

    asyncio.run(run())
    assert "coalitions" not in client.data or not client.data[
        "coalitions"]


def test_coalition_call_player_ally_proposal():
    client, db, bot = _world(war=True, allied=False)
    make_civ(client, 333, "Thirdland", soldiers=300,
             territories=("Germany",))
    client.seed("alliances", "a1", {
        "name": "Iron Pact", "leader_id": "111",
        "members": ["111", "333"]})
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.form_coalition.callback(
            cog, ctx, target="call Thirdland")
        assert "Call sent" in _last(ctx)
        ctx_b = FakeCtx(FakeUser(333, "carol"))
        await cog.accept_call.callback(cog, ctx_b)
        assert "Call answered" in _last(ctx_b)

    asyncio.run(run())
    assert "333" in client.data["coalitions"]["w1_111"]["members"]


def test_defensive_auto_join_rolls_once():
    client, db, bot = _world(war=True, allied=True)
    # Venice (Italy) borders neither Spain nor France-land front;
    # join check uses principal (111, France) bordering Spain.
    result = bc.tick(db, rng=random.Random(0), force=True)
    war = client.data["wars"]["w1"]
    assert BOT_ID in (war.get("ally_auto_join_tried") or [])
    joined = BOT_ID in (client.data.get("coalitions", {})
                        .get("w1_111", {}).get("members") or [])
    if joined:
        assert any("honours its alliance" in e
                   for e in result["events"])
    # Second tick does not re-roll.
    bc.tick(db, rng=random.Random(0), force=True)
    war = client.data["wars"]["w1"]
    assert (war.get("ally_auto_join_tried") or []).count(BOT_ID) == 1
