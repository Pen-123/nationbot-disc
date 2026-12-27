"""Multiple bilateral alliances (HOI4-style): ally two bots + a
player at once, auto-named pacts, break one keeps the others,
coalition call works per ally, group alliance leave."""
import asyncio

import bot.commands.diplomacy as diplo
from bot import bot_countries as bc
from bot import coalition as coal
from bot.commands.diplomacy import DiplomacyCommands
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

VENICE = bc.bot_id("Republic of Venice")
GENOA = bc.bot_id("Republic of Genoa")


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", soldiers=600,
             territories=("France",))
    make_civ(client, 222, "Other Empire", soldiers=200,
             territories=("Spain",))
    make_civ(client, 999, "Enemyland", soldiers=300,
             territories=("Germany",))
    for bid, name, terr in ((VENICE, "Republic of Venice", "Italy"),
                            (GENOA, "Republic of Genoa", "Corsica")):
        make_civ(client, bid, name, soldiers=400, territories=(terr,),
                 is_bot=True, bot_tier="easy",
                 identity_version=bc.IDENTITY_VERSION,
                 balance_version=2, flag_version=bc.FLAG_VERSION)
        client.seed("territories", terr, {"owner_id": bid})
    for province, owner in [("France", "111"), ("Spain", "222"),
                            ("Germany", "999")]:
        client.seed("territories", province, {"owner_id": owner})
    client.seed("wars", "w1", {
        "attacker_id": "999", "defender_id": "111",
        "result": "ongoing", "war_type": "standard",
        "war_name": "The Test War"})
    return client, db, FakeBot(db)


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def test_ally_two_bots_and_player_then_break_one(monkeypatch):
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        # Bot 1: no pact name -> auto-named.
        await cog.propose_alliance.callback(
            cog, ctx, "Republic", alliance_name="of Venice")
        assert "accepted" in _last(ctx)
        # Bot 2: second simultaneous alliance (the old guard
        # blocked exactly this).
        await cog.propose_alliance.callback(
            cog, ctx, "Republic of Genoa", alliance_name="Sea Pact")
        assert "accepted" in _last(ctx)
        # Player: third alliance via proposal + accept.
        await cog.propose_alliance.callback(
            cog, ctx, FakeUser(222, "bob"), alliance_name="Land Pact")
        ctx_b = FakeCtx(FakeUser(222, "bob"))
        await cog.accept_alliance.callback(cog, ctx_b)
        assert "Alliance Formed" in _last(ctx_b)

        alliances = db.find_alliances_for_user("111")
        assert len(alliances) == 3
        names = {a["name"] for a in alliances}
        assert "Testland-Republic of Venice Pact" in names
        assert coal.ally_ids(db, "111") == {VENICE, GENOA, "222"}

        # .allies lists every pact.
        await cog.list_allies.callback(cog, ctx)
        desc = ctx.sent[-1]["embed"].description
        for name in names:
            assert name in desc

        # Coalition call works per ally (both bots join).
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Venice")
        assert "Call answered" in _last(ctx)
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Genoa")
        assert "Call answered" in _last(ctx)
        members = client.data["coalitions"]["w1_111"]["members"]
        assert VENICE in members and GENOA in members

        # Bare .break with several pacts asks which one.
        await cog.break_alliance.callback(cog, ctx)
        assert "several alliances" in _last(ctx)
        # Break Venice only; Genoa + player pacts survive.
        await cog.break_alliance.callback(
            cog, ctx, target="Republic of Venice")
        assert "dissolved" in ctx.sent[-2]["embed"].description
        assert coal.ally_ids(db, "111") == {GENOA, "222"}
        # Betrayal memory recorded on Venice only.
        venice = client.data["civilizations"][VENICE]
        assert "111" in (venice.get("betrayals") or {})
        genoa = client.data["civilizations"][GENOA]
        assert "111" not in (genoa.get("betrayals") or {})

    asyncio.run(run())


def test_group_alliance_leavealliance_keeps_pacts(monkeypatch):
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)
    client.seed("alliances", "g1", {
        "name": "Grand Bloc", "leader_id": "222",
        "members": ["111", "222", "999"]})
    client.seed("alliances", "p1", {
        "name": "Sea Pact", "leader_id": "111",
        "members": ["111", GENOA]})

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        # Group members are allies alongside bilateral pacts.
        assert coal.ally_ids(db, "111") == {"222", "999", GENOA}
        # .break a group-only ally points at .leavealliance.
        await cog.break_alliance.callback(cog, ctx, target="Other Empire")
        assert "leavealliance" in _last(ctx)
        # Leave the group; bilateral pact untouched.
        await cog.leave_alliance_cmd.callback(cog, ctx, name="Grand")
        assert "Grand Bloc" in ctx.sent[-2]["embed"].description
        assert coal.ally_ids(db, "111") == {GENOA}
        assert client.data["alliances"]["g1"]["members"] == ["222", "999"]

    asyncio.run(run())
