"""Pacts (HOI4 factions): create/invite bot+player/join/leave/kick,
one-per-nation, ally graph + coalition call, map pact mode,
unanimous union conversion."""
import asyncio

import bot.commands.diplomacy as diplo
from bot import bot_countries as bc
from bot import coalition as coal
from bot import pacts
from bot.commands.diplomacy import DiplomacyCommands
from bot.database import Database
from bot.map_render import normalize_map_mode, render_map_png
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

VENICE = bc.bot_id("Republic of Venice")


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", soldiers=600, gold=5000,
             territories=("France", "Belgium"))
    make_civ(client, 222, "Other Empire", soldiers=200, gold=3000,
             territories=("Spain",))
    make_civ(client, 999, "Enemyland", soldiers=300,
             territories=("Germany",))
    make_civ(client, VENICE, "Republic of Venice", soldiers=400,
             territories=("Italy",), is_bot=True, bot_tier="easy",
             identity_version=bc.IDENTITY_VERSION,
             balance_version=2, flag_version=bc.FLAG_VERSION)
    for province, owner in [("France", "111"), ("Belgium", "111"),
                            ("Spain", "222"), ("Germany", "999"),
                            ("Italy", VENICE)]:
        client.seed("territories", province, {"owner_id": owner})
    client.seed("wars", "w1", {
        "attacker_id": "999", "defender_id": "111",
        "result": "ongoing", "war_type": "standard",
        "war_name": "The Test War"})
    return client, db, FakeBot(db)


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def test_pact_lifecycle_and_coalition_call(monkeypatch):
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(cog, ctx, "create", arg="Iron Bloc")
        assert "founded" in _last(ctx)
        # One pact per nation.
        await cog.pact_cmd.callback(cog, ctx, "create", arg="Second")
        assert "already in" in _last(ctx)
        # Invite bot: rolls accept.
        await cog.pact_cmd.callback(
            cog, ctx, "invite", arg="Republic of Venice")
        assert "joined" in _last(ctx)
        # Invite player: proposal, they join.
        await cog.pact_cmd.callback(cog, ctx, "invite", arg="Other Empire")
        ctx_b = FakeCtx(FakeUser(222, "bob"))
        await cog.pact_cmd.callback(cog, ctx_b, "join")
        assert "welcomes" in _last(ctx_b)
        pact = pacts.pact_for(db, "111")
        assert set(pact["members"]) == {"111", "222", VENICE}
        # Members are allies; coalition call works on pact-mate bot.
        assert coal.ally_ids(db, "111") == {"222", VENICE}
        await cog.form_coalition.callback(
            cog, ctx, target="call Republic of Venice")
        assert "Call answered" in _last(ctx)
        # Info: combined stats.
        await cog.pact_cmd.callback(cog, ctx, "info")
        embed = ctx.sent[-1]["embed"]
        assert "Iron Bloc" in embed.title
        assert "Combined" in embed.fields[0].name
        # Colour set by leader.
        await cog.pact_cmd.callback(cog, ctx, "color", arg="crimson")
        assert pacts.pact_for(db, "111")["color"] == "#c92a2a"
        # Kick player, then leader leaves -> leadership passes.
        await cog.pact_cmd.callback(cog, ctx, "kick", arg="Other Empire")
        assert "kicked" in _last(ctx)
        await cog.pact_cmd.callback(cog, ctx, "invite", arg="Other Empire")
        await cog.pact_cmd.callback(cog, ctx_b, "join")
        await cog.pact_cmd.callback(cog, ctx, "leave")
        assert "leadership passes" in _last(ctx)
        pact = pacts.pact_for(db, VENICE)
        assert pact is None or pact["leader_id"] == VENICE

    asyncio.run(run())


def test_pact_union_unanimous(monkeypatch):
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(cog, ctx, "create", arg="Iron Bloc")
        await cog.pact_cmd.callback(
            cog, ctx, "invite", arg="Republic of Venice")
        await cog.pact_cmd.callback(cog, ctx, "invite", arg="Other Empire")
        ctx_b = FakeCtx(FakeUser(222, "bob"))
        await cog.pact_cmd.callback(cog, ctx_b, "join")
        await cog.pact_cmd.callback(cog, ctx, "color", arg="#123456")
        # 2026-12-28 sweep: bots can't unite (union would pool
        # the bot doc and desync the tick). Kick it first.
        await cog.pact_cmd.callback(cog, ctx, "union")
        assert "bots can't unite" in _last(ctx)
        await cog.pact_cmd.callback(
            cog, ctx, "kick", arg="Republic of Venice")
        # Leader proposes; player pending.
        await cog.pact_cmd.callback(cog, ctx, "union")
        assert "union vote open" in _last(ctx)
        # Player declines -> stays a pact.
        await cog.pact_cmd.callback(cog, ctx_b, "uniondecline")
        assert "stays a pact" in _last(ctx_b)
        assert pacts.pact_for(db, "111") is not None
        # Again, player accepts -> union, pact dissolved.
        await cog.pact_cmd.callback(cog, ctx, "union")
        await cog.pact_cmd.callback(cog, ctx_b, "unionaccept")
        assert "now a UNION" in _last(ctx_b)
        assert pacts.pact_for(db, "111") is None
        for uid in ("111", "222"):
            civ = client.data["civilizations"][uid]
            assert civ["name"] == "Iron Bloc"
            assert civ["map_color"] == "#123456"
            assert set(civ["union"]["members"]) == {"111", "222"}
        # Bot doc untouched by the union.
        assert client.data["civilizations"][VENICE]["name"] != "Iron Bloc"
        # Provinces stay with owners.
        assert client.data["territories"]["Spain"]["owner_id"] == "222"
        # Pooled gold: 5000+3000 on every member doc.
        golds = {client.data["civilizations"][u]["resources"]["gold"]
                 for u in ("111", "222")}
        assert len(golds) == 1 and golds.pop() >= 8000

    asyncio.run(run())


def test_map_pact_mode_render():
    assert normalize_map_mode("pact") == "pact"
    assert normalize_map_mode("faction") == "pact"
    ownership = {
        "111": {"name": "Testland", "provinces": ["France", "Belgium"],
                "color": "#2244aa",
                "pact": {"name": "Iron Bloc", "color": "#dc143c",
                         "flag_image_b64": None}},
        "222": {"name": "Other Empire", "provinces": ["Spain"],
                "color": "#22aa44",
                "pact": {"name": "Iron Bloc", "color": "#dc143c",
                         "flag_image_b64": None}},
        "999": {"name": "Enemyland", "provinces": ["Germany"],
                "color": "#aaaa22", "pact": None},
    }
    for mode in ("colors", "flags", "pact"):
        png = render_map_png(ownership, highlight_id="111", mode=mode)
        assert png[:8] == b"\x89PNG\r\n\x1a\n" and len(png) > 5000


def test_warpreview_every_participant_distinct_color():
    from bot.customize import color_distance
    from bot.war_preview import assign_participant_colors
    # Six nations, all near-identical greens (worst case).
    participants = [
        [{"id": str(i), "name": f"N{i}", "color": "#2a7a3a"}
         for i in range(3)],
        [{"id": str(i), "name": f"N{i}", "color": "#1f8a4a"}
         for i in range(3, 6)],
    ]
    assign_participant_colors(participants)
    hexes = ["#%02x%02x%02x" % p["_render_color"]
              for side in participants for p in side]
    assert len(set(hexes)) == 6
    for i, a in enumerate(hexes):
        for b in hexes[i + 1:]:
            assert color_distance(a, b) >= 45, (a, b)


def test_warpreview_estimate_floor_one_minute():
    from bot.commands.war_depth import WarDepthCog
    cog = WarDepthCog.__new__(WarDepthCog)
    cog._warpreview_render_times = []
    assert cog._estimate_render_seconds() == 60
    cog._warpreview_render_times = [9, 11, 10]
    assert cog._estimate_render_seconds() == 60
    cog._warpreview_render_times = [90, 100]
    assert cog._estimate_render_seconds() == 95


def _bot_civ(name, gold=0, soldiers=0, territories=(), **kw):
    civ = {"user_id": bc.bot_id(name), "name": name, "is_bot": True,
           "resources": {"gold": gold},
           "military": {"soldiers": soldiers},
           "owned_territories": list(territories)}
    civ.update(kw)
    return civ


def test_historic_pacts_seed_and_puppets_follow():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    civs = [_bot_civ(n) for n in
            ("Soviet Union", "Ukraine", "Belarus", "British Empire",
             "Napoleonic France", "Canada", "Netherlands", "Belgium",
             "Kingdom of Italy", "German Empire", "Austrian Empire",
             "Ottoman Empire", "Bulgaria", "India")]
    by_name = {c["name"]: c for c in civs}
    by_name["Ukraine"]["puppet_of"] = bc.bot_id("Soviet Union")
    by_name["India"]["puppet_of"] = bc.bot_id("British Empire")
    player = {"user_id": "111", "name": "Testland",
              "resources": {"gold": 0}, "military": {"soldiers": 0},
              "owned_territories": []}
    civs.append(player)
    events = []
    created = pacts.ensure_historic_pacts(db, civs, events=events)
    assert set(created) == {"Warsaw Pact", "NATO", "Central Powers"}
    warsaw = pacts.pact_by_name(db, "Warsaw Pact")
    assert warsaw["leader_id"] == bc.bot_id("Soviet Union")
    assert bc.bot_id("Ukraine") in warsaw["members"]
    nato = pacts.pact_by_name(db, "NATO")
    assert bc.bot_id("Canada") in nato["members"]
    # Puppet follows overlord in.
    assert bc.bot_id("India") in nato["members"]
    central = pacts.pact_by_name(db, "Central Powers")
    assert bc.bot_id("Bulgaria") in central["members"]
    # Player never forced; idempotent second pass.
    assert pacts.pact_for(db, "111") is None
    assert pacts.ensure_historic_pacts(db, civs, events=[]) == []
    assert len(pacts.all_pacts(db)) == 3


def test_historic_pact_application_thresholds():
    members = [_bot_civ("Soviet Union"), _bot_civ("Ukraine")]
    weak = {"user_id": "111", "owned_territories": ["A"] * 3,
            "military": {"soldiers": 100}, "resources": {"gold": 1000}}
    ok, reason = pacts.application_decision(weak, members)
    assert not ok and "1,200" in reason
    strong = {"user_id": "111", "owned_territories": ["A"] * 8,
              "military": {"soldiers": 2000},
              "resources": {"gold": 20000}}
    assert pacts.strength_score(strong) == 1200
    ok, _ = pacts.application_decision(strong, members)
    assert ok
    # At war with a member -> no.
    ok, reason = pacts.application_decision(
        strong, members,
        war_pairs=[frozenset(("111", bc.bot_id("Ukraine")))])
    assert not ok and "war" in reason
    # Hostile bot majority -> no.
    for m in members:
        m["relations"] = {"111": -20}
    ok, reason = pacts.application_decision(strong, members)
    assert not ok and "voted no" in reason


def test_strong_player_gets_pact_invite_offer():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    civs = [_bot_civ(n) for n in
            ("Soviet Union", "British Empire", "Napoleonic France",
             "German Empire", "Austrian Empire", "Ottoman Empire")]
    rich = {"user_id": "111", "name": "Richland",
            "owned_territories": ["A"] * 10,
            "military": {"soldiers": 5000},
            "resources": {"gold": 100000}}
    assert pacts.strength_score(rich) >= pacts.INVITE_SCORE
    civs.append(rich)
    events, touched = [], []
    pacts.ensure_historic_pacts(db, civs, events=events,
                                touch=touched.append)
    invites = pacts.pending_invites_for(db, "111")
    assert len(invites) == 1
    assert any("invites" in e for e in events)
    assert rich.get("pact_invite_cooldown_until")
    # Cooldown: no second offer next tick.
    pacts.delete_invite(db, invites[0]["id"])
    events2 = []
    pacts.ensure_historic_pacts(db, civs, events=events2,
                                touch=touched.append)
    assert pacts.pending_invites_for(db, "111") == []
