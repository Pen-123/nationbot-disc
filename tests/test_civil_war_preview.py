"""Civil wars in .warpreview/.wars + test civil war.

The mechanic (bot/civilization.py) already existed; these tests
cover the wars-collection mirror (bot/civil_war.py), picker/labels,
naming ordinals, coalition exclusion, and the demo civil war.
"""
import asyncio
import io

import discord
from PIL import Image

from bot import civil_war as cw_mod
from bot import coalition as coal
from bot import war_preview
from bot.civilization import CivilizationManager
from bot.commands.war_depth import WarDepthCog
from bot.database import Database
from conftest import FakeFirestoreClient
from test_coalition_warpreview import Member, _flag_b64, _last, _run
from test_integration_local import FakeBot, FakeCtx, FakeInteraction, \
    make_civ


def _world(civil=False):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland Republic", gold=9000,
             soldiers=2000,
             territories=("Germany", "Belgium", "Netherlands",
                          "Poland"),
             map_color="#7b2ff7",
             flag_image_b64=_flag_b64((123, 47, 247), (30, 30, 60)),
             flag_format="png")
    make_civ(client, 333, "Thirdland", gold=9000, soldiers=500,
             territories=("Italy",), map_color="#00aa88")
    for province, owner in [("Germany", "111"), ("Belgium", "111"),
                            ("Netherlands", "111"),
                            ("Poland", "111"), ("Italy", "333")]:
        client.seed("territories", province, {"owner_id": owner})
    client.seed("alliances", "a1", {
        "name": "Iron Pact", "leader_id": "111",
        "members": ["111", "333"]})
    bot = FakeBot(db)
    if civil:
        mgr = CivilizationManager(db)
        result = mgr.trigger_civil_war("111")
        assert result and result.get("civil_war")
    return client, db, bot


def _civil_wars(client):
    return [dict(v, id=k) for k, v in
            client.data.get("wars", {}).items()
            if cw_mod.is_civil_war(v)]


# ---------------------------------------------------------------- naming

def test_civil_war_naming_ordinal_and_rebels():
    assert cw_mod.civil_war_name("Concrete Republic") == \
        "The Concrete Civil War"
    assert cw_mod.civil_war_name("Concrete Republic", 1) == \
        "The Second Concrete Civil War"
    assert cw_mod.civil_war_name("France", 2) == \
        "The Third French Civil War"
    assert cw_mod.rebel_name("Concrete Republic") == \
        "Free Concrete Rebels"
    assert cw_mod.rebel_color("#7b2ff7") == "#c0392b"
    assert cw_mod.rebel_color("#c0392b") != "#c0392b"  # gov is red
    assert cw_mod.is_civil_war({"war_type": "civil"})
    assert cw_mod.is_civil_war({"defender_id": "rebels:111"})
    assert not cw_mod.is_civil_war(
        {"war_type": "declared", "defender_id": "222"})


# ---------------------------------------------------------------- mirror

def test_civil_war_mechanic_mirrors_into_wars():
    client, db, bot = _world(civil=True)
    mirrors = _civil_wars(client)
    assert len(mirrors) == 1
    war = mirrors[0]
    assert war["attacker_id"] == "111"
    assert war["defender_id"] == "rebels:111"
    assert war["result"] == "ongoing"
    assert war["war_name"] == "The Testland Civil War"
    assert war["civil"]["rebel_name"] == "Free Testland Rebels"
    initial_rebel = war["civil"]["initial_rebel_territories"]
    assert initial_rebel
    # civ doc carries the mirror id.
    civ = db.get_civilization("111")
    assert civ["civil_war"]["war_id"] == war["id"]

    mgr = CivilizationManager(db)
    result = mgr.fight_civil_war_battle("111")
    assert "error" not in result
    war = _civil_wars(client)[0]
    assert len(war["battles_log"]) == 1
    assert war["battles_log"][0]["outcome"] in ("attacker",
                                                "defender")

    ended = mgr.end_civil_war("111", victory=True)
    assert ended.get("ended")
    war = _civil_wars(client)[0]
    assert war["result"] == "attacker"
    assert war["ended_at"]
    # Initial split preserved for the full-arc replay.
    assert war["civil"]["initial_rebel_territories"] == initial_rebel

    # Second civil war gets the ordinal.
    mgr.trigger_civil_war("111")
    names = sorted(w["war_name"] for w in _civil_wars(client))
    assert names == ["The Second Testland Civil War",
                     "The Testland Civil War"]


def test_civil_mirror_backfill_for_active_war():
    client, db, bot = _world()
    civ = db.get_civilization("111")
    civ["civil_war"] = {
        "active": True, "started_at": "2026-12-20T00:00:00+00:00",
        "loyalist_territories": ["Germany", "Belgium"],
        "rebel_territories": ["Netherlands", "Poland"],
        "rebel_strength": 300, "player_wins": 2, "rebel_wins": 1}
    client.seed("civilizations", "111", civ)
    wars = war_preview.list_wars(db)
    civil = [w for w in wars if cw_mod.is_civil_war(w)]
    assert len(civil) == 1
    assert civil[0]["war_name"] == "The Testland Civil War"
    # Idempotent: listing again creates no second mirror.
    war_preview.list_wars(db)
    assert len(_civil_wars(client)) == 1


def test_coalition_excludes_civil_wars():
    client, db, bot = _world(civil=True)
    war = _civil_wars(client)[0]
    # Ally (333) is not offered the civil war to join.
    assert coal.joinable_wars(db, "333") == []
    result = coal.join_coalition(db, "333", war["id"], "111")
    assert result["status"] == "error"
    assert result["reason"] == "civil_war"


# ---------------------------------------------------------------- picker

def test_picker_zero_wars_has_test_civil_war(monkeypatch):
    client, db, bot = _world()
    cog = WarDepthCog(bot)
    seen = {}

    def fake_render(data, progress=None):
        seen["data"] = data
        return b"GIF89a-civil-demo"

    monkeypatch.setattr(war_preview, "render_war_preview_gif",
                        fake_render)
    before = {k: dict(v) for k, v in client.data.items()}

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        assert any("Test Civil War" in f.name
                   for f in embed.fields)
        view = ctx.sent[-1]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        values = [o.value for o in select.options]
        assert values[:2] == ["demo", "demo-civil"]
        assert "Test Civil War" in select.options[1].label
        # Pick the test civil war from the menu.
        interaction = FakeInteraction(
            Member(111, "alice"), data={"values": ["demo-civil"]})
        await select.callback(interaction)
        sent = ctx.sent[-1]
        assert sent.get("file") is not None
        assert "Demo test civil war" in sent["content"]
        assert seen["data"]["civil"] is True
        assert seen["data"]["war_name"] == "The Concrete Civil War"
        # Direct query forms (cached now, no cooldown burn).
        for query in ("civiltest", "test civil"):
            ctx2 = FakeCtx(Member(333, "carol"))
            await cog.warpreview.callback(cog, ctx2, query=query)
            assert ctx2.sent[-1].get("file") is not None
            assert "Cached" in _last(ctx2)

    _run(scenario())
    assert {k: dict(v) for k, v in client.data.items()} == before


def test_civil_war_in_picker_resolve_and_wars(monkeypatch):
    client, db, bot = _world(civil=True)
    cog = WarDepthCog(bot)
    seen = {}

    def fake_render(data, progress=None):
        seen["data"] = data
        return b"GIF89a-civil"

    monkeypatch.setattr(war_preview, "render_war_preview_gif",
                        fake_render)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx, query="all")
        embed = ctx.sent[-1]["embed"]
        assert any("🏴" in f.name and "Civil War" in f.name
                   and "Free Testland Rebels" in f.name
                   for f in embed.fields)
        view = ctx.sent[-1]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        civil_option = next(
            o for o in select.options if "Civil War" in o.label
            and not o.label.startswith("🧪"))
        assert "Civil War" in (civil_option.description or "")
        # Resolve by nation name and by rebel name.
        for query in ("Testland Republic", "Free Testland Rebels",
                      "The Testland Civil War"):
            cog._warpreview_cache.clear()
            cog._warpreview_cooldowns.clear()
            ctx2 = FakeCtx(Member(333, "carol"))
            await cog.warpreview.callback(cog, ctx2, query=query)
            assert ctx2.sent[-1].get("file") is not None, query
            assert seen["data"]["civil"] is True
            assert seen["data"]["sides"][1]["principal"]["name"] == \
                "Free Testland Rebels"
        # .wars shows the civil war, no peace buttons for rebels.
        ctx3 = FakeCtx(Member(111, "alice"))
        await cog.wars.callback(cog, ctx3)
        embed = ctx3.sent[-1]["embed"]
        assert any("🏴" in f.name and "Civil War" in f.name
                   and ".reclaim" in f.value
                   for f in embed.fields)
        labels = [getattr(c, "label", None)
                  for c in ctx3.sent[-1]["view"].children]
        assert "Offer Peace" not in labels

    _run(scenario())


# ---------------------------------------------------------------- render

def test_demo_civil_war_renders_full_arc():
    data = war_preview.demo_civil_war_data()
    assert data["civil"] is True
    gov, rebels = data["sides"]
    assert gov["principal"]["provinces"] == \
        ["Germany", "Belgium", "Denmark"]
    assert rebels["principal"]["provinces"] == \
        ["Poland", "Czechia", "Netherlands"]
    assert rebels["principal"]["name"] == "Free Concrete Rebels"
    gif = war_preview.render_war_preview_gif(data)
    img = Image.open(io.BytesIO(gif))
    assert img.n_frames >= war_preview.FRAMES - 4  # GIF merges identical holds
    assert len(gif) < 20 * 1024 * 1024  # Discord 25MB cap
    # Rebel-win variant resolves to the rebels.
    rebel_win = dict(data, result="defender")
    outcome = war_preview.war_outcome(
        rebel_win, rebel_win["sides"],
        [[s["principal"]] for s in rebel_win["sides"]],
        [68500, 6400])
    assert outcome["kind"] == "victory"
    assert outcome["winner"] == 1
    assert outcome["projected"] is False
    assert outcome["win_chances"] == [0.0, 100.0]
