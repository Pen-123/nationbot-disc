"""Coalition (join your ally's war) + .warpreview animated viewer.

World: Alice(111, Testland) allied with Carol(333, Thirdland) via an
alliance doc; Alice at war with Bob(222, Other Empire); Dave(444,
Fourthland) allied with Bob (counter-coalition); Eve(555) unallied.
"""
import asyncio
import base64
import io

import discord
from PIL import Image, ImageDraw

from bot import coalition as coal
from bot import war_preview, war_score
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.military import MilitaryCommands
from bot.commands.war_depth import WarDepthCog
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeInteraction, \
    FakeMessage, FakeUser, button, make_civ


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


def _flag_b64(c1, c2):
    img = Image.new("RGB", (120, 80), c1)
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 40, 120, 80], fill=c2)
    draw.ellipse([45, 25, 75, 55], fill=(255, 255, 255))
    buf = io.BytesIO()
    img.save(buf, "PNG")
    return base64.b64encode(buf.getvalue()).decode()


def _world(war=True):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=9000, soldiers=500,
             territories=("France", "Germany"),
             map_color="#7b2ff7",
             flag_image_b64=_flag_b64((123, 47, 247), (30, 30, 60)),
             flag_format="png")
    make_civ(client, 222, "Other Empire", gold=9000, soldiers=500,
             territories=("Spain", "Portugal"),
             map_color="#d64541",
             flag_image_b64=_flag_b64((214, 69, 65), (255, 255, 255)),
             flag_format="png")
    make_civ(client, 333, "Thirdland", gold=9000, soldiers=500,
             territories=("Italy", "Andorra"), map_color="#00aa88",
             flag_image_b64=_flag_b64((0, 170, 136), (255, 210, 0)),
             flag_format="png")
    make_civ(client, 444, "Fourthland", gold=9000, soldiers=500,
             territories=("Greece", "Monaco"))
    make_civ(client, 555, "Eveland", gold=9000, soldiers=500,
             territories=("Norway",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222"), ("Portugal", "222"),
                            ("Italy", "333"), ("Andorra", "333"),
                            ("Greece", "444"), ("Monaco", "444"),
                            ("Norway", "555")]:
        client.seed("territories", province, {"owner_id": owner})
    client.seed("alliances", "a1", {
        "name": "Iron Pact", "leader_id": "111",
        "members": ["111", "333"]})
    client.seed("alliances", "a2", {
        "name": "Red Pact", "leader_id": "222",
        "members": ["222", "444"]})
    if war:
        client.seed("wars", "w1", {
            "attacker_id": "111", "defender_id": "222",
            "result": "ongoing", "war_type": "declared",
            "declared_at": "2026-12-20T00:00:00+00:00"})
    bot = FakeBot(db)
    members = {}

    async def _fetch(uid):
        return members.setdefault(int(uid), Member(uid))
    bot.fetch_user = _fetch
    bot._members = members
    return client, db, bot


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def _run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------- core

def test_buff_scale():
    assert coal.buff_for_side_size(1) == 0
    assert coal.buff_for_side_size(2) == 0.05
    assert coal.buff_for_side_size(3) == 0.10
    assert coal.buff_for_side_size(5) == 0.20
    assert coal.buff_for_side_size(9) == 0.20


def test_joinable_and_guards():
    client, db, bot = _world()
    # Carol (ally of Alice) can join Alice's war vs Bob.
    joinable = coal.joinable_wars(db, "333")
    assert len(joinable) == 1
    assert joinable[0]["ally_id"] == "111"
    assert joinable[0]["enemy_id"] == "222"
    # Dave can counter-join Bob's side.
    assert coal.joinable_wars(db, "444")[0]["ally_id"] == "222"
    # Eve has no allies; principals can't join their own war.
    assert coal.joinable_wars(db, "555") == []
    assert coal.joinable_wars(db, "111") == []
    # Enemy-is-ally guard: ally Carol with Bob too -> no joinable war.
    client.seed("alliances", "a3", {
        "name": "Both", "leader_id": "333", "members": ["333", "222"]})
    assert coal.joinable_wars(db, "333") == []


def test_coalition_flow_attack_score_counter_leave_peace(monkeypatch):
    client, db, bot = _world()
    diplo = DiplomacyCommands(bot)
    military = MilitaryCommands(bot)
    alice, bob, carol, dave = (Member(111, "alice"), Member(222, "bob"),
                               Member(333, "carol"), Member(444, "dave"))
    for m in (alice, bob, carol, dave):
        bot._members[m.id] = m

    async def scenario():
        # Status shows the joinable ally war with a button.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx)
        embed = ctx.sent[-1]["embed"]
        fields = " ".join(f.name + f.value for f in embed.fields)
        assert "Ally at war" in fields and "Other Empire" in fields
        assert ctx.sent[-1]["view"] is not None

        # Join via .coalition @ally -> confirm -> Join button.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="<@111>")
        view = ctx.sent[-1]["view"]
        assert "Join Coalition" in ctx.sent[-1]["embed"].title
        assert "+5% attack power" in \
            ctx.sent[-1]["embed"].description
        interaction = FakeInteraction(carol)
        await button(view, "Join the war").callback(interaction)
        assert "Coalition formed" in \
            interaction.original_edits[0]["content"]
        mine = coal.coalitions_for_user(db, "333")
        assert len(mine) == 1 and mine[0]["members"] == ["333"]
        # Enemy + ally notified (channel ping in ctx + DMs).
        assert any("<@222>" in (m.get("content") or "")
                   for m in ctx.sent)
        assert bob.dms and "Coalition" in bob.dms[-1]

        # Second join attempt: already in.
        ctx2 = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx2,
                                            target="<@111>")
        assert "already in it" in _last(ctx2) or \
            "can't join" in _last(ctx2)

        # Carol attacks Bob: allowed (co-belligerent), buff shown,
        # battle feeds the war score + battles_log.
        client.data["civilizations"]["333"]["military"]["soldiers"] = 5000
        monkeypatch.setattr(
            "bot.commands.military.random.uniform",
            lambda a, b: 1.2 if a == 0.8 else 1.0)
        ctx3 = FakeCtx(carol)
        await military.attack_civilization.callback(
            military, ctx3, target=bob, level=5)
        texts = " ".join(m.get("content") or "" for m in ctx3.sent)
        assert "COALITION COORDINATION" in texts and "+5%" in texts
        war = client.data["wars"]["w1"]
        points = war["war_score"]["points"]
        assert points.get("333", 0) > 0
        assert war["war_score"]["battles_log"][-1]["attacker_id"] \
            == "333"

        # No friendly fire on Alice (same side).
        military.cooldowns.clear()
        ctx4 = FakeCtx(carol)
        await military.attack_civilization.callback(
            military, ctx4, target=alice, level=5)
        assert "no friendly fire" in _last(ctx4)

        # Dave counter-joins Bob; then Dave can attack Carol.
        ctx5 = FakeCtx(dave)
        await diplo.form_coalition.callback(diplo, ctx5,
                                            target="Other Empire")
        view = ctx5.sent[-1]["view"]
        interaction = FakeInteraction(dave)
        await button(view, "Join the war").callback(interaction)
        assert "Coalition formed" in \
            interaction.original_edits[0]["content"]
        buff, _ = coal.coordination_buff(db, "444", "333")
        assert buff == 0.05
        ctx6 = FakeCtx(dave)
        await military.attack_civilization.callback(
            military, ctx6, target=carol, level=5)
        texts = " ".join(m.get("content") or "" for m in ctx6.sent)
        assert "COALITION COORDINATION" in texts

        # Coalition member can't end the whole war with .peace.
        ctx7 = FakeCtx(carol)
        await military.make_peace.callback(military, ctx7, target=bob)
        assert "separate peace is `.coalition leave`" in _last(ctx7)
        result = war_score.create_peace_offer(
            db, "333", "222", "white", 0)
        assert result["reason"] == "coalition_member"

        # Carol leaves: separate peace, -10 happiness, rejoin blocked.
        happiness_before = client.data["civilizations"]["333"][
            "population"]["happiness"]
        ctx8 = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx8,
                                            target="leave")
        view = ctx8.sent[-1]["view"]
        interaction = FakeInteraction(carol)
        await button(view, "Leave (separate peace)").callback(
            interaction)
        assert "Separate peace" in \
            interaction.original_edits[0]["content"]
        assert coal.coalitions_for_user(db, "333") == []
        assert client.data["civilizations"]["333"]["population"][
            "happiness"] == happiness_before - 10
        ctx9 = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx9,
                                            target="<@111>")
        view = ctx9.sent[-1].get("view")
        if view is not None:
            interaction = FakeInteraction(carol)
            await button(view, "Join the war").callback(interaction)
            assert "rejoin" in interaction.original_edits[0]["content"]
        else:
            assert "rejoin" in _last(ctx9) or "can't join" in _last(ctx9)

        # Principals make peace via .wars offer -> coalitions dissolve.
        offer = war_score.create_peace_offer(db, "111", "222",
                                             "white", 0)
        assert offer["status"] == "ok"
        accepted = war_score.accept_peace_offer(
            db, offer["offer_id"], "222")
        assert accepted["status"] == "accepted"
        assert client.data["wars"]["w1"]["result"] == "peace"
        assert coal.active_coalitions(db) == []
        assert coal.coalitions_for_user(db, "444") == []

    _run(scenario())


def test_coalition_guards_no_war_non_ally_ceasefire():
    client, db, bot = _world(war=False)
    diplo = DiplomacyCommands(bot)
    carol, eve = Member(333, "carol"), Member(555, "eve")

    async def scenario():
        # Ally not at war.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="<@111>")
        assert "isn't in a war" in _last(ctx)
        # Non-ally.
        ctx = FakeCtx(eve)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="<@111>")
        assert "isn't your ally" in _last(ctx)
        # Unknown name + old alliance-name form explains new meaning.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="Red Pact")
        assert "join an **ally's war**" in _last(ctx)
        # Own alliance name with no joinable war -> status.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="Iron Pact")
        assert ctx.sent[-1].get("embed") is not None
        # Leave when not in one.
        ctx = FakeCtx(carol)
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="leave")
        assert "not in a coalition" in _last(ctx)

    _run(scenario())

    # Ceasefire with the enemy blocks joining.
    client, db, bot = _world()
    client.seed("ceasefires", "cf1", {
        "civ_a": "333", "civ_b": "222",
        "expires_at": "2999-01-01T00:00:00+00:00"})
    diplo = DiplomacyCommands(bot)

    async def scenario2():
        ctx = FakeCtx(Member(333, "carol"))
        await diplo.form_coalition.callback(diplo, ctx,
                                            target="<@111>")
        assert "ceasefire" in _last(ctx)

    _run(scenario2())


def test_join_coalition_many_one_batch():
    # Tick pile-in path: many joins, one transaction. Later joins
    # in the batch see earlier ones (duplicate + opposite side
    # reject), and both sides' member lists land complete.
    client, db, bot = _world()
    results = coal.join_coalition_many(db, [
        ("333", "w1", "111"),
        ("444", "w1", "222"),
        ("333", "w1", "111"),   # duplicate in same batch
        ("333", "w1", "222"),   # opposite side in same batch
        ("555", "w1", "111"),
    ])
    assert [r["status"] for r in results] == [
        "ok", "ok", "error", "error", "ok"]
    assert results[2]["reason"] == "already_in"
    assert results[3]["reason"] == "already_in"
    sides = coal.war_sides(
        {"id": "w1", "attacker_id": "111", "defender_id": "222"},
        coal.active_coalitions(db, "w1"))
    assert sides["111"] == ["111", "333", "555"]
    assert sides["222"] == ["222", "444"]


def test_full_reset_wipes_coalitions():
    client, db, bot = _world()
    coal.join_coalition(db, "333", "w1", "111")
    assert coal.active_coalitions(db)
    assert db.full_reset()
    assert not client.data.get("coalitions")


# ------------------------------------------------------------- warpreview

def _preview_data(**overrides):
    data = {
        "war_id": "w1", "result": "ongoing",
        "war_name": "The First European War",
        "declared_at": "2026-12-20T00:00:00+00:00", "battles": 2,
        "battles_log": [
            {"attacker_id": "111", "defender_id": "222",
             "attacker_name": "Testland",
             "defender_name": "Other Empire", "outcome": "attacker"},
            {"attacker_id": "333", "defender_id": "222",
             "attacker_name": "Thirdland",
             "defender_name": "Other Empire", "outcome": "defender"},
        ],
        "sides": [
            {"points": 24,
             "principal": {"id": "111", "name": "Testland",
                           "color": "#7b2ff7",
                           "flag_image_b64": _flag_b64(
                               (123, 47, 247), (30, 30, 60)),
                           "soldiers": 4200,
                           "provinces": ["France", "Germany"]},
             "members": [{"id": "333", "name": "Thirdland",
                          "color": "#00aa88",
                          "flag_image_b64": _flag_b64(
                              (0, 170, 136), (255, 210, 0)),
                          "soldiers": 900, "provinces": ["Italy"]}]},
            {"points": 9,
             "principal": {"id": "222", "name": "Other Empire",
                           "color": "#d64541",
                           "flag_image_b64": _flag_b64(
                               (214, 69, 65), (255, 255, 255)),
                           "soldiers": 3100,
                           "provinces": ["Spain", "Portugal"]},
             "members": []},
        ],
    }
    data.update(overrides)
    return data


def test_warpreview_gif_valid_frames_size():
    gif = war_preview.render_war_preview_gif(_preview_data())
    assert gif[:6] in (b"GIF89a", b"GIF87a")
    assert len(gif) < 20 * 1024 * 1024  # Discord 25MB cap
    img = Image.open(io.BytesIO(gif))
    assert 640 <= img.height <= 810 and 560 <= img.width <= 720
    assert img.n_frames >= 200  # ~12s full war arc at 18fps
    # Frames actually change (animation, not a static image).
    img.seek(2)
    early = img.convert("RGB").tobytes()
    img.seek(img.n_frames - 1)
    late = img.convert("RGB").tobytes()
    assert early != late


def test_warpreview_fallbacks_no_flag_no_territory_no_log():
    data = _preview_data(battles_log=[], battles=0)
    for side in data["sides"]:
        side["principal"]["flag_image_b64"] = None
        side["principal"]["color"] = None
        side["principal"]["provinces"] = []
        side["members"] = []
    gif = war_preview.render_war_preview_gif(data)
    img = Image.open(io.BytesIO(gif))
    assert 640 <= img.height <= 810 and 560 <= img.width <= 720
    assert img.n_frames >= 200


def test_warpreview_command_picker_direct_and_cooldown():
    client, db, bot = _world()
    coal.join_coalition(db, "333", "w1", "111")
    war_score.record_battle(
        db, "333", "222", winner_id="333", attacker_losses=3,
        defender_losses=9, attacker_name="Thirdland",
        defender_name="Other Empire", battle_kind="Direct Attack")
    cog = WarDepthCog(bot)
    alice = Member(111, "alice")

    async def scenario():
        # Picker lists the war with a select.
        ctx = FakeCtx(alice)
        await cog.warpreview.callback(cog, ctx, query="all")
        embed = ctx.sent[-1]["embed"]
        assert "War Preview" in embed.title
        assert any("The First European War" in f.name and "Testland + Thirdland vs Other Empire" in f.name
                   for f in embed.fields)
        view = ctx.sent[-1]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        interaction = FakeInteraction(alice, data={"values": ["0"]})
        await select.callback(interaction)
        sent = ctx.sent[-1]
        assert sent.get("file") is not None
        assert "no predetermined winner" in sent["content"]
        assert "win chance" in sent["content"]
        assert "coalition" in sent["content"]
        # Immediate second view is served from cache instantly.
        ctx2 = FakeCtx(alice)
        await cog.warpreview.callback(cog, ctx2, query="w1")
        assert "Cached" in _last(ctx2)
        assert ctx2.sent[-1].get("file") is not None
        # Direct by nation name for a fresh user.
        ctx3 = FakeCtx(Member(555, "eve"))
        await cog.warpreview.callback(cog, ctx3, query="Testland")
        assert ctx3.sent[-1].get("file") is not None
        # Unknown war.
        ctx4 = FakeCtx(Member(444, "dave"))
        await cog.warpreview.callback(cog, ctx4, query="Atlantis")
        assert "No war found" in _last(ctx4)

    _run(scenario())


def test_warpreview_no_wars_picker_has_test_war():
    client, db, bot = _world(war=False)
    cog = WarDepthCog(bot)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        assert any("Test War" in f.name for f in embed.fields)
        assert any("No real wars yet" in f.name
                   for f in embed.fields)
        view = ctx.sent[-1]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        assert select.options[0].value == "demo"
        assert "Test War" in select.options[0].label
        # Refresh button present and usable by anyone.
        refresh = next(c for c in view.children
                       if getattr(c, "custom_id", None)
                       == "warpreview_refresh")
        other = FakeInteraction(
            Member(999, "mallory"),
            data={"custom_id": "warpreview_refresh"})
        assert await view.interaction_check(other) is True
        await refresh.callback(other)
        assert ctx.sent[-1]["message"].edits  # picker re-listed

    _run(scenario())


def test_warpreview_demo_loading_progress_and_refresh(monkeypatch):
    client, db, bot = _world(war=False)
    cog = WarDepthCog(bot)
    calls = {"renders": 0, "progress": 0}

    def fake_render(data, progress=None):
        calls["renders"] += 1
        assert data["war_id"] == "demo"
        if progress:
            progress(0, 216)
            progress(108, 216)
            progress(216, 216)
            calls["progress"] += 1
        return b"GIF89a-demo"

    monkeypatch.setattr(war_preview, "render_war_preview_gif",
                        fake_render)
    before = {k: dict(v) for k, v in client.data.items()}

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx, query="test")
        loading = ctx.sent[0]
        assert "Rendering" in loading["content"]
        assert "estimated ~" in loading["content"]
        sent = ctx.sent[-1]
        assert sent.get("file") is not None
        assert "Demo test war" in sent["content"]
        assert calls["renders"] == 1 and calls["progress"] == 1
        # Result view: Refresh bypasses cache (cooldown cleared
        # here to simulate waiting), All wars returns to picker.
        view = sent["view"]
        labels = [c.label for c in view.children]
        assert "Refresh" in labels and "All wars" in labels
        cog._warpreview_cooldowns.clear()
        refresh = next(c for c in view.children
                       if c.label == "Refresh")
        interaction = FakeInteraction(Member(111, "alice"))
        await refresh.callback(interaction)
        assert calls["renders"] == 2
        assert "Demo test war" in ctx.sent[-1]["content"]
        # Cached path is instant and does not re-render.
        ctx2 = FakeCtx(Member(222, "bob"))
        await cog.warpreview.callback(cog, ctx2, query="demo")
        assert calls["renders"] == 2
        assert "Cached" in _last(ctx2)

    _run(scenario())
    # Demo war wrote nothing to the database.
    assert {k: dict(v) for k, v in client.data.items()} == before


def test_wars_shows_coalition_for_member():
    client, db, bot = _world()
    coal.join_coalition(db, "333", "w1", "111")
    cog = WarDepthCog(bot)

    async def scenario():
        ctx = FakeCtx(Member(333, "carol"))
        await cog.wars.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        values = " ".join(f.value for f in embed.fields)
        assert "Coalition war: 2 vs 1" in values
        assert ".coalition leave" in values
        assert ".warpreview w1" in values

    _run(scenario())


# ---------------------------------------------------------------- war names

def test_war_name_pair_and_short_names():
    from bot.war_names import generate_war_name, short_name
    assert short_name("Concrete Republic") == "Concrete"
    assert short_name("Napoleonic France") == "French"
    assert short_name("British Empire") == "British"
    name, kind, _region = generate_war_name(
        "Concrete Republic", "Napoleonic France",
        attacker_id="1", defender_id="2",
        provinces=["Germany", "France"])
    assert name == "The Concrete-French War" and kind == "pair"


def test_war_name_coalition_regional_ordinal():
    from bot.war_names import generate_war_name
    prior = [{"attacker_id": "9", "defender_id": "8",
              "war_name_kind": "regional", "war_region": "Europe"}]
    name, kind, region = generate_war_name(
        "Concrete Republic", "Napoleonic France",
        attacker_id="1", defender_id="2", participant_count=3,
        provinces=["Germany", "Italy", "France", "Spain"],
        prior_wars=prior)
    assert name == "The Second European War"
    assert kind == "regional" and region == "Europe"


def test_war_name_repeat_pair_ordinal_and_long_names():
    from bot.war_names import generate_war_name
    prior = [{"attacker_id": "2", "defender_id": "1",
              "war_name_kind": "pair"}]
    name, _kind, _r = generate_war_name(
        "The Extremely Long Named Republic of Concrete",
        "Napoleonic France", attacker_id="1", defender_id="2",
        prior_wars=prior)
    assert name.startswith("The Second ") and name.endswith(" War")
    assert len(name) <= 64


def test_war_name_backfill_and_coalition_upgrade():
    client, db, bot = _world()
    # Old doc w1 has no war_name; backfill names it (coalition of
    # Thirdland makes it regional once joined).
    from bot import war_names
    wars = war_names.ensure_war_names(db)
    assert wars[0]["war_name"] == "The Testland-Other War"
    assert client.data["wars"]["w1"]["war_name"] == \
        "The Testland-Other War"
    result = coal.join_coalition(db, "333", "w1", "111")
    assert result["status"] == "ok"
    assert result["war_name"] == "The First European War"
    assert client.data["wars"]["w1"]["war_name"] == \
        "The First European War"


def test_warpreview_search_by_war_name_and_picker_label():
    client, db, bot = _world()
    coal.join_coalition(db, "333", "w1", "111")
    cog = WarDepthCog(bot)
    war, error = cog._resolve_war("First European War")
    assert error is None and war["id"] == "w1"
    label = cog._war_label(war)
    assert "The First European War" in label
    assert "Testland + Thirdland" in label


def test_declare_war_stores_name_and_warname_rename():
    client, db, bot = _world(war=False)
    war_id = db.declare_war("111", "222", "declared")
    doc = client.data["wars"][war_id]
    assert doc["war_name"] == "The Testland-Other War"
    cog = WarDepthCog(bot)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warname.callback(cog, ctx, name="The Great War")
        assert "The Great War" in _last(ctx)
        assert client.data["wars"][war_id]["war_name"] == \
            "The Great War"
        assert client.data["wars"][war_id]["war_name_auto"] is False

    _run(scenario())


def test_war_outcome_resolution():
    data = _preview_data()
    sides = data["sides"]
    parts = [[s["principal"]] + s["members"] for s in sides]
    soldiers = [5100, 3100]
    # Ongoing -> live, NO winner/projected finish; both sides
    # keep a win chance summing to 100.
    out = war_preview.war_outcome(data, sides, parts, soldiers)
    assert out["kind"] == "live" and out["winner"] is None
    assert out["projected"] is False and out["live"] is True
    assert out["leader"] == 0
    assert abs(sum(out["win_chances"]) - 100) < 0.11
    assert all(0 < c < 100 for c in out["win_chances"])
    # Finished attacker/defender/peace results.
    for result, kind, winner in [
            ("attacker", "victory", 0), ("defender", "victory", 1),
            ("peace", "peace", None), ("white_peace", "peace", None)]:
        out = war_preview.war_outcome(
            _preview_data(result=result), sides, parts, soldiers)
        assert out["kind"] == kind and out["winner"] == winner
        assert out["projected"] is False
    # Unknown finished result falls back to score leader.
    out = war_preview.war_outcome(
        _preview_data(result="ended"), sides, parts, soldiers)
    assert out["kind"] == "victory" and out["winner"] == 0
    # Tied score: stronger army leads the win chance, but the
    # war is still live with no winner.
    tied = _preview_data()
    tied["sides"][0]["points"] = tied["sides"][1]["points"] = 5
    out = war_preview.war_outcome(tied, tied["sides"], parts,
                                  [100, 900])
    assert out["winner"] is None and out["live"] is True
    assert out["leader"] == 1 and out["win_chances"][1] > 50


def test_warpreview_peace_ending_renders():
    gif = war_preview.render_war_preview_gif(_preview_data(
        result="peace", ended_at="2026-12-25T00:00:00+00:00"))
    img = Image.open(io.BytesIO(gif))
    assert img.n_frames >= 200 and len(gif) < 20 * 1024 * 1024  # Discord 25MB cap


def test_warpreview_side_colours_guaranteed_distinct():
    from bot.customize import color_distance
    from bot.war_preview import _participant_color
    italy = _participant_color({"color": "#2E7A5E"}, 0)
    egypt = _participant_color({"color": "#1F8A70"}, 1,
                               other=italy)
    hexes = ["#%02x%02x%02x" % c for c in (italy, egypt)]
    assert color_distance(*hexes) >= 40
    # Non-clashing colours are left alone (gold Egypt stays gold).
    gold = _participant_color({"color": "#D8C078"}, 1, other=italy)
    assert gold[0] > 180 and gold[1] > 140 and gold[2] < 120
