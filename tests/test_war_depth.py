"""War depth: battle report renderer, war score, peace-offer buttons.

Fakes follow tests/test_integration_local.py: real cog + real button
callbacks, fake ctx/interaction, fake Firestore from conftest.
"""
import asyncio
import io

import discord
import pytest
from PIL import Image

from bot import war_score
from bot.battle_report import (
    HEIGHT, WIDTH, battle_report_file, render_battle_report_png)
from bot.commands.war_depth import WarDepthCog

# ---------------------------------------------------------------- fakes


class FakeUser:
    def __init__(self, uid, name=None):
        self.id = int(uid)
        self.name = name or f"user{uid}"
        self.display_name = self.name
        self.bot = False
        self.mention = f"<@{uid}>"


class FakeMessage:
    def __init__(self, channel=None):
        self.channel = channel
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeChannel:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage(self)
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeCtx:
    def __init__(self, author):
        self.author = author
        self.channel = FakeChannel()
        self.guild = object()
        self.interaction = None
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage(self.channel)
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeResponse:
    def __init__(self):
        self.messages = []
        self.edits = []
        self.deferred = False

    async def send_message(self, content=None, **kwargs):
        self.messages.append({"content": content, **kwargs})

    async def edit_message(self, **kwargs):
        self.edits.append(kwargs)

    async def defer(self, **kwargs):
        self.deferred = True

    def is_done(self):
        return bool(self.messages or self.edits or self.deferred)


class FakeInteraction:
    def __init__(self, user, channel=None):
        self.user = user
        self.channel = channel or FakeChannel()
        self.data = {}
        self.response = FakeResponse()
        self.original_edits = []

    async def edit_original_response(self, **kwargs):
        self.original_edits.append(kwargs)
        return FakeMessage(self.channel)


class FakeBot:
    def __init__(self, db):
        self.db = db
        self._cogs = {}

    def get_cog(self, name):
        return self._cogs.get(name)


def make_civ(fake_client, uid, name, gold=5000, happiness=80):
    fake_client.seed("civilizations", str(uid), {
        "name": name, "ideology": "democracy",
        "resources": {"gold": gold, "food": 1000, "wood": 1000,
                      "stone": 1000},
        "population": {"citizens": 1000, "employed": 500,
                       "happiness": happiness, "hunger": 10},
        "military": {"soldiers": 100, "spies": 5, "tech_level": 2},
        "territory": {"land_size": 600_000},
        "owned_territories": [], "bonuses": {}, "hyper_items": [],
        "union": None, "victory_achieved": False,
    })


@pytest.fixture
def world(db, fake_client):
    make_civ(fake_client, 111, "Testland", gold=5000)
    make_civ(fake_client, 222, "Other Empire", gold=3000)
    fake_client.seed("wars", "war1", {
        "attacker_id": "111", "defender_id": "222",
        "war_type": "declared", "declared_at": "2026-12-20T00:00:00+00:00",
        "ended_at": None, "result": "ongoing",
    })
    return FakeBot(db)


def run(coro):
    return asyncio.run(coro)


def gold_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]["gold"]


def button(view, label):
    return next(c for c in view.children
                if isinstance(c, discord.ui.Button) and c.label == label)


# ------------------------------------------------------------- renderer

def test_battle_report_png_valid_and_deterministic():
    kwargs = dict(attacker_name="Testland", defender_name="Other Empire",
                  attacker_forces=120, defender_forces=90,
                  attacker_losses=6, defender_losses=18,
                  outcome="attacker", territory="Spain",
                  war_score_delta={"attacker": 11, "defender": 1},
                  spoils={"gold": 450, "food": 100},
                  battle_kind="Direct Attack", level=7)
    png = render_battle_report_png(**kwargs)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert Image.open(io.BytesIO(png)).size == (WIDTH, HEIGHT)
    assert render_battle_report_png(**kwargs) == png  # deterministic
    assert len(png) < 500_000  # reasonable Discord upload size


def test_battle_report_long_names_and_missing_data():
    png = render_battle_report_png(
        attacker_name="The Extremely Long-Named Empire of " * 6,
        defender_name=None, outcome="nonsense",
        attacker_losses="lots", war_score_delta=(3,))
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert Image.open(io.BytesIO(png)).size == (WIDTH, HEIGHT)
    empty = render_battle_report_png()
    assert empty[:8] == b"\x89PNG\r\n\x1a\n"


def test_battle_report_file_helper():
    file = battle_report_file(attacker_name="A", defender_name="B",
                              outcome="draw")
    assert isinstance(file, discord.File)
    assert file.filename == "battle_report.png"


def test_battle_report_attack_hook_kwargs_with_tactic():
    # Regression: .attack victory/defeat hooks pass tactic= (and now
    # province_captured/war_name) through battle_report_file; the
    # renderer used to reject tactic and the image silently vanished.
    kwargs = dict(attacker_name="Concrete Republic",
                  defender_name="Kingdom of Prussia",
                  attacker_forces=2400, defender_forces=1800,
                  attacker_losses=310, defender_losses=640,
                  outcome="attacker", territory="12,400 km²",
                  war_score_delta={"attacker": 21, "defender": 3},
                  spoils={"gold": 1250, "food": 300},
                  battle_kind="Direct Attack", level=5, tactic="flank",
                  province_captured="Brandenburg",
                  war_name="The Concrete-Prussian War")
    png = render_battle_report_png(**kwargs)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert Image.open(io.BytesIO(png)).size == (WIDTH, HEIGHT)
    file = battle_report_file(**kwargs)
    assert isinstance(file, discord.File)
    # Defeat-hook shape (no spoils/territory) and tactic=None also render.
    defeat = dict(kwargs, outcome="defender", spoils=None, territory=None,
                  province_captured=None, tactic=None)
    assert render_battle_report_png(**defeat)[:8] == b"\x89PNG\r\n\x1a\n"


# ------------------------------------------------------------ war score

def test_battle_points_and_tribute_bounds():
    assert war_score.battle_points(True, 0) == 8
    assert war_score.battle_points(False, 14) == 2       # 14//5
    assert war_score.battle_points(True, 999, 1) == 8 + 6 + 15  # capped
    assert war_score.battle_points(False, 0) == 0
    # Suggested tribute: lead-driven, clamped to bounds + gold fraction.
    assert war_score.suggested_tribute(0, 100_000) == 100
    assert war_score.suggested_tribute(40, 100_000) == 1100
    assert war_score.suggested_tribute(10_000, 100_000) == 2500
    assert war_score.suggested_tribute(40, 1000) == 250   # 25% of gold
    assert war_score.suggested_tribute(40, 0) == 1100     # min floor path
    assert war_score.max_tribute(100_000) == 2500
    assert war_score.max_tribute(400) == 100
    assert war_score.max_tribute(10) == war_score.TRIBUTE_MIN


def test_record_battle_accumulates_on_war_doc(db, fake_client, world):
    result = war_score.record_battle(
        db, "111", "222", winner_id="111",
        attacker_forces=120, defender_forces=90,
        attacker_losses=6, defender_losses=18,
        attacker_name="Testland", defender_name="Other Empire",
        territory="Spain", territories_taken=1, level=7)
    # attacker: 8 win + 3 (18 losses) + 15 territory = 26; defender: 1
    assert result["delta"] == {"111": 26, "222": 1}
    assert result["points"] == {"111": 26, "222": 1}

    result = war_score.record_battle(
        db, "222", "111", winner_id="111",
        attacker_losses=10, defender_losses=4)
    # 111 (defender here) wins: 8 + 2 (10 enemy losses); 222: 0
    assert result["points"] == {"111": 36, "222": 1}
    war = fake_client.data["wars"]["war1"]
    assert war["war_score"]["battles"] == 2
    assert war["war_score"]["territories_taken"] == {"111": 1}
    assert war["war_score"]["losses_inflicted"] == {"111": 28, "222": 10}
    assert war_score.latest_battle(db, "222")["outcome"] == "defender"

    # No ongoing war -> safe no-op for hooks.
    assert war_score.record_battle(db, "111", "999", winner_id="111") is None


def test_score_estimate_from_territory_history(db, fake_client, world):
    fake_client.seed("territory_history", "h1", {
        "user_id": "111", "territory_name": "Spain",
        "action": "conquered", "claimed_at": "2026-12-21T00:00:00+00:00"})
    fake_client.seed("territory_history", "h2", {
        "user_id": "222", "territory_name": "Spain",
        "action": "lost", "claimed_at": "2026-12-21T00:00:00+00:00"})
    fake_client.seed("territory_history", "h3", {  # before declaration
        "user_id": "111", "territory_name": "Italy",
        "action": "conquered", "claimed_at": "2026-12-01T00:00:00+00:00"})
    war = dict(fake_client.data["wars"]["war1"], id="war1")
    score = war_score.war_score_for(db, war)
    assert score["estimated"] is True
    assert score["points"] == {"111": 15, "222": 0}
    assert war_score.score_lead(score, "111", "222") == 15


# ---------------------------------------------------------- peace offers

def test_tribute_offer_accept_moves_gold_once_and_ends_war(
        db, fake_client, world):
    created = war_score.create_peace_offer(db, "111", "222", "tribute", 500)
    assert created["status"] == "ok"
    offer = fake_client.data["peace_offers"][created["offer_id"]]
    assert offer["status"] == "pending"
    assert offer["terms"]["gold"] == 500  # diplomacy-compatible shape

    # Duplicate pending offer in same direction is refused.
    dup = war_score.create_peace_offer(db, "111", "222", "white", 0)
    assert dup["reason"] == "duplicate"

    result = war_score.accept_peace_offer(db, created["offer_id"], "222")
    assert result["status"] == "accepted"
    assert gold_of(fake_client, 222) == 2500
    assert gold_of(fake_client, 111) == 5500
    assert fake_client.data["wars"]["war1"]["result"] == "peace"
    assert fake_client.data["civilizations"]["111"]["population"][
        "happiness"] == 95

    # Double-accept: rejected, gold does not move again.
    again = war_score.accept_peace_offer(db, created["offer_id"], "222")
    assert again["reason"] == "already_decided"
    assert gold_of(fake_client, 222) == 2500
    assert gold_of(fake_client, 111) == 5500


def test_offer_bounds_and_goodwill_direction(db, fake_client, world):
    assert war_score.create_peace_offer(
        db, "111", "222", "tribute", 10)["reason"] == "amount_out_of_bounds"
    assert war_score.create_peace_offer(
        db, "111", "222", "tribute", 99999)["reason"] == \
        "amount_out_of_bounds"
    # 25% of 222's 3000 gold = 750 max demand.
    too_much = war_score.create_peace_offer(db, "111", "222", "tribute", 800)
    assert too_much["reason"] == "amount_too_large"
    assert too_much["max"] == 750

    created = war_score.create_peace_offer(db, "111", "222", "offer", 300)
    assert created["status"] == "ok"
    # Offerer-pays keeps terms.gold 0 so legacy accept paths can't flip it.
    assert fake_client.data["peace_offers"][created["offer_id"]][
        "terms"]["gold"] == 0
    result = war_score.accept_peace_offer(db, created["offer_id"], "222")
    assert result["status"] == "accepted"
    assert gold_of(fake_client, 111) == 4700
    assert gold_of(fake_client, 222) == 3300


def test_decline_and_non_recipient_blocked(db, fake_client, world):
    created = war_score.create_peace_offer(db, "111", "222", "white", 0)
    # Offerer (and by extension any third party) cannot decide.
    blocked = war_score.accept_peace_offer(db, created["offer_id"], "111")
    assert blocked["reason"] == "not_recipient"
    assert fake_client.data["wars"]["war1"]["result"] == "ongoing"

    result = war_score.decline_peace_offer(db, created["offer_id"], "222")
    assert result["status"] == "declined"
    assert fake_client.data["wars"]["war1"]["result"] == "ongoing"
    assert gold_of(fake_client, 111) == 5000
    # Declined offer can't later be accepted.
    late = war_score.accept_peace_offer(db, created["offer_id"], "222")
    assert late["reason"] == "already_decided"


def test_accept_insufficient_gold_keeps_offer_open(db, fake_client, world):
    created = war_score.create_peace_offer(db, "111", "222", "tribute", 500)
    fake_client.data["civilizations"]["222"]["resources"]["gold"] = 100
    result = war_score.accept_peace_offer(db, created["offer_id"], "222")
    assert result["reason"] == "insufficient_gold"
    assert fake_client.data["peace_offers"][created["offer_id"]][
        "status"] == "pending"
    assert fake_client.data["wars"]["war1"]["result"] == "ongoing"


# ------------------------------------------------------------- cog flow

def test_wars_command_and_tribute_button_flow(db, fake_client, world):
    war_score.record_battle(db, "111", "222", winner_id="111",
                            attacker_losses=5, defender_losses=20,
                            attacker_name="Testland",
                            defender_name="Other Empire")
    cog = WarDepthCog(world)
    ctx = FakeCtx(FakeUser(111))
    run(cog.wars.callback(cog, ctx))
    sent = ctx.sent[-1]
    embed = sent["embed"]
    assert "Other Empire" in embed.fields[0].name
    assert "12–1" in embed.fields[0].value  # 8+4 vs 1
    view = sent["view"]

    # Non-author cannot use the menu.
    stranger = FakeInteraction(FakeUser(333))
    assert run(view.interaction_check(stranger)) is False

    # Demand Tribute -> offer message with recipient buttons.
    channel = FakeChannel()
    interaction = FakeInteraction(FakeUser(111), channel=channel)
    run(button(view, "Demand Tribute").callback(interaction))
    assert channel.sent, "offer message should be posted"
    offer_view = channel.sent[-1]["view"]
    # Suggested: lead 11 -> 375, capped at 25% of 3000 = 750 -> 375.
    offers = list(fake_client.data["peace_offers"].values())
    assert offers[0]["war_depth"]["amount"] == 375

    # Offerer clicking Accept is blocked by recipient-only check.
    offerer_click = FakeInteraction(FakeUser(111), channel=channel)
    assert run(offer_view.interaction_check(offerer_click)) is False

    # Recipient accepts: tribute moves, war ends, buttons disable.
    recipient_click = FakeInteraction(FakeUser(222), channel=channel)
    assert run(offer_view.interaction_check(recipient_click)) is True
    run(button(offer_view, "Accept").callback(recipient_click))
    assert gold_of(fake_client, 222) == 3000 - 375
    assert gold_of(fake_client, 111) == 5000 + 375
    assert fake_client.data["wars"]["war1"]["result"] == "peace"
    assert all(c.disabled for c in offer_view.children
               if isinstance(c, discord.ui.Button))
    assert "Peace accepted" in recipient_click.original_edits[-1]["content"]


def test_wars_incoming_offer_buttons_and_lastbattle(
        db, fake_client, world):
    created = war_score.create_peace_offer(db, "111", "222", "white", 0)
    cog = WarDepthCog(world)
    ctx = FakeCtx(FakeUser(222))
    run(cog.wars.callback(cog, ctx))
    view = ctx.sent[-1]["view"]
    run(button(view, "Decline Incoming Offer").callback(
        FakeInteraction(FakeUser(222))))
    assert fake_client.data["peace_offers"][created["offer_id"]][
        "status"] == "rejected"
    assert fake_client.data["wars"]["war1"]["result"] == "ongoing"

    # .lastbattle with nothing recorded, then with a recorded battle.
    ctx2 = FakeCtx(FakeUser(111))
    run(cog.lastbattle.callback(cog, ctx2))
    assert "No recorded battles" in ctx2.sent[-1]["content"]
    war_score.record_battle(db, "111", "222", winner_id="222",
                            attacker_losses=12, defender_losses=3,
                            attacker_name="Testland",
                            defender_name="Other Empire")
    ctx3 = FakeCtx(FakeUser(111))
    run(cog.lastbattle.callback(cog, ctx3))
    assert isinstance(ctx3.sent[-1]["file"], discord.File)


def test_record_territory_capture_adds_points_only(db, fake_client, world):
    war_score.record_battle(db, "111", "222", winner_id="111",
                            attacker_losses=5, defender_losses=20)
    points = war_score.record_territory_capture(db, "111", "222", "Spain")
    assert points == {"111": 12 + 15, "222": 1}
    war = fake_client.data["wars"]["war1"]
    assert war["war_score"]["battles"] == 1  # not a second battle
    assert war["war_score"]["last_battle"]["territory"] == "Spain"


def test_war_end_auto_preview_not_warfilm():
    """Annexation war-end sends warpreview; .warfilm manual only."""
    import inspect
    from bot.commands import military
    src = inspect.getsource(military)
    assert "_send_war_end_preview" in src
    # auto path in attack flow uses preview, film only in command
    assert src.count("_send_war_film(") == 2  # def + manual command
