"""Force peace: winning principal ends war without consent.

Thresholds: captured >=60% of enemy war-start provinces + war-score
lead >=30, OR enemy <=2 provinces left while ahead on score
(at least 1 captured either way). Works vs bots, no consent roll.
"""
import asyncio

from bot import force_peace
from bot.commands.war_depth import WarDepthCog


def make_civ(fake_client, uid, name, owned, is_bot=False, happiness=50):
    fake_client.seed("civilizations", str(uid), {
        "name": name, "is_bot": is_bot,
        "bot_tier": "easy" if is_bot else None,
        "resources": {"gold": 5000, "food": 1000, "wood": 1000,
                      "stone": 1000},
        "population": {"citizens": 1000, "happiness": happiness},
        "military": {"soldiers": 500, "spies": 5, "tech_level": 2},
        "owned_territories": list(owned),
        "union": None,
    })


def make_war(fake_client, war_id, attacker, defender, start, points,
             taken=None):
    fake_client.seed("wars", war_id, {
        "attacker_id": str(attacker), "defender_id": str(defender),
        "war_type": "standard", "result": "ongoing",
        "declared_at": "2026-12-27T00:00:00+00:00", "ended_at": None,
        "war_name": "The Test War",
        "start_provinces": {str(k): list(v) for k, v in start.items()},
        "war_score": {"points": {str(k): v for k, v in points.items()},
                      "battles": 5,
                      "territories_taken": {
                          str(k): v for k, v in (taken or {}).items()}},
    })


def test_eligible_vs_bot_forces_peace_keeps_land_sets_truce(
        db, fake_client):
    # Bot started with 5, player captured 3 (60%), lead +80.
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home", "P1", "P2", "P3"])
    make_civ(fake_client, 9001, "Republic of Venice", ["P4", "P5"],
             is_bot=True)
    make_war(fake_client, "w1", 1, 9001,
             {1: ["Home"], 9001: ["P1", "P2", "P3", "P4", "P5"]},
             {1: 90, 9001: 10}, taken={1: 3})
    result = force_peace.force_peace(db, "1", "9001")
    assert result["status"] == "ok", result
    war = fake_client.data["wars"]["w1"]
    assert war["result"] == "peace"
    assert war["peace_kind"] == "forced" and war["capitulation"]
    assert war["forced_by"] == "1"
    assert war["force_peace"]["captured"] == 3
    # Territory kept, no tribute moved.
    assert fake_client.data["civilizations"]["1"][
        "owned_territories"] == ["Home", "P1", "P2", "P3"]
    assert fake_client.data["civilizations"]["1"][
        "resources"]["gold"] == 5000
    # 24h truce via ceasefire mechanic.
    assert db.get_active_ceasefire("1", "9001")
    assert result["truce_hours"] == 24
    # Happiness: winner +10, loser -10.
    assert fake_client.data["civilizations"]["1"][
        "population"]["happiness"] == 60
    assert fake_client.data["civilizations"]["9001"][
        "population"]["happiness"] == 40
    # Idempotent: second call has no war to force.
    assert force_peace.force_peace(db, "1", "9001")["reason"] == "no_war"


def test_ineligible_low_capture_refused_with_progress(db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic", ["Home", "P1"])
    make_civ(fake_client, 2, "Bigland",
             [f"P{i}" for i in range(2, 11)])
    make_war(fake_client, "w1", 1, 2,
             {1: ["Home"], 2: [f"P{i}" for i in range(1, 11)]},
             {1: 200, 2: 0}, taken={1: 1})
    result = force_peace.force_peace(db, "1", "2")
    assert result["status"] == "error"
    assert result["reason"] == "not_eligible"
    progress = result["progress"]
    assert progress["captured"] == 1
    assert progress["denominator"] == 10
    assert any("capture 5 more" in m for m in progress["missing"])
    assert fake_client.data["wars"]["w1"]["result"] == "ongoing"
    assert not db.get_active_ceasefire("1", "2")


def test_ineligible_losing_score_even_with_land(db, fake_client):
    # Captured 8/10 but losing war score badly; enemy left with 2
    # yet rump path still needs a positive lead.
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home"] + [f"P{i}" for i in range(1, 9)])
    make_civ(fake_client, 2, "Bigland", ["P9", "P10"])
    make_war(fake_client, "w1", 1, 2,
             {1: ["Home"], 2: [f"P{i}" for i in range(1, 11)]},
             {1: 10, 2: 90}, taken={1: 8})
    result = force_peace.force_peace(db, "1", "2")
    assert result["reason"] == "not_eligible"
    assert result["progress"]["lead"] == -80
    assert fake_client.data["wars"]["w1"]["result"] == "ongoing"


def test_defender_counter_conquest_can_force(db, fake_client):
    # Attacker started 10, defender counter-captured 6 (60%), lead +60.
    make_civ(fake_client, 1, "Invader", ["A7", "A8", "A9", "A10"])
    make_civ(fake_client, 2, "Defender",
             ["Home"] + [f"A{i}" for i in range(1, 7)])
    make_war(fake_client, "w1", 1, 2,
             {1: [f"A{i}" for i in range(1, 11)], 2: ["Home"]},
             {1: 20, 2: 80}, taken={2: 6})
    result = force_peace.force_peace(db, "2", "1")
    assert result["status"] == "ok", result
    assert result["progress"]["path"] == "captured_60"
    assert fake_client.data["wars"]["w1"]["result"] == "peace"


def test_rump_path_enemy_down_to_two(db, fake_client):
    # Only 3/10 captured (30%) but enemy expanded/lost elsewhere and
    # is down to 2 provinces, player ahead on score.
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home", "P1", "P2", "P3"])
    make_civ(fake_client, 2, "Bigland", ["P9", "P10"])
    make_war(fake_client, "w1", 1, 2,
             {1: ["Home"], 2: [f"P{i}" for i in range(1, 11)]},
             {1: 50, 2: 40}, taken={1: 3})
    result = force_peace.force_peace(db, "1", "2")
    assert result["status"] == "ok", result
    assert result["progress"]["path"] == "rump"


def test_coalition_member_cannot_force(db, fake_client):
    make_civ(fake_client, 1, "Principal", ["Home"])
    make_civ(fake_client, 2, "Enemy", ["P4", "P5"])
    make_civ(fake_client, 3, "Coalition Friend",
             ["FriendHome", "P1", "P2", "P3"])
    make_war(fake_client, "w1", 1, 2,
             {1: ["Home"], 2: ["P1", "P2", "P3", "P4", "P5"]},
             {1: 90, 2: 10, 3: 90}, taken={3: 3})
    fake_client.seed("coalitions", "c1", {
        "war_id": "w1", "side_principal_id": "1", "members": ["3"],
        "status": "active"})
    result = force_peace.force_peace(db, "3", "2")
    assert result["status"] == "error"
    assert result["reason"] == "coalition_member"
    assert fake_client.data["wars"]["w1"]["result"] == "ongoing"


def test_civil_war_refused(db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic", ["Home"])
    fake_client.seed("wars", "cw1", {
        "attacker_id": "1", "defender_id": "rebels:1",
        "war_type": "civil", "result": "ongoing",
        "declared_at": "2026-12-27T00:00:00+00:00",
        "civil": {"rebel_name": "Free Concrete Rebels"}})
    make_civ(fake_client, "rebels:1", "Free Concrete Rebels", ["P1"])
    result = force_peace.force_peace(db, "1", "rebels:1")
    assert result["reason"] == "civil_war"


def test_existing_war_without_snapshot_uses_fallback(db, fake_client):
    # Pre-snapshot war: net territories_taken 3, enemy left 2 ->
    # denominator 5, 60%, estimated.
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home", "P1", "P2", "P3"])
    make_civ(fake_client, 9001, "Republic of Venice", ["P4", "P5"],
             is_bot=True)
    fake_client.seed("wars", "w1", {
        "attacker_id": "1", "defender_id": "9001",
        "war_type": "standard", "result": "ongoing",
        "declared_at": "2026-12-27T00:00:00+00:00",
        "war_name": "The Old War",
        "war_score": {"points": {"1": 90, "9001": 10}, "battles": 5,
                      "territories_taken": {"1": 3}}})
    war = dict(fake_client.data["wars"]["w1"], id="w1")
    progress = force_peace.eligibility(db, war, "1", "9001")
    assert progress["eligible"] and progress["estimated"]
    assert progress["captured"] == 3 and progress["denominator"] == 5


def test_declare_war_snapshots_start_provinces(db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic", ["Home", "P1"])
    make_civ(fake_client, 2, "Bigland", ["P2", "P3", "P4"])
    war_id = db.declare_war("1", "2")
    assert war_id
    war = fake_client.data["wars"][war_id]
    assert war["start_provinces"] == {
        "1": ["Home", "P1"], "2": ["P2", "P3", "P4"]}


# ------------------------------------------------------------ command

class FakeUser:
    def __init__(self, uid, name=None):
        self.id = int(uid)
        self.name = name or f"user{uid}"
        self.mention = f"<@{uid}>"


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeChannel:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage()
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
        msg = FakeMessage()
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeBot:
    def __init__(self, db):
        self.db = db


def test_command_player_vs_player_forced_without_consent(
        db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home", "P1", "P2", "P3"])
    make_civ(fake_client, 2, "Bigland", ["P4", "P5"])
    make_war(fake_client, "w1", 1, 2,
             {1: ["Home"], 2: ["P1", "P2", "P3", "P4", "P5"]},
             {1: 90, 2: 10}, taken={1: 3})
    cog = WarDepthCog(FakeBot(db))
    ctx = FakeCtx(FakeUser(1))
    asyncio.run(cog.force_peace_cmd.callback(
        cog, ctx, target="Bigland confirm"))
    assert fake_client.data["wars"]["w1"]["result"] == "peace"
    assert fake_client.data["wars"]["w1"]["peace_kind"] == "forced"
    # Announcement pinged both players in channel.
    assert ctx.channel.sent
    content = ctx.channel.sent[-1]["content"]
    assert "<@1>" in content and "<@2>" in content


def test_command_ineligible_shows_progress_embed(db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic", ["Home", "P1"])
    make_civ(fake_client, 9001, "Republic of Venice",
             [f"P{i}" for i in range(2, 11)], is_bot=True)
    make_war(fake_client, "w1", 1, 9001,
             {1: ["Home"], 9001: [f"P{i}" for i in range(1, 11)]},
             {1: 200, 9001: 0}, taken={1: 1})
    cog = WarDepthCog(FakeBot(db))
    ctx = FakeCtx(FakeUser(1))
    asyncio.run(cog.force_peace_cmd.callback(
        cog, ctx, target="Republic of Venice"))
    assert fake_client.data["wars"]["w1"]["result"] == "ongoing"
    embed = ctx.sent[-1]["embed"]
    text = embed.description + " ".join(
        f.value for f in embed.fields)
    assert "1/10" in text and "Still need" in str(
        [f.name for f in embed.fields])


def test_wars_row_surfaces_force_peace_hint(db, fake_client):
    make_civ(fake_client, 1, "Concrete Republic",
             ["Home", "P1", "P2", "P3"])
    make_civ(fake_client, 9001, "Republic of Venice", ["P4", "P5"],
             is_bot=True)
    make_war(fake_client, "w1", 1, 9001,
             {1: ["Home"], 9001: ["P1", "P2", "P3", "P4", "P5"]},
             {1: 90, 9001: 10}, taken={1: 3})
    cog = WarDepthCog(FakeBot(db))
    rows = cog._war_rows("1")
    assert rows and rows[0]["force_peace"]["eligible"]
