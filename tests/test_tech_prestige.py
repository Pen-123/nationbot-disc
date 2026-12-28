"""Round 4 phase 4: tech tiers (.techtree) + prestige (.prestige).

Pure math + simulated Discord (real cog/view callbacks, fake
ctx/interaction, fake Firestore from conftest) following
tests/test_wonders.py.
"""
import asyncio

import discord
import pytest

from bot import prestige as prestige_mod
from bot import tech_tree
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager
from bot.prestige import (
    apply_prestige,
    perform_prestige,
    points_for,
    prestige_multiplier,
    prestige_pct,
)
from bot.tech_tree import current_levels, research, tier_line, tier_states


# ---------------------------------------------------------------- unit

def test_tier_states_owned_available_locked():
    states = tier_states(3)
    assert [s["state"] for s in states] == (
        ["owned"] * 3 + ["available"] + ["locked"] * 6)
    assert states[3]["prerequisite"] == 3      # level 4 needs level 3
    assert tier_states(1)[0]["state"] == "owned"
    assert tier_states(10)[-1]["state"] == "owned"
    assert all(s["state"] == "owned" for s in tier_states(99))
    line = tier_line(3)
    assert "✅3" in line and "▶️4" in line and "🔒10" in line


def test_current_levels_defaults_and_clamps():
    assert current_levels({}, {}) == {
        "general": 1, "ground": 1, "naval": 1, "air": 1}
    levels = current_levels(
        {"military": {"tech_level": 42}},
        {"ground_tech": 5, "naval_tech": 0})
    assert levels == {"general": 10, "ground": 5, "naval": 1, "air": 1}


def test_track_costs_are_the_existing_prices():
    # .buytech hardcodes 2000; .tech uses config.MILITARY (500).
    assert tech_tree.BY_ID["general"]["cost"] == 2000
    for branch in ("ground", "naval", "air"):
        assert tech_tree.BY_ID[branch]["cost"] == 500


def test_points_formula_and_gain_cap():
    # Power inputs are x35-rescaled (bot.power); points unchanged.
    assert points_for(282 * 35, 0, 0) == 0     # fresh civ: ineligible
    assert points_for(999 * 35, 9, 0) == 0
    assert points_for(12_000 * 35, 5, 2) == 5  # 3 + 0 + 2
    assert points_for(100_000 * 35, 20, 8) == 15  # 10+2+8=20, capped
    assert points_for(10**9, 500, 8) == 15
    assert points_for(None, None, None) == 0
    assert points_for(-5, -1, -1) == 0


def test_multiplier_cap():
    assert prestige_multiplier(0) == 1.0
    assert prestige_multiplier(5) == pytest.approx(1.05)
    assert prestige_multiplier(25) == pytest.approx(1.25)
    assert prestige_multiplier(100) == pytest.approx(1.25)   # capped
    assert prestige_multiplier(-3) == 1.0
    assert prestige_pct(30) == 25
    assert apply_prestige(200, 25) == 250
    assert apply_prestige(200, 0) == 200
    assert prestige_mod.status_line(0) == ""
    assert "+25%" in prestige_mod.status_line(40, 3)


# ------------------------------------------------------- fake Discord

class FakeUser:
    def __init__(self, uid):
        self.id = int(uid)
        self.name = f"user{uid}"
        self.display_name = self.name
        self.bot = False
        self.mention = f"<@{uid}>"


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeCtx:
    def __init__(self, author):
        self.author = author
        self.guild = object()
        self.interaction = None
        self.command = None
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage()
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


class FakeInteraction:
    def __init__(self, user):
        self.user = user
        self.response = FakeResponse()
        self.original_edits = []

    async def edit_original_response(self, **kwargs):
        self.original_edits.append(kwargs)
        return FakeMessage()


class FakeBot:
    def __init__(self, db):
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()

    def get_cog(self, name):
        return None


def make_civ(fake_client, uid, gold=10_000, tech_level=3,
             territories=("France", "Germany"), wonders=(), **extra):
    data = {
        "name": f"Civ{uid}", "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": 1000, "wood": 1000,
                      "stone": 1000},
        "population": {"citizens": 5000, "employed": 2500,
                       "happiness": 80, "hunger": 10},
        "military": {"soldiers": 500, "spies": 20,
                     "tech_level": tech_level},
        "territory": {"land_size": 600_000},
        "owned_territories": list(territories), "bonuses": {},
        "hyper_items": ["Anti-Nuke Shield"], "union": None,
        "wonders": list(wonders), "victory_achieved": False,
        "created_at": f"2026-01-01T00:00:0{uid}",
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


@pytest.fixture
def world(db, fake_client):
    make_civ(fake_client, 111)                       # tech 3, 10k gold
    fake_client.seed("military_tech", "111",
                     {"ground_tech": 2, "naval_tech": 1, "air_tech": 10})
    make_civ(fake_client, 222, gold=100)             # can't afford
    return FakeBot(db)


def run(coro):
    return asyncio.run(coro)


def button(view, label_part):
    return next(c for c in view.children
                if isinstance(c, discord.ui.Button)
                and label_part in c.label)


def gold_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]["gold"]


# ------------------------------------------------------------ techtree

def test_techtree_embed_shows_tiers_and_no_civ(world, fake_client):
    from bot.commands.tech import TechCog
    cog = TechCog(world)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.techtree.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert len(embed.fields) == 4
        general = embed.fields[0]
        assert "level 3/10" in general.name
        assert "✅3" in general.value and "▶️4" in general.value
        assert "🔒10" in general.value
        assert "2.0K" in general.value       # existing .buytech price
        assert "MAXED" in embed.fields[3].value  # air tech 10
        ctx2 = FakeCtx(FakeUser(999))
        await cog.techtree.callback(cog, ctx2)
        assert "start a civilization" in ctx2.sent[0]["content"]

    run(scenario())


def test_research_button_deducts_existing_cost_once(world, fake_client):
    from bot.commands.tech import TechCog
    cog = TechCog(world)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.techtree.callback(cog, ctx, track="ground")
        view = ctx.sent[0]["view"]
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Research").callback(interaction)
        assert "level 3 researched" in \
            interaction.original_edits[0]["embed"].title
        assert gold_of(fake_client, 111) == 10_000 - 500
        assert fake_client.data["military_tech"]["111"]["ground_tech"] == 3

        # Same (stale) target again: already owned, no second charge.
        ok, text = await cog.research("111", "ground", 3)
        assert not ok and "already" in text
        assert gold_of(fake_client, 111) == 9_500

        # General track charges the .buytech price, atomically.
        ok, embed = await cog.research("111", "general", 4)
        assert ok
        assert gold_of(fake_client, 111) == 9_500 - 2_000
        assert fake_client.data["civilizations"]["111"]["military"][
            "tech_level"] == 4

    run(scenario())


def test_research_locked_and_insufficient_rejected(world, fake_client, db):
    # Locked: ground is 2, level 5 needs 4 first.
    result = research(db, "111", "ground", 5)
    assert not result["ok"] and result["reason"] == "locked"
    assert gold_of(fake_client, 111) == 10_000
    assert fake_client.data["military_tech"]["111"]["ground_tech"] == 2
    # Insufficient: 100 gold < 500.
    result = research(db, "222", "ground", 2)
    assert not result["ok"] and result["reason"] == "insufficient"
    assert gold_of(fake_client, 222) == 100
    # No military_tech doc yet (222): first research still lands at 2,
    # not stuck at 1 like update_military_tech's no-doc branch.
    fake_client.data["civilizations"]["222"]["resources"]["gold"] = 5000
    result = research(db, "222", "naval", 2)
    assert result["ok"] and result["level"] == 2
    assert fake_client.data["military_tech"]["222"]["naval_tech"] == 2
    assert research(db, "999", "ground", 2)["reason"] == "no_civilization"


# ------------------------------------------------------------ prestige

def seed_full_player(fake_client, uid=111):
    """Civ + everything prestige must wipe or keep."""
    make_civ(fake_client, uid, gold=50_000,
             territories=tuple(f"T{i}" for i in range(10)),
             wonders=("colossus", "great_pyramid"))
    for t in (f"T{i}" for i in range(10)):
        fake_client.seed("territories", t, {"owner_id": str(uid)})
    fake_client.seed("military_tech", str(uid),
                     {"ground_tech": 7, "naval_tech": 5, "air_tech": 4})
    fake_client.seed("navy", str(uid), {"ships": 9})
    fake_client.seed("airforce", str(uid), {"planes": 9})
    fake_client.seed("training", str(uid), {"level": 3})
    fake_client.seed("achievements", str(uid),
                     {"unlocked": ["rich", "tycoon"]})
    fake_client.seed("daily_quest_profiles", str(uid), {"streak": 4})


def test_prestige_grants_once_and_wipes_keeps(db, fake_client):
    seed_full_player(fake_client)
    # power 12,000x35 -> 3 + 10//10 + 2 wonders = 6 points
    result = perform_prestige(db, "111", power=12_000 * 35,
                              expected_token="2026-01-01T00:00:0111")
    assert result["ok"] and result["points"] == 6
    assert result["total_points"] == 6 and result["prestiges"] == 1

    data = fake_client.data
    assert "111" not in data["civilizations"]          # civ gone
    assert all(f"T{i}" not in data["territories"] for i in range(10))
    for col in ("military_tech", "navy", "airforce", "training"):
        assert "111" not in data.get(col, {}), col      # military wiped
    assert data["achievements"]["111"]["unlocked"] == ["rich", "tycoon"]
    assert data["daily_quest_profiles"]["111"]["streak"] == 4
    assert data["prestige"]["111"]["points"] == 6
    assert data["prestige"]["111"]["pending_token"] is None

    # Double-confirm: no civ, grants nothing more.
    again = perform_prestige(db, "111", power=12_000 * 35)
    assert not again["ok"] and again["reason"] == "no_civilization"
    assert fake_client.data["prestige"]["111"]["points"] == 6


def test_prestige_pending_completes_without_regrant(db, fake_client,
                                                     monkeypatch):
    seed_full_player(fake_client)
    # Simulate delete failing after the grant: claim is durable.
    monkeypatch.setattr(db, "delete_civilization", lambda uid: False)
    result = perform_prestige(db, "111", power=12_000 * 35)
    assert not result["ok"] and result["reason"] == "delete_failed"
    assert fake_client.data["prestige"]["111"]["points"] == 6
    assert "111" in fake_client.data["civilizations"]
    monkeypatch.undo()
    # Re-run completes the delete, points granted exactly once.
    result = perform_prestige(db, "111", power=999_999)
    assert result["ok"] and result["already_granted"]
    assert result["points"] == 6
    assert fake_client.data["prestige"]["111"]["points"] == 6
    assert "111" not in fake_client.data["civilizations"]


def test_prestige_ineligible_union_and_changed(db, fake_client):
    make_civ(fake_client, 111)
    result = perform_prestige(db, "111", power=282 * 35)
    assert not result["ok"] and result["reason"] == "ineligible"
    assert "111" in fake_client.data["civilizations"]
    assert not fake_client.data.get("prestige")

    make_civ(fake_client, 222,
             union={"id": "u1", "name": "U", "members": ["222", "333"]})
    result = perform_prestige(db, "222", power=100_000 * 35)
    assert not result["ok"] and result["reason"] == "union"
    assert "222" in fake_client.data["civilizations"]

    result = perform_prestige(db, "111", power=100_000 * 35,
                              expected_token="some-other-civ")
    assert not result["ok"] and result["reason"] == "changed"


def test_prestige_command_two_step_and_cancel(world, fake_client):
    from bot.commands.prestige import PrestigeCog
    seed_full_player(fake_client)
    cog = PrestigeCog(world)

    async def scenario():
        # Cancel at step 1: nothing changes.
        ctx = FakeCtx(FakeUser(111))
        await cog.prestige.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        fields = {f.name: f.value for f in embed.fields}
        assert any("You will lose" in n for n in fields)
        assert any("You keep" in n for n in fields)
        view = ctx.sent[0]["view"]
        assert view is not None
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Cancel").callback(interaction)
        assert "cancelled" in interaction.response.edits[0]["content"]
        assert "111" in fake_client.data["civilizations"]
        assert not fake_client.data.get("prestige")

        # Final button before arming is refused.
        ctx = FakeCtx(FakeUser(111))
        await cog.prestige.callback(cog, ctx)
        view = ctx.sent[0]["view"]
        interaction = FakeInteraction(FakeUser(111))
        await view.final_button.callback(interaction)
        assert "first" in interaction.response.messages[0]["content"]
        assert "111" in fake_client.data["civilizations"]

        # Arm, then confirm: prestiged exactly once.
        await button(view, "Prestige my").callback(interaction)
        assert view.final_button.disabled is False
        await view.final_button.callback(interaction)
        assert "Prestige complete" in \
            interaction.original_edits[0]["embed"].title
        assert "111" not in fake_client.data["civilizations"]
        points = fake_client.data["prestige"]["111"]["points"]
        assert points >= 1
        # Second confirm on the same view: already decided.
        interaction2 = FakeInteraction(FakeUser(111))
        await view.final_button.callback(interaction2)
        assert fake_client.data["prestige"]["111"]["points"] == points

        # No civ now: friendly message showing banked points.
        ctx = FakeCtx(FakeUser(111))
        await cog.prestige.callback(cog, ctx)
        assert "prestige pts" in ctx.sent[0]["content"]

        # Never had a civ: friendly error.
        ctx = FakeCtx(FakeUser(999))
        await cog.prestige.callback(cog, ctx)
        assert "need a civilization" in ctx.sent[0]["content"]

    run(scenario())
