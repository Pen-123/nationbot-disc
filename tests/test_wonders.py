"""Wonders: pure buff/cost math + simulated Discord integration.

Integration fakes follow tests/test_integration_local.py: real cog,
real command/button/select callbacks, fake ctx/interaction objects,
fake Firestore from conftest.
"""
import asyncio

import discord
import pytest

from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager
from bot.wonders import (
    BUFF_KEYS,
    BY_ID,
    WONDERS,
    afford_progress,
    buff_text,
    can_afford,
    owned_ids,
    scale,
    scale_reward,
    status_lines,
    wonder_buffs,
)

# ---------------------------------------------------------------- unit


def test_eight_unique_wonders_with_big_multi_resource_costs():
    assert len(WONDERS) == 8
    assert len({w["id"] for w in WONDERS}) == 8
    totals = []
    for wonder in WONDERS:
        assert len(wonder["cost"]) >= 3  # multi-resource
        assert all(amt > 0 for amt in wonder["cost"].values())
        assert set(wonder["buff"]) <= set(BUFF_KEYS)
        assert all(v > 0 for v in wonder["buff"].values())
        totals.append(sum(wonder["cost"].values()))
    # Ordered cheapest -> capstone; first dwarfs the priciest store
    # upgrade (~3,500 total), capstone stays under megaproject gold.
    assert totals == sorted(totals)
    assert totals[0] >= 25_000
    assert BY_ID["orbital_spire"]["cost"]["gold"] < 5_000_000


def test_owned_ids_is_backwards_compatible_and_dedupes():
    assert owned_ids(None) == []
    assert owned_ids({}) == []  # old civ doc without the field
    assert owned_ids({"wonders": ["colossus", "colossus", "nope"]}) == \
        ["colossus"]
    # Returned in WONDERS order regardless of storage order.
    assert owned_ids({"wonders": ["orbital_spire", "hanging_gardens"]}) == \
        ["hanging_gardens", "orbital_spire"]


def test_buffs_stack_additively_and_default_zero():
    assert wonder_buffs(None) == {k: 0 for k in BUFF_KEYS}
    assert wonder_buffs({"wonders": ["colossus"]})["gather_pct"] == 20
    all_buffs = wonder_buffs([w["id"] for w in WONDERS])
    assert all_buffs == {"gather_pct": 30, "tax_pct": 30,
                         "happiness_points": 25, "power_pct": 55,
                         "quest_pct": 35}


def test_scale_and_scale_reward():
    assert scale(100, 0) == 100
    assert scale(100, 20) == 120
    assert scale(150, 25) == 187  # floored
    assert scale_reward({"gold": 200, "food": 40}, 25) == \
        {"gold": 250, "food": 50}
    assert scale_reward({"gold": 200}, 0) == {"gold": 200}
    assert scale_reward(None, 25) == {}


def test_afford_progress_reports_limiting_resource():
    civ = {"resources": {"gold": 8_000, "food": 6_000,
                         "wood": 6_000, "stone": 4_000}}
    progress = afford_progress(civ, BY_ID["hanging_gardens"])
    assert progress["pct"] == 50  # food is the limiter
    assert progress["missing"] == {"food": 6_000}
    assert not progress["affordable"]
    assert not can_afford(civ, BY_ID["hanging_gardens"])
    civ["resources"]["food"] = 12_000
    assert afford_progress(civ, BY_ID["hanging_gardens"])["pct"] == 100
    assert can_afford(civ, BY_ID["hanging_gardens"])


def test_status_lines_empty_without_wonders():
    assert status_lines({}) == []
    lines = status_lines({"wonders": ["colossus", "great_library"]})
    assert "Wonders (2/8)" in lines[0]
    assert "+20% gather yield" in lines[1]
    assert "+25% daily quest rewards" in lines[1]
    assert buff_text({}) == ""


def test_wonder_achievements_appended_without_breaking_existing():
    from bot.achievements import ACHIEVEMENTS, BY_ID as ACH_BY_ID
    from bot.achievements import civ_stats, evaluate

    assert len(ACHIEVEMENTS) == 23  # 20 existing + 3 wonders
    assert ACH_BY_ID["rich"]["target"] == 10_000  # untouched
    stats = civ_stats({"wonders": ["colossus", "lighthouse", "great_pyramid",
                            "hanging_gardens", "colossus"]})
    assert stats["wonders"] == 4
    newly, _rows = evaluate(stats, [])
    assert {"wonder_builder", "wonder_collector"} <= \
        {a["id"] for a in newly}
    assert "wonder_legend" not in {a["id"] for a in newly}


def test_quest_claim_scales_rewards_not_streak_bonus(db, fake_client):
    fake_client.seed("civilizations", "1", {
        "name": "A", "wonders": ["great_library"],  # +25% quest rewards
        "resources": {"gold": 0, "food": 0, "wood": 0, "stone": 0}})
    quests = [{"id": "q1", "counter": "commands_used", "target": 1,
               "title": "Q", "description": "d",
               "reward": {"gold": 200, "food": 40}}]
    fake_client.seed("daily_quests", "1_2026-12-26",
                     {"counters": {"commands_used": 1}, "claimed": []})
    result = db.claim_daily_quests("1", "2026-12-26", quests)
    # 200*1.25 + 50 streak (unscaled) = 300 gold; food 40*1.25 = 50.
    assert result["reward"] == {"gold": 300, "food": 50}
    assert result["wonder_quest_pct"] == 25
    # Second claim pays nothing (buff cannot double-pay).
    again = db.claim_daily_quests("1", "2026-12-26", quests)
    assert again["claimed"] == []
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 300


def test_power_and_happiness_hooks(db, fake_client):
    def seed(uid, wonders):
        fake_client.seed("civilizations", uid, {
            "name": uid, "wonders": wonders, "bonuses": {},
            "resources": {"gold": 2500, "food": 0, "wood": 0, "stone": 0},
            "population": {"citizens": 100, "employed": 50,
                           "happiness": 10, "hunger": 0},
            "military": {"soldiers": 10, "spies": 0, "tech_level": 1},
            "territory": {"land_size": 1000}})

    seed("plain", [])
    seed("wondered", ["great_pyramid", "hanging_gardens"])  # +15% power, +10 hap
    manager = CivilizationManager(db)
    plain = manager.get_civilization_power("plain")
    wondered = manager.get_civilization_power("wondered")
    # base total 100+100+30+50+2+10=292; wondered happiness term 20,
    # total 302 * 1.15 = 347. Displayed power is x35 (bot.power).
    assert plain == 292 * 35
    assert wondered == 347 * 35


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


def make_civ(fake_client, uid, gold=0, food=0, wood=0, stone=0, **extra):
    data = {
        "name": f"Civ{uid}", "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": wood,
                      "stone": stone},
        "population": {"citizens": 1000, "employed": 500,
                       "happiness": 80, "hunger": 10},
        "military": {"soldiers": 100, "spies": 5, "tech_level": 2},
        "territory": {"land_size": 600_000},
        "owned_territories": ["France"], "bonuses": {},
        "hyper_items": [], "union": None, "victory_achieved": False,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


@pytest.fixture
def world(db, fake_client):
    make_civ(fake_client, 111, gold=100_000, food=100_000,
             wood=100_000, stone=100_000)
    make_civ(fake_client, 222, gold=4_000, food=12_000,
             wood=6_000, stone=4_000)  # 50% to Hanging Gardens (gold)
    return FakeBot(db)


def run(coro):
    return asyncio.run(coro)


def resources_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]


def button(view, label):
    return next(c for c in view.children
                if isinstance(c, discord.ui.Button) and c.label == label)


# --------------------------------------------------------- integration


def test_wonders_list_shows_owned_available_and_progress(world, fake_client):
    from bot.commands.wonders import WondersCog
    cog = WondersCog(world)

    async def scenario():
        ctx = FakeCtx(FakeUser(222))
        await cog.wonders.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "0/8 built" in embed.description
        assert len(embed.fields) == 8
        gardens = embed.fields[0]
        assert "Hanging Gardens" in gardens.name
        assert "50%" in gardens.value
        assert "more gold" in gardens.value
        view = ctx.sent[0]["view"]
        assert view is not None
        assert len(view.wonder_select.options) == 8
        assert button(view, "Build").disabled is True

        # No civilization -> friendly error, no view.
        ctx2 = FakeCtx(FakeUser(999))
        await cog.wonders.callback(cog, ctx2)
        assert "start a civilization" in ctx2.sent[0]["content"]

    run(scenario())


def test_select_and_build_button_charges_once(world, fake_client):
    from bot.commands.wonders import WondersCog
    cog = WondersCog(world)
    cost = BY_ID["hanging_gardens"]["cost"]

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.wonders.callback(cog, ctx)
        view = ctx.sent[0]["view"]
        view.wonder_select._values = ["hanging_gardens"]
        interaction = FakeInteraction(FakeUser(111))
        await view.wonder_select.callback(interaction)
        assert view.selected == "hanging_gardens"
        assert button(view, "Build").disabled is False

        await button(view, "Build").callback(interaction)
        assert interaction.response.deferred
        embed = interaction.original_edits[0]["embed"]
        assert "Hanging Gardens built" in embed.title
        for resource, amount in cost.items():
            # First builder worldwide: 20% of gold cost refunded
            # (wonders race), other resources charged in full.
            refund = 1_600 if resource == "gold" else 0
            assert resources_of(fake_client, 111)[resource] == \
                100_000 - amount + refund
        assert fake_client.data["civilizations"]["111"]["wonders"] == \
            ["hanging_gardens"]

        # Building again (command path) is rejected, no second charge.
        ctx2 = FakeCtx(FakeUser(111))
        await cog.wonders.callback(cog, ctx2, wonder="hanging_gardens")
        assert "already own" in ctx2.sent[0]["content"]
        assert resources_of(fake_client, 111)["gold"] == \
            100_000 - cost["gold"] + 1_600  # race refund kept

        # List now shows it built and drops it from the select.
        ctx3 = FakeCtx(FakeUser(111))
        await cog.wonders.callback(cog, ctx3)
        embed3 = ctx3.sent[0]["embed"]
        assert "1/8 built" in embed3.description
        assert any("✅" in f.name and "Hanging Gardens" in f.name
                   for f in embed3.fields)
        assert any("Active wonder buffs" in f.name
                   for f in embed3.fields)
        values = [o.value for o in ctx3.sent[0]["view"].wonder_select.options]
        assert "hanging_gardens" not in values and len(values) == 7

    run(scenario())


def test_build_insufficient_and_unknown_rejected(world, fake_client):
    from bot.commands.wonders import WondersCog
    cog = WondersCog(world)
    before = dict(resources_of(fake_client, 222))

    async def scenario():
        ctx = FakeCtx(FakeUser(222))
        await cog.wonders.callback(cog, ctx, wonder="orbital_spire")
        assert "Cannot afford" in ctx.sent[0]["content"]
        ok, text = await cog.build_wonder("222", "not_a_wonder")
        assert not ok and "not found" in text
        ok, text = await cog.build_wonder("999", "colossus")
        assert not ok and "start a civilization" in text

    run(scenario())
    assert resources_of(fake_client, 222) == before
    assert "wonders" not in fake_client.data["civilizations"]["222"]


def test_concurrent_builds_charge_once(world, fake_client):
    from bot.commands.wonders import WondersCog
    cog = WondersCog(world)
    cost = BY_ID["great_pyramid"]["cost"]

    async def scenario():
        results = await asyncio.gather(
            cog.build_wonder("111", "great_pyramid"),
            cog.build_wonder("111", "great_pyramid"),
        )
        assert sorted(ok for ok, _ in results) == [False, True]

    run(scenario())
    assert resources_of(fake_client, 111)["stone"] == 100_000 - cost["stone"]
    assert fake_client.data["civilizations"]["111"]["wonders"] == \
        ["great_pyramid"]


def test_gather_hook_applies_colossus_buff(world, fake_client, monkeypatch):
    import bot.commands.economy as economy
    from bot.commands.economy import EconomyCommands

    make_civ(fake_client, 333, gold=0, food=0, wood=0, stone=0,
             wonders=["colossus"])  # +20% gather
    make_civ(fake_client, 444, gold=0, food=0, wood=0, stone=0)

    class StubRandom:
        @staticmethod
        def random():
            return 0.0  # every resource found

        @staticmethod
        def randint(a, b):
            return 10

    monkeypatch.setattr(economy, "random", StubRandom)
    cog = EconomyCommands(world)

    async def scenario():
        for uid in (444, 333):
            ctx = FakeCtx(FakeUser(uid))
            await cog.gather_resources.callback(cog, ctx)
            assert "Resource Gathering" in ctx.sent[0]["embed"].title
            if uid == 333:
                fields = ctx.sent[0]["embed"].fields
                assert any("Wonder Bonus" in f.name for f in fields)

    run(scenario())
    plain = resources_of(fake_client, 444)["gold"]
    buffed = resources_of(fake_client, 333)["gold"]
    assert plain > 0
    assert buffed == int(plain * 1.2)


def test_tax_hook_applies_lighthouse_buff(world, fake_client, monkeypatch):
    import bot.commands.economy as economy
    from bot.commands.economy import EconomyCommands

    make_civ(fake_client, 555, wonders=["lighthouse"])  # +20% tax
    make_civ(fake_client, 666)
    # Passive hourly tax: one hour already due for both.
    from datetime import datetime, timedelta, timezone
    due = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    for uid in ("555", "666"):
        c = fake_client.data["civilizations"][uid]
        c["resources"]["gold"] = 0
        c["tax_policy"] = {"rate_pct": 10, "last_collected_at": due}
        fake_client.data["civilizations"][uid] = c

    class StubRandom:
        @staticmethod
        def random():
            return 0.99  # no riot rolls

    monkeypatch.setattr(economy, "random", StubRandom)
    cog = EconomyCommands(world)

    async def scenario():
        for uid in (666, 555):
            ctx = FakeCtx(FakeUser(uid))
            await cog.collect_taxes.callback(cog, ctx)
            assert "Passive Tax" in ctx.sent[0]["embed"].title

    run(scenario())
    plain = resources_of(fake_client, 666)["gold"]
    buffed = resources_of(fake_client, 555)["gold"]
    assert plain > 0
    assert buffed == pytest.approx(plain * 1.2, abs=2)
