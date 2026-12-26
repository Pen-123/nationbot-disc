"""Phase 2 espionage: pure balance math, transactional executor against
the fake Firestore, and simulated Discord command/button flow."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from bot import espionage
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager
from bot.commands.espionage import EspionageCog
from bot.espionage import (OPS, diminishing_multiplier, execute_operation,
                           sabotage_damage, scout_report, steal_amount,
                           success_chance)

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


class FakeRng:
    """Queued random() values: 0.0 always succeeds, 0.99 always caught."""
    def __init__(self, values):
        self.values = list(values)

    def random(self):
        return self.values.pop(0) if self.values else 0.0


def make_civ(fake_client, uid, name, gold=5000, wood=1000, stone=1000,
             food=1000, soldiers=100, spies=5, tech=2, citizens=1000,
             ideology="democracy", **extra):
    data = {
        "name": name, "ideology": ideology, "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": wood,
                      "stone": stone},
        "population": {"citizens": citizens, "employed": citizens // 2,
                       "happiness": 80, "hunger": 10},
        "military": {"soldiers": soldiers, "spies": spies,
                     "tech_level": tech},
        "territory": {"land_size": 600_000},
        "owned_territories": [], "bonuses": {}, "hyper_items": [],
        "union": None, "victory_achieved": False,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


@pytest.fixture
def world(db, fake_client):
    make_civ(fake_client, 111, "Attackia")
    make_civ(fake_client, 222, "Targetland", gold=5000)
    return db


def civ(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]


# ---------------- pure logic ----------------

def test_chance_bounds_and_monotonic_in_spies():
    weak = {"military": {"spies": 1, "tech_level": 1, "soldiers": 10},
            "resources": {}, "population": {}, "territory": {}}
    strong = {"military": {"spies": 50, "tech_level": 10, "soldiers": 5000},
              "resources": {"gold": 10**7}, "population": {"citizens": 9999},
              "territory": {"land_size": 10**6}}
    for op in OPS:
        assert 0.15 <= success_chance(op, weak, strong) <= 0.92
        assert 0.15 <= success_chance(op, strong, weak) <= 0.92
        assert success_chance(op, strong, weak) \
            > success_chance(op, weak, weak) \
            > success_chance(op, weak, strong)


def test_chance_ideology_and_spy_bonus_capped():
    base = {"military": {"spies": 5, "tech_level": 2, "soldiers": 100},
            "resources": {}, "population": {}, "territory": {}}
    terror = {**base, "ideology": "terrorism"}
    anarchy = {**base, "ideology": "anarchy"}
    assert success_chance("steal", terror, base) \
        > success_chance("steal", base, base) \
        > success_chance("steal", anarchy, base)
    bonused = {**base, "bonuses": {"spy_bonus": 0.30,
                                   "spy_effectiveness": 20}}
    gain = success_chance("steal", bonused, base) \
        - success_chance("steal", base, base)
    assert 0 < gain <= 0.12 + 1e-9


def test_amount_caps_and_diminishing():
    assert diminishing_multiplier(0) == 1.0
    assert diminishing_multiplier(1) == 0.5
    assert diminishing_multiplier(5) == 0.25
    assert steal_amount(5000) == 200                    # 4%
    assert steal_amount(10**9) == espionage.STEAL_CAP_PER_OP
    assert steal_amount(5000, prior_pair_successes=1) == 100
    assert steal_amount(10**9, already_stolen_today=950) == 50
    assert steal_amount(10**9, already_stolen_today=1000) == 0
    assert steal_amount(10) == 0
    dmg = sabotage_damage({"wood": 1000, "stone": 10**9})
    assert dmg == {"wood": 40, "stone": espionage.SABOTAGE_CAP_PER_OP}
    dmg = sabotage_damage({"wood": 10**9, "stone": 0},
                          damage_today={"wood": 700})
    assert dmg["wood"] == 100 and dmg["stone"] == 0


def test_scout_report_is_approximate_range_containing_truth():
    target = {"name": "T", "resources": {"gold": 5000, "food": 100,
                                         "wood": 0, "stone": 250},
              "military": {"soldiers": 100, "spies": 5, "tech_level": 3},
              "population": {"citizens": 1000},
              "territory": {"land_size": 600_000}}
    report = scout_report(target)
    assert report["soldiers"] == (80, 120)
    assert report["resources"]["gold"] == (4000, 6000)
    assert report["resources"]["wood"] == (0, 0)
    assert report["tech_level"] == (2, 4)


# ---------------- executor ----------------

def test_steal_success_is_transactional(world, fake_client):
    result = execute_operation(world, "111", "222", "steal",
                               now=NOW, rng=FakeRng([0.0]))
    assert result["status"] == "ok" and result["stolen"] == 200
    assert civ(fake_client, 111)["resources"]["gold"] == 5000 - 75 + 200
    assert civ(fake_client, 222)["resources"]["gold"] == 5000 - 200
    pair = fake_client.data["espionage"]["pair_111_222"]
    assert pair["day_stolen"] == 200 and pair["total_ops"] == 1
    tday = fake_client.data["espionage"]["targetday_222_2027-01-01"]
    assert tday["stolen_gold"] == 200 and tday["damaging_successes"] == 1


def test_sabotage_and_scout_success(world, fake_client):
    result = execute_operation(world, "111", "222", "sabotage",
                               now=NOW, rng=FakeRng([0.0]))
    assert result["damage"] == {"wood": 40, "stone": 40}
    assert civ(fake_client, 222)["resources"]["wood"] == 960
    assert civ(fake_client, 111)["resources"]["gold"] == 4900
    later = NOW + timedelta(hours=2)
    result = execute_operation(world, "111", "222", "scout",
                               now=later, rng=FakeRng([0.0]))
    assert result["status"] == "ok"
    assert result["report"]["resources"]["gold"] == (4000, 6000)
    assert civ(fake_client, 111)["resources"]["gold"] == 4900 - 25


def test_caught_penalty_and_no_loot(world, fake_client):
    result = execute_operation(world, "111", "222", "steal",
                               now=NOW, rng=FakeRng([0.99]))
    assert result["status"] == "caught"
    assert result["penalty"] == {"gold": 50, "spies": 1}
    assert civ(fake_client, 111)["resources"]["gold"] == 5000 - 75 - 50
    assert civ(fake_client, 111)["military"]["spies"] == 4
    assert civ(fake_client, 222)["resources"]["gold"] == 5000


def test_caught_fine_never_negative(db, fake_client):
    make_civ(fake_client, 111, "Broke", gold=80)   # cost 75, fine capped 5
    make_civ(fake_client, 222, "Rich", gold=5000)
    result = execute_operation(db, "111", "222", "steal",
                               now=NOW, rng=FakeRng([0.99]))
    assert result["penalty"]["gold"] == 5
    assert civ(fake_client, 111)["resources"]["gold"] == 0


def test_cooldown_blocks_and_charges_nothing(world, fake_client):
    execute_operation(world, "111", "222", "scout",
                      now=NOW, rng=FakeRng([0.0]))
    gold_after = civ(fake_client, 111)["resources"]["gold"]
    result = execute_operation(world, "111", "222", "steal",
                               now=NOW + timedelta(minutes=5),
                               rng=FakeRng([0.0]))
    assert result["status"] == "error" and result["reason"] == "cooldown"
    assert 0 < result["cooldown_remaining"] <= 15 * 60
    assert civ(fake_client, 111)["resources"]["gold"] == gold_after
    # Other targets are unaffected by the pair cooldown.
    make_civ(fake_client, 333, "Thirdland")
    result = execute_operation(world, "111", "333", "scout",
                               now=NOW + timedelta(minutes=5),
                               rng=FakeRng([0.0]))
    assert result["status"] == "ok"


def test_daily_target_cap_across_attackers(db, fake_client):
    make_civ(fake_client, 222, "Targetland", gold=10**7)
    # 1000g/day cap: two 500g steals (different attackers) fill it.
    for attacker in ("111", "333"):
        make_civ(fake_client, attacker, f"A{attacker}", gold=5000)
        result = execute_operation(db, attacker, "222", "steal",
                                   now=NOW, rng=FakeRng([0.0]))
        assert result["stolen"] == 500
    make_civ(fake_client, 444, "Late", gold=5000)
    result = execute_operation(db, "444", "222", "steal",
                               now=NOW, rng=FakeRng([0.0]))
    assert result["reason"] == "nothing_to_steal"
    assert civ(fake_client, 444)["resources"]["gold"] == 5000  # uncharged


def test_diminishing_returns_second_steal(world, fake_client):
    first = execute_operation(world, "111", "222", "steal",
                              now=NOW, rng=FakeRng([0.0]))
    second = execute_operation(world, "111", "222", "steal",
                               now=NOW + timedelta(hours=2),
                               rng=FakeRng([0.0]))
    assert first["stolen"] == 200
    # 4% of remaining 4800 = 192, halved by diminishing returns.
    assert second["stolen"] == 96


def test_rejections(db, fake_client):
    make_civ(fake_client, 111, "Poor", gold=10, spies=1)
    make_civ(fake_client, 222, "Targetland")
    assert execute_operation(db, "111", "111", "scout", now=NOW,
                             rng=FakeRng([0]))["reason"] == "self_target"
    assert execute_operation(db, "999", "222", "scout", now=NOW,
                             rng=FakeRng([0]))["reason"] == "no_attacker_civ"
    assert execute_operation(db, "111", "999", "scout", now=NOW,
                             rng=FakeRng([0]))["reason"] == "no_target_civ"
    assert execute_operation(db, "111", "222", "steal", now=NOW,
                             rng=FakeRng([0]))["reason"] == "not_enough_spies"
    make_civ(fake_client, 111, "Poor", gold=10, spies=5)
    assert execute_operation(db, "111", "222", "steal", now=NOW,
                             rng=FakeRng([0]))["reason"] == "insufficient_gold"
    assert civ(fake_client, 111)["resources"]["gold"] == 10
    assert not fake_client.data.get("espionage")


def test_union_copies_stay_in_sync(db, fake_client):
    union = {"name": "U", "members": ["111", "333"]}
    make_civ(fake_client, 111, "U", union=union)
    make_civ(fake_client, 333, "U", union=union)
    make_civ(fake_client, 222, "Targetland")
    result = execute_operation(db, "111", "222", "steal",
                               now=NOW, rng=FakeRng([0.0]))
    assert result["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 5125
    assert civ(fake_client, 333)["resources"]["gold"] == 5125
    # Spying on a union-mate is rejected.
    result = execute_operation(db, "111", "333", "scout",
                               now=NOW + timedelta(hours=3),
                               rng=FakeRng([0.0]))
    assert result["reason"] == "same_union"


# ---------------- simulated Discord ----------------

class FakeUser:
    def __init__(self, uid, dm_fails=False):
        self.id = int(uid)
        self.name = f"user{uid}"
        self.mention = f"<@{uid}>"
        self.bot = False
        self.dm_fails = dm_fails
        self.dms = []

    async def send(self, content=None, **kwargs):
        if self.dm_fails:
            raise RuntimeError("DMs closed")
        self.dms.append(content)


class FakeMessage:
    async def edit(self, **kwargs):
        return self


class FakeChannel:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append(content)
        return FakeMessage()


class FakeCtx:
    def __init__(self, author):
        self.author = author
        self.channel = FakeChannel()
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})
        return FakeMessage()


class FakeResponse:
    def __init__(self):
        self.deferred = False
        self.messages = []

    async def defer(self, **kwargs):
        self.deferred = True

    async def send_message(self, content=None, **kwargs):
        self.messages.append(content)


class FakeInteraction:
    def __init__(self, user, channel):
        self.user = user
        self.channel = channel
        self.response = FakeResponse()
        self.edits = []

    async def edit_original_response(self, **kwargs):
        self.edits.append(kwargs)
        return FakeMessage()


class FakeBot:
    def __init__(self, db, users=None):
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()
        self.users = users or {}

    def get_user(self, uid):
        return self.users.get(int(uid))

    async def fetch_user(self, uid):
        return self.users.get(int(uid))


def make_cog(db, rng_values, users=None):
    bot = FakeBot(db, users)
    cog = EspionageCog(bot, rng=FakeRng(rng_values), now_fn=lambda: NOW)
    return bot, cog


def button(view, label_prefix):
    return next(c for c in view.children
                if (c.label or "").startswith(label_prefix))


def test_button_flow_steal(world, fake_client):
    bot, cog = make_cog(world, [0.0])
    attacker, target = FakeUser(111), FakeUser(222)
    ctx = FakeCtx(attacker)

    async def scenario():
        await cog.spy.callback(cog, ctx, target=target)
        view = ctx.sent[0]["view"]
        interaction = FakeInteraction(attacker, ctx.channel)
        await button(view, "Steal").callback(interaction)
        return view, interaction

    view, interaction = asyncio.run(scenario())
    embed = interaction.edits[0]["embed"]
    assert "Steal success" in embed.title
    assert civ(fake_client, 222)["resources"]["gold"] == 4800
    assert all(c.disabled for c in view.children)
    # Anonymous heads-up to target, no DM (not caught).
    assert any("<@222>" in (s or "") and "culprit unknown" in s
               for s in ctx.channel.sent)


def test_caught_notifies_channel_and_dm_safely(world, fake_client):
    target_user = FakeUser(222, dm_fails=True)   # closed DMs must not break
    bot, cog = make_cog(world, [0.99], users={222: target_user})
    ctx = FakeCtx(FakeUser(111))
    asyncio.run(cog.spy.callback(cog, ctx, target=FakeUser(222),
                                 operation="steal"))
    assert "Caught" in ctx.sent[0]["embed"].title
    assert any("<@222>" in (s or "") and "Attackia" in s
               for s in ctx.channel.sent)
    # With DMs open, the target also gets the DM.
    target_user.dm_fails = False
    bot2, cog2 = make_cog(world, [0.99], users={222: target_user})
    ctx2 = FakeCtx(FakeUser(333))
    make_civ(fake_client, 333, "Thirdland")
    asyncio.run(cog2.spy.callback(cog2, ctx2, target=FakeUser(222),
                                  operation="sabotage"))
    assert target_user.dms and "Thirdland" in target_user.dms[0]


def test_spyname_direct_and_menu(world, fake_client):
    bot, cog = make_cog(world, [0.0])
    ctx = FakeCtx(FakeUser(111))
    asyncio.run(cog.spyname.callback(cog, ctx, query="targetland scout"))
    assert "Scout success" in ctx.sent[0]["embed"].title
    ctx2 = FakeCtx(FakeUser(111))
    asyncio.run(cog.spyname.callback(cog, ctx2, query="Nopeistan"))
    assert "No civilization named" in ctx2.sent[0]["content"]
    ctx3 = FakeCtx(FakeUser(111))
    asyncio.run(cog.spy.callback(cog, ctx3))     # usage, no target
    assert "Espionage" in ctx3.sent[0]["embed"].title


def test_hybrid_registered():
    names = {c.name for c in EspionageCog.__cog_commands__}
    assert {"spy", "spyname"} <= names
    spy = next(c for c in EspionageCog.__cog_commands__ if c.name == "spy")
    assert spy.app_command is not None
