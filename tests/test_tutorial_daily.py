"""Tutorial + daily streak: unit + simulated-Discord integration.

Reuses the fake Firestore from conftest and the fake Discord
ctx/interaction/button patterns from test_integration_local.
"""
import asyncio
from datetime import date, datetime, timedelta, timezone

import discord
import pytest

from bot import daily as daily_core
from bot import tutorial as tut
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager

try:  # reuse the integration harness fakes when importable
    from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                        FakeUser, button, run)
except ImportError:  # pragma: no cover - fallback mirrors that harness
    class FakeUser:
        def __init__(self, uid):
            self.id, self.name, self.bot = int(uid), f"user{uid}", False
            self.display_name, self.mention = self.name, f"<@{uid}>"

    class FakeMessage:
        def __init__(self, channel=None):
            self.channel, self.edits = channel, []

        async def edit(self, **kwargs):
            self.edits.append(kwargs)
            return self

    class FakeCtx:
        def __init__(self, author):
            self.author, self.sent = author, []
            self.command = self.interaction = None

        async def send(self, content=None, **kwargs):
            msg = FakeMessage()
            self.sent.append({"content": content, "message": msg, **kwargs})
            return msg

    class FakeResponse:
        def __init__(self):
            self.messages, self.edits, self.deferred = [], [], False

        async def send_message(self, content=None, **kwargs):
            self.messages.append({"content": content, **kwargs})

        async def edit_message(self, **kwargs):
            self.edits.append(kwargs)

        async def defer(self, **kwargs):
            self.deferred = True

    class FakeInteraction:
        def __init__(self, user):
            self.user, self.response = user, FakeResponse()
            self.original_edits = []

        async def edit_original_response(self, **kwargs):
            self.original_edits.append(kwargs)

    class FakeBot:
        def __init__(self, db):
            self.db = db
            self.adb = AsyncDatabase(db)
            self.civ_manager = CivilizationManager(db)
            self.aciv = AsyncFacade(self.civ_manager)
            self.user_locks = UserLockRegistry()

    def button(view, label):
        return next(c for c in view.children
                    if isinstance(c, discord.ui.Button) and c.label == label)

    def run(coro):
        return asyncio.run(coro)


NOW = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
TODAY = NOW.date()


def seed_starter(fake_client, uid=111, created_at=None, **extra):
    """A brand-new civ exactly as Database.create_civilization makes."""
    data = {
        "name": "Newland", "ideology": None, "region": None,
        "resources": {"gold": 500, "food": 300, "stone": 100, "wood": 100},
        "population": {"citizens": 100, "happiness": 50, "hunger": 0,
                       "employed": 50},
        "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
        "territory": {"land_size": 1000},
        "hyper_items": ["Anti-Nuke Shield"], "bonuses": {},
        "owned_territories": [], "purchased_cards": [], "union": None,
        "victory_achieved": False,
        "created_at": (created_at or NOW).isoformat(),
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


def gold_of(fake_client, uid=111):
    return fake_client.data["civilizations"][str(uid)]["resources"]["gold"]


# ---------------------------------------------------------- tutorial unit
def test_balance_numbers():
    assert tut.TOTAL_REWARD == 1350          # ~one quest day, one-time
    assert tut.VETERAN_TOTAL_CAP == 225
    assert len(tut.STEPS) == 9
    assert daily_core.REWARDS == [100, 125, 150, 175, 200, 250, 350]
    assert max(daily_core.REWARDS) < 750     # below quest income/day
    assert daily_core.WEEK_TOTAL == 1350


def test_step_detection_from_state_and_actions():
    civ = seed_starter_data = {
        "resources": {"gold": 500, "food": 300, "wood": 100, "stone": 100},
        "military": {"soldiers": 10, "tech_level": 1},
        "owned_territories": [], "bonuses": {}, "hyper_items": ["x"],
    }
    rows = {r["step"]["id"]: r for r in tut.evaluate_steps(civ, {})}
    assert rows["founding"]["satisfied"]
    assert not any(rows[s]["satisfied"] for s in
                   ("gather", "tax", "build_buy", "territory_map",
                    "quests", "alliance_trade_spy", "war_justify",
                    "wonders_season"))

    progress = {"actions": ["gather", "tax", "quests"]}
    civ["owned_territories"] = ["France"]
    civ["bonuses"] = {"gather_bonus": 1}
    civ["union"] = {"members": ["111", "222"]}
    civ["war_justifications"] = {"bot:x": {"goal": "conquest"}}
    extras = {"season_snapshot": True}
    rows = {r["step"]["id"]: r
            for r in tut.evaluate_steps(civ, progress, extras)}
    assert all(r["satisfied"] and r["claimable"] for r in rows.values())
    # quest counters also prove steps (today's daily_quests doc)
    assert tut.step_satisfied(
        "territory_map", seed_starter_data, {},
        {"quest_counters": {"map_views": 1}})
    assert tut.actions_for_command("spy") == {"alliance_trade_spy"}
    assert tut.actions_for_command("tutorial") == set()
    assert tut.actions_for_command("daily") == set()


def test_tutorial_claim_pays_once(db, fake_client):
    seed_starter(fake_client)
    for cmd in ("gather", "tax", "store", "map", "quests", "spy",
                "justify", "wonders"):
        tut.record_action(db, "111", cmd, NOW)
    result = tut.claim_tutorial(db, "111", NOW)
    assert result["status"] == "claimed"
    assert len(result["claimed_steps"]) == 9
    assert result["gold"] == 1350
    assert gold_of(fake_client) == 500 + 1350
    # Double claim (double-click / racing .tutorial claim): pays 0.
    again = tut.claim_tutorial(db, "111", NOW)
    assert again["status"] == "nothing" and again["gold"] == 0
    assert gold_of(fake_client) == 1850
    progress = tut.get_progress(db, "111")
    assert progress["completed_at"] and not progress["veteran"]
    assert tut.progress_summary(progress) is None


def test_tutorial_partial_claim_then_rest(db, fake_client):
    seed_starter(fake_client)
    result = tut.claim_tutorial(db, "111", NOW)  # only founding done
    assert result["claimed_steps"] == ["founding"]
    assert result["gold"] == 100
    tut.record_action(db, "111", "gather", NOW)
    result = tut.claim_tutorial(db, "111", NOW)
    assert result["claimed_steps"] == ["gather"] and result["gold"] == 100
    assert gold_of(fake_client) == 700


def test_tutorial_skip_forfeits_and_is_idempotent(db, fake_client):
    seed_starter(fake_client)
    assert tut.skip_tutorial(db, "111", NOW)["status"] == "skipped"
    assert tut.skip_tutorial(db, "111", NOW)["status"] == "already_skipped"
    result = tut.claim_tutorial(db, "111", NOW)
    assert result["status"] == "skipped" and result["gold"] == 0
    assert gold_of(fake_client) == 500
    assert tut.progress_summary(tut.get_progress(db, "111")) is None


def test_existing_player_auto_completes_capped(db, fake_client):
    # Established civ: created long ago, every step already satisfied.
    seed_starter(
        fake_client, created_at=NOW - timedelta(days=90),
        resources={"gold": 9000, "food": 5000, "wood": 5000, "stone": 5000},
        military={"soldiers": 500, "spies": 5, "tech_level": 4},
        owned_territories=["France"], bonuses={"x": 1},
        union={"members": ["111", "222"]}, wonders=["great_pyramid"])
    fake_client.seed("daily_quest_profiles", "111",
                     {"streak": 3, "total_claimed": 20})
    result = tut.claim_tutorial(db, "111", NOW)
    assert result["veteran"] is True
    assert len(result["claimed_steps"]) == 9       # auto-completed
    assert result["gold"] == tut.VETERAN_TOTAL_CAP == 225  # capped
    assert gold_of(fake_client) == 9225


def test_new_player_not_capped_after_slow_start(db, fake_client):
    # Opens tutorial on day 0 (veteran stamped False), claims later.
    civ = seed_starter(fake_client)
    progress, _ = tut.ensure_progress(db, "111", civ, NOW)
    assert progress["veteran"] is False
    later = NOW + timedelta(days=10)
    result = tut.claim_tutorial(db, "111", later)
    assert result["veteran"] is False and result["gold"] == 100


def test_tutorial_no_civ(db, fake_client):
    assert tut.claim_tutorial(db, "999", NOW)["status"] == "no_civ"


# ------------------------------------------------------------- daily unit
def test_daily_claim_once_and_streak_grows(db, fake_client):
    seed_starter(fake_client)
    day = date(2026, 12, 20)
    for i, expected in enumerate(daily_core.REWARDS):
        result = daily_core.claim_daily(db, "111", day + timedelta(days=i))
        assert result["status"] == "claimed"
        assert result["streak"] == i + 1
        assert result["cycle_day"] == i + 1
        assert result["gold"] == expected
        # Same-day second claim pays nothing.
        again = daily_core.claim_daily(db, "111", day + timedelta(days=i))
        assert again["status"] == "already_claimed" and again["gold"] == 0
    assert gold_of(fake_client) == 500 + daily_core.WEEK_TOTAL
    profile = daily_core.get_profile(db, "111")
    assert profile["best_streak"] == 7 and profile["total_claims"] == 7


def test_daily_cycle_wraps_day_8(db, fake_client):
    seed_starter(fake_client)
    day = date(2026, 12, 1)
    for i in range(7):
        daily_core.claim_daily(db, "111", day + timedelta(days=i))
    result = daily_core.claim_daily(db, "111", day + timedelta(days=7))
    assert result["streak"] == 8
    assert result["cycle_day"] == 1
    assert result["gold"] == daily_core.REWARDS[0] == 100
    rows = daily_core.calendar_rows(result["profile"],
                                    day + timedelta(days=7))
    assert rows[0]["state"] == "today_claimed"
    assert all(r["state"] == "upcoming" for r in rows[1:])


def test_daily_streak_breaks_after_missed_day(db, fake_client):
    seed_starter(fake_client)
    day = date(2026, 12, 20)
    daily_core.claim_daily(db, "111", day)
    daily_core.claim_daily(db, "111", day + timedelta(days=1))
    # Skip Dec 22 entirely, claim Dec 23: streak resets to 1.
    info = daily_core.preview(daily_core.get_profile(db, "111"),
                              day + timedelta(days=3))
    assert info["broken"] and info["streak"] == 0
    assert info["next_streak"] == 1 and info["reward_today"] == 100
    result = daily_core.claim_daily(db, "111", day + timedelta(days=3))
    assert result["streak"] == 1 and result["gold"] == 100
    assert result["best_streak"] == 2  # best is remembered


def test_daily_no_civ_consumes_nothing(db, fake_client):
    result = daily_core.claim_daily(db, "999", TODAY)
    assert result["status"] == "no_civ"
    assert daily_core.get_profile(db, "999") == {}


def test_calendar_rows_states():
    today = date(2026, 12, 26)
    # Claimed yesterday at streak 3 -> today is cycle day 4, claimable.
    profile = {"streak": 3, "best_streak": 5,
               "last_claim_date": "2026-12-25"}
    rows = daily_core.calendar_rows(profile, today)
    assert [r["state"] for r in rows] == (
        ["claimed"] * 3 + ["today"] + ["upcoming"] * 3)
    assert rows[3]["reward"] == 175
    # Claimed today at streak 3.
    profile["last_claim_date"] = "2026-12-26"
    rows = daily_core.calendar_rows(profile, today)
    assert [r["state"] for r in rows] == (
        ["claimed"] * 2 + ["today_claimed"] + ["upcoming"] * 4)
    # Broken / never claimed: day 1 today.
    for profile in ({}, {"streak": 4, "best_streak": 4,
                         "last_claim_date": "2026-12-20"}):
        rows = daily_core.calendar_rows(profile, today)
        assert rows[0]["state"] == "today"
        assert all(r["state"] == "upcoming" for r in rows[1:])
    assert daily_core.status_line({}, today) is None
    assert "3 day(s)" in daily_core.status_line(
        {"streak": 3, "best_streak": 5, "last_claim_date": "2026-12-25"},
        today)


# ------------------------------------------------- simulated Discord cogs
@pytest.fixture
def bot(db):
    return FakeBot(db)


def test_tutorial_cog_flow_and_buttons(bot, fake_client):
    from bot.commands.tutorial import TutorialCog
    seed_starter(fake_client, created_at=datetime.now(timezone.utc))
    cog = TutorialCog(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.tutorial.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Tutorial" in embed.title
        assert "Step 1/9" in embed.description
        view = ctx.sent[0]["view"]
        assert view is not None
        # Author-only: another user is denied by the view check.
        stranger = FakeInteraction(FakeUser(222))
        assert await view.interaction_check(stranger) is False
        # Claim button pays founding (100); re-click pays nothing more.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Claim rewards").callback(interaction)
        assert "Tutorial reward claimed" in \
            interaction.original_edits[-1]["content"]
        assert gold_of(fake_client) == 600
        interaction2 = FakeInteraction(FakeUser(111))
        await button(view, "Claim rewards").callback(interaction2)
        assert "No completed steps" in \
            interaction2.original_edits[-1]["content"]
        assert gold_of(fake_client) == 600
        # Next step button advances the focus.
        interaction3 = FakeInteraction(FakeUser(111))
        await button(view, "Next step").callback(interaction3)
        assert "Step 3/9" in \
            interaction3.original_edits[-1]["embed"].description

    run(scenario())


def test_tutorial_cog_skip_and_no_civ(bot, fake_client):
    from bot.commands.tutorial import TutorialCog
    cog = TutorialCog(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(999))  # no civ
        await cog.tutorial.callback(cog, ctx)
        assert ".start" in ctx.sent[0]["content"]
        seed_starter(fake_client, created_at=datetime.now(timezone.utc))
        ctx = FakeCtx(FakeUser(111))
        await cog.tutorial.callback(cog, ctx, action="skip")
        assert "skipped" in ctx.sent[0]["content"]
        ctx = FakeCtx(FakeUser(111))
        await cog.tutorial.callback(cog, ctx, action="claim")
        assert "skipped" in ctx.sent[0]["content"]
        assert gold_of(fake_client) == 500

    run(scenario())


def test_tutorial_listener_records_actions(bot, fake_client):
    from bot.commands.tutorial import TutorialCog
    seed_starter(fake_client, created_at=datetime.now(timezone.utc))
    cog = TutorialCog(bot)

    class Cmd:
        name = "gather"

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        ctx.command = Cmd()
        await cog.on_command_completion(ctx)
        progress = tut.get_progress(bot.db, "111")
        assert progress["actions"] == ["gather"]
        ctx.command = type("C", (), {"name": "tutorial"})()
        await cog.on_command_completion(ctx)
        assert tut.get_progress(bot.db, "111")["actions"] == ["gather"]

    run(scenario())


def test_daily_cog_calendar_claim_button_once(bot, fake_client):
    from bot.commands.tutorial import DailyCog
    seed_starter(fake_client, created_at=datetime.now(timezone.utc))
    today = datetime.now(timezone.utc).date()
    fake_client.seed("daily_streaks", "111", {
        "streak": 2, "best_streak": 4,
        "last_claim_date": (today - timedelta(days=1)).isoformat(),
        "total_claims": 9})
    cog = DailyCog(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.daily.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Daily Login Streak" in embed.title
        calendar = embed.fields[0].value
        assert calendar.count("✅") == 2          # cycle days 1-2 claimed
        assert "🎁 Day 3: 🪙 150 gold" in calendar  # today claimable
        assert "🔒 Day 7" in calendar
        view = ctx.sent[0]["view"]
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Claim daily reward").callback(interaction)
        claimed_embed = interaction.original_edits[-1]["embed"]
        assert "Daily reward claimed" in claimed_embed.description
        assert "+🪙 150 gold" in claimed_embed.description
        assert "3-day streak" in claimed_embed.description
        assert gold_of(fake_client) == 650
        # Second claim the same day (command form): nothing more.
        ctx2 = FakeCtx(FakeUser(111))
        await cog.daily.callback(cog, ctx2, action="claim")
        assert "Already claimed today" in \
            ctx2.sent[0]["embed"].description
        assert gold_of(fake_client) == 650
        # Plain .daily after claiming: no claim button.
        ctx3 = FakeCtx(FakeUser(111))
        await cog.daily.callback(cog, ctx3)
        assert ctx3.sent[0]["view"] is None

    run(scenario())


def test_daily_cog_no_civ(bot):
    from bot.commands.tutorial import DailyCog
    cog = DailyCog(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(999))
        await cog.daily.callback(cog, ctx)
        assert "need a civilization" in ctx.sent[0]["content"]

    run(scenario())
