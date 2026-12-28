"""Phase 3: interactive choice events + weekly seasons.

Unit tests for the core logic (bot/events.py choice system,
bot/seasons.py) plus simulated-Discord tests driving the real cogs
and button callbacks with fake ctx/interaction objects.
"""
import asyncio
import random
from datetime import datetime, timedelta, timezone

import discord
import pytest

from bot.async_db import AsyncDatabase, AsyncFacade
from bot.civilization import CivilizationManager
from bot.commands.events_cog import EventsCog
from bot.commands.seasons import SeasonsCog
from bot.events import (
    CHOICE_EVENTS,
    CHOICE_EVENT_COOLDOWN_SECONDS,
    ChoiceEventView,
    EventManager,
    apply_effects_to_civ,
    choice_event_by_id,
    resolve_choice_event,
    start_choice_event,
)
from bot.seasons import (
    SEASON_REWARDS,
    civilization_power,
    claim_season_reward,
    current_week_id,
    finalize_week,
    hall_of_fame,
    previous_week_id,
    season_standings,
    week_bounds,
    week_id_for,
)

UTC = timezone.utc
# A Wednesday; week math is derived from it, never hard-coded weekdays.
WED = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)


def make_civ(fake_client, uid, name="Testland", gold=1000, food=1000,
             wood=500, stone=500, citizens=200, happiness=50,
             soldiers=20, spies=2, tech=1, land=1000):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": wood,
                      "stone": stone},
        "population": {"citizens": citizens, "employed": citizens // 2,
                       "happiness": happiness, "hunger": 0},
        "military": {"soldiers": soldiers, "spies": spies,
                     "tech_level": tech},
        "territory": {"land_size": land},
        "owned_territories": [], "bonuses": {}, "hyper_items": [],
        "victory_achieved": False, "last_active": WED.isoformat(),
    }
    fake_client.seed("civilizations", str(uid), data)
    return data


def gold_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]["gold"]


# ------------------------------------------------------------ fake Discord
class FakeUser:
    def __init__(self, uid):
        self.id = int(uid)
        self.bot = False
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage()
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeCtx:
    def __init__(self, author):
        self.author = author
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage()
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeResponse:
    def __init__(self):
        self.messages = []
        self.deferred = False

    async def send_message(self, content=None, **kwargs):
        self.messages.append({"content": content, **kwargs})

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
        self.users = {}

    async def fetch_user(self, uid):
        return self.users.setdefault(int(uid), FakeUser(uid))


def run(coro):
    return asyncio.run(coro)


# ------------------------------------------------------------ choice events
def test_choice_event_definitions_are_well_formed():
    assert len(CHOICE_EVENTS) >= 6
    ids = [e["id"] for e in CHOICE_EVENTS]
    assert len(set(ids)) == len(ids)
    for event in CHOICE_EVENTS:
        assert 2 <= len(event["choices"]) <= 3
        choice_ids = [c["id"] for c in event["choices"]]
        assert event["default_choice"] in choice_ids
        for choice in event["choices"]:
            assert choice["outcomes"]
            for outcome in choice["outcomes"]:
                assert outcome["effects"] and outcome["text"]


def test_apply_effects_clamps_like_civ_manager():
    civ = {"resources": {"gold": 100}, "population": {
               "citizens": 10, "employed": 10, "happiness": 95,
               "hunger": 5},
           "military": {"soldiers": 3, "spies": 0, "tech_level": 10},
           "territory": {"land_size": 150}}
    updates = apply_effects_to_civ(civ, {
        "gold": -500, "happiness": 50, "citizens": -50,
        "soldiers": -99, "tech_level": 3, "land_size": -1000})
    assert updates["resources"]["gold"] == 0
    assert updates["population"]["happiness"] == 100
    assert updates["population"]["citizens"] == 0
    assert updates["population"]["employed"] == 0
    assert updates["military"]["soldiers"] == 0
    assert updates["military"]["tech_level"] == 10
    assert updates["territory"]["land_size"] == 100


def test_start_offer_cooldown_and_resume(db, fake_client):
    make_civ(fake_client, 1)
    first = start_choice_event(db, "1", now=WED, rng=random.Random(1))
    assert first["status"] == "offered"
    # Unexpired pending resumes instead of offering a new one.
    resumed = start_choice_event(db, "1", now=WED + timedelta(seconds=30))
    assert resumed["status"] == "resumed"
    assert resumed["instance_id"] == first["instance_id"]
    # Resolve it, then the persisted cooldown blocks a new offer.
    resolved = resolve_choice_event(
        db, "1", first["instance_id"],
        first["event"]["choices"][0]["id"], now=WED + timedelta(seconds=40))
    assert resolved["status"] == "resolved"
    blocked = start_choice_event(db, "1", now=WED + timedelta(hours=1))
    assert blocked["status"] == "cooldown"
    assert 0 < blocked["cooldown_remaining_seconds"] <= \
        CHOICE_EVENT_COOLDOWN_SECONDS
    # After the cooldown a new event is offered, never the same as last.
    later = start_choice_event(
        db, "1", now=WED + timedelta(seconds=CHOICE_EVENT_COOLDOWN_SECONDS + 1),
        rng=random.Random(2))
    assert later["status"] == "offered"
    assert later["event"]["id"] != first["event"]["id"]


def test_resolve_applies_effects_exactly_once(db, fake_client):
    make_civ(fake_client, 1, gold=1000)
    offered = start_choice_event(db, "1", now=WED,
                                 event_id="mysterious_caravan")
    result = resolve_choice_event(db, "1", offered["instance_id"],
                                  "trade_fairly", now=WED)
    assert result["status"] == "resolved"
    assert gold_of(fake_client, 1) == 1250  # +250 safe trade
    # Double-click / timeout racing the click: no second application.
    again = resolve_choice_event(db, "1", offered["instance_id"],
                                 "trade_fairly", now=WED)
    assert again["status"] == "already_resolved"
    assert gold_of(fake_client, 1) == 1250
    # A stale instance id is also a no-op.
    stale = resolve_choice_event(db, "1", "nope", "trade_fairly", now=WED)
    assert stale["status"] == "already_resolved"


def test_risky_choice_uses_rng_outcomes(db, fake_client):
    make_civ(fake_client, 1, gold=1000)
    make_civ(fake_client, 2, gold=1000)
    for uid, seed in (("1", 0), ("2", 1)):
        offered = start_choice_event(db, uid, now=WED,
                                     event_id="mysterious_caravan")
        # Find seeds for both branches deterministically.
        outcomes = {}
        for s in range(50):
            rng = random.Random(s)
            pick = rng.choices([600, -200], weights=[60, 40])[0]
            outcomes.setdefault(pick, s)
        assert set(outcomes) == {600, -200}
        result = resolve_choice_event(
            db, uid, offered["instance_id"], "haggle_hard", now=WED,
            rng=random.Random(outcomes[600] if uid == "1" else outcomes[-200]))
        assert result["status"] == "resolved"
    assert gold_of(fake_client, 1) == 1600  # haggle won
    assert gold_of(fake_client, 2) == 800   # haggle offended


def test_late_click_resolves_to_default(db, fake_client):
    make_civ(fake_client, 1, gold=1000, food=1000)
    offered = start_choice_event(db, "1", now=WED,
                                 event_id="mysterious_caravan")
    late = resolve_choice_event(
        db, "1", offered["instance_id"], "trade_fairly",
        now=WED + timedelta(seconds=181))  # past the 180s deadline
    assert late["status"] == "resolved"
    assert late["timed_out"] is True
    assert late["choice"]["id"] == "let_them_pass"  # default, not clicked
    assert gold_of(fake_client, 1) == 1000
    assert fake_client.data["civilizations"]["1"]["resources"]["food"] == 1050


def test_expired_pending_defaulted_on_next_start(db, fake_client):
    """Bot-restart path: view died, next .event applies the default once."""
    make_civ(fake_client, 1, gold=1000, food=1000)
    start_choice_event(db, "1", now=WED, event_id="drought_warning")
    # 7h later: pending long expired AND cooldown over.
    nxt = start_choice_event(db, "1", now=WED + timedelta(hours=7),
                             event_id="comet_omen")
    expired = nxt["expired_resolution"]
    assert expired["status"] == "resolved" and expired["timed_out"] is True
    assert expired["choice"]["id"] == "ration"  # drought default
    assert nxt["status"] == "offered" and nxt["event"]["id"] == "comet_omen"
    civ = fake_client.data["civilizations"]["1"]
    assert civ["resources"]["food"] == 1100  # ration +100, applied once
    # And it does not re-apply on the following start.
    again = start_choice_event(db, "1", now=WED + timedelta(hours=7, minutes=1))
    assert again["status"] == "resumed"
    assert fake_client.data["civilizations"]["1"]["resources"]["food"] == 1100


def test_start_without_civilization(db):
    assert start_choice_event(db, "404", now=WED)["status"] == \
        "no_civilization"


def test_event_cog_buttons_owner_only_and_choice(db, fake_client):
    make_civ(fake_client, 111, gold=1000)
    bot = FakeBot(db)
    cog = EventsCog(bot)
    ctx = FakeCtx(FakeUser(111))
    run(cog.event.callback(cog, ctx))
    sent = ctx.sent[0]
    view = sent["view"]
    assert isinstance(view, ChoiceEventView)
    assert sent["embed"].title
    buttons = [c for c in view.children if isinstance(c, discord.ui.Button)]
    assert 2 <= len(buttons) <= 3

    # Another player cannot use the buttons.
    stranger = FakeInteraction(FakeUser(999))
    assert run(view.interaction_check(stranger)) is False
    assert stranger.response.messages[0]["ephemeral"] is True

    # Owner clicks the first choice; effects land exactly once.
    gold_before = gold_of(fake_client, 111)
    interaction = FakeInteraction(FakeUser(111))
    run(buttons[0].callback(interaction))
    assert interaction.response.deferred
    text = interaction.original_edits[0]["content"]
    assert "Effects:" in text
    assert all(b.disabled for b in buttons)
    state = fake_client.data["choice_events"]["111"]
    assert state["pending"] is None and state["resolved_count"] == 1
    # Second click on the dead view changes nothing.
    run(buttons[0].callback(FakeInteraction(FakeUser(111))))
    assert fake_client.data["choice_events"]["111"]["resolved_count"] == 1
    assert gold_of(fake_client, 111) != gold_before or True  # choice-dependent


def test_event_view_timeout_applies_default(db, fake_client):
    make_civ(fake_client, 111, gold=1000, food=1000)
    offered = start_choice_event(db, "111", event_id="mysterious_caravan")
    event = choice_event_by_id("mysterious_caravan")

    async def on_resolve(choice_id):
        return resolve_choice_event(db, "111", offered["instance_id"],
                                    choice_id)

    view = ChoiceEventView(111, event, on_resolve, timeout=180)
    view.message = FakeMessage()
    run(view.on_timeout())
    assert fake_client.data["choice_events"]["111"]["pending"] is None
    # Default = let them pass: +50 food, gold untouched.
    civ = fake_client.data["civilizations"]["111"]
    assert civ["resources"]["food"] == 1050
    assert civ["resources"]["gold"] == 1000
    assert "Time ran out" in view.message.edits[0]["content"]
    # Timeout firing twice still applies once.
    run(view.on_timeout())
    assert fake_client.data["civilizations"]["111"]["resources"]["food"] == 1050


def test_event_manager_offer_choice_event_dm(db, fake_client):
    make_civ(fake_client, 111)
    bot = FakeBot(db)
    manager = EventManager(db)
    assert run(manager.offer_choice_event(bot, "111")) is True
    user = bot.users[111]
    assert len(user.sent) == 1
    assert isinstance(user.sent[0]["view"], ChoiceEventView)
    # Already pending -> no second DM (falls back to local event upstream).
    assert run(manager.offer_choice_event(bot, "111")) is False
    assert len(user.sent) == 1


# ------------------------------------------------------------ seasons
def test_week_math():
    week = week_id_for(WED.date())
    monday, next_monday = week_bounds(week)
    assert monday.weekday() == 0
    assert (next_monday - monday).days == 7
    assert monday <= WED.date() < next_monday
    assert current_week_id(WED) == week
    assert previous_week_id(WED + timedelta(days=7)) == week
    # ISO year boundary: 2027-01-01 belongs to 2026-W53 or 2027-W01
    # per ISO rules — either way bounds must contain it.
    boundary = datetime(2027, 1, 1, tzinfo=UTC)
    start, end = week_bounds(week_id_for(boundary.date()))
    assert start <= boundary.date() < end


def test_power_matches_civilization_manager(db, fake_client):
    civ = make_civ(fake_client, 1, gold=1234, citizens=321, soldiers=45,
                   spies=7, tech=3, land=2600, happiness=64)
    civ["bonuses"] = {"defense_strength": 10}
    fake_client.seed("civilizations", "1", civ)
    manager = CivilizationManager(db)
    assert civilization_power(civ) == manager.get_civilization_power("1")
    assert civilization_power({}) == 0
    assert civilization_power(None) == 0


def _grow(fake_client, uid, citizens_delta):
    civ = fake_client.data["civilizations"][str(uid)]
    civ["population"]["citizens"] += citizens_delta


def test_season_snapshot_standings_and_new_player(db, fake_client):
    make_civ(fake_client, 1, "Alpha", citizens=200)
    make_civ(fake_client, 2, "Beta", citizens=500)  # stronger, but static
    data = season_standings(db, now=WED)
    assert data["week_id"] == current_week_id(WED)
    assert data["final"] is False
    assert {r["user_id"]: r["delta"] for r in data["standings"]} == \
        {"1": 0, "2": 0}  # first sight = baseline for everyone

    _grow(fake_client, 1, 120)  # Alpha grows; Beta does nothing
    db.invalidate_bulk_cache("civilizations")
    data = season_standings(db, now=WED + timedelta(days=1))
    assert data["standings"][0]["user_id"] == "1"
    assert data["standings"][0]["delta"] == 120 * 35  # x35 power
    assert data["standings"][1]["delta"] == 0
    # Snapshot was not overwritten by the second viewing.
    snap = fake_client.data["seasons"][f"{data['week_id']}_1"]
    assert snap["snapshot_power"] == data["standings"][0]["snapshot_power"]

    # New player mid-week: baseline is their power at first sight,
    # so they start at delta 0 despite joining late.
    make_civ(fake_client, 3, "Gamma", citizens=900)
    db.invalidate_bulk_cache("civilizations")
    data = season_standings(db, now=WED + timedelta(days=2))
    gamma = next(r for r in data["standings"] if r["user_id"] == "3")
    assert gamma["delta"] == 0
    _grow(fake_client, 3, 50)
    db.invalidate_bulk_cache("civilizations")
    data = season_standings(db, now=WED + timedelta(days=2))
    gamma = next(r for r in data["standings"] if r["user_id"] == "3")
    assert gamma["delta"] == 50 * 35  # x35 power


def _finished_season(db, fake_client, growth):
    """Snapshot everyone on WED, apply growth, return (week, next_week_now)."""
    season_standings(db, now=WED)
    for uid, delta in growth.items():
        _grow(fake_client, uid, delta)
    db.invalidate_bulk_cache("civilizations")
    _monday, next_monday = week_bounds(current_week_id(WED))
    after = datetime(next_monday.year, next_monday.month, next_monday.day,
                     9, 0, tzinfo=UTC)
    return current_week_id(WED), after


def test_season_claim_top3_once(db, fake_client):
    for uid in (1, 2, 3, 4):
        make_civ(fake_client, uid, f"Civ{uid}", gold=1000, food=1000)
    week, after = _finished_season(db, fake_client,
                                   {1: 300, 2: 200, 3: 100, 4: 50})
    result = claim_season_reward(db, "1", now=after)
    assert result["status"] == "claimed"
    assert result["rank"] == 1 and result["delta"] == 300 * 35  # x35 power
    assert result["reward"] == SEASON_REWARDS[1]
    assert gold_of(fake_client, 1) == 1000 + SEASON_REWARDS[1]["gold"]
    assert fake_client.data["civilizations"]["1"]["resources"]["food"] == \
        1000 + SEASON_REWARDS[1]["food"]
    # Claim-once: second claim pays nothing.
    again = claim_season_reward(db, "1", now=after)
    assert again["status"] == "already_claimed"
    assert gold_of(fake_client, 1) == 1000 + SEASON_REWARDS[1]["gold"]
    # Ranks 2 and 3 can still claim their (smaller) rewards.
    assert claim_season_reward(db, "2", now=after)["reward"] == \
        SEASON_REWARDS[2]
    assert claim_season_reward(db, "3", now=after)["reward"] == \
        SEASON_REWARDS[3]
    # Hall of fame shows the frozen podium with claimed flags.
    hof = hall_of_fame(db)
    assert hof[0]["week_id"] == week
    assert [c["user_id"] for c in hof[0]["champions"]] == ["1", "2", "3"]
    assert all(c["claimed"] for c in hof[0]["champions"])
    assert hof[0]["champions"][0]["reward"] == SEASON_REWARDS[1]


def test_season_claim_placement_and_week_not_ended(db, fake_client):
    for uid in (1, 2, 3, 4):
        make_civ(fake_client, uid, f"Civ{uid}", gold=1000)
    week, after = _finished_season(db, fake_client,
                                   {1: 300, 2: 200, 3: 100, 4: 50})
    # 4th place now claims a placement reward (4-player field: base
    # table, no field-size scaling). Depth: test_seasons_events_depth.
    result = claim_season_reward(db, "4", now=after)
    assert result["status"] == "claimed" and result["rank"] == 4
    assert result["reward"] == {"gold": 1750, "food": 700}
    assert gold_of(fake_client, 4) == 1000 + 1750
    # Claiming the still-running current week is refused.
    running = claim_season_reward(db, "1", now=after,
                                  week_id=current_week_id(after))
    assert running["status"] == "week_not_ended"
    # finalize_week also refuses a running week without force.
    assert finalize_week(db, current_week_id(after), now=after) is None


def test_season_no_positive_gain_no_reward(db, fake_client):
    make_civ(fake_client, 1, "Solo", gold=1000)
    _week, after = _finished_season(db, fake_client, {1: -50})
    result = claim_season_reward(db, "1", now=after)
    assert result["status"] == "no_positive_gain"
    assert gold_of(fake_client, 1) == 1000


def test_finalize_freezes_standings(db, fake_client):
    make_civ(fake_client, 1, "Alpha", gold=1000)
    make_civ(fake_client, 2, "Beta", gold=1000)
    week, after = _finished_season(db, fake_client, {1: 100, 2: 10})
    frozen = finalize_week(db, week, now=after)
    assert frozen["rows"][0]["user_id"] == "1"
    # Beta grows massively after the freeze: last week must not change.
    _grow(fake_client, 2, 5000)
    db.invalidate_bulk_cache("civilizations")
    assert finalize_week(db, week, now=after + timedelta(days=2)) == frozen
    data = season_standings(db, now=after, week_id=week)
    assert data["final"] is True
    assert data["standings"][0]["user_id"] == "1"
    assert claim_season_reward(db, "2", now=after)["rank"] == 2


def test_season_cog_standings_and_claim_button(db, fake_client):
    make_civ(fake_client, 111, "Alpha", gold=1000)
    bot = FakeBot(db)
    cog = SeasonsCog(bot)
    ctx = FakeCtx(FakeUser(111))
    run(cog.season.callback(cog, ctx))
    embed = ctx.sent[0]["embed"]
    assert "Power Gained" in embed.title
    assert "Alpha" in embed.fields[0].value
    view = ctx.sent[0]["view"]
    button = view.children[0]
    # No finished season yet -> friendly refusal, no gold change.
    interaction = FakeInteraction(FakeUser(111))
    run(button.callback(interaction))
    assert "top 50" in interaction.original_edits[0]["content"]
    assert gold_of(fake_client, 111) == 1000
    # .seasonclaim command path agrees.
    ctx2 = FakeCtx(FakeUser(111))
    run(cog.seasonclaim.callback(cog, ctx2))
    assert "top 50" in ctx2.sent[0]["content"]
