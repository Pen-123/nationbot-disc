"""Roadmap depth: scaled season rewards + chained choice events.

Seasons: placement tiers (1-10) scaled by field size, flat
participation reward (11-50), cosmetic titles, idempotent claims,
frozen rewards, and the anti-loop current-week baseline adjustment.
Events: outcomes that schedule a follow-up ~24h later, persisted as
event_chains_pending on the civilization doc, delivered exactly once
ahead of the cooldown but consuming the event slot, depth 1 only.
"""
import random
from datetime import datetime, timedelta, timezone

from bot.events import (
    CHOICE_EVENTS,
    FOLLOW_UP_EVENTS,
    MAX_PENDING_CHAINS,
    choice_event_by_id,
    due_chain,
    pending_chains,
    pick_choice_event,
    resolve_choice_event,
    start_choice_event,
)
from bot.seasons import (
    PARTICIPATION_REWARD,
    PLACEMENT_REWARDS,
    SEASON_REWARDS,
    claim_season_reward,
    current_week_id,
    field_multiplier,
    finalize_week,
    hall_of_fame,
    season_reward_for,
    season_standings,
    week_bounds,
)

UTC = timezone.utc
WED = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)


def make_civ(fake_client, uid, name="Testland", gold=1000, food=1000,
             citizens=200, **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": 500,
                      "stone": 500},
        "population": {"citizens": citizens, "employed": citizens // 2,
                       "happiness": 50, "hunger": 0},
        "military": {"soldiers": 20, "spies": 2, "tech_level": 1},
        "territory": {"land_size": 1000},
        "owned_territories": [], "bonuses": {}, "hyper_items": [],
        "victory_achieved": False, "last_active": WED.isoformat(),
        **extra,
    }
    fake_client.seed("civilizations", str(uid), data)
    return data


def civ_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]


def gold_of(fake_client, uid):
    return civ_of(fake_client, uid)["resources"]["gold"]


# ------------------------------------------------------------ seasons
def test_field_multiplier_and_reward_scaling():
    assert field_multiplier(0) == 1.0
    assert field_multiplier(4) == 1.0
    assert field_multiplier(5) == 1.05
    assert field_multiplier(10) == 1.3
    assert field_multiplier(19) == 1.75
    assert field_multiplier(500) == 1.75  # capped

    # Placement table is strictly decreasing in gold. SEASON_REWARDS
    # stays podium-only (the cog renders a medal per entry).
    base = {**SEASON_REWARDS, **PLACEMENT_REWARDS}
    golds = [base[r]["gold"] for r in sorted(base)]
    assert golds == sorted(golds, reverse=True)
    assert set(base) == set(range(1, 11))
    assert set(SEASON_REWARDS) == {1, 2, 3}

    # Rank 1 scales with the field; small fields get the base table.
    assert season_reward_for(1, participants=4, delta=10) == \
        SEASON_REWARDS[1]
    assert season_reward_for(1, participants=10, delta=10) == \
        {"gold": 6500, "food": 2600}          # x1.30
    assert season_reward_for(1, participants=19, delta=10) == \
        {"gold": 8750, "food": 3500}          # x1.75 cap
    assert season_reward_for(10, participants=10, delta=10) == \
        {"gold": 520, "food": 210}            # 400/160 x1.30, nearest 10
    # Participation is flat whatever the field (anti alt-padding).
    assert season_reward_for(11, participants=11, delta=10) == \
        PARTICIPATION_REWARD
    assert season_reward_for(50, participants=500, delta=10) == \
        PARTICIPATION_REWARD
    # No positive gain, no reward, at any rank.
    assert season_reward_for(1, participants=20, delta=0) == {}
    assert season_reward_for(11, participants=20, delta=-5) == {}
    assert season_reward_for(0, participants=20, delta=10) == {}


def _finished_season(db, fake_client, growth):
    """Snapshot on WED, grow citizens per uid, return (week, after)."""
    season_standings(db, now=WED)
    for uid, delta in growth.items():
        civ_of(fake_client, uid)["population"]["citizens"] += delta
    db.invalidate_bulk_cache("civilizations")
    _monday, next_monday = week_bounds(current_week_id(WED))
    after = datetime(next_monday.year, next_monday.month, next_monday.day,
                     9, 0, tzinfo=UTC)
    return current_week_id(WED), after


def test_placement_participation_claims_and_idempotence(db, fake_client):
    for uid in range(1, 13):
        make_civ(fake_client, uid, f"Civ{uid}")
    # 12 participants -> multiplier 1 + 8*0.05 = 1.40 for ranks 1-10.
    growth = {uid: (13 - uid) * 100 for uid in range(1, 13)}
    week, after = _finished_season(db, fake_client, growth)

    # Rank 4 (placement): 1750/700 x1.40, finalist title recorded.
    result = claim_season_reward(db, "4", now=after)
    assert result["status"] == "claimed"
    assert result["tier"] == "placement" and result["rank"] == 4
    assert result["participants"] == 12 and result["multiplier"] == 1.4
    assert result["reward"] == {"gold": 2450, "food": 980}
    assert gold_of(fake_client, 4) == 1000 + 2450
    civ4 = civ_of(fake_client, 4)
    assert civ4["season_title"] == f"🏁 Season Finalist ({week})"
    assert civ4["season_titles"] == [
        {"week_id": week, "rank": 4, "title": "🏁 Season Finalist"}]
    # Frozen row + claim doc carry the exact paid reward/title.
    row4 = next(r for r in fake_client.data["season_results"][week]["rows"]
                if r["user_id"] == "4")
    assert row4["claimed"] is True
    assert row4["claimed_reward"] == {"gold": 2450, "food": 980}
    claim_doc = fake_client.data["seasons"][f"{week}_4"]
    assert claim_doc["claimed_reward"] == {"gold": 2450, "food": 980}
    assert claim_doc["claimed_tier"] == "placement"

    # Rank 11 (participation): flat reward, no title.
    result = claim_season_reward(db, "11", now=after)
    assert result["status"] == "claimed"
    assert result["tier"] == "participation" and result["title"] is None
    assert result["reward"] == PARTICIPATION_REWARD
    assert gold_of(fake_client, 11) == 1000 + 250
    assert "season_title" not in civ_of(fake_client, 11)

    # Double-claims pay nothing and report the stored reward.
    for uid, paid in (("4", 3450), ("11", 1250)):
        again = claim_season_reward(db, uid, now=after)
        assert again["status"] == "already_claimed"
        assert again["reward"]
        assert gold_of(fake_client, uid) == paid
    assert len(civ_of(fake_client, 4)["season_titles"]) == 1

    # A player never ranked that week has nothing to claim.
    make_civ(fake_client, 99, "Latecomer")
    db.invalidate_bulk_cache("civilizations")
    assert claim_season_reward(db, "99", now=after)["status"] == \
        "not_rewarded"


def test_champion_title_and_hall_of_fame_scaled_reward(db, fake_client):
    for uid in range(1, 11):
        make_civ(fake_client, uid, f"Civ{uid}")
    growth = {uid: (11 - uid) * 100 for uid in range(1, 11)}
    week, after = _finished_season(db, fake_client, growth)
    finalize_week(db, week, now=after)
    # 10 participants -> x1.30, shown in the hall before any claim.
    hof = hall_of_fame(db)
    assert hof[0]["participants"] == 10
    assert hof[0]["champions"][0]["reward"] == {"gold": 6500, "food": 2600}
    assert hof[0]["champions"][0]["title"] == "🏆 Season Champion"

    result = claim_season_reward(db, "1", now=after)
    assert result["reward"] == {"gold": 6500, "food": 2600}
    assert civ_of(fake_client, 1)["season_titles"] == [
        {"week_id": week, "rank": 1, "title": "🏆 Season Champion"}]
    assert hall_of_fame(db)[0]["champions"][0]["claimed"] is True


def test_frozen_reward_survives_table_changes(db, fake_client, monkeypatch):
    for uid in (1, 2, 3, 4):
        make_civ(fake_client, uid, f"Civ{uid}")
    week, after = _finished_season(
        db, fake_client, {1: 300, 2: 200, 3: 100, 4: 50})
    finalize_week(db, week, now=after)
    import bot.seasons as seasons
    monkeypatch.setitem(seasons._BASE_REWARDS, 1,
                        {"gold": 99999, "food": 99999})
    result = claim_season_reward(db, "1", now=after)
    assert result["reward"] == {"gold": 5000, "food": 2000}  # frozen


def test_claim_does_not_inflate_current_season(db, fake_client):
    make_civ(fake_client, 1, "Alpha")
    week, after = _finished_season(db, fake_client, {1: 300})
    # First sight this week snapshots the pre-claim power.
    standings = season_standings(db, now=after)
    assert standings["standings"][0]["delta"] == 0
    baseline = standings["standings"][0]["snapshot_power"]

    result = claim_season_reward(db, "1", now=after)
    assert result["status"] == "claimed"
    assert gold_of(fake_client, 1) == 1000 + 5000
    # The prize is resources (= power), but the current baseline rose
    # by exactly that power, so this week's delta is still 0.
    db.invalidate_bulk_cache("civilizations")
    standings = season_standings(db, now=after + timedelta(hours=1))
    assert standings["standings"][0]["delta"] == 0
    # (5000 gold + 2000 food) // 25 = 280 legacy power, x35 rescale.
    assert standings["standings"][0]["snapshot_power"] == baseline + 280 * 35


def test_no_positive_gain_at_participation_rank(db, fake_client):
    for uid in range(1, 13):
        make_civ(fake_client, uid, f"Civ{uid}")
    growth = {uid: (12 - uid) * 100 for uid in range(1, 12)}
    growth[12] = 0  # ranked 12th, grew nothing
    _week, after = _finished_season(db, fake_client, growth)
    result = claim_season_reward(db, "12", now=after)
    assert result["status"] == "no_positive_gain"
    assert result["rank"] == 12 and result["tier"] == "participation"
    assert gold_of(fake_client, 12) == 1000


# ------------------------------------------------------------ chained events
def test_follow_up_definitions_well_formed_and_not_in_random_pool():
    random_ids = {e["id"] for e in CHOICE_EVENTS}
    follow_ids = {e["id"] for e in FOLLOW_UP_EVENTS}
    assert len(FOLLOW_UP_EVENTS) >= 3
    assert not (random_ids & follow_ids)
    for event in FOLLOW_UP_EVENTS:
        assert 2 <= len(event["choices"]) <= 3
        assert event["default_choice"] in \
            [c["id"] for c in event["choices"]]
        for choice in event["choices"]:
            for outcome in choice["outcomes"]:
                assert outcome["effects"] and outcome["text"]
                assert "chain" not in outcome  # depth 1: never re-chains
    # At least 3 chains, each from a non-default choice to a real
    # follow-up whose context references the original choice.
    chains = []
    for event in CHOICE_EVENTS:
        for choice in event["choices"]:
            for outcome in choice["outcomes"]:
                if outcome.get("chain"):
                    chains.append((event, choice, outcome["chain"]))
    assert len(chains) >= 3
    for event, choice, chain in chains:
        assert choice["id"] != event["default_choice"]
        assert chain["follow_up_event_id"] in follow_ids
        assert chain["context"] and chain["delay_hours"] == 24
    # The random picker can never surface a follow-up.
    rng = random.Random(7)
    assert all(pick_choice_event(rng)["id"] in random_ids
               for _ in range(200))


def _resolve(db, uid, event_id, choice_id, now):
    offered = start_choice_event(db, uid, now=now, event_id=event_id)
    assert offered["status"] == "offered", offered
    result = resolve_choice_event(db, uid, offered["instance_id"],
                                  choice_id, now=now)
    assert result["status"] == "resolved", result
    return result


def test_chain_scheduled_on_civ_doc_and_delivered_next_day(db, fake_client):
    make_civ(fake_client, 1, gold=1000)
    result = _resolve(db, "1", "mysterious_caravan", "trade_fairly", WED)
    chain = result["scheduled_chain"]
    assert chain["chain_id"] == "caravan_guild"
    assert chain["follow_up_event_id"] == "caravan_guild_returns"
    assert chain["source_event_id"] == "mysterious_caravan"
    assert chain["source_choice_id"] == "trade_fairly"
    assert "traded fairly" in chain["context"]
    assert chain["scheduled_at"] == WED.isoformat()
    assert chain["due_at"] == (WED + timedelta(hours=24)).isoformat()
    # Persisted on the civilization doc, exactly that shape.
    assert civ_of(fake_client, 1)["event_chains_pending"] == [chain]
    assert pending_chains(civ_of(fake_client, 1)) == [chain]
    assert due_chain(civ_of(fake_client, 1), WED + timedelta(hours=23)) \
        is None
    assert due_chain(civ_of(fake_client, 1), WED + timedelta(hours=24)) \
        == chain

    # An intervening regular event (23h later) neither eats nor is
    # replaced by the not-yet-due chain; resolving it starts a fresh
    # 6h cooldown that the due chain must then jump.
    offered = start_choice_event(db, "1", now=WED + timedelta(hours=23),
                                 rng=random.Random(3))
    assert offered["status"] == "offered"
    assert offered["is_follow_up"] is False
    assert offered["event"]["id"] != "caravan_guild_returns"
    assert civ_of(fake_client, 1)["event_chains_pending"] == [chain]
    resolve_choice_event(db, "1", offered["instance_id"],
                         offered["event"]["default_choice"],
                         now=WED + timedelta(hours=23))

    # Due: offered ahead of the cooldown, popped exactly once.
    follow = start_choice_event(db, "1", now=WED + timedelta(hours=24))
    assert follow["status"] == "offered" and follow["is_follow_up"] is True
    assert follow["event"]["id"] == "caravan_guild_returns"
    assert "traded fairly" in follow["event"]["chain_context"]
    assert follow["chain"] == chain
    assert civ_of(fake_client, 1)["event_chains_pending"] == []
    pending = fake_client.data["choice_events"]["1"]["pending"]
    assert pending["event_id"] == "caravan_guild_returns"
    assert pending["chain"] == chain

    # Resuming re-presents the follow-up with its context, same instance.
    resumed = start_choice_event(db, "1",
                                 now=WED + timedelta(hours=24, minutes=1))
    assert resumed["status"] == "resumed"
    assert resumed["instance_id"] == follow["instance_id"]
    assert "traded fairly" in resumed["event"]["chain_context"]

    gold_before = gold_of(fake_client, 1)
    resolved = resolve_choice_event(
        db, "1", follow["instance_id"], "accept_gift",
        now=WED + timedelta(hours=24, minutes=2))
    assert resolved["status"] == "resolved"
    assert resolved["chain"] == chain
    assert resolved["scheduled_chain"] is None  # no re-chain
    assert gold_of(fake_client, 1) == gold_before + 150
    assert civ_of(fake_client, 1)["event_chains_pending"] == []
    # Double-resolve pays nothing more.
    assert resolve_choice_event(
        db, "1", follow["instance_id"], "accept_gift",
        now=WED + timedelta(hours=24, minutes=3))["status"] == \
        "already_resolved"
    assert gold_of(fake_client, 1) == gold_before + 150
    # The follow-up consumed the event slot: regular events cool down.
    blocked = start_choice_event(db, "1", now=WED + timedelta(hours=25))
    assert blocked["status"] == "cooldown"


def test_other_chains_schedule_and_resolve(db, fake_client):
    # Drought grain purchase -> surplus market next day.
    make_civ(fake_client, 1, gold=1000, food=1000)
    result = _resolve(db, "1", "drought_warning", "buy_grain", WED)
    assert result["scheduled_chain"]["follow_up_event_id"] == \
        "grain_surplus_market"
    follow = start_choice_event(db, "1", now=WED + timedelta(days=1))
    assert follow["event"]["id"] == "grain_surplus_market"
    assert "bought grain" in follow["chain"]["context"]
    resolved = resolve_choice_event(db, "1", follow["instance_id"],
                                    "sell_surplus",
                                    now=WED + timedelta(days=1))
    assert resolved["status"] == "resolved"
    assert gold_of(fake_client, 1) == 1000 - 300 + 350
    assert civ_of(fake_client, 1)["resources"]["food"] == 1000 + 500 - 300

    # Welcoming refugees -> the new district next day.
    make_civ(fake_client, 2, gold=1000)
    result = _resolve(db, "2", "refugee_column", "welcome_them", WED)
    assert result["scheduled_chain"]["follow_up_event_id"] == \
        "refugees_settle"
    follow = start_choice_event(db, "2", now=WED + timedelta(days=1))
    assert follow["event"]["id"] == "refugees_settle"
    resolved = resolve_choice_event(db, "2", follow["instance_id"],
                                    "fund_district",
                                    now=WED + timedelta(days=1))
    assert resolved["status"] == "resolved"
    assert gold_of(fake_client, 2) == 700
    assert civ_of(fake_client, 2)["event_chains_pending"] == []


def test_follow_up_timeout_applies_default_and_never_rechains(
        db, fake_client):
    make_civ(fake_client, 1, gold=1000)
    _resolve(db, "1", "bandit_envoy", "pay_tribute", WED)
    follow = start_choice_event(db, "1", now=WED + timedelta(days=1))
    assert follow["event"]["id"] == "bandits_return"
    assert "paid the bandit chief tribute" in follow["chain"]["context"]
    # Click after the 180s deadline: default (pay again, -200), not hire.
    late = resolve_choice_event(
        db, "1", follow["instance_id"], "hire_the_bandits",
        now=WED + timedelta(days=1, seconds=181))
    assert late["status"] == "resolved" and late["timed_out"] is True
    assert late["choice"]["id"] == "pay_again"
    assert gold_of(fake_client, 1) == 1000 - 300 - 200
    assert late["scheduled_chain"] is None
    assert civ_of(fake_client, 1)["event_chains_pending"] == []


def test_chain_cap_and_unknown_follow_up_dropped(db, fake_client):
    future = (WED + timedelta(days=7)).isoformat()
    seeded = [{"chain_id": f"c{i}", "follow_up_event_id": "bandits_return",
               "source_event_id": "bandit_envoy",
               "source_choice_id": "pay_tribute", "context": "x",
               "scheduled_at": WED.isoformat(), "due_at": future}
              for i in range(MAX_PENDING_CHAINS)]
    make_civ(fake_client, 1, event_chains_pending=list(seeded))
    result = _resolve(db, "1", "mysterious_caravan", "trade_fairly", WED)
    assert result["scheduled_chain"] is None  # cap: dropped, not queued
    assert civ_of(fake_client, 1)["event_chains_pending"] == seeded

    # A due chain whose follow-up definition vanished is dropped and
    # the player gets a normal event instead of being stuck.
    make_civ(fake_client, 2, event_chains_pending=[{
        "chain_id": "gone", "follow_up_event_id": "no_such_event",
        "source_event_id": "x", "source_choice_id": "y", "context": "z",
        "scheduled_at": WED.isoformat(), "due_at": WED.isoformat()}])
    offered = start_choice_event(db, "2", now=WED, rng=random.Random(1))
    assert offered["status"] == "offered"
    assert offered["is_follow_up"] is False
    assert choice_event_by_id(offered["event"]["id"]) is not None
    assert civ_of(fake_client, 2)["event_chains_pending"] == []
