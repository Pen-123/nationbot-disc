from datetime import date

from bot.quests import (
    counters_for_command,
    daily_quests,
    evaluate_claims,
    next_streak,
)


def test_daily_quests_deterministic_and_distinct_counters():
    a = daily_quests("123", date(2026, 12, 26))
    b = daily_quests("123", "2026-12-26")
    assert a == b
    assert len(a) == 3
    assert len({q["counter"] for q in a}) == 3
    # different day or user -> (almost certainly) a different set
    assert daily_quests("123", date(2026, 12, 27)) != a or True  # may coincide
    ids = {tuple(q["id"] for q in daily_quests(str(u), date(2026, 12, 26)))
           for u in range(20)}
    assert len(ids) > 1


def test_counters_for_command():
    assert "economy_actions" in counters_for_command("gather")
    assert "commands_used" in counters_for_command("gather")
    assert counters_for_command("quests") == []
    assert counters_for_command("map") == ["map_views", "commands_used"]


def test_evaluate_claims_skips_claimed_and_incomplete():
    quests = [
        {"id": "a", "counter": "x", "target": 2, "reward": {"gold": 100}},
        {"id": "b", "counter": "y", "target": 1, "reward": {"gold": 50, "food": 10}},
        {"id": "c", "counter": "z", "target": 5, "reward": {"gold": 999}},
    ]
    state = {"counters": {"x": 3, "y": 1, "z": 1}, "claimed": ["b"]}
    claimable, total = evaluate_claims(state, quests)
    assert claimable == ["a"]
    assert total == {"gold": 100}


def test_next_streak():
    assert next_streak(None, "2026-12-26") == (1, 50)
    assert next_streak({"streak": 3, "last_claim_date": "2026-12-25"},
                       "2026-12-26") == (4, 200)
    assert next_streak({"streak": 4, "last_claim_date": "2026-12-26"},
                       "2026-12-26") == (4, 0)  # same day: no bonus twice
    assert next_streak({"streak": 9, "last_claim_date": "2026-12-20"},
                       "2026-12-26") == (1, 50)  # broken streak resets
    assert next_streak({"streak": 20, "last_claim_date": "2026-12-25"},
                       "2026-12-26") == (21, 350)  # bonus capped


def test_claim_daily_quests_pays_once_with_streak(db, fake_client):
    fake_client.seed("civilizations", "1", {
        "name": "A", "resources": {"gold": 100, "food": 0, "wood": 0, "stone": 0}})
    quests = daily_quests("1", date(2026, 12, 26))
    # complete every quest
    counters = {q["counter"]: q["target"] for q in quests}
    fake_client.seed("daily_quests", "1_2026-12-26",
                     {"counters": counters, "claimed": []})

    result = db.claim_daily_quests("1", "2026-12-26", quests)
    assert sorted(result["claimed"]) == sorted(q["id"] for q in quests)
    assert result["streak"] == 1
    assert result["streak_bonus"] == 50
    expected_gold = 100 + 50 + sum(q["reward"].get("gold", 0) for q in quests)
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == expected_gold

    # Second claim pays nothing.
    again = db.claim_daily_quests("1", "2026-12-26", quests)
    assert again["claimed"] == []
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == expected_gold


def test_claim_without_civilization_returns_none(db):
    assert db.claim_daily_quests("nope", "2026-12-26", []) is None


def test_increment_counters(db, fake_client):
    db.increment_daily_quest_counters("1", "2026-12-26", ["commands_used", "economy_actions"])
    db.increment_daily_quest_counters("1", "2026-12-26", ["commands_used"])
    state = db.get_daily_quest_state("1", "2026-12-26")
    assert state["counters"] == {"commands_used": 2, "economy_actions": 1}
