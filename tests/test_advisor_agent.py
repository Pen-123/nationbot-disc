"""Advisor Agent: allowlist validation, caps, loop, safe targets."""
from datetime import datetime, timezone

from bot import advisor_agent as agent
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_parse_and_validate():
    assert agent.parse_goal("make me rich") == "rich"
    assert agent.parse_goal("conquer countries") == "expand"
    assert agent.is_action_request("make me rich")
    ok, plan, err = agent.validate_plan(
        [{"action": "tax"}, {"action": "nuke"}])
    assert not ok and err
    ok, plan, err = agent.validate_plan(
        [{"action": "recruit", "amount": 999999}])
    assert not ok  # over cap
    ok, plan, err = agent.validate_plan([{"action": "tax"}])
    assert ok and plan


def test_execute_rich_caps_cooldowns_log(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=10000, happiness=60)
    r = agent.execute(db, 111, "rich", now=NOW)
    assert r["status"] == "ok" and r["spent"] <= 5000
    assert any("Tax" in x for x in r["log"])
    c = civ(fake_client, 111)
    assert c["advisor_agent"]["log"]
    # Second run same time: cooldowns block repeat tax/festival.
    r2 = agent.execute(db, 111, "rich", now=NOW)
    assert any("cooldown" in x for x in r2["log"])


def test_expand_justifies_weakest_safe_bot(db, fake_client):
    make_civ(fake_client, 111, "Empire", gold=10000)
    make_civ(fake_client, 222, "Weakbot", gold=0, soldiers=10,
             is_bot=True)
    make_civ(fake_client, 333, "Allybot", gold=0, soldiers=1,
             is_bot=True)
    c = civ(fake_client, 111)
    c["allies"] = ["333"]
    fake_client.data["civilizations"]["111"] = c
    r = agent.execute(db, 111, "expand", now=NOW)
    assert any("Weakbot" in x and ".declare" in x for x in r["log"])
    assert "222" in civ(fake_client, 111)["war_justifications"]


def test_loop_toggle_and_tick(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=10000)
    assert agent.set_loop(db, 111, True, "rich", now=NOW)["loop"]
    done = agent.loop_tick(db, now=NOW)
    assert len(done) == 1 and done[0][1]["status"] == "ok"
    agent.set_loop(db, 111, False, now=NOW)
    assert agent.loop_tick(db, now=NOW) == []
