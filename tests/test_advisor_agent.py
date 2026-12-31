"""Advisor nerf: advice only, one confirmed action, no loop/tax."""
from datetime import datetime, timedelta, timezone

from bot import advisor_agent as agent, passive_tax
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_parse_and_validate_single_action_only():
    assert agent.parse_goal("make me rich") == "rich"
    assert agent.is_action_request("make me rich")
    ok, plan, err = agent.validate_plan([{"action": "tax"}])
    assert not ok and err  # advisor cannot tax
    ok, plan, err = agent.validate_plan(
        [{"action": "cheer"}, {"action": "festival"}])
    assert not ok  # one action only
    ok, plan, err = agent.validate_plan(
        [{"action": "recruit", "amount": 999999}])
    assert not ok
    ok, plan, err = agent.validate_plan([{"action": "cheer"}])
    assert ok and plan


def test_make_me_rich_advice_executes_nothing(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=10000, happiness=60)
    before = civ(fake_client, 111)
    r = agent.execute(db, 111, "rich", now=NOW)
    assert r["status"] == "advice" and r["spent"] == 0
    after = civ(fake_client, 111)
    assert after["resources"]["gold"] == before["resources"]["gold"]
    assert after["population"] == before["population"]
    assert not (after.get("advisor_agent") or {}).get("log")


def test_confirm_one_action_caps_cooldown(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=10000, happiness=60)
    r = agent.execute(db, 111, "happy", now=NOW,
                      confirmed_action="cheer")
    assert r["status"] == "ok" and r["spent"] == 50
    assert civ(fake_client, 111)["population"]["happiness"] == 65
    r2 = agent.execute(db, 111, "happy", now=NOW,
                       confirmed_action="cheer")
    assert any("cooldown" in x for x in r2["log"])
    assert civ(fake_client, 111)["resources"]["gold"] == 9950


def test_expand_advice_then_confirm_justify(db, fake_client):
    make_civ(fake_client, 111, "Empire", gold=10000)
    make_civ(fake_client, 222, "Weakbot", gold=0, soldiers=10,
             is_bot=True)
    r = agent.execute(db, 111, "expand", now=NOW)
    assert r["status"] == "advice"
    assert not civ(fake_client, 111).get("war_justifications")
    r = agent.execute(db, 111, "expand", now=NOW,
                      confirmed_action="justify")
    assert any("Weakbot" in x and ".declare" in x for x in r["log"])
    assert "222" in civ(fake_client, 111)["war_justifications"]


def test_loop_removed(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=10000)
    assert agent.set_loop(db, 111, True, "rich", now=NOW)["loop"] is False
    assert agent.loop_tick(db, now=NOW) == []


def test_passive_tax_hourly_payout_and_rate(db, fake_client):
    make_civ(fake_client, 111, "Taxland", gold=0, happiness=100)
    c = civ(fake_client, 111)
    c["population"]["citizens"] = 10000
    fake_client.data["civilizations"]["111"] = c
    r0 = passive_tax.collect_one(db, 111, now=NOW)
    assert r0["amount"] == 0 and r0["hourly"] > 0  # clock starts
    r = passive_tax.collect_one(db, 111, now=NOW + timedelta(hours=3))
    assert r["hours"] == 3 and r["amount"] == r["hourly"] * 3
    assert civ(fake_client, 111)["resources"]["gold"] == r["amount"]
    # No double-pay same hour.
    r2 = passive_tax.collect_one(db, 111, now=NOW + timedelta(hours=3))
    assert r2["amount"] == 0
    # Rate change settles old rate, then applies; cooldown blocks flip.
    rr = passive_tax.set_rate(db, 111, 20, now=NOW + timedelta(hours=4))
    assert rr["status"] == "ok" and rr["rate_pct"] == 20
    assert passive_tax.set_rate(
        db, 111, 0, now=NOW + timedelta(hours=5))["reason"] == "cooldown"


def test_passive_tax_bots_and_catchup_cap(db, fake_client):
    make_civ(fake_client, 222, "Botland", gold=0, is_bot=True,
             happiness=50)
    passive_tax.collect_one(db, 222, now=NOW)
    out = passive_tax.collect_all(db, now=NOW + timedelta(days=7))
    assert out and out[0][1]["hours"] == 24  # catch-up capped
    assert civ(fake_client, 222)["resources"]["gold"] > 0
