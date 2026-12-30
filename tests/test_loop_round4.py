"""Loop round 4: economy exploit/balance audit regressions."""
from datetime import datetime, timedelta, timezone

from bot import advisor_agent as agent
from bot import bank, living_economy as le, loans
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_market_round_trip_cannot_harvest_impact(db, fake_client):
    make_civ(fake_client, 111, "Trader", gold=10_000_000)
    bought = le.buy_commodity(db, "111", "stone", 100_000, now=NOW)
    sold = le.sell_commodity(db, "111", "stone", 100_000, now=NOW)
    assert bought["status"] == sold["status"] == "ok"
    assert sold["gold"] < bought["gold"]  # slippage+spread, no printer


def test_card_cashback_cannot_beat_food_resale():
    for t in bank.TIERS:
        spend = bank.cashback_cap(t) * 100 // t[4]  # max cashback
        food = spend // bank.FOOD_PRICE
        resale = le.sell_proceeds(int(food), le.BASE_PRICES["food"])
        net = resale + bank.cashback_cap(t) - spend - t[5] // 10
        assert net < 0, (t[0], net)


def test_credit_gain_daily_gate():
    c = {"loan_credit": {}}
    c["loan_credit"] = loans.award_credit(c, 10_000, NOW)
    first = loans.credit_score(c)
    c["loan_credit"] = loans.award_credit(c, 10_000, NOW)
    assert loans.credit_score(c) == first  # same-day repeat: no farm
    c["loan_credit"] = loans.award_credit(
        c, 10_000, NOW + timedelta(days=1))
    assert loans.credit_score(c) > first


def test_advisor_tax_capped(db, fake_client):
    make_civ(fake_client, 111, "Richland", gold=0, happiness=100)
    c = civ(fake_client, 111)
    c["population"]["citizens"] = 1_000_000
    fake_client.data["civilizations"]["111"] = c
    r = agent.execute(db, 111, "rich", now=NOW,
                      plan=[{"action": "tax"}])
    assert r["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] <= 5_000


def test_forge_blocked_with_fraud_debt(db, fake_client):
    make_civ(fake_client, 111, "Forger", gold=100_000)
    c = civ(fake_client, 111)
    c["fraud_debt"] = 500
    fake_client.data["civilizations"]["111"] = c
    r = le.forge_create(db, "111", "stone", 500, now=NOW)
    assert r["reason"] == "fraud_debt"


def test_front_seizure_not_minted():
    owner = {"name": "Owner", "user_id": "1",
             "resources": {"gold": 300}}
    host = {"name": "Host", "user_id": "2",
            "resources": {"gold": 0}}
    le._expose_front(owner, host, {"cover_name": "X"}, NOW)
    assert owner["resources"]["gold"] == 0
    assert host["resources"]["gold"] == 300  # only what owner had
