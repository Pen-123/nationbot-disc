"""Nationsbank: tiers, cashback cap, fees, late, upgrade."""
from datetime import datetime, timedelta, timezone

from bot import bank
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_tier_thresholds():
    assert bank.tier("normal")[3] == 15_000
    assert bank.tier("gold")[3] == 75_000
    assert bank.tier("premium")[3] == 500_000
    assert bank.tier("max")[3] == 1_000_000
    assert bank.tier("black")[3] == 2_500_000
    poor = {"resources": {"gold": 100}}
    assert bank.eligible_tier(poor)[0] == "normal"
    # Wealth alone not enough: Black needs score 800.
    rich = {"resources": {"gold": 5_000_000}}
    assert bank.eligible_tier(rich)[0] == "gold"  # score 600
    rich["loan_credit"] = {"repaid": 8}  # 600+200=800
    assert bank.eligible_tier(rich)[0] == "black"


def test_deposit_withdraw_interest(db, fake_client):
    make_civ(fake_client, 111, "Bankia", gold=10000)
    r = bank.deposit(db, 111, 4000, now=NOW)
    assert r["balance"] == 4000
    assert civ(fake_client, 111)["resources"]["gold"] == 6000
    bank.settle(db, 111, now=NOW + timedelta(days=10))
    bal = civ(fake_client, 111)["bank"]["balance"]
    assert bal > 4000  # interest
    r = bank.withdraw(db, 111, None, now=NOW + timedelta(days=10))
    assert r["status"] == "ok" and r["balance"] == 0


def test_card_spend_cashback_cap_and_pay(db, fake_client):
    make_civ(fake_client, 111, "Bankia", gold=20000)
    r = bank.apply_card(db, 111, now=NOW)  # Gold: 2%, fee 500
    assert r["tier"] == "Nationsbank Gold" and r["fee"] == 500
    r = bank.card_spend(db, 111, 10000, now=NOW)
    assert r["cashback"] == 200 and r["food"] == 4545  # 2.2g/unit credit premium
    # Cap is 1% of 75k limit = 750/statement.
    r = bank.card_spend(db, 111, 60000, now=NOW)
    assert r["cashback"] == 550  # 750-200, capped
    assert bank.card_spend(db, 111, 10000, now=NOW)["reason"] == "limit"
    r = bank.pay_card(db, 111, None, now=NOW)
    assert r["paid"] == 20250  # gold 19500 + cashback 750 in bank
    assert r["owed"] == 49750


def test_statement_fee_and_late_freeze(db, fake_client):
    make_civ(fake_client, 111, "Bankia", gold=20000)
    bank.apply_card(db, 111, now=NOW)
    bank.card_spend(db, 111, 1000, now=NOW)
    # Statement at +7d adds periodic fee 500//10=50.
    bank.settle(db, 111, now=NOW + timedelta(days=8))
    card = civ(fake_client, 111)["bank"]["card"]
    assert card["statement_balance"] == 1050
    assert card["last_fee"] == 50
    # Late after due (+3d): 10% penalty, frozen, credit hit.
    bank.settle(db, 111, now=NOW + timedelta(days=12))
    c = civ(fake_client, 111)
    assert c["bank"]["card"]["frozen"] is True
    assert c["bank"]["card"]["balance"] == 1050 + 105
    assert bank.card_spend(db, 111, 100,
                           now=NOW + timedelta(days=12))["reason"] == "frozen"
    r = bank.pay_card(db, 111, None, now=NOW + timedelta(days=12))
    assert r["owed"] == 0
    assert civ(fake_client, 111)["bank"]["card"]["frozen"] is False


def test_upgrade_path(db, fake_client):
    make_civ(fake_client, 111, "Bankia", gold=5000)
    r = bank.apply_card(db, 111, now=NOW)
    assert r["tier"] == "Nationsbank Normal"
    assert bank.apply_card(db, 111, now=NOW)["reason"] == "already_tier"
    c = civ(fake_client, 111)
    c["resources"]["gold"] = 100000
    c["loan_credit"] = {"repaid": 4}  # score 700 -> Premium
    fake_client.data["civilizations"]["111"] = c
    r = bank.apply_card(db, 111, now=NOW)
    assert r["tier"] == "Nationsbank Premium"
    assert r["fee"] == 2500 - 100  # fee difference only


def test_black_card_png():
    civd = {"name": "Empire", "bank": {"balance": 0, "card": {
        "tier": "black", "number": "4242", "since": "2027-01-01"}}}
    png = bank.render_card_png(civd)
    assert png[:8] == b"\x89PNG\r\n\x1a\n" and len(png) > 5000


def test_choose_lower_tier_and_downgrade(db, fake_client):
    make_civ(fake_client, 111, "Bankia", gold=200000,
             loan_credit={"repaid": 4})  # Premium eligible
    assert bank.breakeven_spend(bank.tier("black")) == 62500
    assert bank.breakeven_spend(bank.tier("normal")) == 1000
    r = bank.apply_card(db, 111, "gold", now=NOW)  # pick lower
    assert r["tier"] == "Nationsbank Gold" and r["fee"] == 500
    r = bank.apply_card(db, 111, "premium", now=NOW)
    assert r["fee"] == 2000
    r = bank.apply_card(db, 111, "normal", now=NOW)  # downgrade free
    assert r["status"] == "ok" and r["fee"] == 0 and r["downgraded"]
    assert bank.apply_card(db, 111, "black",
                           now=NOW)["reason"] == "not_eligible"


def test_tier_wealth_is_net_of_debt(db, fake_client):
    from bot import bank
    make_civ(fake_client, 111, "BorrowedRich", gold=0)
    doc = fake_client.data["civilizations"]["111"]
    doc["resources"]["gold"] = 1_200_000
    doc["loan_credit"] = {"repaid_points": 200}  # score 800
    doc["loans"] = [{"id": "x", "lender": "UN", "amount": 500000,
                     "owed": 550000, "kind": "un"}]
    c = civ(fake_client, 111)
    assert bank.wealth(c) == 650_000  # 1.2m liquid - 550k owed
    assert bank.eligible_tier(c)[0] == "max"  # not Black on borrowed gold
    doc["loans"] = []
    assert bank.eligible_tier(civ(fake_client, 111))[0] == "black"
