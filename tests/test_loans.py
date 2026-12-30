"""Loans: player offer/accept/repay/default, UN cap/term, betrayal."""
from datetime import datetime, timedelta, timezone

from bot import loans
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_offer_accept_repay_partial(db, fake_client):
    make_civ(fake_client, 111, "Lenderland", gold=10000)
    make_civ(fake_client, 222, "Borrowia", gold=1000)
    r = loans.offer_loan(db, 111, 222, 5000, days=7, interest=10, now=NOW)
    assert r["status"] == "ok" and r["offer"]["owed"] == 5500
    # no gold moved until accept
    assert civ(fake_client, 111)["resources"]["gold"] == 10000
    r = loans.respond_offer(db, 222, r["offer"]["id"], True, now=NOW)
    assert r["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 5000
    assert civ(fake_client, 222)["resources"]["gold"] == 6000
    r = loans.repay(db, 222, 2000, now=NOW)
    assert r["status"] == "ok" and r["owed"] == 3500
    assert civ(fake_client, 111)["resources"]["gold"] == 7000
    r = loans.repay(db, 222, None, now=NOW)
    assert r["owed"] == 0 and r["cleared"] == 1
    assert loans.credit_score(civ(fake_client, 222)) > 600
    assert civ(fake_client, 111).get("loans_out") == []


def test_offer_reject_and_insufficient(db, fake_client):
    make_civ(fake_client, 111, "Poorland", gold=100)
    make_civ(fake_client, 222, "Borrowia", gold=0)
    assert loans.offer_loan(db, 111, 222, 5000, now=NOW)["reason"] \
        == "insufficient"
    make_civ(fake_client, 333, "Richland", gold=9000)
    r = loans.offer_loan(db, 333, 222, 5000, now=NOW)
    assert loans.respond_offer(db, 222, r["offer"]["id"], False,
                               now=NOW)["status"] == "rejected"
    assert civ(fake_client, 222)["resources"]["gold"] == 0


def test_un_cap_term_interest(db, fake_client):
    make_civ(fake_client, 111, "Borrowia", gold=0)
    assert loans.un_loan(db, 111, 500001, 3, now=NOW)["reason"] == "range"
    assert loans.un_loan(db, 111, 1000, 4, now=NOW)["reason"] == "days"
    r = loans.un_loan(db, 111, 500000, 3, now=NOW)
    assert r["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 500000
    assert r["loan"]["owed"] > 500000
    assert loans.due_soon(civ(fake_client, 111),
                          NOW + timedelta(days=2, hours=12))


def test_un_default_garnish_sanctions_no_reborrow(db, fake_client):
    make_civ(fake_client, 111, "Borrowia", gold=0)
    loans.un_loan(db, 111, 10000, 1, now=NOW)
    later = NOW + timedelta(days=2)
    loans.settle_defaults(db, 111, now=later)
    c = civ(fake_client, 111)
    assert c.get("un_sanctions") is True
    assert c["resources"]["gold"] == 5000  # half garnished
    assert loans.un_loan(db, 111, 1000, 1, now=later)["reason"] \
        == "in_default"
    assert loans.credit_score(c) < 600


def test_player_default_and_war_on_lender_betrayal(db, fake_client):
    make_civ(fake_client, 111, "Lenderland", gold=10000)
    make_civ(fake_client, 222, "Borrowia", gold=0)
    r = loans.offer_loan(db, 111, 222, 5000, days=1, interest=0, now=NOW)
    loans.respond_offer(db, 222, r["offer"]["id"], True, now=NOW)
    # friend goes broke, declares war on lender
    res = loans.war_on_lender(db, 222, 111, now=NOW)
    assert res["status"] == "betrayal" and res["owed"] == 6250
    assert loans.has_loan_grievance(civ(fake_client, 111), 222, now=NOW)
    assert civ(fake_client, 222)["population"]["happiness"] == 70
    # no loan vs third party = no betrayal
    assert loans.war_on_lender(db, 222, 999, now=NOW)["status"] == "none"


def test_un_loan_no_stacking(db, fake_client):
    make_civ(fake_client, 111, "Borrowia", gold=0)
    assert loans.un_loan(db, 111, 500000, 3, now=NOW)["status"] == "ok"
    r = loans.un_loan(db, 111, 500000, 3, now=NOW)
    assert r["reason"] == "un_active" and r["owed"] > 500000
    # even a tiny second loan is refused while one is active
    assert loans.un_loan(db, 111, 100, 1, now=NOW)["reason"] == "un_active"
    assert civ(fake_client, 111)["resources"]["gold"] == 500000
    # after full repay a new UN loan works again
    fake_client.data["civilizations"]["111"]["resources"]["gold"] = 700000
    loans.repay(db, 111, None, now=NOW)
    assert loans.un_loan(db, 111, 1000, 1, now=NOW)["status"] == "ok"


def test_un_default_garnish_hits_bank_balance(db, fake_client):
    make_civ(fake_client, 111, "Borrowia", gold=0)
    loans.un_loan(db, 111, 10000, 1, now=NOW)
    doc = fake_client.data["civilizations"]["111"]
    # shield attempt: deposit everything, gold on hand = 0
    doc["resources"]["gold"] = 0
    doc["bank"] = {"balance": 10000}
    loans.settle_defaults(db, 111, now=NOW + timedelta(days=2))
    c = civ(fake_client, 111)
    assert c["bank"]["balance"] == 5000  # half of gold+bank garnished
    assert c["resources"]["gold"] == 0


def test_tiny_loans_barely_raise_credit(db, fake_client):
    make_civ(fake_client, 111, "Farmer", gold=100000)
    for _ in range(8):
        assert loans.un_loan(db, 111, 100, 1, now=NOW)["status"] == "ok"
        loans.repay(db, 111, None, now=NOW)
    # Credit gains are once/day (round 4): 8 same-day tiny
    # loans earn only the first +2 = 602, nowhere near Black.
    assert loans.credit_score(civ(fake_client, 111)) == 602
    # Next day a real 10k loan earns the full +25.
    loans.un_loan(db, 111, 10000, 1, now=NOW + timedelta(days=1))
    loans.repay(db, 111, None, now=NOW + timedelta(days=1))
    assert loans.credit_score(civ(fake_client, 111)) == 627
