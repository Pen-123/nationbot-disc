"""Roadmap loop round 1: tech branches, refugees, era crises."""
import random
from datetime import datetime, timedelta, timezone

from bot import era_crises, refugees, tech_branches
from bot.battle_tactics import battle_modifiers
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def _rich_tech(fake_client, uid=111, rp=500):
    make_civ(fake_client, uid, "Techland", gold=100000,
             tech_branches={"rp": rp, "rp_at": NOW.isoformat(),
                            "unlocked": [], "researching": None})


# ------------------------------------------------------------- tech
def test_tech_prereqs_exclusives_and_completion(db, fake_client):
    _rich_tech(fake_client)
    # tier 2 locked behind tier 1; cross-prereq mil3 needs ind2
    assert tech_branches.start_research(
        db, 111, "mil2", now=NOW)["reason"] == "locked"
    r = tech_branches.start_research(db, 111, "mil1", now=NOW)
    assert r["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 99500
    # one at a time
    assert tech_branches.start_research(
        db, 111, "eco1", now=NOW)["reason"] == "busy"
    # not done yet, done after 5 minutes
    _, completed = tech_branches.settle_and_persist(
        db, 111, now=NOW + timedelta(minutes=4))
    assert completed is None
    settled, completed = tech_branches.settle_and_persist(
        db, 111, now=NOW + timedelta(minutes=6))
    assert completed == "mil1"
    assert tech_branches.effects(settled)["attack"] == 4


def test_tech_exclusive_doctrine_locks_rival(db, fake_client):
    _rich_tech(fake_client)
    doc = civ(fake_client, 111)
    doc["tech_branches"]["unlocked"] = ["mil1", "mil2", "mil3",
                                        "ind1", "ind2"]
    fake_client.seed("civilizations", "111", doc)
    r = tech_branches.start_research(db, 111, "mil4a", now=NOW)
    assert r["status"] == "ok"
    tech_branches.settle_and_persist(
        db, 111, now=NOW + timedelta(minutes=121))
    settled = civ(fake_client, 111)
    assert tech_branches.tech_status(settled, "mil4b") == "excluded"
    assert tech_branches.start_research(
        db, 111, "mil4b", now=NOW)["reason"] == "excluded"
    assert tech_branches.effects(settled)["attack"] == 4 + 6 + 12


def test_tech_rp_accrual_and_cancel_refund(db, fake_client):
    _rich_tech(fake_client, rp=0)
    settled, _ = tech_branches.settle_and_persist(
        db, 111, now=NOW + timedelta(hours=10))
    rate = tech_branches.rp_rate_per_hour(settled)
    assert rate > 0
    assert settled["tech_branches"]["rp"] >= rate * 9
    assert tech_branches.start_research(
        db, 111, "eco1", now=NOW + timedelta(hours=10))["status"] \
        == "ok"
    r = tech_branches.cancel_research(
        db, 111, now=NOW + timedelta(hours=10))
    assert r["status"] == "ok" and r["refund"] == 20


def test_tech_effects_wired_into_battles():
    attacker = {"name": "A", "owned_territories": ["France"],
                "tech_branches": {"unlocked": ["mil1", "nav1",
                                               "air1"]}}
    defender = {"name": "D", "owned_territories": ["Spain"],
                "tech_branches": {"unlocked": ["mil2"]}}
    atk, dfn, lines = battle_modifiers(
        attacker, defender, "naval", "frontal",
        province="Spain", attacker_ships=2)
    assert atk > 1.04 and dfn > 1.0
    assert any("Tech branches" in line for line in lines)
    atk2, _, lines2 = battle_modifiers(
        attacker, defender, "air", "frontal", province="Spain",
        attacker_planes=2)
    assert any("Air tech" in line for line in lines2)


def test_bot_researches():
    bot = {"name": "Botland", "resources": {"gold": 50000},
           "population": {"citizens": 5000, "happiness": 75},
           "military": {"tech_level": 3},
           "tech_branches": {"rp": 500, "rp_at": NOW.isoformat(),
                             "unlocked": [], "researching": None}}
    event = tech_branches.bot_research_tick(
        bot, "hard", rng=random.Random(1), now=NOW)
    assert event and "started researching" in event
    assert bot["tech_branches"]["researching"]["id"] == "mil1"
    event = tech_branches.bot_research_tick(
        bot, "hard", rng=random.Random(1),
        now=NOW + timedelta(minutes=6))
    assert "finished researching" in event


# --------------------------------------------------------- refugees
def _two_neighbours(fake_client):
    # France borders Spain (land adjacency in the province graph)
    make_civ(fake_client, 111, "Originia", gold=5000,
             territories=["France"])
    make_civ(fake_client, 222, "Hostland", gold=5000,
             territories=["Spain"])


def test_refugee_spawn_accept_workforce_return(db, fake_client):
    _two_neighbours(fake_client)
    r = refugees.spawn_flow(db, 111, "war", random.Random(3),
                            now=NOW)
    assert r["status"] == "ok" and r["host_id"] == "222"
    count = r["count"]
    assert civ(fake_client, 111)["population"]["citizens"] \
        == 1000 - count
    host = civ(fake_client, 222)
    flow = host["refugees"]["pending"][0]
    # cooldown blocks an immediate second flow
    assert refugees.spawn_flow(db, 111, "war", random.Random(3),
                               now=NOW)["reason"] == "cooldown"
    r = refugees.decide(db, 222, flow["id"], True, now=NOW)
    assert r["status"] == "ok" and r["strain"] >= 2
    host = civ(fake_client, 222)
    assert host["population"]["citizens"] == 1000 + count
    assert host["population"]["happiness"] < 80
    assert host["relations"]["111"] == 5
    # workforce bonus: half unsettled, full after settling
    bonus_now = refugees.workforce_bonus(host, NOW)
    bonus_settled = refugees.workforce_bonus(
        host, NOW + timedelta(hours=25))
    assert 0 < bonus_now < bonus_settled <= 0.15
    events = refugees.settle_hosted(
        db, 222, now=NOW + timedelta(hours=25))
    assert events and "settled" in events[0]
    # double-decide is a no-op error
    assert refugees.decide(db, 222, flow["id"], True,
                           now=NOW)["reason"] == "no_flow"
    # return home at peace
    r = refugees.return_home(db, 222, 111,
                             now=NOW + timedelta(days=2))
    assert r["status"] == "ok" and r["count"] == count
    assert civ(fake_client, 111)["population"]["citizens"] == 1000
    assert civ(fake_client, 222)["relations"]["111"] == 10


def test_refugee_reject_relations_and_chain(db, fake_client):
    _two_neighbours(fake_client)
    make_civ(fake_client, 333, "Thirdland", gold=5000,
             territories=["Germany"])
    r = refugees.spawn_flow(db, 111, "unrest", random.Random(3),
                            now=NOW)
    assert r["status"] == "ok"
    host_id = r["host_id"]
    flow = civ(fake_client, host_id)["refugees"]["pending"][0]
    r = refugees.decide(db, host_id, flow["id"], False, now=NOW)
    assert r["status"] == "ok"
    assert civ(fake_client, host_id)["relations"]["111"] == -10
    assert civ(fake_client, 111)["relations"][host_id] == -10
    # chained to another neighbour or half returned home
    assert r.get("chained_to") or r.get("returned_half")


def test_bot_decides_refugees():
    bot = {"name": "Botland",
           "population": {"citizens": 2000, "happiness": 75},
           "refugees": {"pending": [{
               "id": "x", "origin_id": "999",
               "origin_name": "Originia", "count": 100,
               "reason": "war"}], "hosted": []}}
    event = refugees.bot_decide_tick(bot, random.Random(1), now=NOW)
    assert event and "took in" in event
    assert bot["population"]["citizens"] == 2100


# ----------------------------------------------------------- crises
def test_crisis_roll_choose_effects_and_market_shock(db,
                                                      fake_client):
    make_civ(fake_client, 111, "Crisisland", gold=50000)
    doc = civ(fake_client, 111)
    doc["resources"]["food"] = 5000
    fake_client.seed("civilizations", "111", doc)
    r = era_crises.roll_crisis(db, 111, "ancient",
                               random.Random(2), now=NOW, force=True)
    assert r["status"] == "started"
    assert r["crisis"]["era"] == "ancient"
    # rolling again returns the active crisis, no duplicate
    r2 = era_crises.roll_crisis(db, 111, "ancient",
                                random.Random(2), now=NOW, force=True)
    assert r2["status"] == "active"
    r = era_crises.choose(db, 111, 0, now=NOW)
    assert r["status"] == "ok"
    settled = civ(fake_client, 111)
    assert settled["crisis"] is None
    assert settled["crisis_effect"]["income_pct"] == \
        r["summary"]["income_pct"]
    assert era_crises.income_pct(settled, NOW) == \
        r["summary"]["income_pct"]
    assert era_crises.income_pct(
        settled, NOW + timedelta(days=30)) == 0
    if r.get("shock"):
        market = fake_client.data["economy_state"][
                "commodity_market"]
        assert market["pending_shocks"][-1]["resource"] == \
            r["shock"]["resource"]


def test_crisis_unanswered_auto_resolves_and_cooldown(db,
                                                       fake_client):
    make_civ(fake_client, 111, "Crisisland", gold=50000)
    era_crises.roll_crisis(db, 111, "modern", random.Random(1),
                           now=NOW, force=True)
    r = era_crises.roll_crisis(
        db, 111, "modern", random.Random(1),
        now=NOW + timedelta(hours=25), force=True)
    assert r["status"] == "resolved"
    settled = civ(fake_client, 111)
    assert settled["crisis"] is None
    assert settled["population"]["happiness"] < 80
    # cooldown: quiet roll right after
    r = era_crises.roll_crisis(
        db, 111, "modern", random.Random(1),
        now=NOW + timedelta(hours=26))
    assert r["status"] == "quiet"


def test_crisis_choices_affordable_gate(db, fake_client):
    make_civ(fake_client, 111, "Poorland", gold=10)
    era_crises.roll_crisis(db, 111, "modern", random.Random(1),
                           now=NOW, force=True)
    crisis = era_crises.active_crisis(civ(fake_client, 111))
    pricey = next(i for i, c in enumerate(crisis["choices"])
                   if (c.get("gold") or 0) > 10)
    assert era_crises.choose(db, 111, pricey,
                             now=NOW)["reason"] == \
        "insufficient_gold"
    assert era_crises.active_crisis(civ(fake_client, 111))


def test_all_eras_have_crises_and_combined_mult():
    assert set(era_crises.CRISES) == {"ancient", "medieval",
                                      "colonial", "modern"}
    for crises in era_crises.CRISES.values():
        assert len(crises) >= 2
        for crisis in crises:
            assert len(crisis["choices"]) == 3
    civ_doc = {"population": {"citizens": 1000},
               "tech_branches": {"unlocked": ["eco1", "ind1"]},
               "refugees": {"hosted": [{
                   "origin_id": "9", "count": 100,
                   "since": (NOW - timedelta(days=2)).isoformat(),
                   "settled": True}], "pending": []},
               "crisis_effect": {
                   "income_pct": -20,
                   "until": (NOW + timedelta(days=1)).isoformat()}}
    mult = era_crises.combined_income_mult(civ_doc, NOW)
    assert abs(mult - 1.05 * 1.10 * 0.80) < 0.01
    work_mult = era_crises.combined_income_mult(civ_doc, NOW,
                                                work=True)
    assert work_mult > mult
