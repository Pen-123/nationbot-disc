"""Roadmap loop round 2: fleets/squadrons + spectator mode."""
import random
from datetime import datetime, timedelta, timezone

from bot import spectator, task_forces
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def _seed_war(fake_client, wid="w1", result="ongoing", battles=2):
    fake_client.seed("wars", wid, {
        "attacker_id": "111", "defender_id": "222",
        "result": result, "war_name": "The Test War",
        "declared_at": NOW.isoformat(),
        "war_score": {
            "points": {"111": 30, "222": 10}, "battles": battles,
            "territories_taken": {"111": 2, "222": 0},
            "battles_log": [{
                "attacker_name": "Attackia",
                "defender_name": "Targetland",
                "outcome": "attacker", "territory": "Spain",
                "tactic": "flank"}],
            "last_battle": None}})


def _two_nations(fake_client):
    make_civ(fake_client, 111, "Attackia", gold=100000,
             territories=["France"])
    make_civ(fake_client, 222, "Targetland", gold=100000,
             territories=["Spain"])


# ------------------------------------------------------------- zones
def test_zones_cover_every_subregion_and_graph_connected():
    from bot.regions import ALL_SUBREGIONS
    covered = set()
    for _n, _lo, _la, subs, _nb in task_forces.SEA_ZONES.values():
        covered.update(subs)
    assert set(ALL_SUBREGIONS) <= covered
    for zone in task_forces.SEA_ZONES:
        assert task_forces.path_between("mediterranean", zone) \
            is not None
    assert task_forces.resolve_zone("med") == "mediterranean"
    assert task_forces.resolve_zone("Southern Europe") == \
        "mediterranean"
    assert task_forces.path_between(
        "mediterranean", "mediterranean") == []


def test_deploy_move_settle_recall(db, fake_client):
    _two_nations(fake_client)
    fake_client.seed("navy", "111",
                     {"frigate": 4, "battleship": 1})
    result = task_forces.deploy(db, "111", "fleet", now=NOW)
    assert result["status"] == "ok"
    unit = result["unit"]
    assert unit["zone"] == "north_atlantic"      # France coast
    assert sum(unit["units"].values()) == 5
    assert sum(db.get_navy("111").values()) == 0  # pool drained
    # sail to the Med (1 hop, 12m), not there at +5m, there +13m
    move = task_forces.order_move(db, "111", "fleet1",
                                  "mediterranean", now=NOW)
    assert move["status"] == "ok" and move["eta_minutes"] == 12
    settled, _ = task_forces.settle_and_persist(
        db, "111", now=NOW + timedelta(minutes=5))
    assert settled["task_forces"][0]["zone"] == "north_atlantic"
    settled, events = task_forces.settle_and_persist(
        db, "111", now=NOW + timedelta(minutes=13))
    assert settled["task_forces"][0]["zone"] == "mediterranean"
    assert any("arrived" in e for e in events)
    # recall: sails home, tick disbands back into the pool
    later = NOW + timedelta(minutes=20)
    assert task_forces.recall(db, "111", "fleet1",
                              now=later)["recalling"]
    task_forces.tick_world(db, now=later + timedelta(minutes=13))
    assert civ(fake_client, 111).get("task_forces") == []
    assert sum(db.get_navy("111").values()) == 5


def test_upkeep_and_unsupplied(db, fake_client):
    make_civ(fake_client, 111, "Broke", gold=3,
             territories=["France"])
    fake_client.seed("navy", "111", {"frigate": 10})
    task_forces.deploy(db, "111", "fleet", now=NOW)
    settled, events = task_forces.settle_and_persist(
        db, "111", now=NOW + timedelta(hours=2))
    # 10 frigates * 2g/h * 2h = 40 due, only 3 gold
    assert settled["resources"]["gold"] == 0
    assert settled["task_forces"][0]["supplied"] is False
    assert any("unsupplied" in e for e in events)
    # settling again doesn't re-spam or double-charge
    _s, events2 = task_forces.settle_and_persist(
        db, "111", now=NOW + timedelta(hours=2, minutes=1))
    assert events2 == []


def test_port_expedition_fleet(db, fake_client):
    make_civ(fake_client, 111, "Portland", gold=100000,
             territories=["France"], has_port=True)
    result = task_forces.deploy(db, "111", "fleet", now=NOW)
    assert result["status"] == "ok"
    assert result["unit"]["expedition"] is True
    assert result["unit"]["units"] == {"frigate": 3}
    # free home upkeep + faster hops with a port
    assert task_forces.upkeep_per_hour(
        result["unit"], civ(fake_client, 111)) == 0
    assert task_forces._hop_minutes(
        "fleet", civ(fake_client, 111)) == 9


def test_squadron_range_and_deploy(db, fake_client):
    _two_nations(fake_client)
    fake_client.seed("airforce", "111", {"bomber": 2, "fighter": 3})
    result = task_forces.deploy(db, "111", "squadron", now=NOW)
    assert result["status"] == "ok"
    far = task_forces.order_move(db, "111", "squadron1",
                                 "persian_gulf", now=NOW)
    assert far["reason"] == "out_of_range"
    near = task_forces.order_move(db, "111", "squadron1",
                                  "mediterranean", now=NOW)
    assert near["status"] == "ok" and near["eta_minutes"] == 4


def test_blockade_and_bombard_tick(db, fake_client):
    _two_nations(fake_client)
    _seed_war(fake_client)
    fake_client.seed("navy", "111", {"battleship": 5})
    task_forces.deploy(db, "111", "fleet", now=NOW)
    task_forces.order_move(db, "111", "fleet1", "mediterranean",
                           now=NOW)
    at = NOW + timedelta(minutes=13)
    task_forces.settle_and_persist(db, "111", now=at)
    # not at war would refuse; at war + on Spain's coast works
    result = task_forces.set_mission(
        db, "111", "fleet1", "blockade",
        target=("222", civ(fake_client, 222)), at_war=True, now=at)
    assert result["status"] == "ok"
    before = civ(fake_client, 222)["resources"]["gold"]
    events = task_forces.tick_world(
        db, now=at + timedelta(minutes=31),
        rng=random.Random(1))
    after = civ(fake_client, 222)
    assert after["resources"]["gold"] < before
    assert after.get("blockaded_by") == "Attackia"
    assert any("blockaded" in e for e in events)
    # bombard kills soldiers
    task_forces.set_mission(
        db, "111", "fleet1", "bombard",
        target=("222", civ(fake_client, 222)), at_war=True,
        now=at + timedelta(minutes=31))
    soldiers = civ(fake_client, 222)["military"]["soldiers"]
    task_forces.tick_world(db, now=at + timedelta(minutes=62),
                           rng=random.Random(2))
    assert civ(fake_client, 222)["military"]["soldiers"] < soldiers


def test_blockade_needs_war_and_coast(db, fake_client):
    _two_nations(fake_client)
    fake_client.seed("navy", "111", {"frigate": 3})
    task_forces.deploy(db, "111", "fleet", now=NOW)
    result = task_forces.set_mission(
        db, "111", "fleet1", "blockade",
        target=("222", civ(fake_client, 222)), at_war=False,
        now=NOW)
    assert result["reason"] == "not_at_war"
    # squadron can't blockade at all
    fake_client.seed("airforce", "111", {"fighter": 2})
    task_forces.deploy(db, "111", "squadron", now=NOW)
    result = task_forces.set_mission(db, "111", "squadron1",
                                     "blockade", now=NOW)
    assert result["reason"] == "wrong_kind"


def test_intercept_fights_enemy_in_zone(db, fake_client):
    _two_nations(fake_client)
    _seed_war(fake_client)
    fake_client.seed("navy", "111", {"battleship": 3})
    fake_client.seed("navy", "222", {"frigate": 3})
    task_forces.deploy(db, "111", "fleet", now=NOW)
    task_forces.deploy(db, "222", "fleet", now=NOW)
    # both home zones: France->N.Atlantic, Spain->Med; move 222 up
    task_forces.order_move(db, "222", "fleet1", "north_atlantic",
                           now=NOW)
    at = NOW + timedelta(minutes=13)
    task_forces.settle_and_persist(db, "222", now=at)
    task_forces.set_mission(db, "111", "fleet1", "intercept",
                            now=at)
    events = task_forces.tick_world(
        db, now=at + timedelta(minutes=31), rng=random.Random(3))
    assert any("intercepted" in e for e in events)
    total = sum(u["units"].get("frigate", 0)
                for u in civ(fake_client, 222)["task_forces"])
    assert total < 3


def test_bot_deploys_and_blockades(db, fake_client):
    make_civ(fake_client, 111, "Attackia", gold=100000,
             territories=["France"])
    make_civ(fake_client, "bot:rome", "Rome", gold=100000,
             territories=["Italy"], is_bot=True, navy_ships=4)
    fake_client.seed("wars", "w9", {
        "attacker_id": "bot:rome", "defender_id": "111",
        "result": "ongoing", "declared_at": NOW.isoformat()})
    events = task_forces.tick_world(db, now=NOW,
                                    rng=random.Random(1))
    rome = civ(fake_client, "bot:rome")
    assert rome["task_forces"], events
    assert rome["task_forces"][0]["units"] == {"frigate": 4}
    # Rome home = Mediterranean, France coast includes Med too,
    # so it should already be blockading or sailing
    assert rome["task_forces"][0]["mission"] == "blockade" or \
        rome["task_forces"][0]["path"]


def test_map_markers(db, fake_client):
    _two_nations(fake_client)
    fake_client.seed("navy", "111", {"frigate": 2})
    task_forces.deploy(db, "111", "fleet", now=NOW)
    markers = task_forces.map_markers(
        db.get_all_civilizations())
    assert len(markers) == 1
    assert markers[0]["kind"] == "fleet"
    assert "Attackia" in markers[0]["label"]


# ---------------------------------------------------------- spectate
def test_spectate_snapshot_and_resolve(db, fake_client):
    _two_nations(fake_client)
    _seed_war(fake_client)
    for query in ("w1", "The Test War", "Attackia", "Targetland"):
        war = spectator.resolve_war(db, query)
        assert war and war["id"] == "w1", query
    snap = spectator.war_snapshot(db, spectator.get_war(db, "w1"))
    assert snap["battles"] == 2
    assert snap["sides"][0]["points"] == 30
    assert snap["sides"][0]["taken"] == 2
    text = spectator.snapshot_text(snap)
    assert "Attackia" in text and "30" in text
    assert "flank" in text


def test_spectate_follow_update_and_end(db, fake_client):
    _two_nations(fake_client)
    make_civ(fake_client, 333, "Watcher", gold=1000,
             territories=["Italy"])
    _seed_war(fake_client)
    war = spectator.get_war(db, "w1")
    result = spectator.follow(db, "333", war, "999", now=NOW)
    assert result["status"] == "ok"
    assert spectator.follow(db, "333", war, "999")["reason"] == \
        "already_following"
    # no new battles -> no post
    assert spectator.check_follows(db) == []
    # a battle happens -> update post, once
    _seed_war(fake_client, battles=3)
    updates = spectator.check_follows(db)
    assert len(updates) == 1 and updates[0][3] == "update"
    assert spectator.check_follows(db) == []
    # war ends -> ended post + follow dropped
    _seed_war(fake_client, result="attacker", battles=4)
    updates = spectator.check_follows(db)
    assert len(updates) == 1 and updates[0][3] == "ended"
    assert civ(fake_client, 333)["spectating"] == []
    assert "War over" in spectator.snapshot_text(updates[0][2])


def test_spectate_unfollow(db, fake_client):
    _two_nations(fake_client)
    _seed_war(fake_client)
    spectator.follow(db, "111", spectator.get_war(db, "w1"), "9",
                     now=NOW)
    assert spectator.unfollow(db, "111")["removed"] == 1
    assert civ(fake_client, 111)["spectating"] == []
