def seed_civ(fake_client, uid, gold=0, territories=None):
    fake_client.seed("civilizations", uid, {
        "name": f"Civ{uid}",
        "resources": {"gold": gold, "food": 0, "wood": 0, "stone": 0},
        "owned_territories": territories or [],
    })


def test_conquer_territory_transfers_atomically(db, fake_client):
    seed_civ(fake_client, "1", territories=[])
    seed_civ(fake_client, "2", territories=["France"])
    fake_client.seed("territories", "France", {"owner_id": "2"})

    assert db.conquer_territory("1", "2", "France") is True
    assert fake_client.data["territories"]["France"]["owner_id"] == "1"
    # Legacy parent transfer moves all 6 French regions.
    owned1 = fake_client.data["civilizations"]["1"]["owned_territories"]
    assert len(owned1) == 6 and all(
        p.endswith("(France)") for p in owned1)
    assert fake_client.data["civilizations"]["2"]["owned_territories"] == []
    # bulk cache invalidated: fresh read sees the new owner
    assert db.get_all_territories()["France"]["owner_id"] == "1"


def test_conquer_refuses_third_party_steal_when_caller_is_stale(db, fake_client):
    seed_civ(fake_client, "1")
    seed_civ(fake_client, "2", territories=[])
    seed_civ(fake_client, "3", territories=["Spain"])
    fake_client.seed("territories", "Spain", {"owner_id": "3"})

    # Caller thinks loser is 2, but 3 actually owns Spain now.
    # 2026-12-28 sweep: refuse the third-party steal (race guard)
    # instead of stripping whoever happens to own it.
    assert db.conquer_territory("1", "2", "Spain") is False
    assert fake_client.data["civilizations"]["3"]["owned_territories"] == ["Spain"]
    assert fake_client.data["territories"]["Spain"]["owner_id"] == "3"
    # Correct loser still works.
    assert db.conquer_territory("1", "3", "Spain") is True
    assert fake_client.data["territories"]["Spain"]["owner_id"] == "1"


def test_execute_trade_swaps_and_deletes_proposal(db, fake_client):
    seed_civ(fake_client, "1", gold=1000)
    seed_civ(fake_client, "2", gold=0)
    fake_client.data["civilizations"]["2"]["resources"]["food"] = 500
    fake_client.seed("trade_proposals", "t1", {"proposer_id": "1", "target_id": "2"})

    ok, reason = db.execute_trade("t1", "1", "2", "gold", 300, "food", 200)
    assert (ok, reason) == (True, None)
    assert fake_client.data["civilizations"]["1"]["resources"] == {
        "gold": 700, "food": 200, "wood": 0, "stone": 0}
    assert fake_client.data["civilizations"]["2"]["resources"]["gold"] == 300
    assert fake_client.data["civilizations"]["2"]["resources"]["food"] == 300
    assert "t1" not in fake_client.data["trade_proposals"]

    # Double-accept: proposal is gone, no second payout.
    ok, reason = db.execute_trade("t1", "1", "2", "gold", 300, "food", 200)
    assert (ok, reason) == (False, "gone")
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 700


def test_execute_trade_rechecks_balances(db, fake_client):
    seed_civ(fake_client, "1", gold=100)  # offered 300, only has 100 now
    seed_civ(fake_client, "2", gold=0)
    fake_client.data["civilizations"]["2"]["resources"]["food"] = 500
    fake_client.seed("trade_proposals", "t1", {})

    ok, reason = db.execute_trade("t1", "1", "2", "gold", 300, "food", 200)
    assert (ok, reason) == (False, "proposer_broke")
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 100
    assert "t1" not in fake_client.data["trade_proposals"]
