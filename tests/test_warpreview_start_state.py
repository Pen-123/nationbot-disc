"""Warpreview opening frame = war-start ownership (2026-12-28 bug:
Norway-only attacker who took Finland/Sweden/Denmark/Germany saw
preview open already owning them)."""
from bot import war_preview as wp

LOG = [{"attacker_id": "1", "defender_id": "2",
        "outcome": "attacker", "province_captured": p}
       for p in ["Finland", "Sweden", "Denmark", "Germany"]]
CURRENT = {"1": ["Norway", "Finland", "Sweden", "Denmark",
                 "Germany"], "2": []}


def test_snapshot_start_is_norway_only():
    war = {"start_provinces": {
        "1": ["Norway"],
        "2": ["Finland", "Sweden", "Denmark", "Germany"]}}
    start, captures = wp.ownership_timeline(war, CURRENT, LOG)
    assert start["1"] == ["Norway"]
    assert [c["province"] for c in captures] == [
        "Finland", "Sweden", "Denmark", "Germany"]
    assert all(c["from_id"] == "2" and c["to_id"] == "1"
               for c in captures)


def test_no_snapshot_reconstructs_by_reversing_log():
    start, captures = wp.ownership_timeline({}, CURRENT, LOG)
    assert start["1"] == ["Norway"]
    assert set(start["2"]) == {"Finland", "Sweden", "Denmark",
                                "Germany"}
    assert [c["province"] for c in captures] == [
        "Finland", "Sweden", "Denmark", "Germany"]


def test_recapture_net_flip_only():
    log = LOG + [{"attacker_id": "2", "defender_id": "1",
                  "outcome": "attacker",
                  "province_captured": "Germany"}]
    current = {"1": ["Norway", "Finland", "Sweden", "Denmark"],
               "2": ["Germany"]}
    start, captures = wp.ownership_timeline({}, current, log)
    assert start["1"] == ["Norway"]
    assert "Germany" not in [c["province"] for c in captures]


def test_assemble_uses_start_provinces():
    class DB:
        def get_all_territories(self):
            return {p: {"owner_id": "1"} for p in CURRENT["1"]}

        def get_civilization(self, uid):
            return {"name": f"N{uid}", "map_color": "#aa0000"
                    if uid == "1" else "#0000aa",
                    "military": {"soldiers": 100}}

    war = {"id": "w1", "attacker_id": "1", "defender_id": "2",
           "result": "ongoing",
           "start_provinces": {"1": ["Norway"], "2": [
               "Finland", "Sweden", "Denmark", "Germany"]},
           "war_score": {"points": {"1": 50, "2": 5},
                         "battles": 4, "battles_log": LOG,
                         "losses_inflicted": {},
                         "territories_taken": {"1": 4}}}
    data = wp.assemble_preview_data(DB(), war)
    atk = data["sides"][0]["principal"]
    dfn = data["sides"][1]["principal"]
    assert atk["provinces"] == ["Norway"]
    assert set(atk["end_provinces"]) == set(CURRENT["1"])
    assert set(dfn["provinces"]) == {
        "Finland", "Sweden", "Denmark", "Germany"}
    assert [c["province"] for c in data["captures"]] == [
        "Finland", "Sweden", "Denmark", "Germany"]
