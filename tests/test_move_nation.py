""".move relocation: 15k region / 25k specific country."""
import random
from datetime import timedelta

from bot import move_nation as mv
from bot.regions import PROVINCE_TO_SUBREGION, SUBREGION_TO_CONTINENT
from bot.utils import iso_utc, utcnow


def _player(db, gold=100_000, provinces=("Cyprus",)):
    db.create_civilization("1000", "Moverland")
    civ = db.get_civilization("1000")
    resources = dict(civ["resources"], gold=gold)
    db.update_civilization("1000", {
        "resources": resources,
        "owned_territories": list(provinces),
        "capital_province": provinces[0] if provinces else None})
    for province in provinces:
        db.client.collection("territories").document(province).set(
            {"owner_id": "1000"})
    db.invalidate_bulk_cache()
    return "1000"


def test_resolve_destination_price_tiers():
    assert mv.resolve_destination("Europe") == (
        "region", "Europe", 15_000)
    assert mv.resolve_destination("western europe")[0] == "region"
    assert mv.resolve_destination("Japan") == (
        "country", "Japan", 25_000)
    assert mv.resolve_destination("Germany")[2] == 25_000
    assert mv.resolve_destination("Atlantis") is None


def test_move_to_region_costs_15k_and_swaps_land(db):
    uid = _player(db, provinces=("Cyprus", "Malta"))
    result = mv.execute_move(db, uid, "Europe",
                             rng=random.Random(1))
    assert result["ok"], result
    assert result["cost"] == 15_000
    assert len(result["new_provinces"]) == 2  # same count
    for province in result["new_provinces"]:
        continent = SUBREGION_TO_CONTINENT[
            PROVINCE_TO_SUBREGION[province]]
        assert continent == "Europe", province
    civ = db.get_civilization(uid)
    assert civ["resources"]["gold"] == 85_000
    assert civ["owned_territories"] == result["new_provinces"]
    assert civ["capital_province"] == result["new_provinces"][0]
    assert civ["last_move_at"]
    territories = db.get_all_territories()
    assert "Cyprus" not in territories  # old land unclaimed
    assert territories[result["new_provinces"][0]][
        "owner_id"] == uid


def test_move_to_specific_country_costs_25k(db):
    uid = _player(db)
    result = mv.execute_move(db, uid, "Japan",
                             rng=random.Random(1))
    assert result["ok"], result
    assert result["cost"] == 25_000
    assert "(Japan)" in result["new_provinces"][0]
    assert db.get_civilization(uid)["resources"]["gold"] == 75_000


def test_move_insufficient_gold_charges_nothing(db):
    uid = _player(db, gold=20_000)
    result = mv.execute_move(db, uid, "Japan",
                             rng=random.Random(1))
    assert not result["ok"]
    assert result["error"] == "insufficient_gold"
    civ = db.get_civilization(uid)
    assert civ["resources"]["gold"] == 20_000
    assert civ["owned_territories"] == ["Cyprus"]


def test_move_blocked_at_war(db):
    uid = _player(db)
    db.client.collection("wars").document("w1").set({
        "attacker_id": uid, "defender_id": "2000",
        "result": "ongoing"})
    db.invalidate_bulk_cache()
    result = mv.execute_move(db, uid, "Europe",
                             rng=random.Random(1))
    assert not result["ok"] and result["error"] == "at_war"
    assert db.get_civilization(uid)["resources"]["gold"] == 100_000
    assert db.get_civilization(uid)["owned_territories"] == ["Cyprus"]


def test_move_cooldown(db):
    uid = _player(db)
    first = mv.execute_move(db, uid, "Europe",
                            rng=random.Random(1))
    assert first["ok"], first
    second = mv.execute_move(db, uid, "Asia",
                             rng=random.Random(2))
    assert not second["ok"] and second["error"] == "cooldown"
    assert second["ready_at"]
    # After 7 days it works again.
    later = utcnow() + timedelta(days=8)
    third = mv.execute_move(db, uid, "Asia",
                            rng=random.Random(3), now=later)
    assert third["ok"], third


def test_move_insufficient_land_charges_nothing(db):
    # Own more provinces than Oceania has free: fail, no charge.
    from bot.regions import ALL_PROVINCES
    uid = _player(db, provinces=tuple(ALL_PROVINCES[:60]))
    result = mv.execute_move(db, uid, "Oceania",
                             rng=random.Random(1))
    assert not result["ok"]
    assert result["error"] == "insufficient_land"
    assert db.get_civilization(uid)["resources"]["gold"] == 100_000


def test_move_command_registered():
    from bot.commands.territory import TerritoryCog
    assert hasattr(TerritoryCog, "move_nation")
    cmd = TerritoryCog.move_nation
    assert cmd.name == "move"
