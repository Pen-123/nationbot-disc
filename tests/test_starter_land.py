"""Starter land guarantee (2026-12-28 full-map bug)."""
import random

from bot import starter_land
from bot.regions import ALL_PROVINCES


def _seed_civ(db, uid, provinces, **kw):
    data = {"name": kw.pop("name", uid), "user_id": uid,
            "owned_territories": list(provinces),
            "resources": {"gold": kw.pop("gold", 500)},
            "military": {"soldiers": kw.pop("soldiers", 10)}}
    data.update(kw)
    db.client.seed("civilizations", uid, data)
    for p in provinces:
        db.client.seed("territories", p, {"owner_id": uid})
    db.invalidate_bulk_cache()
    return data


def test_new_player_gets_free_starter_cluster(db):
    _seed_civ(db, "111", [], name="Newbie")
    result = starter_land.grant_starter_land(
        db, "111", rng=random.Random(1))
    assert result and len(result["provinces"]) == 3
    assert result["carved_from_name"] is None
    civ = db.get_civilization("111")
    assert civ["owned_territories"] == result["provinces"]
    assert civ["resources"]["gold"] >= 2000
    assert civ["military"]["soldiers"] >= 75
    for p in result["provinces"]:
        assert db.get_territory_owner(p) == "111"


def test_full_map_carves_from_weakest_bot_not_player(db):
    # Bots + a player own EVERY province.
    provinces = list(ALL_PROVINCES)
    _seed_civ(db, "999", provinces[:10], name="PlayerLand")
    _seed_civ(db, "bot:hard", provinces[10:100], name="HardBot",
              is_bot=True, bot_tier="hard", soldiers=1500,
              capital_province=provinces[10])
    _seed_civ(db, "bot:easy", provinces[100:], name="EasyBot",
              is_bot=True, bot_tier="easy", soldiers=35,
              capital_province=provinces[100])
    _seed_civ(db, "111", [], name="Newbie")
    result = starter_land.grant_starter_land(
        db, "111", rng=random.Random(2))
    assert result and len(result["provinces"]) == 3
    assert result["carved_from_name"] == "EasyBot"
    assert provinces[100] not in result["provinces"]  # capital safe
    easy = db.get_civilization("bot:easy")
    assert len(easy["owned_territories"]) == len(provinces[100:]) - 3
    player = db.get_civilization("999")
    assert player["owned_territories"] == provinces[:10]


def test_grant_idempotent_for_landed_civ(db):
    _seed_civ(db, "111", [ALL_PROVINCES[0]], name="Landed")
    result = starter_land.grant_starter_land(db, "111")
    assert result["already"] is True
    assert db.get_civilization("111")["owned_territories"] == [
        ALL_PROVINCES[0]]


def test_bot_expansion_respects_reserve(db):
    """Tick with unclaimed == reserve: bots must not expand."""
    from bot import bot_countries as bc
    provinces = list(ALL_PROVINCES)
    reserve = starter_land.reserve_provinces()
    bot_land = provinces[:len(provinces) - reserve]
    _seed_civ(db, "bot:easy", bot_land, name="EasyBot", is_bot=True,
              bot_tier="easy", soldiers=35, gold=5000,
              capital_province=bot_land[0])
    # Force expansion rolls to succeed.
    class AlwaysRng(random.Random):
        def random(self):
            return 0.0
    bc.tick(db, rng=AlwaysRng(3), force=True)
    easy = db.get_civilization("bot:easy")
    assert len(easy["owned_territories"]) == len(bot_land)


def test_reserve_is_15_percent():
    assert starter_land.reserve_provinces(1000) == 150
    assert starter_land.reserve_provinces() >= 40
