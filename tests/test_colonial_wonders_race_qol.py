"""Round 2 (2026-12-28): colonial era + wonders race + QoL
(ally/break/send/trade/spyname autocomplete, fuzzy wonder ids).
"""
import asyncio
import random
from datetime import timedelta

from bot import bot_countries as bc
from bot.customize import color_distance
from bot.regions import ALL_PROVINCES
from bot.utils import iso_utc, utcnow
from bot.wonders import (BY_ID, first_builder_refund, race_firsts,
                         race_line, suggest_wonder)
from tests.test_integration_local import make_civ
from tests.test_wonders import FakeBot, make_civ as make_wonder_civ


# ---------------------------------------------------------- colonial era
def test_colonial_roster_data_valid():
    roster = bc.COLONIAL_ROSTER
    assert len(roster) == 20
    tiers = [tier for _n, tier, _h, _c in roster]
    assert tiers.count("easy") == 8
    assert tiers.count("medium") == 7
    assert tiers.count("hard") == 5
    names = [name for name, _t, _h, _c in roster]
    assert len(set(names)) == 20
    other_names = {name for era in ("modern", "ancient", "medieval")
                   for name, _t, _h, _c in bc.ERAS[era]["roster"]}
    assert not (set(names) & other_names)
    colors = [color for _n, _t, _h, color in roster]
    assert len(set(colors)) == 20
    for i, a in enumerate(colors):
        for b in colors[i + 1:]:
            assert color_distance(a, b) >= 20, (a, b)
    for name, _tier, home, _color in roster:
        assert home in ALL_PROVINCES, (name, home)
        core = bc.core_provinces(name)
        historic = bc.historic_provinces(name)
        assert core, name
        assert set(core) <= set(ALL_PROVINCES), name
        assert set(historic) <= set(ALL_PROVINCES), name
        assert set(core) <= set(historic), name
        assert name in bc.FLAG_DESIGNS, name
        assert bc.make_flag_b64("#123456", _tier, name)
        assert bc.capital_for(name, core) in core, name
    seen = {}
    for name in names:  # cores pairwise disjoint
        for province in bc.core_provinces(name):
            assert province not in seen, (province, name)
            seen[province] = name
    assert set(bc.COLONIAL_RESPAWN_HOMES) == \
        set(bc.COLONIAL_RESPAWN_NAMES)
    for name, home in bc.COLONIAL_RESPAWN_HOMES.items():
        assert home in ALL_PROVINCES, (name, home)
        assert bc._home_province(name) == home
    # No invented colonial puppets/pacts.
    assert not (set(names) & set(bc.HISTORIC_PUPPETS))


def test_colonial_fresh_seed_and_respawn(db):
    bc.set_config(db, era="colonial")
    assert bc.get_config(db)["era"] == "colonial"
    seeded = bc.seed_bots(db, rng=random.Random(1))
    assert len(seeded) == 36
    bots = bc.list_bots(db)
    assert {name for name, _t, _h, _c in bc.COLONIAL_ROSTER} <= \
        {b["name"] for b in bots}  # roster + extra countries
    assert len(bots) == 36
    assert all(b.get("bot_era") == "colonial" for b in bots)
    claimed = [p for b in bots for p in b["owned_territories"]]
    assert len(claimed) == len(set(claimed))
    for bot in bots:
        assert set(bc.core_provinces(bot["name"])) <= \
            set(bot["owned_territories"]), bot["name"]
        assert bot["capital_province"] in bot["owned_territories"]
    assert bc.seed_bots(db, rng=random.Random(2)) == []
    seeded = bc.seed_bots(db, rng=random.Random(3), force_count=41)
    assert len(seeded) == 5
    assert seeded  # extra countries beyond roster
    bot = bc.list_bots(db)[0]
    db.update_civilization(bot["user_id"], {
        "owned_territories": [],
        "bot_wiped_at": iso_utc(utcnow() - timedelta(hours=7))})
    for province in bot["owned_territories"]:
        db.client.collection("territories").document(
            province).delete()
    db.invalidate_bulk_cache()
    bc.tick(db, rng=random.Random(9), force=True)
    revived = db.get_civilization(bot["user_id"])
    assert revived["owned_territories"]
    assert revived["name"] in bc.COLONIAL_RESPAWN_NAMES or revived["name"].startswith("Republic of ") or revived["name"].endswith(" Reborn")
    assert revived.get("bot_era") == "colonial"


def test_colonial_seed_never_steals_player_land(db, fake_client):
    make_civ(fake_client, 111, "Testland",
             territories=("Castile (Spain)", "Paris (France)"))
    bc.set_config(db, era="colonial")
    bc.seed_bots(db, rng=random.Random(1))
    player = db.get_civilization("111")
    assert set(player["owned_territories"]) == \
        {"Castile (Spain)", "Paris (France)"}
    for bot in bc.list_bots(db):
        assert "Castile (Spain)" not in bot["owned_territories"]
        assert "Paris (France)" not in bot["owned_territories"]


# ---------------------------------------------------------- wonders race
def test_wonder_race_pure_helpers():
    wonder = BY_ID["hanging_gardens"]
    assert first_builder_refund(wonder) == 1_600  # 20% of 8,000
    assert "Race open" in race_line(wonder, {})
    assert "1,600 gold" in race_line(wonder, None)
    doc = {"first": {"hanging_gardens": {
        "user_id": "111", "name": "Civ111", "at": "x"},
        "bogus": {"user_id": "1", "name": "Nope"}}}
    assert set(race_firsts(doc)) == {"hanging_gardens"}
    assert "First built by **Civ111** (you!)" in \
        race_line(wonder, doc, viewer_id="111")
    assert suggest_wonder("pyramid")["id"] == "great_pyramid"
    assert suggest_wonder("gardens")["id"] == "hanging_gardens"
    assert suggest_wonder("zeus")["id"] == "statue_of_zeus"
    assert suggest_wonder("nope") is None
    assert suggest_wonder("") is None


def test_wonder_race_first_builder_refund_second_gets_none(
        db, fake_client):
    from bot.commands.wonders import WondersCog
    make_wonder_civ(fake_client, 111, gold=100_000, food=100_000,
                    wood=100_000, stone=100_000)
    make_wonder_civ(fake_client, 222, gold=100_000, food=100_000,
                    wood=100_000, stone=100_000)
    cog = WondersCog(FakeBot(db))

    async def scenario():
        # Fuzzy dot id builds the real wonder + claims the race.
        ok, embed = await cog.build_wonder("111", "pyramid")
        assert ok
        fields = {f.name: f.value for f in embed.fields}
        assert any("First builder worldwide" in name
                   for name in fields)
        # Cost 15,000 gold - 3,000 refund = 88,000 left.
        civ = fake_client.data["civilizations"]["111"]
        assert civ["resources"]["gold"] == 88_000
        race = fake_client.data["wonder_race"]["first_builders"]
        assert race["first"]["great_pyramid"]["name"] == "Civ111"
        # Second builder pays full price, no race field.
        ok, embed = await cog.build_wonder("222", "great_pyramid")
        assert ok
        assert not any("First builder" in f.name
                       for f in embed.fields)
        civ2 = fake_client.data["civilizations"]["222"]
        assert civ2["resources"]["gold"] == 85_000
        # Unknown wonder: exact next command with valid ids.
        ok, text = await cog.build_wonder("111", "death_star")
        assert not ok
        assert ".wonders <id>" in text
        assert "`great_pyramid`" in text

    asyncio.run(scenario())


def test_wonders_embed_shows_race_state(db, fake_client):
    from bot.commands.wonders import WondersCog
    make_wonder_civ(fake_client, 111, gold=100_000, food=100_000,
                    wood=100_000, stone=100_000)
    cog = WondersCog(FakeBot(db))
    civ = fake_client.data["civilizations"]["111"]
    embed = cog._wonders_embed(civ, {}, viewer_id="111")
    values = "\n".join(f.value for f in embed.fields)
    assert "Race open" in values
    race = {"first": {"colossus": {"user_id": "999",
                                   "name": "Rivalia", "at": "x"}}}
    embed = cog._wonders_embed(civ, race, viewer_id="111")
    values = "\n".join(f.value for f in embed.fields)
    assert "First built by **Rivalia**" in values


# ---------------------------------------------------------- QoL wiring
def test_nation_autocomplete_on_ally_break_send_trade_spyname():
    from bot.commands.diplomacy import DiplomacyCommands
    from bot.commands.espionage import EspionageCog

    def has_autocomplete(cmd, param):
        extras = getattr(cmd, "extras", {}) or {}
        # discord.py stores autocomplete callbacks on the app
        # command params; fall back to checking the callback attr.
        params = getattr(getattr(cmd, "app_command", None),
                         "_params", {}) or {}
        if param in params and \
                getattr(params[param], "autocomplete", None):
            return True
        return bool(extras.get("autocomplete"))

    for cog_cls, names in (
            (DiplomacyCommands, ("ally", "break", "send", "trade")),
            (EspionageCog, ("spyname",))):
        cmds = {c.name: c for c in cog_cls.__cog_commands__}
        for name in names:
            cmd = cmds[name]
            param = "query" if name == "spyname" else "target"
            assert has_autocomplete(cmd, param), (cog_cls, name)
