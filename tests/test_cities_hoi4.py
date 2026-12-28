"""Cities (real cities/VP per province) + HOI4 presentation."""
import asyncio

from bot import cities, hoi4
from bot.commands.war_goals import WarGoalsCog
from bot.database import Database
from bot.map_render import OCEAN, render_map_png
from bot.regions import ALL_PROVINCES
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


def test_every_province_has_real_cities():
    assert set(cities.CITIES) == set(ALL_PROVINCES)
    total = 0
    for province, rows in cities.CITIES.items():
        assert rows, province
        for name, lon, lat, vp in rows:
            assert name and -180 <= lon <= 180
            assert -60 <= lat <= 85
            assert 1 <= vp <= 5
            total += 1
    assert total >= 400


def test_city_values_and_lookup():
    assert cities.vp_of_province("Paris (France)") == 5
    assert cities.vp_total(["Paris (France)",
                            "Southern England (United Kingdom)"]) \
        == 5 + 5 + 4 + 2
    assert cities.city_tax_bonus(["Paris (France)"]) == 125
    assert cities.manpower_value(["Paris (France)"]) == 500
    province, city = cities.find_city("paris")
    assert province == "Paris (France)" and city[0] == "Paris"
    province, city = cities.find_city("dubai")
    assert province == "United Arab Emirates"
    _p, candidates = cities.find_city("san")
    assert candidates  # ambiguous -> did-you-mean list
    top = cities.top_cities(["Paris (France)", "Castile (Spain)"])
    assert top[0][2] == 5


def test_capitulation_pct():
    war = {"start_provinces": {"999": [
        "Paris (France)", "Northern France (France)"]}}
    loser = {"owned_territories": ["Northern France (France)"]}
    # Paris 5 VP of 5+3+2=10 start VP taken.
    assert cities.capitulation_pct(war, "999", loser) == 50
    assert cities.capitulation_pct({}, "999", loser) == 0


def test_hoi4_helpers():
    assert hoi4.score_bar(10, 0).count("🟩") == 14
    assert hoi4.score_bar(0, 10).count("🟥") == 14
    assert "⚖️" in hoi4.score_bar(0, 0)
    line = hoi4.war_screen_line("France", "Germany", 80, 20,
                                capitulation=35)
    assert "capitulation" in line and "35%" in line
    focus, nxt = hoi4.national_focus({}, provinces=0)
    assert nxt.startswith(".start")
    focus, nxt = hoi4.national_focus(
        {"resources": {"gold": 99999},
         "military": {"soldiers": 500, "tech_level": 5},
         "has_port": True}, provinces=25, wonders=1)
    assert "World Power" in focus
    decisions = hoi4.decisions({"has_port": False,
                                "resources": {"gold": 6000}},
                               provinces=5)
    assert any(".buildport" in d for d in decisions)
    assert len(decisions) <= 4


def test_cities_command():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland",
             territories=("Paris (France)", "Belgium"))
    make_civ(client, 999, "Enemyland",
             territories=("Brandenburg (Germany)",))
    cog = WarGoalsCog(FakeBot(db))

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.cities_cmd.callback(cog, ctx)
        text = ctx.sent[-1]["content"]
        assert "Paris" in text and "victory points" in text
        await cog.cities_cmd.callback(cog, ctx, target="Berlin")
        assert "Brandenburg (Germany)" in ctx.sent[-1]["content"]
        await cog.cities_cmd.callback(
            cog, ctx, target="Brandenburg (Germany)")
        assert "Berlin" in ctx.sent[-1]["content"]
        await cog.cities_cmd.callback(cog, ctx, target="Enemyland")
        assert "5 victory points" in ctx.sent[-1]["content"]
        await cog.cities_cmd.callback(cog, ctx, target="Nowhere")
        assert "No city" in ctx.sent[-1]["content"]

    asyncio.run(run())


def test_map_hoi4_layer_renders():
    own = {
        "1": {"name": "France", "provinces": [
            "Paris (France)", "Northern France (France)",
            "Eastern France (France)"],
            "color": "#2a4d8f",
            "capital_province": "Paris (France)",
            "at_war_with": ["2"]},
        "2": {"name": "Germany", "provinces": [
            "Rhineland (Germany)", "Brandenburg (Germany)"],
            "color": "#5a5a5a",
            "capital_province": "Brandenburg (Germany)",
            "at_war_with": ["1"]},
    }
    for region in (None, "europe"):
        png = render_map_png(own, region=region)
        assert png[:8] == b"\x89PNG\r\n\x1a\n"
        assert len(png) > 50000
    assert OCEAN == (49, 74, 92)  # HOI4 sea tint
