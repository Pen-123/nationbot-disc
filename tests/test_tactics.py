"""AI tactics simulation: probabilities mirror .attack/.navalattack/
.airattack resolution; geography uses real subregion data."""
from bot.tactics import (domain_strengths, geography, plan_offense,
                         win_probability)


def civ(soldiers=100, spies=2, gold=5000, land=10000, ideology="democracy"):
    return {"name": "Nation", "ideology": ideology,
            "military": {"soldiers": soldiers, "spies": spies,
                         "tech_level": 1},
            "resources": {"gold": gold},
            "territory": {"land_size": land}}


def test_win_probability_monotonic_and_border():
    assert win_probability(1000, 1000, 5) > win_probability(500, 1000, 5)
    assert win_probability(1000, 1000, 10) > win_probability(1000, 1000, 1)
    # No shared border = land attack blocked entirely.
    assert win_probability(1000, 1000, 5, shares_border=False) == 0.0
    assert win_probability(1000, 1000, 5, shares_border=True) > 0
    assert 0.99 > win_probability(1000, 1000, 5) > 0.5  # lvl5 mult 1.17


def test_domain_strengths_mirror_game_formula():
    s = domain_strengths(civ(soldiers=400, spies=10),
                         {"destroyer": 2}, {"bomber": 1},
                         {"ground_tech": 3, "naval_tech": 2, "air_tech": 4},
                         {"level": 2})  # training x2 on first 300
    assert s["ground"] == (100 + 300 * 2) * 10 + 50
    assert s["sea"] == 2 * 20 * 2
    assert s["air"] == 40 * 4
    assert s["total"] == s["ground"] + s["sea"] + s["air"] + 1


def test_geography_border_and_distance():
    geo = geography(["Spain"], ["France"])
    assert geo["shares_border"] and geo["distance_hops"] == 1
    assert not geo["overseas"]
    far = geography(["Spain"], ["Japan"])
    assert not far["shares_border"] and far["distance_hops"] > 2
    assert far["overseas"]
    assert geography([], [])["known"] is False


def test_plan_compares_all_routes_and_picks_best():
    plan = plan_offense(
        civ(soldiers=400), civ(soldiers=200),
        atk_navy={"destroyer": 6}, def_navy={"frigate": 3},
        atk_air={"fighter": 3, "bomber": 2}, def_air={"fighter": 1},
        atk_tech={"ground_tech": 4, "naval_tech": 3, "air_tech": 3},
        def_tech={"ground_tech": 1, "naval_tech": 1, "air_tech": 1},
        attacker_provinces=["Spain"], defender_provinces=["France"])
    names = [r["name"] for r in plan["routes"]]
    assert any("Land" in n for n in names)
    assert any("Sea" in n for n in names)
    assert any("Air" in n for n in names)
    assert any("Combined" in n for n in names)
    assert plan["best_route"]["probability"] >= max(
        r["probability"] for r in plan["routes"])
    assert plan["formation"] and plan["formation_note"]
    assert any("terrain" in g for g in plan["data_gaps"])


def test_plan_no_forces_and_build_up():
    plan = plan_offense(civ(soldiers=20, gold=100), civ(soldiers=500),
                        attacker_provinces=["Spain"],
                        defender_provinces=["Japan"], at_war=False)
    sea = next(r for r in plan["routes"] if "Sea" in r["name"])
    assert sea["feasible"] is False and sea["probability"] is None
    assert plan["build_up"]  # exact soldiers needed to flip odds
    assert plan["win_probability"] < 0.35


def test_tactics_command_registered():
    import pathlib
    src = pathlib.Path("bot/commands/military.py").read_text()
    assert "name='tactics'" in src
    assert "AI staff preparing offense" in src
    assert "Launching the attack" in src
    assert "rendering" not in src.lower().split("name='tactics'")[1][:4000]
