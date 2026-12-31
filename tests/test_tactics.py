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
    # Ground tech x1.30 at level 3 (+15%/level, shared helper).
    assert s["ground"] == (100 + 300 * 2) * 10 * 1.30 + 50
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


def test_parse_tactics_options():
    from bot.tactics import parse_tactics_options as parse
    assert parse("")["level"] == 0
    old = parse("7 launch")
    assert old["level"] == 7 and old["launch"]
    sea = parse("sea blockade")
    assert sea["domain"] == "sea" and sea["formation"] == "blockade"
    assert parse("land pincer")["formation"] == "pincer"
    assert parse("air superiority")["formation"] == "superiority"
    comb = parse("combined echelon 7")
    assert comb["domain"] == "combined"
    assert comb["formation"] == "echelon" and comb["level"] == 7
    kv = parse("formation=taskforce domain=sea")
    assert kv["formation"] == "taskforce" and kv["domain"] == "sea"
    assert parse("formations")["list_formations"]
    assert parse("banana")["error"]


def _plan(**kw):
    base = dict(
        atk_navy={"destroyer": 6, "aircraft_carrier": 1},
        def_navy={"frigate": 3},
        atk_air={"fighter": 3, "bomber": 2, "attacker": 2},
        def_air={"fighter": 1},
        atk_tech={"ground_tech": 4, "naval_tech": 3, "air_tech": 3},
        def_tech={"ground_tech": 1, "naval_tech": 1, "air_tech": 1},
        attacker_provinces=["Spain"], defender_provinces=["France"])
    base.update(kw)
    return plan_offense(civ(soldiers=400), civ(soldiers=200), **base)


def test_formation_effects_are_real_and_differ():
    # Closer forces than _plan's default: at 400 tech-4 vs 200
    # tech-1 every formation now saturates at ~100% (numbers +
    # tech decide), so use a contested matchup to see effects.
    def close(formation):
        return plan_offense(
            civ(soldiers=220), civ(soldiers=200),
            atk_tech={"ground_tech": 2, "naval_tech": 1,
                      "air_tech": 1},
            def_tech={"ground_tech": 2, "naval_tech": 1,
                      "air_tech": 1},
            attacker_provinces=["Spain"],
            defender_provinces=["France"],
            domain="land", formation=formation)
    spear = close("spearhead")
    echelon = close("echelon")
    attrition = close("attrition")
    probs = {p["chosen_formation"]["probability"]
             for p in (spear, echelon, attrition)}
    assert len(probs) == 3  # not labels: odds actually move
    assert (spear["chosen_formation"]["own_loss_units"]
            > echelon["chosen_formation"]["own_loss_units"]
            > attrition["chosen_formation"]["own_loss_units"])
    assert spear["formation_delta"] is not None
    assert spear["recommended_formation"]["feasible"]


def test_pincer_requires_two_fronts():
    plan = _plan(domain="land", formation="pincer")
    chosen = plan["chosen_formation"]
    if len(plan["geography"]["border_pairs"]) < 2:
        assert not chosen["feasible"]
        assert "2+ shared border fronts" in chosen["reason"]
        assert chosen["probability"] is None


def test_sea_blockade_and_amphibious():
    blockade = _plan(domain="sea", formation="blockade")
    assert blockade["chosen_formation"]["feasible"]
    assert blockade["chosen_formation"]["probability"] is not None
    no_ships = plan_offense(civ(soldiers=400), civ(soldiers=200),
                            domain="sea", formation="blockade",
                            attacker_provinces=["Spain"],
                            defender_provinces=["France"])
    assert not no_ships["chosen_formation"]["feasible"]
    assert "5+ ships" in no_ships["chosen_formation"]["reason"]
    landing = _plan(domain="sea", formation="amphibious")
    assert landing["chosen_formation"]["feasible"]
    assert "coast" in landing["chosen_formation"]["effects"]


def test_air_formations_and_requirements():
    for key in ("superiority", "bombing", "cas"):
        plan = _plan(domain="air", formation=key)
        assert plan["chosen_formation"]["feasible"], key
    stealth = plan_offense(civ(soldiers=400, spies=5),
                           civ(soldiers=200), domain="air",
                           formation="stealth",
                           atk_air={"fighter": 2},
                           attacker_provinces=["Spain"],
                           defender_provinces=["France"])
    assert stealth["chosen_formation"]["feasible"]
    no_planes = plan_offense(civ(soldiers=400, spies=0),
                             civ(soldiers=200), domain="air",
                             formation="stealth",
                             attacker_provinces=["Spain"],
                             defender_provinces=["France"])
    assert not no_planes["chosen_formation"]["feasible"]


def test_domain_formation_mismatch_and_realism():
    plan = _plan(domain="sea", formation="pincer")
    assert not plan["chosen_formation"]["feasible"]
    realism = plan["realism"]
    for key in ("force_ratio", "naval_superiority",
                "air_superiority", "logistics", "combined_arms",
                "readiness"):
        assert key in realism
    assert "not modelled" in realism["readiness"]


def test_menu_state_transitions_and_permissions():
    import asyncio
    from bot.tactics_menu import TacticsMenuView

    def plan_fn(state, refetch):
        return _plan(domain=state.get("domain"),
                     formation=state.get("formation"),
                     level=state.get("level") or None)

    state = {"domain": "land", "formation": "spearhead",
             "level": 5, "compare": False, "confirming": False}
    view = TacticsMenuView(
        111, state, plan_fn(state, False), plan_fn,
        lambda plan, st: None, lambda i, st, pl: None)
    # Domain switch drops incompatible formation, recalculates.
    asyncio.run(view.apply(domain="sea"))
    assert view.state["domain"] == "sea"
    assert view.plan["chosen_formation"]["domain"] == "sea"
    options = view.formation_options()
    assert options and all(o.value for o in options)
    asyncio.run(view.apply(formation="blockade", level=7))
    assert view.plan["chosen_formation"]["key"] == "blockade"
    assert view.plan["level"] == 7
    # Only invoker may interact.
    class FakeUser:
        id = 999
    class FakeResponse:
        async def send_message(self, *a, **kw):
            self.sent = (a, kw)
    class FakeInteraction:
        user = FakeUser()
        response = FakeResponse()
    assert asyncio.run(view.interaction_check(FakeInteraction())) \
        is False
    # Timeout disables everything.
    view.disable_all()
    assert all(item.disabled for item in view.children)


def test_target_picker_paginates_all_bots_past_25_cap():
    from bot.tactics_menu import TacticsTargetView
    rivals = [(f"bot:nation-{i}", f"🤖 Nation {i:02d}",
               "100 soldiers · MEDIUM · Monarchy", "bot")
              for i in range(36)]
    rivals += [(str(1000 + i), f"Human {i}", "50 soldiers",
                "human") for i in range(5)]
    view = TacticsTargetView(111, rivals, lambda i, uid: None)
    # Every page respects Discord's 25-option select cap...
    seen = []
    for page in range(view.page_count()):
        view.page = page
        options = view.page_options()
        assert 0 < len(options) <= 25
        seen += [o.value for o in options]
    # ...and every rival, bots included, is reachable.
    assert set(seen) == {r[0] for r in rivals}
    assert len(seen) == len(rivals)
    # Bots filter: 36 bots over 2 pages, no humans.
    view.filter, view.page = "bot", 0
    assert view.page_count() == 2
    bot_seen = []
    for page in range(view.page_count()):
        view.page = page
        bot_seen += [o.value for o in view.page_options()]
    assert len(bot_seen) == 36
    assert all(v.startswith("bot:") for v in bot_seen)
    # Humans filter and legacy 3-tuples (kind inferred from uid).
    legacy = TacticsTargetView(
        111, [("bot:prussia", "Prussia", "x"),
              ("123456789012345678", "Human", "y")],
        lambda i, uid: None)
    legacy.filter = "bot"
    assert [o.value for o in legacy.page_options()] == \
        ["bot:prussia"]


def test_tactics_bot_target_resolution_by_name():
    from bot import bot_countries as bc

    class DB:
        civs = [
            {"name": "Kingdom of Prussia",
             "user_id": "bot:kingdom-of-prussia",
             "is_bot": True, "bot_tier": "hard",
             "ideology": "monarchy",
             "military": {"soldiers": 500}},
            {"name": "Free Norge", "user_id": "123456789012345678",
             "military": {"soldiers": 50}},
        ]

        def get_all_civilizations(self):
            return list(self.civs)

        def get_civilization(self, uid):
            return next((c for c in self.civs
                         if c["user_id"] == uid), None)

    db = DB()
    # .tactics Kingdom of Prussia sea blockade (multi-word name
    # + options) and .tactics Prussia both resolve to the bot.
    civ, rest = bc.match_name_prefix(
        db, "Kingdom of Prussia sea blockade")
    assert civ["user_id"] == "bot:kingdom-of-prussia"
    assert rest == "sea blockade"
    target_id, civ = bc.resolve_target(db, "Prussia")
    assert target_id == "bot:kingdom-of-prussia"
    assert bc.is_bot(civ) and civ["ideology"] == "monarchy"
    # Picker value round-trips through resolve_target too.
    assert bc.resolve_target(db, "bot:kingdom-of-prussia")[0] == \
        "bot:kingdom-of-prussia"
