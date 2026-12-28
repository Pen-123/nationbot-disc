from bot import capital_fall as cf
from bot import battle_tactics as bt
from bot.regions import states_of


def _civ(uid, name, land, bot=True, **kw):
    civ = {"user_id": uid, "name": name, "is_bot": bot,
           "bot_tier": "medium", "owned_territories": list(land),
           "capital_province": land[0] if land else None,
           "resources": {"gold": 1000},
           "military": {"soldiers": 100, "tech_level": 1},
           "map_color": "#445566"}
    civ.update(kw)
    return civ


def _apply(civs, conqueror, defender):
    by_id = {str(c["user_id"]): c for c in civs}
    by_province = {p: c for c in civs
                   for p in c["owned_territories"]}
    dirty, events = {}, []
    summary = cf.apply_crumble(
        civs, by_id, by_province, dirty, lambda c: None,
        events, conqueror, defender)
    return summary, dirty, events


def test_small_nation_winner_takes_all():
    conqueror = _civ("1", "Winner", ["Paris (France)"])
    defender = _civ("2", "Kingdom of Cyprus",
                    ["Cyprus", "N. Cyprus"])
    summary, dirty, _ = _apply([conqueror, defender],
                               conqueror, defender)
    assert set(summary["to_conqueror"]) == {"Cyprus", "N. Cyprus"}
    assert defender["owned_territories"] == []
    assert defender["bot_wiped_at"]
    assert "Cyprus" in conqueror["owned_territories"]


def test_soviet_crumbles_into_free_russia_puppets_freed():
    russia = [p for p in states_of("Russia")
              if "Moscow" not in p]
    conqueror = _civ("1", "Winner", ["Moscow Region (Russia)"])
    soviet = _civ("bot:soviet-union", "Soviet Union", russia)
    ukraine = _civ("bot:ukraine", "Ukraine", states_of("Ukraine"),
                   puppet_of="bot:soviet-union")
    civs = [conqueror, soviet, ukraine]
    summary, dirty, events = _apply(civs, conqueror, soviet)
    assert "Free Russia" in summary["successors"]
    free = next(c for c in civs if c["name"] == "Free Russia")
    assert set(free["owned_territories"]) == set(russia)
    assert free["is_bot"] and free["capital_province"]
    assert free["flag_image_b64"]
    assert ukraine["puppet_of"] is None
    assert ukraine["puppet_freed_at"]
    assert "Ukraine" in summary["freed_puppets"]
    assert soviet["owned_territories"] == []


def test_german_empire_becomes_german_reich_no_swastika_flag():
    germany = [p for p in states_of("Germany")
               if "Bavaria" not in p]
    land = germany + ["Pomerania (Poland)", "Silesia (Poland)"]
    conqueror = _civ("1", "Winner", ["Bavaria (Germany)"])
    german = _civ("bot:german-empire", "German Empire", land)
    civs = [conqueror, german]
    summary, _, _ = _apply(civs, conqueror, german)
    assert "The German Reich" in summary["successors"]
    assert "Poland" in summary["successors"]
    from bot.bot_countries import FLAG_DESIGNS
    pattern, palette = FLAG_DESIGNS["The German Reich"]
    assert pattern == "htricolore"  # imperial tricolour variant
    assert palette == ["#232323", "#F5F2EA", "#B03030"]


def test_canada_splits_quebec_newfoundland():
    land = [p for p in states_of("Canada") if "Ontario" not in p]
    conqueror = _civ("1", "Winner", ["Ontario (Canada)"])
    canada = _civ("bot:canada", "Canada", land)
    civs = [conqueror, canada]
    summary, _, _ = _apply(civs, conqueror, canada)
    assert {"Quebec", "Newfoundland",
            "Dominion of Canada"} <= set(summary["successors"])
    quebec = next(c for c in civs if c["name"] == "Quebec")
    assert quebec["owned_territories"] == ["Quebec (Canada)"]


def test_india_splits_pakistan_bangladesh():
    land = [p for p in states_of("India")
            if p != "North India (India)"]
    conqueror = _civ("1", "Winner", ["North India (India)"])
    india = _civ("bot:india", "India", land)
    civs = [conqueror, india]
    summary, _, _ = _apply(civs, conqueror, india)
    assert {"Pakistan", "Bangladesh",
            "Republic of India"} <= set(summary["successors"])


def test_player_keeps_free_remnant():
    land = [f"P{i}" for i in range(7)]
    conqueror = _civ("bot:x", "Bot Empire", ["Cap"])
    player = _civ("42", "Aahilstan", land, bot=False)
    player["resources"]["gold"] = 7777
    summary, _, _ = _apply([conqueror, player], conqueror, player)
    assert len(player["owned_territories"]) == 3
    assert player["name"] == "Free Aahilstan"
    assert player["capital_province"] in \
        player["owned_territories"]
    assert player["military"]["soldiers"] == 50
    assert player["resources"]["gold"] == 7777  # stats kept
    assert len(summary["to_conqueror"]) == 4


def test_capital_defence_bonus_and_capture_last():
    defender = _civ("2", "X", ["Cap", "A", "B"])
    _, dfn_cap, lines = bt.battle_modifiers(
        {}, defender, "frontal", "frontal", province="Cap")
    _, dfn_other, _ = bt.battle_modifiers(
        {}, defender, "frontal", "frontal", province="A")
    assert dfn_cap > dfn_other
    assert any("Capital defence" in line for line in lines)
    for _ in range(20):
        pick = bt.pick_capture_province(
            ["Cap", "A"], ["Cap", "A"], capital="Cap")
        assert pick == "A"  # capital last


def test_successor_table_provinces_real():
    from bot.regions import ALL_PROVINCES
    for name, specs in cf.SUCCESSORS.items():
        for spec in specs:
            assert cf._expand(spec[3]), (name, spec[0])
            for prov in cf._expand(spec[3]):
                assert prov in ALL_PROVINCES
