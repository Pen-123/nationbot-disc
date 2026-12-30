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


def test_capital_of_no_owned0_fallback():
    # Missing/stale capital_province: NO capital, not owned[0]
    # (one capture of an arbitrary border province used to
    # crumble the player: Free Norge, half the land to Sicily).
    civ = _civ("42", "Norge", ["A", "B"], bot=False,
               capital_province=None)
    assert bt.capital_of(civ) is None
    civ["capital_province"] = "Gone"
    assert bt.capital_of(civ) is None
    civ["capital_province"] = "B"
    assert bt.capital_of(civ) == "B"


def test_player_keeps_name_when_no_land_to_conqueror():
    # Capital taken but every remaining province kept (<=3):
    # still "Norge", not "Free Norge".
    conqueror = _civ("bot:sicily", "Kingdom of Sicily", ["Cap"])
    player = _civ("42", "Norge", ["A", "B", "C"], bot=False)
    summary, _, events = _apply([conqueror, player],
                                conqueror, player)
    assert summary["to_conqueror"] == []
    assert player["name"] == "Norge"
    assert len(player["owned_territories"]) == 3
    assert "<@42>" in events[0]  # player pinged, not silent


def test_player_remnant_contiguous_and_pinged():
    from bot.regions import states_of
    land = states_of("Germany") + ["Finland"]  # Finland exclave
    conqueror = _civ("bot:sicily", "Kingdom of Sicily", ["Cap"])
    player = _civ("42", "Norge", land, bot=False)
    summary, _, events = _apply([conqueror, player],
                                conqueror, player)
    assert player["name"] == "Free Norge"
    assert len(player["owned_territories"]) == 3
    assert "<@42>" in events[0]
    from bot import adjacency
    kept = player["owned_territories"]
    # Contiguous: every kept province borders another kept one
    # (or is the only one) — no scattered exclaves.
    for prov in kept:
        others = [p for p in kept if p != prov]
        assert adjacency.land_borders([prov], others), kept


def test_crumble_db_refused_without_ongoing_war(db):
    db.create_civilization("1", "Winner")
    db.create_civilization("42", "Norge")
    db.update_civilization("42", {
        "owned_territories": ["A", "B", "C", "D"]})
    db.invalidate_bulk_cache()
    # No war doc at all: no crumble, land untouched.
    assert cf.crumble_db(db, "1", "42") is None
    assert db.get_civilization("42")["owned_territories"] == \
        ["A", "B", "C", "D"]
    assert db.get_civilization("42")["name"] == "Norge"


def test_offline_player_capital_shielded_from_bot():
    # Overnight scenario: Sicily at war with Norge, only the
    # capital borders Sicily. Player inactive 12h: capital
    # cannot be captured, no crumble/rename/half-land loss.
    import random
    from datetime import timedelta

    from bot import bot_countries as bc
    from bot.utils import iso_utc, utcnow
    now = utcnow()
    for last_active, shielded in (
            (iso_utc(now - timedelta(hours=12)), True),
            (iso_utc(now - timedelta(minutes=5)), False)):
        bot = _civ("bot:sicily", "Kingdom of Sicily",
                   ["Southern Italy (Italy)"])
        bot["military"]["soldiers"] = 100000
        # Capital is the ONLY province bordering Sicily —
        # capital-last can't save it (the Free Norge setup).
        player = _civ("42", "Norge",
                      ["Sicily (Italy)", "Norway", "Sweden",
                       "Finland", "Denmark", "Estonia"],
                      bot=False,
                      last_active=last_active)
        war = {"id": "w1", "attacker_id": "bot:sicily",
               "defender_id": "42", "result": "ongoing",
               "war_score": {}}
        civs = [bot, player]
        by_id = {c["user_id"]: c for c in civs}
        by_province = {p: c for c in civs
                       for p in c["owned_territories"]}
        events = []
        for seed in range(30):
            bc._resolve_bot_battle(
                bot, player, war, random.Random(seed), now,
                {}, by_province, civs=civs, by_id=by_id,
                touch=lambda c: None, events=events)
            if war["result"] != "ongoing":
                break
        if shielded:
            assert "Sicily (Italy)" in \
                player["owned_territories"]
            assert player["name"] == "Norge"
            assert len(player["owned_territories"]) == 6
        else:
            # Active player: capital can legitimately fall,
            # battles logged, remnant + ping.
            assert war["result"] == "capital_fall"
            assert player["name"] == "Free Norge"
            assert len(player["owned_territories"]) == 3
            assert war["war_score"]["battles_log"]
            assert any("<@42>" in e for e in events)
