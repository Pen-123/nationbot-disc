from datetime import datetime, timedelta, timezone

from bot import war_goals as wg
from bot import bot_countries as bc

NOW = datetime(2026, 12, 28, tzinfo=timezone.utc)


def test_justification_timer_and_expiry():
    civ = {"war_justifications": {"bot:x": wg.make_justification(
        "conquest", NOW)}}
    assert wg.justification_status(civ, "bot:x", NOW)[0] == "pending"
    assert wg.justification_status(
        civ, "bot:x", NOW + timedelta(seconds=61))[0] == "ready"
    assert wg.justification_status(
        civ, "bot:x", NOW + timedelta(minutes=31))[0] == "expired"
    assert wg.justification_status({}, "bot:x", NOW)[0] == "none"


def test_annex_pricing_cap():
    assert wg.annex_price(1) == 50
    assert wg.annex_price(10) == 500
    assert wg.annex_price(30) == 1000
    assert wg.annex_price(3, whole=True) == 1000


def test_bot_puppet_only_when_losing():
    war = {"start_provinces": {"bot:x": [f"P{i}" for i in range(10)]}}
    strong = {"owned_territories": [f"P{i}" for i in range(9)]}
    weak = {"owned_territories": ["P0", "P1", "P2"]}
    assert not wg.bot_accepts_puppet(war, "bot:x", strong, 100)
    assert not wg.bot_accepts_puppet(war, "bot:x", weak, 0)
    assert wg.bot_accepts_puppet(war, "bot:x", weak, 40)
    assert wg.bot_accepts_puppet(war, "bot:x",
                                 {"owned_territories": []}, 0)


def test_tribute_and_rebels():
    overlord = {"user_id": "1", "name": "Over",
                "resources": {"gold": 0}, "puppets": ["2"]}
    puppet = {"user_id": "2", "name": "Pup", "puppet_of": "1",
              "resources": {"gold": 5000}, "puppet_unrest": 96,
              "owned_territories": ["A", "B"],
              "capital_province": "A",
              "last_tribute_at": (NOW - timedelta(minutes=16)).isoformat()}
    events, touched = [], []
    wg.process_puppets([overlord, puppet],
                       {"1": overlord, "2": puppet},
                       touched.append, events, now=NOW)
    assert overlord["resources"]["gold"] == 1000
    assert puppet["resources"]["gold"] == 4000
    assert puppet["owned_territories"] == ["A"]  # rebels took B
    assert any("Rebels" in e for e in events)


def test_scaled_tribute_down_as_overlord_richer():
    assert wg.scaled_tribute(0) == 1000
    assert wg.scaled_tribute(10_000) == 1000
    assert wg.scaled_tribute(30_000) == 750
    assert wg.scaled_tribute(50_000) == 500
    assert wg.scaled_tribute(100_000) == 250
    assert wg.scaled_tribute(250_000) == 100  # floor
    assert wg.scaled_tribute(10_000_000) == 100
    assert wg.scaled_tribute(None) == 1000
    vals = [wg.scaled_tribute(g) for g in
            (0, 20_000, 50_000, 100_000, 200_000, 500_000)]
    assert vals == sorted(vals, reverse=True)


def _puppet_pair(overlord_gold, puppet_gold, unrest=0):
    overlord = {"user_id": "1", "name": "Over",
                "resources": {"gold": overlord_gold}, "puppets": ["2"]}
    puppet = {"user_id": "2", "name": "Pup", "puppet_of": "1",
              "resources": {"gold": puppet_gold},
              "puppet_unrest": unrest, "owned_territories": ["A"],
              "capital_province": "A",
              "last_tribute_at": (NOW - timedelta(minutes=16)).isoformat()}
    events = []
    wg.process_puppets([overlord, puppet],
                       {"1": overlord, "2": puppet},
                       lambda c: None, events, now=NOW)
    return overlord, puppet, events


def test_rich_overlord_takes_less_and_less_unrest():
    over, pup, _ = _puppet_pair(100_000, 5000)
    assert over["resources"]["gold"] == 100_250
    assert pup["resources"]["gold"] == 4750
    assert pup["puppet_unrest"] == 1  # 4 * 250/1000, min 1
    over, pup, _ = _puppet_pair(0, 5000)
    assert pup["puppet_unrest"] == 4  # full squeeze, old rate


def test_shortfall_still_partial_and_scaled():
    # Rich overlord due 250, puppet has only 100: pays 100,
    # shortfall unrest scales with due (25 * 250/1000 = 6).
    over, pup, events = _puppet_pair(100_000, 100)
    assert over["resources"]["gold"] == 100_100
    assert pup["resources"]["gold"] == 0
    assert pup["puppet_unrest"] == 6
    assert any("100/250" in e for e in events)


def test_independence_win_frees_puppet():
    overlord = {"user_id": "1", "name": "Over",
                "resources": {"gold": 0}, "puppets": ["2"],
                "owned_territories": ["X"]}
    puppet = {"user_id": "2", "name": "Pup", "puppet_of": "1",
              "resources": {"gold": 0}, "owned_territories": ["A"],
              "last_tribute_at": NOW.isoformat()}
    war = {"war_type": "independence", "result": "ongoing",
           "attacker_id": "2", "defender_id": "1",
           "war_score": {"points": {"2": 50, "1": 10}}}
    wg.process_puppets([overlord, puppet],
                       {"1": overlord, "2": puppet},
                       lambda c: None, [], wars=[war], now=NOW)
    assert puppet["puppet_of"] is None
    assert war["result"] == "independence"


def _civ(name, uid, land, **kw):
    return {"name": name, "user_id": uid, "is_bot": True,
            "bot_tier": "hard", "map_color": "#8E2A3C",
            "owned_territories": list(land),
            "resources": {"gold": 1000}, **kw}


def test_british_puppets_carve_only_british_land():
    canada = bc.puppet_provinces("Canada")
    british = _civ("British Empire", "bot:british-empire",
                   canada[2:] + ["Southern England (United Kingdom)"])
    player = {"name": "Norge", "user_id": "111", "is_bot": False,
              "owned_territories": canada[:2]}  # user conquered these
    civs = [british, player]
    by_id = {c["user_id"]: c for c in civs}
    by_prov = {p: c for c in civs for p in c["owned_territories"]}
    claimed = set(by_prov)
    created = bc.ensure_historic_puppets(
        civs, by_id, by_prov, claimed, lambda c: None, {}, [], NOW)
    assert "Canada" in created
    can = next(c for c in civs if c["name"] == "Canada")
    assert can["puppet_of"] == "bot:british-empire"
    assert set(can["owned_territories"]) == set(canada[2:])
    assert player["owned_territories"] == canada[:2]  # untouched
    assert "Southern England (United Kingdom)" in \
        british["owned_territories"]


def test_soviet_republics_all_puppets_russia_direct():
    names = [n for n, _t, _e in bc.HISTORIC_PUPPETS["Soviet Union"]]
    for expected in ("Ukraine", "Belarus", "Kazakhstan",
                     "Lithuania", "Latvia", "Estonia", "Georgia",
                     "Armenia", "Azerbaijan", "Uzbekistan",
                     "Turkmenistan", "Kyrgyzstan", "Tajikistan",
                     "Moldova"):
        assert expected in names
        assert bc.puppet_provinces(expected)
    direct = bc.historic_provinces("Soviet Union")
    assert direct and all("(Russia)" in p for p in direct)


def test_ottoman_and_france_puppets():
    ott = [n for n, _t, _e in bc.HISTORIC_PUPPETS["Ottoman Empire"]]
    for n in ("Libya", "Kingdom of Egypt", "Hejaz", "Romania",
              "Serbia", "Bulgaria"):
        assert n in ott
    fr = [n for n, _t, _e in
          bc.HISTORIC_PUPPETS["Napoleonic France"]]
    assert "Algeria" in fr and "Netherlands" in fr


def test_map_puppet_tint_and_legend():
    from bot.map_render import render_map_png
    ownership = {
        "bot:british-empire": {
            "name": "British Empire", "color": "#8E2A3C",
            "provinces": bc.historic_provinces("British Empire")[:3]},
        "bot:canada": {
            "name": "Canada", "color": "#00FF00",
            "puppet_of": "bot:british-empire",
            "overlord_name": "British Empire",
            "overlord_color": "#8E2A3C",
            "provinces": bc.puppet_provinces("Canada")},
    }
    png = render_map_png(ownership, region="north america")
    assert png[:8] == b"\x89PNG\r\n\x1a\n" and len(png) > 10000


def test_every_empire_only_real_puppets():
    # Historically defensible additions exist...
    expect = {
        "German Empire": {"German East Africa",
                          "German South-West Africa", "Kamerun"},
        "Republic of Venice": {"Dalmatia"},
        "Republic of Genoa": {"Corsica"},
        "Polish-Lithuanian Commonwealth": {"Duchy of Prussia"},
        "Mamluk Sultanate": {"Cyprus"},
        "Kingdom of Egypt": {"Sudan"},
        "Roman Empire": {"Kingdom of Judea",
                         "Kingdom of Mauretania"},
        "Seleucid Empire": {"Kingdom of Armenia"},
        "Kingdom of Aksum": {"Sabaean Kingdom"},
    }
    for overlord, names in expect.items():
        got = {n for n, _t, _e in bc.HISTORIC_PUPPETS[overlord]}
        assert names <= got, overlord
        for n in names:
            assert bc.puppet_provinces(n), n
    assert "Albania" in {n for n, _t, _e in
                         bc.HISTORIC_PUPPETS["Kingdom of Italy"]}
    # ...and empires with no real puppets get NONE (no hallucination).
    for none_overlord in ("Kingdom of Prussia", "Austrian Empire",
                          "Kingdom of Naples", "Emirate of Granada",
                          "Kingdom of Cyprus", "Duchy of Savoy",
                          "Qajar Persia", "Emirate of Nejd",
                          "Macedonian Empire", "Persian Empire",
                          "Maurya Empire", "Ptolemaic Egypt",
                          "Han Dynasty", "Carthage"):
        assert none_overlord not in bc.HISTORIC_PUPPETS


def test_independence_loss_cooldown():
    overlord = _civ("British Empire", "bot:british-empire",
                    ["Southern England (United Kingdom)"])
    puppet = _civ("Canada", "bot:canada",
                  bc.puppet_provinces("Canada"))
    wg.set_puppet(puppet, overlord, NOW)
    puppet["puppet_unrest"] = 80
    war = {"war_type": "independence", "result": "ongoing",
           "attacker_id": "bot:canada",
           "defender_id": "bot:british-empire",
           "war_score": {"points": {"bot:canada": 0,
                                    "bot:british-empire": 45}}}
    events = []
    wg.process_puppets([overlord, puppet],
                       {c["user_id"]: c for c in (overlord, puppet)},
                       lambda c: None, events, [war], NOW)
    assert war["result"] == "independence_failed"
    assert puppet["puppet_of"] == "bot:british-empire"
    assert puppet["independence_cooldown_until"]
    assert puppet["puppet_unrest"] == 0
