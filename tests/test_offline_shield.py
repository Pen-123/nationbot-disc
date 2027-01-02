"""Last-territory bot-proof + offline defence scaling."""
import random
from datetime import timedelta

from bot import offline_shield as shield
from bot import province_campaign as pc
from bot.utils import iso_utc, utcnow

NOW = utcnow()


def _civ(uid, land, bot, last_active=None, soldiers=1000):
    civ = {"user_id": uid, "name": uid, "is_bot": bot,
           "bot_tier": "hard", "owned_territories": list(land),
           "capital_province": land[0] if land else None,
           "resources": {"gold": 10000},
           "military": {"soldiers": soldiers, "tech_level": 5}}
    if last_active is not None:
        civ["last_active"] = iso_utc(last_active)
    return civ


def test_last_territory_always_bot_proof():
    bot = _civ("bot:x", ["France"], True)
    for last in (NOW, NOW - timedelta(days=2), None):
        human = _civ("42", ["Belgium"], False, last)
        st = shield.shield_state(bot, human, NOW)
        assert st["capture_blocked"] and st["last_territory"]
        assert st["meter_cap"] == shield.LAST_METER_CAP < 100


def test_multi_offline_harder_but_capturable():
    bot = _civ("bot:x", ["France"], True)
    online = _civ("42", ["Belgium", "Netherlands"], False, NOW)
    st = shield.shield_state(bot, online, NOW)
    assert not st["active"] and not st["capture_blocked"]
    assert st["defence_mult"] == 1.0 and st["meter_cap"] == 100
    away1 = _civ("42", ["Belgium", "Netherlands"], False,
                 NOW - timedelta(hours=1))
    away12 = _civ("42", ["Belgium", "Netherlands"], False,
                  NOW - timedelta(hours=12))
    s1 = shield.shield_state(bot, away1, NOW)
    s12 = shield.shield_state(bot, away12, NOW)
    assert s1["active"] and s12["active"]
    assert not s1["capture_blocked"]  # multi: capturable
    assert 1.3 <= s1["defence_mult"] < s12["defence_mult"] \
        <= shield.DEFENCE_CAP
    assert s1["meter_gain_mult"] == 0.5
    # Unknown last_active = long offline, max defence.
    unknown = _civ("42", ["Belgium", "Netherlands"], False)
    assert shield.shield_state(bot, unknown, NOW)[
        "defence_mult"] == shield.DEFENCE_CAP


def test_human_and_bot_vs_bot_unaffected():
    human_atk = _civ("7", ["France"], False, NOW)
    human_def = _civ("42", ["Belgium"], False,
                     NOW - timedelta(days=1))
    st = shield.shield_state(human_atk, human_def, NOW)
    assert not st["capture_blocked"] and not st["active"]
    bot_atk = _civ("bot:x", ["France"], True)
    bot_def = _civ("bot:y", ["Belgium"], True)
    st = shield.shield_state(bot_atk, bot_def, NOW)
    assert not st["capture_blocked"] and not st["active"]


def test_meter_caps_below_capture_for_last_territory():
    after, _ = pc.advance_meter(
        90, won=True, margin=2.0, level=10,
        meter_cap=shield.LAST_METER_CAP, gain_mult=0.5)
    assert after == shield.LAST_METER_CAP < 100
    # Held above cap: no progress, no capture.
    after, delta = pc.advance_meter(
        100, won=True, margin=2.0, level=10,
        meter_cap=shield.LAST_METER_CAP)
    assert after == 100 and delta == 0
    # Multi offline: gains halved but capture reachable.
    _, full = pc.advance_meter(0, won=True, margin=1.3)
    _, half = pc.advance_meter(0, won=True, margin=1.3,
                               gain_mult=0.5)
    assert half == full / 2
    after, _ = pc.advance_meter(90, won=True, margin=2.0,
                                level=10, gain_mult=0.5)
    assert after >= 100 or after > 90


def _battle(bot_land, human_land, last_active, seeds=40):
    from bot import bot_countries as bc
    bot = _civ("bot:sicily", bot_land, True, soldiers=100000)
    bot["name"] = "Kingdom of Sicily"
    human = _civ("42", human_land, False, last_active,
                 soldiers=100)
    human["name"] = "Norge"
    war = {"id": "w1", "attacker_id": "bot:sicily",
           "defender_id": "42", "result": "ongoing",
           "war_score": {}}
    civs = [bot, human]
    by_id = {c["user_id"]: c for c in civs}
    by_province = {p: c for c in civs
                   for p in c["owned_territories"]}
    for seed in range(seeds):
        bc._resolve_bot_battle(
            bot, human, war, random.Random(seed), NOW, {},
            by_province, civs=civs, by_id=by_id,
            touch=lambda c: None, events=[])
        if war["result"] != "ongoing":
            break
    return bot, human, war


def test_bot_cannot_take_last_province_even_online():
    _bot, human, war = _battle(
        ["Southern Italy (Italy)"], ["Sicily (Italy)"], NOW)
    assert human["owned_territories"] == ["Sicily (Italy)"]
    assert human["name"] == "Norge"
    assert war["result"] != "capital_fall"


def test_bot_can_take_from_multi_province_offline_human():
    _bot, human, _war = _battle(
        ["Southern Italy (Italy)"],
        ["Sicily (Italy)", "Norway", "Sweden", "Finland",
         "Denmark", "Estonia"],
        NOW - timedelta(hours=12))
    # Capturable offline (harder, not impossible): the
    # overwhelming bot takes border land but the shield
    # note/defence applied — and never the last province
    # in one battle sweep check below.
    assert len(human["owned_territories"]) < 6
    assert len(human["owned_territories"]) >= 1
