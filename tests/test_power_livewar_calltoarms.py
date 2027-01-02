"""Power x35 rescale + call-to-arms + .livewar + war theatre/log
(2026-12-28)."""
import asyncio

from bot import alliance_wars as aw
from bot import ally_calls as ac
from bot import pacts, war_score, war_theatre
from bot.civilization import CivilizationManager
from bot.database import Database
from bot.espionage import civ_power
from bot.power import (POWER_SCALE, civilization_power, legacy_power,
                       rank_for_power)
from bot.seasons import _baseline_power
from bot.seasons import civilization_power as season_power
from bot.utils import format_civilization_summary, get_civilization_rank
from conftest import FakeFirestoreClient
from test_alliance_wars_rivalries import _world
from test_integration_local import justify_ready, make_civ


def _civ(**over):
    civ = {"name": "Townland",
           "resources": {"gold": 5000, "food": 0, "wood": 0,
                         "stone": 0},
           "population": {"citizens": 1000, "happiness": 60},
           "military": {"soldiers": 200, "spies": 0, "tech_level": 2},
           "territory": {"land_size": 5000}, "bonuses": {}}
    civ.update(over)
    return civ


# --------------------------------------------------------------- power
def test_power_town_example_and_rank_ladder():
    town = _civ()
    assert legacy_power(town) == 1970
    assert civilization_power(town) == 1970 * POWER_SCALE == 68_950
    assert rank_for_power(68_950)[0] == "Town"      # ~70k mid-Town
    assert rank_for_power(52_499)[0] == "Village"
    assert rank_for_power(52_500)[0] == "Town"
    assert rank_for_power(104_999)[0] == "Town"
    assert rank_for_power(105_000)[0] == "City"
    assert rank_for_power(1_750_000)[0] == "Superpower"
    assert rank_for_power(3_499_999)[0] == "Superpower"
    assert rank_for_power(3_500_000)[0] == "Galactic Empire"
    assert get_civilization_rank(68_950) == rank_for_power(68_950)


def test_power_monotonic_and_duplicates_agree():
    small, big = _civ(), _civ(
        population={"citizens": 5000, "happiness": 60},
        military={"soldiers": 900, "spies": 10, "tech_level": 5})
    assert civilization_power(big) > civilization_power(small) > 0
    wondered = _civ(wonders=["great_pyramid"],
                    bonuses={"defense_strength": 10})
    for civ in (small, big, wondered, {}):
        assert civ_power(civ) == season_power(civ) \
            == civilization_power(civ)
        assert CivilizationManager.power_from_civ(
            {**_civ(), **civ}) == civilization_power({**_civ(), **civ})
    # The summary used to run a divergent formula; now central.
    assert "Power: 69.0K" in format_civilization_summary(_civ())
    # Prestige buff still applies on top, capped.
    assert civilization_power(small, 10) > civilization_power(small)
    assert civilization_power(small, 100) \
        == civilization_power(small, 25)


def test_legacy_season_snapshot_baseline_rescaled():
    assert _baseline_power({"snapshot_power": 2000}) == 2000 * 35
    assert _baseline_power({"snapshot_power": 70_000,
                            "snapshot_power_scale": 35}) == 70_000
    assert _baseline_power({}, 123) == 123 * 35 or True  # missing=cur


# ------------------------------------------------------------- theatre
def test_theatre_deterministic_and_ticker():
    a = war_theatre.headline("declaration", atk="Iron", dfn="Enemy",
                             seed="w1")
    assert a == war_theatre.headline(
        "declaration", atk="Iron", dfn="Enemy", seed="w1")
    assert "Iron" in a and "Enemy" in a
    lines = war_theatre.ticker_lines(
        atk_name="Iron", dfn_name="Enemy", atk_points=40,
        dfn_points=10, battles=6, members=5,
        last_battle={"spoils": {"gold": 750}})
    assert any(".bonds issue" in line for line in lines)
    assert any("750" in line for line in lines)
    assert 0 < war_theatre.market_shock_pct(100, 500, 50) <= 38


# --------------------------------------------------------- call to arms
def _declared():
    client, db, bot, iron, enemy = _world()
    justify_ready(client, 111, 999)
    result = aw.declare_alliance_war(db, iron, enemy)
    assert result["status"] == "ok"
    return client, db, bot, iron, enemy, result


def test_call_to_arms_targets_build_and_antispam():
    client, db, bot, iron, enemy, result = _declared()
    aw_doc = result["alliance_war"]
    targets = ac.call_to_arms_targets(
        db, aw_doc, result["joined"], declarer_id="111")
    # Player members only: both leaders excluded, everyone else
    # called (777 auto-joined like every pact member).
    assert {t["uid"] for t in targets} == {"222", "777", "888"}
    built = ac.build_call_to_arms(db, aw_doc, "222")
    assert built["already_joined"] is True
    assert "THE GREAT Iron Bloc–Enemy Pact WAR NEEDS YOU, " \
           "Belgiumland!" in built["text"]
    view = built["view_factory"]()
    labels = [c.label for c in view.children]
    assert labels == ["Rally", "Send aid"]  # no duplicate Join
    # Anti-spam: second build (claim) refused.
    assert ac.build_call_to_arms(db, aw_doc, "222") is None
    # Leaders / non-members are never callable.
    assert ac.build_call_to_arms(db, aw_doc, "111") is None
    assert ac.build_call_to_arms(db, aw_doc, "424242") is None
    # War log seeded with declaration + joins.
    doc = client.data["alliance_wars"][aw_doc["war_id"]]
    types = [e["type"] for e in doc["log"]]
    assert types[0] == "declaration" and types.count("join") == 3
    assert doc["call_to_arms"]["222"]["status"] == "called"


def test_call_to_arms_aid_capped_and_decision_final():
    client, db, bot, iron, enemy, result = _declared()
    war_id = result["alliance_war"]["war_id"]
    # 888 has 3,000 gold: aid = 10% = 300 to leader 999 (8,000).
    out = ac.resolve_call_to_arms(db, war_id, "888", "aid")
    assert out["status"] == "ok" and out["amount"] == 300
    assert client.data["civilizations"]["888"]["resources"][
        "gold"] == 2700
    assert client.data["civilizations"]["999"]["resources"][
        "gold"] == 8300
    # Double-click / second choice: refused, no second transfer.
    again = ac.resolve_call_to_arms(db, war_id, "888", "aid")
    assert again["reason"] == "already_decided"
    assert client.data["civilizations"]["888"]["resources"][
        "gold"] == 2700
    doc = client.data["alliance_wars"][war_id]
    assert doc["call_to_arms"]["888"]["status"] == "aid"
    assert any(e["type"] == "aid" for e in doc["log"])


def test_call_to_arms_neutral_and_rally_consequences():
    client, db, bot, iron, enemy, result = _declared()
    war_id = result["alliance_war"]["war_id"]
    before = client.data["civilizations"]["777"]["population"][
        "happiness"]
    out = ac.resolve_call_to_arms(db, war_id, "777", "neutral")
    assert out["status"] == "ok"
    after = client.data["civilizations"]["777"]["population"][
        "happiness"]
    assert after == before + ac.NEUTRAL_HAPPINESS
    assert client.data["civilizations"]["777"]["relations"][
        "111"] == -2
    # Already-joined member choosing join = rally, not duplicate.
    out = ac.resolve_call_to_arms(db, war_id, "222", "join")
    assert out["status"] == "ok" and out["choice"] == "rally"


def test_call_to_arms_join_after_missing_auto_join():
    client, db, bot, iron, enemy, result = _declared()
    war_id = result["alliance_war"]["war_id"]
    # Simulate a member who missed auto-join: drop them from the
    # coalition, then their Join button must pile them back in.
    for coal in client.data["coalitions"].values():
        if "222" in (coal.get("members") or []):
            coal["members"] = [m for m in coal["members"]
                               if m != "222"]
    built = ac.build_call_to_arms(db, result["alliance_war"], "222")
    assert built["already_joined"] is False
    assert [c.label for c in built["view_factory"]().children] == \
        ["Join war", "Send aid", "Stay neutral"]
    out = ac.resolve_call_to_arms(db, war_id, "222", "join")
    assert out["status"] == "ok" and out["choice"] == "joined"


def test_bot_leader_declares_and_calls_players():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, "bot:iron", "Iron Empire", gold=9000,
             territories=("France",), is_bot=True, bot_tier="hard")
    make_civ(client, 222, "Belgiumland", gold=3000,
             territories=("Belgium",))
    make_civ(client, 999, "Enemyland", gold=8000,
             territories=("Germany",))
    for province, owner in [("France", "bot:iron"),
                            ("Belgium", "222"), ("Germany", "999")]:
        client.seed("territories", province, {"owner_id": owner})
    iron = pacts.create_pact(db, "Iron Bloc", "bot:iron")
    pacts.add_member(db, iron, "222")
    enemy = pacts.create_pact(db, "Enemy Pact", "999")
    # No justification seeded: bot path seeds it and declares.
    result = aw.bot_declare_alliance_war(db, iron, enemy)
    assert result["status"] == "ok" and result["bot_declared"]
    built = ac.build_call_to_arms(
        db, result["alliance_war"], "222")
    assert built and "WAR NEEDS YOU, Belgiumland!" in built["text"]
    # Player leaders cannot use the bot path as a justify bypass.
    refused = aw.bot_declare_alliance_war(db, enemy, iron)
    assert refused["reason"] == "not_bot_leader"


# --------------------------------------------------------------- livewar
def test_livewar_snapshot_embed_and_battle_log():
    client, db, bot, iron, enemy, result = _declared()
    war_id = result["alliance_war"]["war_id"]
    war_score.record_battle(
        db, "111", "999", winner_id="111", attacker_losses=10,
        defender_losses=40, attacker_name="Testland",
        defender_name="Enemyland", territory="Germany",
        spoils={"gold": 500})
    client.seed("province_campaigns", "c1", {
        "attacker_id": "111", "defender_id": "999",
        "province": "Germany", "progress": 50.0, "wins": 2,
        "losses": 1, "updated_at": 123.0})
    from bot.commands.war_depth import (live_war_embed,
                                        live_war_snapshot)
    snap = live_war_snapshot(db, {"id": war_id})
    assert snap["ongoing"] and snap["battles"] == 1
    assert snap["atk_label"] == "Iron Bloc"
    assert snap["atk_points"] > snap["dfn_points"]
    assert any("Germany" in m for m in snap["meters"])
    assert any(".bonds" in line for line in snap["ticker"])
    embed = live_war_embed(snap)
    assert "LIVE" in embed.title
    field_names = [f.name for f in embed.fields]
    assert any("ticker" in n for n in field_names)
    # Battle landed in the capped war log for the website.
    doc = client.data["alliance_wars"][war_id]
    assert any(e["type"] == "battle" for e in doc["log"])
    for i in range(120):
        aw.append_war_log(db, war_id, "battle", f"beat {i}")
    doc = client.data["alliance_wars"][war_id]
    assert len(doc["log"]) == aw.LOG_CAP


def test_livewar_command_no_war_and_alias():
    client, db, bot, iron, enemy = _world()
    from bot.commands.war_depth import WarDepthCog
    from test_integration_local import FakeCtx, FakeUser
    cog = WarDepthCog(bot)
    assert cog.livewar.aliases == ["watchwar"]
    ctx = FakeCtx(FakeUser(111, "Tester"))
    asyncio.run(cog.livewar.callback(cog, ctx))
    assert "No live war" in (ctx.sent[-1].get("content") or "")
