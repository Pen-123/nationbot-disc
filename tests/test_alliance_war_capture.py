"""Alliance wars actually capture land.

Regression: pact-war bot battles vs a non-leader member hit the
legitimate-war guard in _resolve_bot_battle (defender had to be
a principal) and silently returned None — no battle, no score,
no province transfer on any member front. Human attacks
through an ally's border passed range but picked no capture
province; shared score dropped mid-war joiners; a blitz could
wipe a 2-province player past the last-territory shield.
"""
import random

from bot import alliance_wars as aw
from bot import bot_countries as bc
from bot import pacts, war_score
from bot.utils import utcnow
from test_integration_local import make_civ
from test_pact_war_all_members import _declare, _world

NOW = utcnow()
SIDES = {"111": ["111", "bot:member-a"],
         "999": ["999", "bot:member-b"]}


def _civ(uid, land, bot=True, soldiers=100000):
    return {"user_id": uid, "name": uid, "is_bot": bot,
            "bot_tier": "hard", "owned_territories": list(land),
            "capital_province": land[0] if land else None,
            "resources": {"gold": 10000},
            "military": {"soldiers": soldiers, "tech_level": 5}}


def _battle(atk, dfn, war, sides=SIDES, seeds=30):
    civs = [atk, dfn]
    by_id = {c["user_id"]: c for c in civs}
    by_province = {p: c for c in civs
                   for p in c["owned_territories"]}
    dirty = {}
    event = None
    for seed in range(seeds):
        event = bc._resolve_bot_battle(
            atk, dfn, war, random.Random(seed), NOW, dirty,
            by_province, civs=civs, by_id=by_id,
            touch=lambda c: None, events=[],
            alliance_sides=sides) or event
        if dfn["owned_territories"] != list(
                dfn.get("_start") or dfn["owned_territories"]):
            break
    return event, dirty


def _war():
    return {"id": "w1", "attacker_id": "111",
            "defender_id": "999", "result": "ongoing",
            "war_score": {}}


def test_bot_member_captures_from_enemy_member():
    atk = _civ("bot:member-a", ["France"])
    dfn = _civ("bot:member-b", ["Germany", "Poland", "Czechia"],
               soldiers=10)
    dfn["_start"] = list(dfn["owned_territories"])
    war = _war()
    event, dirty = _battle(atk, dfn, war)
    assert len(dfn["owned_territories"]) < 3, dfn
    assert len(atk["owned_territories"]) > 1
    assert dirty  # territory ownership write queued
    points = war["war_score"]["points"]
    assert points["bot:member-a"] > 0
    assert war["result"] == "ongoing"


def test_same_side_member_battle_blocked():
    atk = _civ("bot:member-a", ["France"])
    dfn = _civ("111", ["Germany", "Poland"], soldiers=10)
    war = _war()
    event = bc._resolve_bot_battle(
        atk, dfn, war, random.Random(1), NOW, {}, {},
        civs=[atk, dfn], by_id={}, touch=lambda c: None,
        events=[], alliance_sides=SIDES)
    assert event is None
    assert dfn["owned_territories"] == ["Germany", "Poland"]


def test_member_wiped_does_not_end_alliance_war():
    atk = _civ("bot:member-a", ["France"])
    dfn = _civ("bot:member-b", ["Germany"], soldiers=10)
    dfn["_start"] = ["Germany"]
    war = _war()
    _battle(atk, dfn, war)
    assert dfn["owned_territories"] == []
    assert "Germany" in atk["owned_territories"]
    assert war["result"] == "ongoing"  # pact war fights on


def test_last_territory_human_member_shielded():
    atk = _civ("bot:member-a", ["France"])
    dfn = _civ("bot:member-b", ["Germany"], bot=False,
               soldiers=10)
    war = _war()
    for seed in range(20):
        bc._resolve_bot_battle(
            atk, dfn, war, random.Random(seed), NOW, {}, {},
            civs=[atk, dfn], by_id={}, touch=lambda c: None,
            events=[], alliance_sides=SIDES)
    assert dfn["owned_territories"] == ["Germany"]


def test_blitz_cannot_wipe_two_province_human():
    # Plain war, overwhelming bot: capture loop rechecks the
    # shield so the player always keeps their last province.
    atk = _civ("bot:x", ["France"])
    dfn = _civ("42", ["Germany", "Belgium"], bot=False,
               soldiers=10)
    war = {"id": "w2", "attacker_id": "bot:x",
           "defender_id": "42", "result": "ongoing",
           "war_score": {}}
    for seed in range(60):
        bc._resolve_bot_battle(
            atk, dfn, war, random.Random(seed), NOW, {}, {},
            civs=[atk, dfn], by_id={}, touch=lambda c: None,
            events=[])
        assert len(dfn["owned_territories"]) >= 1


def test_shared_score_counts_mid_war_joiner():
    client, db, iron, enemy = _world()
    result = _declare(client, db, iron, enemy)
    war_id = result["alliance_war"]["war_id"]
    make_civ(client, 555, "Portland", gold=1000,
             territories=("Portugal",))
    client.seed("territories", "Portugal", {"owner_id": "555"})
    pacts.add_member(db, pacts.pact_for(db, "111"), "555")
    # Joiner captures: points recorded under their own uid.
    war_score.record_territory_capture(db, "555", "888", "Spain")
    atk, dfn, _war_doc = aw.shared_score(
        db, result["alliance_war"])
    assert atk > 0, (atk, dfn, war_id)


def test_human_score_without_coalition_row():
    # Mid-war joiner has no coalition doc; battle score must
    # still land on the principal war via alliance relation.
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    for doc_id in list(client.data.get("coalitions") or {}):
        del client.data["coalitions"][doc_id]
    make_civ(client, 555, "Portland", gold=1000,
             territories=("Portugal",))
    client.seed("territories", "Portugal", {"owner_id": "555"})
    pacts.add_member(db, pacts.pact_for(db, "111"), "555")
    assert war_score._ongoing_war_ids(db, "555", "888")


def test_ally_front_counts_for_human_capture():
    # Human in Iceland (no border with Spain), pact ally in
    # France borders Spain: front land must include France so
    # .attack picks Spain as the capture province.
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    from bot.commands.military import MilitaryCommands
    cog = MilitaryCommands.__new__(MilitaryCommands)
    cog.db = db
    cog._get_navy = lambda uid: {}
    cog._union_members = lambda civ, uid: []
    # 111 holds only Iceland; ally 222 holds France, which
    # land-borders enemy member 888's Spain.
    client.seed("territories", "France", {"owner_id": "222"})
    client.seed("territories", "Iceland", {"owner_id": "111"})
    mine = {"name": "Testland", "owned_territories": ["Iceland"]}
    target = {"name": "Spainland",
              "owned_territories": ["Spain"]}
    from bot import adjacency
    assert not adjacency.land_borders(["Iceland"], ["Spain"])
    front, _theirs = cog._front_land(mine, target, "111", "888")
    assert "France" in front, front
    assert adjacency.land_borders(front, ["Spain"])


def test_stale_campaign_cannot_steal_from_ally():
    from bot import province_campaign as pc
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    # Ally 222 already captured Spain from 888; 111's stale
    # 100% campaign vs 888 must not steal it from the ally.
    assert db.conquer_territory("222", "888", "Spain")
    camp = pc.load_campaign(db, "111", "888", "Spain")
    camp["progress"] = 100.0
    pc.save_campaign(db, camp)
    assert not pc.resolve_capture(db, "111", "888", "Spain")
    assert db.get_territory_owner("Spain") == "222"
    # Meter reset: next offensive starts fresh, not at 100.
    assert pc.load_campaign(
        db, "111", "888", "Spain")["progress"] == 0.0
