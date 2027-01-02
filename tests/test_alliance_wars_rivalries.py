"""Round 3: alliance wars (pact vs pact on coalition machinery),
rivalries & rematches (derived head-to-head, revenge justify),
fuzzy pact names QoL."""
import asyncio

import bot.commands.diplomacy as diplo
from bot import alliance_wars as aw
from bot import coalition as coal
from bot import pacts, rivalries
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.war_goals import WarGoalsCog
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import (FakeBot, FakeCtx, FakeUser,
                                    justify_ready, make_civ)


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=5000,
             territories=("France",))
    make_civ(client, 222, "Belgiumland", gold=3000,
             territories=("Belgium",))
    make_civ(client, 999, "Enemyland", gold=8000,
             territories=("Germany",))
    make_civ(client, 888, "Spainland", gold=3000,
             territories=("Spain",))
    make_civ(client, 777, "Traitorland", gold=1000,
             territories=("Netherlands",))
    for province, owner in [("France", "111"), ("Belgium", "222"),
                            ("Germany", "999"), ("Spain", "888"),
                            ("Netherlands", "777")]:
        client.seed("territories", province, {"owner_id": owner})
    iron = pacts.create_pact(db, "Iron Bloc", "111")
    pacts.add_member(db, iron, "222")
    pacts.add_member(db, iron, "777")
    enemy = pacts.create_pact(db, "Enemy Pact", "999")
    pacts.add_member(db, enemy, "888")
    # 777 is bilaterally allied to the enemy leader: pact war
    # still pulls them in — war with every enemy member.
    client.seed("alliances", "a1", {
        "name": "secret", "leader_id": "777",
        "members": ["777", "999"]})
    return client, db, FakeBot(db), iron, enemy


def _last(ctx):
    return ctx.sent[-1].get("content") or ""


def test_alliance_war_needs_justification_then_piles_in():
    client, db, bot, iron, enemy = _world()
    # No justification: same gate as .declare, exact next command.
    result = aw.declare_alliance_war(db, iron, enemy)
    assert result["status"] == "error"
    assert result["reason"] == "justification_none"
    assert not client.data.get("wars")

    justify_ready(client, 111, 999)
    result = aw.declare_alliance_war(db, iron, enemy)
    assert result["status"] == "ok" and not result["attached"]
    # EVERY member piled in, ally-of-enemy included.
    assert set(result["joined"]) == {"222", "777", "888"}
    assert result["skipped"] == []
    war_id = result["war"]["id"]
    sides = coal.war_sides(
        dict(result["war"], id=war_id), coal.active_coalitions(db))
    assert set(sides["111"]) == {"111", "222", "777"}
    assert set(sides["999"]) == {"999", "888"}
    # Justification consumed; war doc tagged; one alliance war only.
    from bot import war_goals as wg
    state, _e, _l = wg.justification_status(
        db.get_civilization("111"), "999")
    assert state == "expired"  # tombstoned, not still-ready
    stamp = client.data["wars"][war_id]["alliance_war"]
    assert stamp["attacker_pact"] == "Iron Bloc"
    assert stamp["defender_pact"] == "Enemy Pact"
    assert set(stamp["attacker_members"]) == {"111", "222", "777"}
    assert ["777", "888"] in stamp["member_pairs"]
    again = aw.declare_alliance_war(db, enemy, iron)
    assert again["reason"] == "already_alliance_war"
    # Shared score sums member points.
    client.data["wars"][war_id]["war_score"] = {
        "points": {"111": 80, "222": 20, "999": 10, "888": 5},
        "battles": 4}
    doc = aw.alliance_war_for_pact(db, iron["id"])
    assert aw.shared_score(db, doc)[:2] == (100, 15)
    terms = aw.peace_terms(db, doc, iron)
    assert terms["kind"] == "tribute" and terms["lead"] == 85
    assert 50 <= terms["amount"] <= 2000  # capped at 25% of 8000
    # Trailing side offering pays goodwill instead.
    terms = aw.peace_terms(db, doc, enemy)
    assert terms["kind"] == "offer" and terms["amount"] <= 500


def test_alliance_war_attaches_to_existing_leader_war():
    client, db, bot, iron, enemy = _world()
    client.seed("wars", "w9", {
        "attacker_id": "999", "defender_id": "111",
        "result": "ongoing", "war_type": "declared",
        "war_name": "The Old War"})
    result = aw.declare_alliance_war(db, iron, enemy)
    assert result["status"] == "ok" and result["attached"]
    # Sides follow the principal war, not who ran the command.
    assert result["alliance_war"]["attacker_pact_name"] == \
        "Enemy Pact"
    assert len(client.data["wars"]) == 1  # no second war created


def test_coalition_peace_tribute_and_lazy_end():
    client, db, bot, iron, enemy = _world()
    justify_ready(client, 111, 999)
    result = aw.declare_alliance_war(db, iron, enemy)
    war_id = result["war"]["id"]
    client.data["wars"][war_id]["war_score"] = {
        "points": {"111": 90, "999": 10}, "battles": 3}
    offer = aw.offer_alliance_peace(db, iron)
    assert offer["status"] == "ok"
    assert offer["terms"]["kind"] == "tribute"
    # Duplicate offer blocked by the peace-offer machinery.
    assert aw.offer_alliance_peace(db, iron)["reason"] == "duplicate"
    before = db.get_civilization("999")["resources"]["gold"]
    decided = aw.decide_alliance_peace(db, enemy, accept=True)
    assert decided["status"] == "accepted"
    amount = decided["amount"]
    assert amount > 0
    assert db.get_civilization("999")["resources"]["gold"] == \
        before - amount
    assert db.get_civilization("111")["resources"]["gold"] == \
        5000 + amount
    assert client.data["wars"][war_id]["result"] == "peace"
    assert aw.alliance_war_for_pact(db, iron["id"]) is None
    assert coal.active_coalitions(db) == []


def test_pact_war_peace_commands_and_fuzzy_names(monkeypatch):
    client, db, bot, iron, enemy = _world()
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        # Fuzzy info + status with no war.
        await cog.pact_cmd.callback(cog, ctx, "info", arg="iron")
        assert "Iron Bloc" in ctx.sent[-1]["embed"].title
        await cog.pact_cmd.callback(cog, ctx, "war")
        assert "at peace" in _last(ctx)
        # Declare without justification: exact next command.
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        assert ".justify Enemyland conquest" in _last(ctx)
        justify_ready(client, 111, 999)
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        assert "ALLIANCE WAR" in _last(ctx)
        assert "couldn't pile in" not in _last(ctx)
        await cog.pact_cmd.callback(cog, ctx, "war")
        assert "Shared score" in _last(ctx)
        # Non-leader cannot negotiate.
        ctx_b = FakeCtx(FakeUser(222, "bob"))
        await cog.pact_cmd.callback(cog, ctx_b, "peace")
        assert "Only the leader" in _last(ctx_b)
        # White peace (0-0), enemy leader accepts.
        await cog.pact_cmd.callback(cog, ctx, "peace")
        assert "white peace" in _last(ctx)
        ctx_e = FakeCtx(FakeUser(999, "eve"))
        await cog.pact_cmd.callback(cog, ctx_e, "peace",
                                    arg="accept")
        assert "Coalition peace" in _last(ctx_e)
        await cog.pact_cmd.callback(cog, ctx, "war")
        assert "at peace" in _last(ctx)
        # Unknown action lists help instead of silence.
        await cog.pact_cmd.callback(cog, ctx, "bogus")
        assert "Unknown pact action" in _last(ctx)

    asyncio.run(run())


def test_bot_leader_rolls_on_coalition_peace(monkeypatch):
    client, db, bot, iron, enemy = _world()
    # Make the enemy leader a bot country.
    client.data["civilizations"]["999"]["is_bot"] = True
    client.data["civilizations"]["999"]["bot_tier"] = "easy"
    justify_ready(client, 111, 999)
    aw.declare_alliance_war(db, iron, enemy)
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(cog, ctx, "peace")
        assert "accepted coalition peace" in _last(ctx)

    asyncio.run(run())
    assert aw.alliance_war_for_pact(db, iron["id"]) is None


def test_fuzzy_pact_lookup():
    client, db, bot, iron, enemy = _world()
    make_civ(client, 555, "Guardland", territories=("Italy",))
    pacts.create_pact(db, "Iron Guard", "555")
    found, _ = pacts.find_pact(db, "enemy")
    assert found["name"] == "Enemy Pact"
    found, candidates = pacts.find_pact(db, "iron")
    assert found is None  # ambiguous: Bloc vs Guard
    assert set(candidates) == {"Iron Bloc", "Iron Guard"}
    found, candidates = pacts.find_pact(db, "zzz")
    assert found is None and "Iron Bloc" in candidates


def _seed_history(client):
    client.seed("wars", "h1", {
        "attacker_id": "111", "defender_id": "999",
        "result": "peace", "declared_at": "2026-12-20T00:00:00",
        "war_name": "The First Test War",
        "war_score": {"points": {"111": 100, "999": 20},
                      "territories_taken": {"111": 3, "999": 1}}})
    client.seed("wars", "h2", {
        "attacker_id": "999", "defender_id": "111",
        "result": "annexation",
        "declared_at": "2026-12-25T00:00:00",
        "war_name": "The Revenge War",
        "war_score": {"points": {"999": 90, "111": 30},
                      "territories_taken": {"999": 4, "111": 0}}})
    client.seed("wars", "h3", {
        "attacker_id": "111", "defender_id": "888",
        "result": "peace", "declared_at": "2026-12-26T00:00:00",
        "war_score": {"points": {"111": 10, "888": 12}}})


def test_rivalry_record_and_revenge():
    client, db, bot, iron, enemy = _world()
    _seed_history(client)
    rec = rivalries.head_to_head(db, "111", "999")
    assert (rec["wars"], rec["wins"], rec["losses"]) == (2, 1, 1)
    assert rec["provinces_taken"] == 3
    assert rec["provinces_lost"] == 5
    assert rec["points_for"] == 130
    assert rec["last_result"] == "loss" and rec["revenge"]
    seconds, revenge = rivalries.justify_seconds(db, "111", "999")
    assert revenge and seconds == 30
    # Draw-ish peace vs Spainland: no grudge, normal tempo.
    rec = rivalries.head_to_head(db, "111", "888")
    assert rec["draws"] == 1 and not rec["revenge"]
    assert rivalries.justify_seconds(db, "111", "888") == (60, False)
    rows = rivalries.top_rivals(db, "111")
    assert rows[0][0] == "999" and rows[0][1]["wars"] == 2


def test_rivalry_and_rematch_commands():
    client, db, bot, iron, enemy = _world()
    _seed_history(client)
    cog = WarGoalsCog(bot)

    async def no_ping(*args, **kwargs):
        return None
    cog._ready_ping = no_ping

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.rivalry.callback(cog, ctx)
        assert "Enemyland" in _last(ctx)
        assert "revenge armed" in _last(ctx)
        await cog.rivalry.callback(cog, ctx, target="Enemyland")
        assert "1W-1L-0D" in _last(ctx)
        assert ".rematch Enemyland" in _last(ctx)
        await cog.rematch.callback(cog, ctx, target="Enemyland")
        assert "REMATCH" in _last(ctx)
        assert "30 seconds" in _last(ctx)
        # Second rematch while brewing: exact wait + next command.
        await cog.rematch.callback(cog, ctx, target="Enemyland")
        assert ".declare Enemyland" in _last(ctx)
        await cog.rivalry.callback(cog, ctx, target="Nowhereistan")
        assert "No nation" in _last(ctx)

    asyncio.run(run())
    just = db.get_civilization("111")["war_justifications"]["999"]
    from bot import war_goals as wg
    state, _entry, left = wg.justification_status(
        db.get_civilization("111"), "999")
    assert state == "pending" and left <= 30
    assert just["goal"] == "conquest"


def test_slash_groups_still_within_cap():
    from bot.slash_commands import SLASH_GROUPS
    for group, (_desc, names) in SLASH_GROUPS.items():
        assert len(names) <= 25, group
    assert "rivalry" in SLASH_GROUPS["settlement"][1]
    assert "rematch" in SLASH_GROUPS["settlement"][1]


def test_alliance_war_respects_truce_and_ally_guards():
    client, db, bot, iron, enemy = _world()
    justify_ready(client, 111, 999)
    # Bilateral alliance between leaders blocks declaration.
    client.seed("alliances", "a2", {
        "name": "secret2", "leader_id": "111",
        "members": ["111", "999"]})
    assert aw.declare_alliance_war(db, iron, enemy)["reason"] == \
        "allied"
    del client.data["alliances"]["a2"]
    # Active ceasefire blocks it too.
    from datetime import datetime, timedelta, timezone
    client.seed("ceasefires", "c1", {
        "civ_a": "111", "civ_b": "999",
        "expires_at": (datetime.now(timezone.utc)
                       + timedelta(hours=5)).isoformat()})
    assert aw.declare_alliance_war(db, iron, enemy)["reason"] == \
        "truce"
    assert not client.data.get("wars")


def _bot_led_world():
    client, db, bot, iron, enemy = _world()
    leader = client.data["civilizations"]["111"]
    leader["is_bot"] = True
    leader["bot_tier"] = "hard"
    leader["ideology"] = "monarchy"
    return client, db, bot, iron, enemy


def test_human_member_bot_leader_approves_reasonable_war():
    client, db, bot, iron, enemy = _bot_led_world()
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(222, "bob"))  # human member
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        text = _last(ctx)
        assert "approved" in text and "ALLIANCE WAR" in text
        assert "strength" in text  # numbers shown
    asyncio.run(run())
    assert client.data.get("wars")
    assert aw.alliance_war_for_pact(db, iron["id"])


def test_human_member_bot_leader_declines_suicidal_war():
    client, db, bot, iron, enemy = _bot_led_world()
    # Enemy pact becomes overwhelmingly stronger (>2.5x).
    client.data["civilizations"]["999"]["resources"]["gold"] = \
        500000
    verdict = aw.bot_leader_war_verdict(db, iron, enemy, "222")
    assert not verdict["approved"]
    assert verdict["reason"] == "suicidal"
    assert verdict["ratio"] > 2.5
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(222, "bob"))
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        text = _last(ctx)
        assert "declined" in text and "suicide" in text
        assert "strength" in text
        # Anti-spam: immediate second request is cooled down.
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        assert "wait" in _last(ctx)
    asyncio.run(run())
    assert not client.data.get("wars")


def test_human_led_pact_still_leader_only_and_nonmember():
    client, db, bot, iron, enemy = _world()
    make_civ(client, 555, "Outsiderland", territories=("Italy",))
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(222, "bob"))  # human-led pact
        await cog.pact_cmd.callback(cog, ctx, "war",
                                    arg="enemy")
        assert "Only the leader" in _last(ctx)
        ctx_o = FakeCtx(FakeUser(555, "outsider"))
        await cog.pact_cmd.callback(cog, ctx_o, "war",
                                    arg="enemy")
        assert "not in a pact" in _last(ctx_o)
    asyncio.run(run())
    assert not client.data.get("wars")


class _Rng:
    def __init__(self, value):
        self.value = value

    def random(self):
        return self.value


def _declined_world():
    """Bot-led pact on war cooldown (the NATO/British Empire
    case): verdict declines, cleaner sway is eligible."""
    from datetime import datetime, timedelta, timezone
    client, db, bot, iron, enemy = _bot_led_world()
    iron["last_alliance_war_at"] = (
        datetime.now(timezone.utc)
        - timedelta(hours=1)).isoformat()
    pacts._save(db, iron)
    return client, db, bot, iron, enemy


def test_cleaner_sway_success_bypasses_war_cooldown():
    client, db, bot, iron, enemy = _declined_world()
    verdict = aw.bot_leader_war_verdict(db, iron, enemy, "222")
    assert not verdict["approved"]
    assert verdict["reason"] == "war_cooldown"
    plan = aw.cleaner_sway_plan(db, iron, enemy, "222")
    assert plan["eligible"] and plan["reason"] == "war_cooldown"
    # Low risk: HARD leader, equal spies/tech -> 60% success.
    assert plan["chance"] == 0.60 and plan["caught_risk"] == 0.40
    result = aw.attempt_cleaner_sway(
        db, iron, enemy, "222", rng=_Rng(0.0))
    assert result["outcome"] == "declared"
    assert client.data.get("wars")
    assert aw.alliance_war_for_pact(db, iron["id"])
    # Immediate retry blocked only because the war is running.
    again = aw.cleaner_sway_plan(db, iron, enemy, "222")
    assert not again["eligible"]
    assert again["reason"] == "already_alliance_war"


def test_cleaner_sway_caught_penalties_and_suspicion():
    client, db, bot, iron, enemy = _declined_world()
    gold_before = db.get_civilization("222")["resources"]["gold"]
    result = aw.attempt_cleaner_sway(
        db, iron, enemy, "222", rng=_Rng(0.99))
    assert result["outcome"] == "caught"
    assert not client.data.get("wars")
    civ = db.get_civilization("222")
    assert civ["resources"]["gold"] == gold_before - 250
    assert civ["population"]["happiness"] == 80 - 8
    leader = db.get_civilization("111")
    assert leader["relations"]["222"] == -15
    saved = pacts.pact_for(db, "222")
    assert saved["cleaner_suspicion"] == 1
    # No attempt cooldown: immediate retry is allowed, but
    # suspicion lowers the odds (0.60 -> 0.53).
    plan = aw.cleaner_sway_plan(db, saved, enemy, "222")
    assert plan["eligible"] and plan["chance"] == 0.53
    # Spamming keeps stacking suspicion: caught again at once,
    # odds drop another 7 points.
    result = aw.attempt_cleaner_sway(
        db, saved, enemy, "222", rng=_Rng(0.99))
    assert result["outcome"] == "caught"
    assert result["suspicion"] == 2
    saved = pacts.pact_for(db, "222")
    plan = aw.cleaner_sway_plan(db, saved, enemy, "222")
    assert plan["eligible"] and plan["chance"] == 0.46


def test_cleaner_sway_blocked_human_led_suicidal_nonmember():
    # Human-led pact: no drink-swaying humans.
    client, db, bot, iron, enemy = _world()
    plan = aw.cleaner_sway_plan(db, iron, enemy, "222")
    assert not plan["eligible"]
    assert plan["reason"] == "not_bot_leader"
    # Suicidal cap still holds even for the cleaner.
    client, db, bot, iron, enemy = _declined_world()
    client.data["civilizations"]["999"]["resources"]["gold"] = \
        500000
    plan = aw.cleaner_sway_plan(db, iron, enemy, "222")
    assert not plan["eligible"] and plan["reason"] == "suicidal"
    # Non-member cannot sneak.
    make_civ(client, 555, "Outsiderland", territories=("Italy",))
    plan = aw.cleaner_sway_plan(db, iron, enemy, "555")
    assert plan["reason"] == "not_member"


def test_cleaner_sway_spies_and_tech_improve_odds():
    client, db, bot, iron, enemy = _declined_world()
    base = aw.cleaner_sway_plan(db, iron, enemy, "222")["chance"]
    client.data["civilizations"]["222"]["military"]["spies"] = 40
    client.data["civilizations"]["222"]["military"][
        "tech_level"] = 6
    boosted = aw.cleaner_sway_plan(db, iron, enemy, "222")
    assert boosted["chance"] > base
    assert boosted["chance"] <= aw.CLEANER_MAX_CHANCE
