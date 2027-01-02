"""Battle rebalance + bot buffs + AI agents every 2 min hunting
humans (2026-12-31).

Cause being fixed: pure rolls were already deterministic at
1.5x, but stacked modifiers (counter x terrain x trait x
capital x island x ideology x fatigue x morale, swing ~3.7x)
plus underdog +40%/spirit x1.5 flipped clearly stronger
armies; ground tech was ignored; tactic variance means were
off-centre (guerrilla won ~66% at equal strength)."""
import random
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from bot import ai_agents as aa
from bot import battle_tactics as bt
from bot import bot_countries as bc
from bot import tactics as tc
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import make_civ

DUBAI = ZoneInfo("Asia/Dubai")
ACTIVE = datetime(2026, 12, 28, 15, 0, tzinfo=DUBAI) \
    .astimezone(timezone.utc)


def _mc(ratio, tactic="frontal", trials=40000, seed=7):
    rng = random.Random(seed)
    wins = 0
    for _ in range(trials):
        ua = rng.uniform(*bt.TACTICS[tactic]["variance"])
        ud = rng.uniform(*bt.DEFENDER_ROLL) \
            * bt.underdog_mult(1.0 / ratio)
        wins += ratio * ua > ud
    return wins / trials


def test_stronger_usually_wins_equal_coinflip_upset_possible():
    # Exact probabilities (shared roll_probability).
    assert bt.roll_probability(2.0, 1.0) >= 0.90
    assert bt.roll_probability(1.5, 1.0) >= 0.90
    assert bt.roll_probability(1.25, 1.0) >= 0.90
    assert abs(bt.roll_probability(1.0, 1.0) - 0.5) < 0.01
    # Weaker attacker can still upset, esp. blitz (the gamble).
    assert bt.roll_probability(0.9, 1.0) > 0.10
    assert bt.roll_probability(0.75, 1.0, tactic="blitz") > 0.03
    # Monte Carlo agrees: 2x wins >=90%, equal ~50%.
    assert _mc(2.0) >= 0.90
    assert 0.47 < _mc(1.0) < 0.53
    assert _mc(0.75, tactic="blitz") > 0
    # Tactic means centred: guerrilla no longer wins 2/3 at
    # equal strength; blitz keeps a small gamble premium.
    assert bt.roll_probability(1.0, 1.0, tactic="guerrilla") < 0.56
    assert bt.roll_probability(1.0, 1.0, tactic="siege") < 0.53


def test_underdog_and_ideology_capped_no_spirit():
    assert bt.underdog_mult(0.5) == 1.0
    assert bt.underdog_mult(0.25) == 1.05
    assert bt.underdog_mult(0.0) == 1.10  # max +10%, no x1.5 proc
    atk, dfn = bt.ideology_roll_mults(
        {"ideology": "destruction"}, {"ideology": "pacifist"})
    assert (atk, dfn) == (1.08, 0.95 * 0.92)
    atk, dfn = bt.ideology_roll_mults(
        {"ideology": "fascism"}, {"ideology": "fascism"})
    assert (atk, dfn) == (1.05, 1.05)


def test_stacked_modifiers_capped():
    # Worst stack: blitz into guerrilla stance in mountains vs
    # a HARD bot capital with a trait — capped, cannot flip 2x
    # on modifiers alone.
    defender = {"name": "Napoleonic France", "is_bot": True,
                "bot_tier": "hard", "ideology": "fascism",
                "owned_territories": ["Switzerland"],
                "capital_province": "Switzerland"}
    atk, dfn, lines = bt.battle_modifiers(
        {"name": "X"}, defender, "blitz", "guerrilla",
        province="Switzerland", strength_ratio=2.0)
    assert atk >= bt.ATK_MULT_CAP[0]
    assert dfn <= bt.DEF_MULT_CAP[1]
    assert dfn / atk <= 1.71
    assert any("Bot home defence" in line for line in lines)
    # 2x raw strength still favoured even in that worst stack.
    assert bt.roll_probability(2.0 * atk, dfn,
                               tactic="blitz") > 0.5


def test_bot_home_defence_by_tier():
    for tier, mult in (("easy", 1.12), ("medium", 1.25),
                       ("hard", 1.42)):
        _a, dfn, _l = bt.battle_modifiers(
            {}, {"is_bot": True, "bot_tier": tier},
            "frontal", "frontal")
        assert dfn == mult
    _a, dfn, _l = bt.battle_modifiers({}, {}, "frontal", "frontal")
    assert dfn == 1.0  # humans get no bot defence
    # Bot attacker edge by tier, humans none.
    for tier, mult in (("easy", 1.03), ("medium", 1.08),
                       ("hard", 1.15)):
        atk, _d, _l = bt.battle_modifiers(
            {"is_bot": True, "bot_tier": tier}, {},
            "frontal", "frontal")
        assert atk == mult


def test_ground_tech_matters_everywhere():
    assert bt.ground_tech_mult(1) == 1.0
    assert bt.ground_tech_mult(6) == 1.75
    assert abs(bt.ground_tech_mult(99) - 2.35) < 1e-9
    low = tc.domain_strengths(
        {"military": {"soldiers": 1000, "spies": 0},
         "territory": {"land_size": 0}}, {}, {},
        {"ground_tech": 1}, {"level": 0})
    high = tc.domain_strengths(
        {"military": {"soldiers": 1000, "spies": 0},
         "territory": {"land_size": 0}}, {}, {},
        {"ground_tech": 6}, {"level": 0})
    assert high["ground"] == low["ground"] * 1.75


def test_tactics_and_bots_odds_mirror_resolution():
    # Level 4 multiplier is exactly 1.0: equal = coin flip,
    # 2x >= 90% — identical in tactics sim and .bots odds.
    assert abs(tc.win_probability(1000, 1000, 4) - 0.5) < 0.01
    assert tc.win_probability(2000, 1000, 4) >= 0.90
    assert abs(tc.win_probability(1250, 1000, 4)
               - bc._win_probability(1250, 1000)) < 1e-9
    # plan_offense prices in bot home defence: same army is
    # harder to shift as a HARD bot than as a human.
    def plan(defender):
        return tc.plan_offense(
            {"name": "A", "ideology": "democracy",
             "military": {"soldiers": 1000, "spies": 0},
             "resources": {"gold": 5000},
             "territory": {"land_size": 10000}},
            defender,
            atk_tech={"ground_tech": 3, "naval_tech": 1,
                      "air_tech": 1},
            def_tech={"ground_tech": 3, "naval_tech": 1,
                      "air_tech": 1},
            attacker_provinces=["Spain"],
            defender_provinces=["France"], level=5)
    human = {"name": "H", "ideology": "democracy",
             "military": {"soldiers": 1000, "spies": 0},
             "resources": {"gold": 5000},
             "territory": {"land_size": 10000}}
    bot = {**human, "name": "B", "is_bot": True,
           "bot_tier": "hard"}
    assert plan(bot)["win_probability"] \
        < plan(human)["win_probability"]


def test_agent_interval_default_2_env_override(monkeypatch):
    monkeypatch.delenv("AI_AGENTS_INTERVAL_MINUTES",
                       raising=False)
    assert aa.interval_minutes() == 2
    assert aa.DEFAULT_INTERVAL_MINUTES == 2
    monkeypatch.setenv("AI_AGENTS_INTERVAL_MINUTES", "7")
    assert aa.interval_minutes() == 7
    monkeypatch.setenv("AI_AGENTS_INTERVAL_MINUTES", "banana")
    assert aa.interval_minutes() == 2
    monkeypatch.delenv("AI_AGENTS_INTERVAL_MINUTES",
                       raising=False)
    # Next tick aligns to a 2-minute boundary while awake.
    at = datetime(2026, 12, 28, 15, 1, tzinfo=DUBAI)
    assert aa.next_tick_at(at).astimezone(DUBAI) == \
        datetime(2026, 12, 28, 15, 2, tzinfo=DUBAI)
    # Recruit caps scale with interval (hourly rate unchanged).
    assert aa._recruit_gold_cap(False) == 360
    assert aa._recruit_gold_cap(True) == 3200


def _human_world(last_active=None, truces=None):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, "bot:alpha", "Alpha Empire", gold=30000,
             soldiers=4000, territories=("France", "Germany"))
    alpha = client.data["civilizations"]["bot:alpha"]
    alpha["is_bot"] = True
    alpha["bot_tier"] = "hard"
    alpha["military"]["tech_level"] = 6
    make_civ(client, 111, "Playerland", gold=5000,
             soldiers=1000, territories=("Belgium", "Netherlands"))
    human = client.data["civilizations"]["111"]
    human["last_active"] = (last_active or ACTIVE).isoformat()
    if truces:
        human["truces"] = truces
    civs = db.get_all_civilizations()
    ctx = aa._context(db, civs)
    agent = {"persona": "aggressive", "nation_id": "bot:alpha"}
    civ = ctx["by_id"]["bot:alpha"]
    return client, db, agent, civ, ctx


def test_agent_chooses_human_attack_justify_then_declare():
    client, db, agent, civ, ctx = _human_world()
    threat = aa.threat_assessment(agent, civ, ctx)
    candidates, _opp = aa.candidate_actions(
        agent, civ, ctx, threat, {}, ACTIVE)
    assert candidates[0]["action"] == "human_justify"
    assert "HUMAN" in candidates[0]["why"]
    thinking = aa.build_thinking(agent, civ, ctx, {}, ACTIVE)
    assert thinking["human_opportunity"]["target_id"] == "111"
    result = aa._try_human_war(
        db, agent, civ, ctx, thinking, {}, ACTIVE)
    assert result["kind"] == "human_justify"
    assert not client.data.get("wars")  # justify first
    # Justification ready (brewed) -> declare is top candidate.
    doc = client.data["civilizations"]["bot:alpha"]
    doc["war_justifications"]["111"] = {
        "goal": "conquest",
        "created_at": (ACTIVE - timedelta(minutes=2)).isoformat(),
        "ready_at": (ACTIVE - timedelta(minutes=1)).isoformat(),
        "expires_at": (ACTIVE + timedelta(minutes=29)).isoformat()}
    civs = db.get_all_civilizations()
    ctx = aa._context(db, civs)
    civ = ctx["by_id"]["bot:alpha"]
    threat = aa.threat_assessment(agent, civ, ctx)
    candidates, _opp = aa.candidate_actions(
        agent, civ, ctx, threat, {}, ACTIVE)
    assert candidates[0]["action"] == "human_war"
    meta = {}
    thinking = aa.build_thinking(agent, civ, ctx, meta, ACTIVE)
    result = aa._try_human_war(
        db, agent, civ, ctx, thinking, meta, ACTIVE)
    assert result["kind"] == "human_war"
    assert "<@111>" in result["text"]
    wars = list(client.data["wars"].values())
    assert len(wars) == 1
    assert wars[0]["attacker_id"] == "bot:alpha"
    assert wars[0]["defender_id"] == "111"
    assert wars[0]["result"] == "ongoing"
    assert meta["human_war_cooldowns"]["bot:alpha"]


def test_agent_respects_offline_shield_and_truce():
    # Multi-province offline human: still targetable, but
    # the offline defence mult inflates their effective
    # strength in the agent's ratio (harder, not immune).
    _c, _db, agent, civ, ctx = _human_world(
        last_active=ACTIVE - timedelta(hours=7))
    opp = aa._human_war_opportunity(agent, civ, ctx, {}, ACTIVE)
    assert opp is not None and opp["ratio"] > 0.25
    # One-province human: last territory is bot-proof, so
    # agents never start a conquest war on them.
    _c, _db, agent, civ, ctx = _human_world()
    ctx["by_id"]["111"]["owned_territories"] = ["Belgium"]
    assert aa._human_war_opportunity(
        agent, civ, ctx, {}, ACTIVE) is None
    # Live truce: blocked even though online and weaker.
    _c, _db, agent, civ, ctx = _human_world(truces={
        "bot:alpha": (ACTIVE + timedelta(hours=2)).isoformat()})
    assert aa._human_war_opportunity(
        agent, civ, ctx, {}, ACTIVE) is None
    # Ally: blocked.
    _c, _db, agent, civ, ctx = _human_world()
    ctx["ally_map"]["bot:alpha"] = {"111"}
    assert aa._human_war_opportunity(
        agent, civ, ctx, {}, ACTIVE) is None
