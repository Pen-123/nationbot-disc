"""AI agents: top-3 selection, personas, succession, GST schedule,
one action per agent per tick, sleep = no action/no LLM, bot
alliance-war gate, published thinking/plans/goals, .aiagents."""
import asyncio
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from bot import ai_agents as aa
from bot import pacts
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, \
    justify_ready, make_civ

DUBAI = ZoneInfo("Asia/Dubai")
# 2026-12-28 15:00 GST = active.
ACTIVE = datetime(2026, 12, 28, 15, 0, tzinfo=DUBAI) \
    .astimezone(timezone.utc)
SLEEPING = datetime(2026, 12, 28, 3, 0, tzinfo=DUBAI) \
    .astimezone(timezone.utc)


def _bot(client, uid, name, *, gold=5000, soldiers=500,
         citizens=2000, territories=("France",), happiness=75,
         tech=3, **extra):
    make_civ(client, uid, name, gold=gold, soldiers=soldiers,
             citizens=citizens, territories=territories, **extra)
    doc = client.data["civilizations"][str(uid)]
    doc["is_bot"] = True
    doc["bot_tier"] = "hard"
    doc["population"]["happiness"] = happiness
    doc["military"]["tech_level"] = tech
    doc["military"]["spies"] = 5
    return doc


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    # Military-heavy, rich, and diplomatic bots + a weak fourth.
    _bot(client, "bot:alpha", "Alpha Empire", gold=3000,
         soldiers=4000, citizens=2000,
         territories=("France", "Germany", "Spain", "Italy",
                      "Poland"))
    _bot(client, "bot:beta", "Beta Republic", gold=60000,
         soldiers=800, citizens=8000,
         territories=("Egypt", "Libya", "Sudan", "Algeria"))
    _bot(client, "bot:gamma", "Gamma Union", gold=8000,
         soldiers=900, citizens=6000, happiness=100,
         territories=("Turkey", "Iraq", "Syria"))
    _bot(client, "bot:delta", "Delta Minor", gold=500,
         soldiers=50, citizens=500, territories=("Cyprus",))
    make_civ(client, 111, "Playerland", gold=5000,
             territories=("Belgium",))
    return client, db


def test_schedule_boundaries_gst():
    def at(hour, minute):
        return datetime(2026, 12, 28, hour, minute, tzinfo=DUBAI)
    # Active 13:00-01:00 GST (crosses midnight), sleep 01:00-13:00.
    assert not aa.is_active(at(12, 59))
    assert aa.is_active(at(13, 0))
    assert aa.is_active(at(23, 59))
    assert aa.is_active(at(0, 0))
    assert aa.is_active(at(0, 59))
    assert not aa.is_active(at(1, 0))
    assert not aa.is_active(at(6, 30))
    assert aa.next_active_at(at(1, 0)).astimezone(DUBAI) == at(13, 0)
    # Next tick rolls over midnight, then to wake-up at close.
    assert aa.interval_minutes() == 2  # default (env override)
    assert aa.next_tick_at(at(23, 59), interval=10) \
        .astimezone(DUBAI) == datetime(2026, 12, 29, 0, 0,
                                       tzinfo=DUBAI)
    assert aa.next_tick_at(at(0, 59), interval=10) \
        .astimezone(DUBAI) == at(13, 0)
    assert aa.next_tick_at(at(12, 59), interval=10) \
        .astimezone(DUBAI) == at(13, 0)
    status = aa.schedule_status(at(0, 59))
    assert status["active"] and "13:00–01:00 GST" in status["window"]
    assert "01:00–13:00 GST" in status["window"]


def test_selection_top3_and_personas():
    client, db = _world()
    civs = db.get_all_civilizations()
    top = aa.top_bot_countries(civs)
    assert [c["name"] for c in top] == [
        "Alpha Empire", "Beta Republic", "Gamma Union"]
    agents, events = aa.ensure_agents(db, civs=civs, now=ACTIVE)
    assert len(agents) == 3 and len(events) == 3
    by_name = {a["nation_name"]: a for a in agents}
    assert by_name["Alpha Empire"]["persona"] == "aggressive"
    assert by_name["Beta Republic"]["persona"] == "economic"
    assert by_name["Gamma Union"]["persona"] == "diplomatic"
    # Persisted in ai_agents with the required fields.
    stored = client.data["ai_agents"]
    assert len([k for k in stored if k != "_meta"]) == 3
    agent = by_name["Alpha Empire"]
    for field in ("nation_id", "nation_name", "persona", "since",
                  "actions_count", "last_action", "status"):
        assert field in agent
    assert agent["status"] == "active"


def test_persona_assignment_from_data():
    client, db = _world()
    civs = {c["name"]: c for c in db.get_all_civilizations()}
    assert aa.best_persona(civs["Alpha Empire"]) == "aggressive"
    assert aa.best_persona(civs["Beta Republic"]) == "economic"
    assert aa.best_persona(civs["Gamma Union"],
                           ally_count=6) == "diplomatic"


def test_replacement_on_death():
    client, db = _world()
    agents, _ = aa.ensure_agents(db, now=ACTIVE)
    assert {a["nation_name"] for a in agents} == {
        "Alpha Empire", "Beta Republic", "Gamma Union"}
    # Alpha is annexed/wiped: no provinces left.
    client.data["civilizations"]["bot:alpha"][
        "owned_territories"] = []
    agents, events = aa.ensure_agents(db, now=ACTIVE)
    names = {a["nation_name"] for a in agents}
    assert names == {"Beta Republic", "Gamma Union", "Delta Minor"}
    kinds = [e["kind"] for e in events]
    assert "retire" in kinds and "succession" in kinds
    assert any("Succession" in e["text"] for e in events)
    retired = [a for a in aa.load_agents(db)
               if a["status"] == "retired"]
    assert retired and retired[0]["nation_name"] == "Alpha Empire"
    # Successor inherits the vacant aggressive seat.
    delta = next(a for a in agents
                 if a["nation_name"] == "Delta Minor")
    assert delta["persona"] == "aggressive"


def test_sleep_no_action_no_llm_transition_once(monkeypatch):
    client, db = _world()
    aa.ensure_agents(db, now=ACTIVE)
    meta = aa.load_meta(db)
    meta["awake"] = True
    aa.save_meta(db, meta)
    calls = []
    monkeypatch.setenv("AI_AGENTS_LLM", "1")
    result = aa.tick(db, now=SLEEPING,
                     llm_fn=lambda p: calls.append(p) or "x")
    assert result["status"] == "sleeping"
    assert result["actions"] == [] and calls == []
    log = aa.load_log(db)
    assert [e["kind"] for e in log] == ["sleep"]
    # Second sleeping tick: no repeat log, still no LLM.
    aa.tick(db, now=SLEEPING + timedelta(minutes=10),
            llm_fn=lambda p: calls.append(p) or "x")
    assert len(aa.load_log(db)) == 1 and calls == []
    for agent in aa.load_agents(db):
        if agent["status"] == "active":
            assert agent["actions_count"] == 0


def test_active_tick_one_action_each_and_thinking(monkeypatch):
    client, db = _world()
    monkeypatch.delenv("AI_AGENTS_LLM", raising=False)
    calls = []
    result = aa.tick(db, now=ACTIVE,
                     llm_fn=lambda p: calls.append(p) or "x")
    assert result["status"] == "active"
    assert calls == []  # LLM default OFF: zero tokens
    assert len(result["actions"]) == 3
    assert len({a["nation_id"] for a in result["actions"]}) == 3
    for action in result["actions"]:
        assert action["goal"] in aa.GOALS
        assert 0 <= action["goal_progress"] <= 100
        assert action["threat"]["strongest_rival"]
        assert 1 <= len(action["plan_steps"]) <= 3
        for step in action["plan_steps"]:
            assert {"action", "payoff", "risk", "score"} <= set(step)
        assert action["chosen_why"]
        assert action["next_moves"]
        assert action["rationale"]
    # Thinking persisted on the agent docs + capped log.
    for agent in aa.load_agents(db):
        if agent["status"] != "active":
            continue
        assert agent["actions_count"] == 1
        assert agent["goal"] in aa.GOALS
        assert agent["plan_steps"] and agent["threat"]
        assert agent["chosen_action"] and agent["next_moves"]
    log = [e for e in aa.load_log(db) if e.get("nation_id")]
    assert len(log) == 3
    # Second tick: exactly one more action per agent.
    aa.tick(db, now=ACTIVE + timedelta(minutes=10))
    counts = [a["actions_count"] for a in aa.load_agents(db)
              if a["status"] == "active"]
    assert counts == [2, 2, 2]


def test_llm_only_rephrases_when_enabled(monkeypatch):
    _client, db = _world()
    monkeypatch.setenv("AI_AGENTS_LLM", "1")
    seen = []

    def fake_llm(prompt):
        seen.append(prompt)
        return "The council plots in dramatic silence."
    result = aa.tick(db, now=ACTIVE, llm_fn=fake_llm)
    assert len(seen) == 3
    assert all("chain-of-thought" in p for p in seen)
    assert all(a["rationale"]
               == "The council plots in dramatic silence."
               for a in result["actions"])


def test_log_capped():
    _client, db = _world()
    aa.append_log(db, [{"kind": "x", "text": str(i)}
                       for i in range(aa.LOG_CAP + 25)])
    assert len(aa.load_log(db)) == aa.LOG_CAP


def test_alliance_war_gate():
    now = ACTIVE
    # Suicidal ratio blocked…
    gate = aa.evaluate_alliance_war_gate(
        attacker_power=100, defender_power=300,
        persona="economic", justification_state="ready", now=now)
    assert not gate["ok"] and gate["reason"] == "too_strong"
    # …unless aggressive with a grievance.
    gate = aa.evaluate_alliance_war_gate(
        attacker_power=100, defender_power=300,
        persona="aggressive", grievance=True,
        justification_state="ready", now=now)
    assert gate["ok"] and gate["action"] == "declare"
    # Justification rule respected: justify first, wait while
    # pending, declare only when ready.
    for state, action in (("none", "justify"),
                          ("expired", "justify"),
                          ("pending", "wait"),
                          ("ready", "declare")):
        gate = aa.evaluate_alliance_war_gate(
            attacker_power=200, defender_power=150,
            persona="aggressive", justification_state=state,
            now=now)
        assert gate["action"] == action, state
    # Cooldown blocks spam.
    gate = aa.evaluate_alliance_war_gate(
        attacker_power=200, defender_power=150,
        persona="aggressive", justification_state="ready",
        cooldown_until=(now + timedelta(hours=5)).isoformat(),
        now=now)
    assert not gate["ok"] and gate["reason"] == "cooldown"
    gate = aa.evaluate_alliance_war_gate(
        attacker_power=200, defender_power=150,
        persona="aggressive", justification_state="ready",
        cooldown_until=(now - timedelta(hours=5)).isoformat(),
        now=now)
    assert gate["ok"]


def _pact_world(justify=False):
    client, db = _world()
    iron = pacts.create_pact(db, "Iron Bloc", "bot:alpha")
    pacts.add_member(db, iron, "111")  # human member: call to arms
    enemy = pacts.create_pact(db, "Weak Pact", "bot:delta")
    pacts.add_member(db, enemy, "bot:gamma")
    if justify:
        # Seed relative to ACTIVE (the tick's clock), not real now:
        # justify_ready uses wall-clock, which is after ACTIVE.
        doc = client.data["civilizations"]["bot:alpha"]
        doc.setdefault("war_justifications", {})["bot:delta"] = {
            "goal": "conquest",
            "created_at": (ACTIVE - timedelta(minutes=2)).isoformat(),
            "ready_at": (ACTIVE - timedelta(minutes=1)).isoformat(),
            # Wide expiry: declare_alliance_war checks wall-clock.
            "expires_at": (ACTIVE + timedelta(days=3650)).isoformat()}
    agents, _ = aa.ensure_agents(db, now=ACTIVE)
    agent = next(a for a in agents
                 if a["nation_id"] == "bot:alpha")
    civs = db.get_all_civilizations()
    ctx = aa._context(db, civs)
    civ = ctx["by_id"]["bot:alpha"]
    meta = aa.load_meta(db)
    thinking = aa.build_thinking(agent, civ, ctx, meta, ACTIVE)
    return client, db, agent, civ, ctx, thinking, meta


def test_bot_justifies_before_alliance_war():
    client, db, agent, civ, ctx, thinking, meta = _pact_world()
    assert thinking["opportunity"]["action"] == "justify"
    result = aa._try_alliance_war(
        db, agent, civ, ctx, thinking, meta, ACTIVE)
    assert result["kind"] == "justify"
    assert not client.data.get("wars")  # no instant declare
    stored = db.get_civilization("bot:alpha")
    assert "bot:delta" in stored["war_justifications"]


def test_bot_declares_alliance_war_and_calls_humans():
    client, db, agent, civ, ctx, thinking, meta = _pact_world(
        justify=True)
    assert thinking["opportunity"]["action"] == "declare"
    result = aa._try_alliance_war(
        db, agent, civ, ctx, thinking, meta, ACTIVE)
    assert result["kind"] == "alliance_war"
    assert "THE GREAT IRON BLOC-WEAK PACT WAR NEEDS YOU" \
        in result["text"]
    assert "<@111>" in result["text"]
    assert client.data.get("alliance_wars")
    call = result["call_to_arms"]
    assert call["targets"] and call["targets"][0]["uid"] == "111"
    # Cooldown stamped on the attacking pact.
    assert meta["war_cooldowns"]


def test_aiagents_command_embed_and_menu():
    _client, db = _world()
    aa.tick(db, now=ACTIVE)
    from bot.commands.ai_agents_cog import AIAgentsCog, \
        agent_embed, overview_embed
    bot = FakeBot(db)
    cog = AIAgentsCog(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111))
        await cog.aiagents.callback(cog, ctx)
        assert ctx.sent
        embed = ctx.sent[-1]["embed"]
        assert "AI Council" in embed.title
        assert ctx.sent[-1].get("view") is not None
    asyncio.run(run())
    status = aa.get_status(db, now=ACTIVE)
    assert len(status["agents"]) == 3
    assert status["schedule"]["active"]
    assert status["next_tick_at"]
    agent = status["agents"][0]
    assert agent["power"] > 10000  # big x35 scale
    detail = agent_embed(agent, status["log"])
    field_names = [f.name for f in detail.fields]
    assert any("Goal" in n for n in field_names)
    assert any("Threat" in n for n in field_names)
    assert any("Optimal plan" in n for n in field_names)
    assert any("Next intended" in n for n in field_names)
    assert overview_embed(status).fields


def test_get_status_steady_state_trip_count():
    # Live .aiagents was 7 db_trips / 1161ms: civs + ally scans
    # (alliances + pacts) + agents + meta + log + framework.
    # Steady state (3 agents already appointed) must not pay the
    # ally scans or a separate meta read.
    client, db = _world()
    aa.ensure_agents(db, now=ACTIVE)
    aa.invalidate_status_cache()
    client.reads = client.doc_reads = 0
    status = aa.get_status(db, now=ACTIVE)
    assert len(status["agents"]) == 3
    # Streams: civilizations + ai_agents (agents+meta together).
    # Doc reads: the log doc only.
    assert client.reads == 2, client.reads
    assert client.doc_reads == 1, client.doc_reads
    # Repeat open inside the TTL: zero trips, same agents.
    client.reads = client.doc_reads = 0
    again = aa.get_status(db, now=ACTIVE)
    assert [a["nation_name"] for a in again["agents"]] == \
        [a["nation_name"] for a in status["agents"]]
    assert client.reads == 0 and client.doc_reads == 0
    # force=True (menu Refresh) bypasses the cache.
    aa.get_status(db, now=ACTIVE, force=True)
    assert client.reads == 2 and client.doc_reads == 1
    # A tick invalidates, so new thinking is never stale-cached.
    aa.tick(db, now=ACTIVE)
    client.reads = client.doc_reads = 0
    aa.get_status(db, now=ACTIVE)
    assert client.reads > 0


def test_load_agents_with_meta_one_stream():
    client, db = _world()
    aa.ensure_agents(db, now=ACTIVE)
    aa.save_meta(db, {"awake": True, "pending_announcements": []})
    client.reads = client.doc_reads = 0
    agents, meta = aa.load_agents_with_meta(db)
    assert len(agents) == 3 and meta["awake"] is True
    assert client.reads == 1 and client.doc_reads == 0
