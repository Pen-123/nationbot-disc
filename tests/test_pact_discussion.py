"""Pact discussion + AI leader memory (.pact discuss/talk, /app)."""
import asyncio
import os
import random
from datetime import datetime, timedelta, timezone

import discord
from discord.ext import commands

from bot import alliance_wars as aw
from bot import pact_discussion as pd
from bot import pacts
from bot.commands.diplomacy import DiplomacyCommands
from bot.database import Database
from bot.pact_discussion_ui import (counter_embed, discussion_embed,
                                    leader_content, menu_content,
                                    menu_embed, preview_embed)
from bot.slash_commands import organize_app_commands
from conftest import FakeFirestoreClient
from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                    FakeUser, make_civ)


def _world(leader_bot=True, ideology="democracy",
           leader_gold=20000, member_soldiers=1500,
           enemy_soldiers=400):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    leader_id = "bot:leaderland" if leader_bot else "222"
    make_civ(client, leader_id, "Leaderland", gold=leader_gold,
             soldiers=2500, territories=("France", "Belgium"),
             is_bot=leader_bot, bot_tier="medium",
             ideology=ideology)
    make_civ(client, 111, "Memberland", gold=6000,
             soldiers=member_soldiers, territories=("Germany",))
    make_civ(client, 999, "Enemyland", gold=6000,
             soldiers=enemy_soldiers, territories=("Spain",))
    make_civ(client, 888, "Enemy2", gold=6000,
             soldiers=enemy_soldiers, territories=("Italy",))
    pact = pacts.create_pact(db, "Iron Bloc", leader_id)
    pacts.add_member(db, pact, "111")
    enemy = pacts.create_pact(db, "Enemy Pact", "999")
    pacts.add_member(db, enemy, "888")
    return client, db, FakeBot(db), pact, enemy, leader_id


def _seed_relationship(db, pact, points):
    memory = pd.load_memory(db, pact, "111")
    memory["relationship"] = points
    pd.save_memory(db, memory)
    return memory


def test_discussion_open_menu_author_only_and_timeout():
    _c, db, bot, pact, _e, _leader = _world()
    ctx_data = pd.open_discussion(db, "111")
    assert ctx_data["error"] is None
    assert ctx_data["pact"]["name"] == "Iron Bloc"
    assert ctx_data["rivals"][0]["name"] == "Enemy Pact"
    assert ctx_data["memory"]["personality"]["ideology"] == \
        "democracy"
    # Leader opening discussion sees pending list, not a menu.
    leader_ctx = pd.open_discussion(db, ctx_data["leader"]["user_id"])
    assert leader_ctx["error"] == "is_leader"

    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(cog, ctx, "discuss")
        sent = ctx.sent[-1]
        assert "Discuss with your pact leader" in sent["embed"].title
        view = sent["view"]
        labels = [c.label for c in view.children
                  if isinstance(c, discord.ui.Button)]
        for label in ("⚔️ War", "🕊️ Peace", "💰 Aid",
                      "🧭 Counterattack", "🔁 Trade", "💬 Message"):
            assert label in labels
        # Author-only: another user is denied.
        intruder = FakeInteraction(FakeUser(333, "mallory"))
        assert await view.interaction_check(intruder) is False
        assert intruder.response.messages
        # Timeout disables every control.
        view.message = sent["message"]
        await view.on_timeout()
        assert all(c.disabled for c in view.children)
        # talk alias + text message form.
        await cog.pact_cmd.callback(
            cog, ctx, "talk", arg="message thank you, loyal friend")
        assert "noted" in ctx.sent[-1]["embed"].description

    asyncio.run(run())


def test_bot_leader_deterministic_replies_per_topic():
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 40)
    cases = [
        ("war", {"target": "Enemy Pact"}),
        ("aid", {"gold": 500}),
        ("trade", {}),
        ("counterattack", {"target": "Enemy Pact"}),
        ("message", {"message": "thank you friend"}),
    ]
    for topic, kwargs in cases:
        discussion = pd.create_proposal(db, "111", topic, **kwargs)
        assert discussion["status"] in (
            "accepted_pending_confirm", "counter_proposed",
            "replied"), (topic, discussion)
        assert discussion["reply"]
        assert discussion["factors"]
        # Persisted log + memory.
        stored = pd.get_discussion(db, discussion["id"])
        assert stored["log"] and stored["topic"] == topic
    # Peace with no alliance war is a deterministic decline.
    peace = pd.create_proposal(db, "111", "peace")
    assert peace["status"] == "declined"
    assert peace["proposal"]["block_reason"] == "no_alliance_war"
    # Same inputs, fresh world: same judgement (deterministic).
    _c2, db2, _b2, pact2, _e2, _l2 = _world()
    _seed_relationship(db2, pact2, 40)
    again = pd.create_proposal(db2, "111", "aid", gold=500)
    _c3, db3, _b3, pact3, _e3, _l3 = _world()
    _seed_relationship(db3, pact3, 40)
    first = pd.create_proposal(db3, "111", "aid", gold=500)
    assert again["score"] == first["score"]
    assert again["status"] == first["status"]


def test_proposal_accept_decline_effects():
    client, db, _bot, pact, enemy, leader_id = _world()
    _seed_relationship(db, pact, 60)
    # Aid accept -> confirm executes the real transfer.
    before_member = db.get_civilization("111")["resources"]["gold"]
    before_leader = db.get_civilization(leader_id)["resources"]["gold"]
    discussion = pd.create_proposal(db, "111", "aid", gold=500)
    assert discussion["status"] == "accepted_pending_confirm"
    result = pd.confirm_execution(db, discussion["id"], "111")
    assert result["status"] == "executed"
    assert db.get_civilization("111")["resources"]["gold"] == \
        before_member + 500
    assert db.get_civilization(leader_id)["resources"]["gold"] == \
        before_leader - 500
    # Trade accept -> transactional swap moves both resources.
    discussion = pd.create_proposal(db, "111", "trade")
    assert discussion["status"] in ("accepted_pending_confirm",
                                    "counter_proposed")
    terms = discussion["proposal"]["terms"]
    result = pd.confirm_execution(db, discussion["id"], "111")
    assert result["status"] == "executed"
    assert not client.data.get("trade_proposals")
    assert terms["offer_amount"] > 0
    # War accept -> alliance war declared through bot leader path.
    discussion = pd.create_proposal(
        db, "111", "war", target="Enemy Pact")
    assert discussion["status"] == "accepted_pending_confirm"
    result = pd.confirm_execution(db, discussion["id"], "111")
    assert result["status"] == "executed"
    assert aw.alliance_war_for_pact(db, pact["id"]) is not None
    # Peace accept -> coalition peace offered to enemy leader.
    discussion = pd.create_proposal(db, "111", "peace")
    assert discussion["status"] in ("accepted_pending_confirm",
                                    "counter_proposed")
    result = pd.confirm_execution(
        db, discussion["id"], "111", rng=random.Random(1))
    assert any(s["action"] == "peace" and s["ok"]
               for s in result["steps"])
    # Decline path: huge aid ask from a broke, hostile-memory
    # leader is refused and relationship drops.
    _c2, db2, _b2, pact2, _e2, _l2 = _world(
        ideology="fascism", leader_gold=1000)
    _seed_relationship(db2, pact2, -80)
    refused = pd.create_proposal(db2, "111", "aid", gold=20000)
    assert refused["status"] == "declined"
    memory = pd.load_memory(db2, pact2, "111")
    assert memory["relationship"] < -80
    assert memory["counters"]["declined"] == 1


def test_counterattack_plan_odds_from_real_sim_and_accept():
    _c, db, _bot, pact, enemy, leader_id = _world()
    _seed_relationship(db, pact, 50)
    # Real alliance war first so the counterattack is live.
    declared = aw.bot_declare_alliance_war(db, pact, enemy)
    assert declared["status"] == "ok"
    discussion = pd.create_proposal(
        db, "111", "counterattack", target="Enemy Pact", intensity=5)
    assert discussion["status"] in ("accepted_pending_confirm",
                                    "counter_proposed")
    plan = discussion["plan"]
    assert plan["at_war"] is True
    assert len(plan["assignments"]) == 2
    requester = next(a for a in plan["assignments"]
                     if a["is_requester"])
    # Odds are exactly plan_offense's for the requester's front.
    from bot.tactics import plan_offense
    member = dict(db.get_civilization("111"), user_id="111")
    foe = dict(db.get_civilization(requester["enemy_id"]),
               user_id=requester["enemy_id"])
    sim = plan_offense(
        member, foe, level=plan["intensity"],
        **pd._tactics_kwargs(db, "111", member,
                             requester["enemy_id"], foe))
    expected = (sim.get("chosen_formation") or {}).get(
        "probability", sim["win_probability"])
    assert requester["win_probability"] == round(expected, 3)
    assert "→" in requester["front"]
    # Accept executes: aid moves, orders issued, attack launched
    # through the injected real-attack callable.
    calls = []
    gold_before = db.get_civilization("111")["resources"]["gold"]
    result = pd.confirm_execution(
        db, discussion["id"], "111",
        attack_fn=lambda req: calls.append(req) or
        (True, "⚔️ Attack launched"))
    assert result["status"] == "executed"
    assert calls and calls[0]["target_id"] == requester["enemy_id"]
    assert db.get_civilization("111")["resources"]["gold"] == \
        gold_before + plan["aid_gold"]
    assert any(s["action"] == "orders" for s in result["steps"])


def test_counterattack_blocked_by_truce():
    client, db, _bot, pact, enemy, _leader = _world()
    _seed_relationship(db, pact, 50)
    assert aw.bot_declare_alliance_war(db, pact, enemy)["status"] \
        == "ok"
    discussion = pd.create_proposal(
        db, "111", "counterattack", target="Enemy Pact")
    assert discussion["status"] in ("accepted_pending_confirm",
                                    "counter_proposed")
    target_id = discussion["plan"]["requester_enemy_id"]
    until = (datetime.now(timezone.utc)
             + timedelta(hours=2)).isoformat()
    for uid, other in (("111", target_id), (target_id, "111")):
        doc = client.data["civilizations"][uid]
        doc["truces"] = {other: until}
    calls = []
    result = pd.confirm_execution(
        db, discussion["id"], "111",
        attack_fn=lambda req: calls.append(req) or (True, "x"))
    assert calls == []  # guard stopped the launch
    attack_steps = [s for s in result["steps"]
                    if s["action"] == "attack"]
    assert attack_steps and not attack_steps[0]["ok"]
    assert "truce" in attack_steps[0]["text"]
    # Guard-blocked is not a broken promise.
    memory = pd.load_memory(db, pact, "111")
    promise = next(p for p in memory["promises"]
                   if p["id"] == discussion["id"])
    assert promise["status"] == "blocked"


def test_counter_propose_re_evaluates():
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 50)
    discussion = pd.create_proposal(
        db, "111", "counterattack", target="Enemy Pact",
        intensity=8)
    assert discussion["plan"]["intensity"] == 8
    new = pd.counter_propose(db, discussion["id"], "111",
                             intensity=3, aid_gold=100)
    assert not new.get("error")
    assert new["plan"]["intensity"] == 3
    assert new["plan"]["aid_gold"] == 100
    assert pd.get_discussion(db, discussion["id"])["status"] == \
        "superseded"


def test_memory_promises_grievances_affect_threshold():
    _c, db, _bot, pact, _e, leader_id = _world()
    leader = dict(db.get_civilization(leader_id), user_id=leader_id)
    base = pd.normalise_memory({}, pact["id"], "111", leader)
    trusted = pd.normalise_memory(
        {"relationship": 80,
         "promises": [{"id": str(i), "kind": "aid", "detail": "x",
                       "status": "kept"} for i in range(3)]},
        pact["id"], "111", leader)
    distrusted = pd.normalise_memory(
        {"relationship": -60,
         "grievances": [{"text": "betrayal", "points": 20}],
         "promises": [{"id": "1", "kind": "war", "detail": "x",
                       "status": "broken"}]},
        pact["id"], "111", leader)
    assert pd.accept_threshold(trusted) < pd.accept_threshold(base)
    assert pd.accept_threshold(distrusted) > \
        pd.accept_threshold(base) + 15
    # Caps + normalisation of oversized live rows.
    bloated = pd.normalise_memory(
        {"relationship": 99999,
         "grievances": [{"text": "x" * 500, "points": 999}] * 100,
         "promises": [{"id": str(i), "status": "bogus"}
                      for i in range(100)],
         "recent_log": ["y" * 500] * 100},
        pact["id"], "111", leader)
    assert bloated["relationship"] == 100
    assert len(bloated["grievances"]) == pd.GRIEVANCE_CAP
    assert all(g["points"] <= 50 for g in bloated["grievances"])
    assert len(bloated["promises"]) == pd.PROMISE_CAP
    assert len(bloated["recent_log"]) == pd.RECENT_LOG_CAP
    # Personality is seeded/deterministic per leader+pact.
    assert pd.personality_for(leader, pact["id"]) == \
        pd.personality_for(leader, pact["id"])
    # Cancel after acceptance = broken promise + grievance.
    _seed_relationship(db, pact, 60)
    discussion = pd.create_proposal(db, "111", "aid", gold=100)
    assert discussion["status"] == "accepted_pending_confirm"
    threshold_before = pd.accept_threshold(
        pd.load_memory(db, pact, "111"))
    result = pd.cancel_accepted(db, discussion["id"], "111")
    assert result["status"] == "cancelled"
    memory = pd.load_memory(db, pact, "111")
    assert any(p["status"] == "broken" for p in memory["promises"])
    assert memory["grievances"]
    assert pd.accept_threshold(memory) > threshold_before
    # Overdue promise breaks on next open.
    discussion = pd.create_proposal(db, "111", "aid", gold=100,
                                    give=True)
    assert discussion["status"] == "accepted_pending_confirm"
    memory = pd.load_memory(db, pact, "111")
    for promise in memory["promises"]:
        if promise["id"] == discussion["id"]:
            promise["due_at"] = (datetime.now(timezone.utc)
                                 - timedelta(hours=1)).isoformat()
    pd.save_memory(db, memory)
    checked = pd.check_promises(db, pact, "111")
    assert any(p["id"] == discussion["id"]
               and p["status"] == "broken"
               for p in checked["promises"])


def test_human_leader_proposal_accept_decline():
    _c, db, bot, pact, _e, leader_id = _world(leader_bot=False)
    discussion = pd.create_proposal(db, "111", "aid", gold=400)
    assert discussion["status"] == "pending_leader"
    assert pd.pending_for_leader(db, leader_id)
    # Wrong decider refused; leader accept executes aid.
    assert pd.decide_human(db, discussion["id"], "111",
                           True).get("error") == "not_leader"
    gold_before = db.get_civilization("111")["resources"]["gold"]
    result = pd.decide_human(db, discussion["id"], leader_id, True)
    assert result["status"] == "executed"
    assert db.get_civilization("111")["resources"]["gold"] == \
        gold_before + 400
    # Decline changes relationship, moves nothing.
    discussion = pd.create_proposal(db, "111", "aid", gold=400)
    rel_before = pd.load_memory(db, pact, "111")["relationship"]
    result = pd.decide_human(db, discussion["id"], leader_id, False)
    assert result["status"] == "declined"
    assert pd.load_memory(db, pact, "111")["relationship"] == \
        rel_before - 2
    # Discord route: proposal ping carries leader-only buttons.
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(
            cog, ctx, "discuss", arg="aid 250")
        pings = [s for s in ctx.sent
                 if s.get("content") and "proposes" in s["content"]]
        assert pings and pings[-1].get("view") is not None
        view = pings[-1]["view"]
        intruder = FakeInteraction(FakeUser(111, "alice"))
        assert await view.interaction_check(intruder) is False
        leader_int = FakeInteraction(FakeUser(222, "leader"))
        assert await view.interaction_check(leader_int) is True
        # Text answer route also works for the leader.
        ctx_leader = FakeCtx(FakeUser(222, "leader"))
        await cog.pact_cmd.callback(
            cog, ctx_leader, "discuss", arg="decline")
        assert "declined" in ctx_leader.sent[-1]["content"]

    asyncio.run(run())


def test_embed_limits_and_llm_fallback(monkeypatch):
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 50)
    discussion = pd.create_proposal(
        db, "111", "counterattack", target="Enemy Pact")
    for embed in (discussion_embed(discussion),
                  menu_embed(pd.open_discussion(db, "111"))):
        assert len(embed.description or "") <= 4096
        assert len(embed.fields) <= 25
        total = len(embed.title or "") + len(embed.description or "")
        total += sum(len(f.name) + len(f.value)
                     for f in embed.fields)
        assert total <= 6000
    assert len(DiplomacyCommands.PACT_HELP) <= 2000
    # LLM disabled / failing / number-dropping all fall back.
    monkeypatch.setenv("PACT_DISCUSS_LLM", "0")
    assert pd.llm_rephrase("Approved 500 gold.") == \
        "Approved 500 gold."
    monkeypatch.setenv("PACT_DISCUSS_LLM", "1")
    assert pd.llm_rephrase(
        "Approved 500 gold.",
        llm_fn=lambda prompt: "Sure thing!") == \
        "Approved 500 gold."
    assert pd.llm_rephrase(
        "Approved 500 gold.",
        llm_fn=lambda prompt: "Approved — 500 gold, friend.") == \
        "Approved — 500 gold, friend."

    def _boom(prompt):
        raise RuntimeError("provider down")
    assert pd.llm_rephrase("Approved 500 gold.", llm_fn=_boom) == \
        "Approved 500 gold."
    assert os.environ.get("PACT_DISCUSS_LLM") == "1"


def test_registration_prefix_and_slash():
    _c, db, _bot, _pact, _e, _leader = _world()
    fake = FakeBot(db)
    bot = commands.Bot(command_prefix=".",
                       intents=discord.Intents.default())
    for key, value in vars(fake).items():
        if key == "_cogs":
            continue
        try:
            setattr(bot, key, value)
        except Exception:
            pass

    async def load():
        await bot.add_cog(DiplomacyCommands(bot))
        organize_app_commands(bot.tree)

    asyncio.run(load())
    assert bot.get_command("pact") is not None
    slash = None
    for group in bot.tree.get_commands():
        found = group.get_command("pact") \
            if hasattr(group, "get_command") else None
        if found is not None:
            slash = found
    assert slash is not None
    assert len(slash.description or "") <= 100
    for param in slash.parameters:
        assert len(param.description or "") <= 100, param.name


def test_web_discussion_endpoint_logic():
    from bot import web_discussion
    from bot.civilization import CivilizationManager
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 60)
    user = {"user_id": "111", "username": "alice",
            "display_name": "Alice"}
    manager = CivilizationManager(db)
    opened = web_discussion.handle(
        db, manager, user, {"action": "open"})
    assert opened["ok"] and opened["pact"]["name"] == "Iron Bloc"
    assert opened["rivals"][0]["name"] == "Enemy Pact"
    created = web_discussion.handle(
        db, manager, user,
        {"action": "create", "topic": "counterattack",
         "target": "Enemy Pact"})
    assert created["discussion"]["plan"]["assignments"]
    assert created["discussion"]["status"] in (
        "accepted_pending_confirm", "counter_proposed")
    countered = web_discussion.handle(
        db, manager, user,
        {"action": "counter",
         "discussion_id": created["discussion"]["id"],
         "intensity_delta": -2})
    assert countered["discussion"]["plan"]["intensity"] == \
        created["discussion"]["plan"]["intensity"] - 2
    cancelled = web_discussion.handle(
        db, manager, user,
        {"action": "cancel",
         "discussion_id": countered["discussion"]["id"]})
    assert cancelled["status"] == "cancelled"
    # Validation guards.
    for payload in ({"action": "bogus"},
                    {"action": "create", "topic": "bogus"},
                    {"action": "confirm"}):
        try:
            web_discussion.handle(db, manager, user, payload)
            raise AssertionError(payload)
        except web_discussion.WebDiscussionError:
            pass


def test_web_discussion_route_auth_csrf_and_panel(monkeypatch):
    import re

    import web.dashboard as dashboard
    from bot import web_login
    from bot.civilization import CivilizationManager
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 60)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "bot", None)
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "loop", None)
    dashboard._ATTACK_RATE.clear()
    client = dashboard.app.test_client()
    html = client.get("/app").data.decode()
    assert "Pact discussion" in html
    assert "../../api/app/discussion" in html
    csrf = re.search(r'name="csrf_token" value="([^"]+)"',
                     html).group(1)
    # Unauthenticated -> 401; logged in without CSRF -> 403.
    resp = client.post("/api/app/discussion",
                       json={"action": "open"},
                       headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 401
    code = web_login.issue_code(db, "111", "alice", "Alice")
    resp = client.post("/auth/code",
                       data={"code": code, "csrf_token": csrf})
    assert resp.status_code == 303
    html = client.get("/app").data.decode()
    csrf = re.search(r'name="csrf_token" value="([^"]+)"',
                     html).group(1)
    resp = client.post("/api/app/discussion",
                       json={"action": "open"})
    assert resp.status_code == 403
    resp = client.post("/api/app/discussion",
                       json={"action": "open"},
                       headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 200, resp.data
    assert resp.get_json()["pact"]["name"] == "Iron Bloc"
    resp = client.post(
        "/api/app/discussion",
        json={"action": "create", "topic": "aid", "gold": 250},
        headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 200, resp.data
    assert resp.get_json()["discussion"]["topic"] == "aid"
    dashboard._ATTACK_RATE.clear()


def test_war_counter_propose_not_blocked_by_request_cooldown():
    _c, db, _bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 50)
    discussion = pd.create_proposal(
        db, "111", "war", target="Enemy Pact")
    assert discussion["status"] == "accepted_pending_confirm"
    new = pd.counter_propose(db, discussion["id"], "111")
    assert new["status"] == "accepted_pending_confirm", new


def _assert_embed_limits(embed):
    assert len(embed.description or "") <= 4096
    assert len(embed.fields) <= 25
    assert all(len(f.name) <= 256 and len(f.value) <= 1024
               for f in embed.fields)
    total = len(embed.title or "") + len(embed.description or "")
    total += sum(len(f.name) + len(f.value) for f in embed.fields)
    total += len((embed.footer.text if embed.footer else "") or "")
    assert total < 6000, total


def _button(view, label):
    return next(c for c in view.children
                if isinstance(c, discord.ui.Button)
                and c.label == label)


def _last_edit(interaction):
    # FakeInteraction has no response.is_done, so _discuss_edit
    # lands in followup.send.
    return interaction.followup.sent[-1]


def test_leader_reply_unmissable_text_form(monkeypatch):
    monkeypatch.setenv("PACT_DISCUSS_LLM", "0")
    _c, db, bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 60)
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(
            cog, ctx, "discuss", arg="aid 500")
        sent = ctx.sent[-1]
        discussion = pd.pending_for_member(db, "111")[-1]
        reply = discussion["reply"]
        assert reply
        # Reply text in BOTH embed description and message
        # content, quoted as the leader speaking, verdict after.
        assert sent["embed"].description.startswith(
            "💬 **Leaderland says:**")
        assert reply in sent["embed"].description
        assert "✅ **Accepted**" in sent["embed"].description
        assert sent["content"].startswith(
            "💬 **Leaderland says:**")
        assert reply in sent["content"]
        _assert_embed_limits(sent["embed"])
        # discussion_view carries the names/log/summary for web.
        view = pd.discussion_view(discussion)
        assert view["leader_name"] == "Leaderland"
        assert view["member_name"] == "Memberland"
        assert view["pact_name"] == "Iron Bloc"
        assert view["log"] and any(
            reply in entry["text"] for entry in view["log"])
        assert "500 gold" in view["proposal_summary"]
        assert view["description"].startswith(
            "💬 **Leaderland says:**")
        assert reply in view["leader_quote"]
        assert reply in leader_content(discussion)

    asyncio.run(run())


def test_leader_reply_unmissable_menu_flow(monkeypatch):
    monkeypatch.setenv("PACT_DISCUSS_LLM", "0")
    _c, db, bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 60)
    greeting = pd.open_discussion(db, "111")["greeting"]
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.pact_cmd.callback(cog, ctx, "discuss")
        menu = ctx.sent[-1]
        # Menu greeting quoted as leader says, embed + content.
        assert "says:**" in menu["embed"].description
        assert greeting in menu["embed"].description
        assert greeting in menu["content"]
        assert "says:**" in menu["content"]
        _assert_embed_limits(menu["embed"])
        assert greeting in menu_content(pd.open_discussion(db, "111"))
        # Aid topic -> picker keeps greeting in content.
        i1 = FakeInteraction(FakeUser(111, "alice"))
        await _button(menu["view"], "💰 Aid").callback(i1)
        picker = _last_edit(i1)
        assert greeting in picker["content"]
        # Ask 500 -> preview shows leader words + terms.
        i2 = FakeInteraction(FakeUser(111, "alice"))
        await _button(picker["view"],
                      "💰 Ask 500 gold").callback(i2)
        preview = _last_edit(i2)
        assert greeting in preview["embed"].description
        assert "says:**" in preview["embed"].description
        assert "500 gold" in preview["embed"].description
        assert greeting in preview["content"]
        _assert_embed_limits(preview["embed"])
        _assert_embed_limits(preview_embed(
            "Ask for **500 gold**.", pd.open_discussion(db, "111")))
        # Send -> result reply in embed description AND content.
        i3 = FakeInteraction(FakeUser(111, "alice"))
        await _button(preview["view"],
                      "📨 Send proposal").callback(i3)
        result = _last_edit(i3)
        discussion = pd.pending_for_member(db, "111")[-1]
        reply = discussion["reply"]
        assert result["embed"].description.startswith(
            "💬 **Leaderland says:**")
        assert reply in result["embed"].description
        assert reply in result["content"]
        _assert_embed_limits(result["embed"])
        # Counter-propose screen keeps the leader's reply.
        i4 = FakeInteraction(FakeUser(111, "alice"))
        await _button(result["view"],
                      "↩️ Counter-propose").callback(i4)
        counter = _last_edit(i4)
        assert counter["embed"].description.startswith(
            "💬 **Leaderland says:**")
        assert reply in counter["embed"].description
        assert reply in counter["content"]
        _assert_embed_limits(counter["embed"])

    asyncio.run(run())


def test_counter_embed_and_confirm_cancel_keep_reply(monkeypatch):
    monkeypatch.setenv("PACT_DISCUSS_LLM", "0")
    _c, db, bot, pact, _e, _leader = _world()
    _seed_relationship(db, pact, 60)
    discussion = pd.create_proposal(db, "111", "aid", gold=500)
    reply = discussion["reply"]
    embed = counter_embed(discussion)
    assert embed.description.startswith("💬 **Leaderland says:**")
    assert reply in embed.description
    _assert_embed_limits(embed)
    _assert_embed_limits(discussion_embed(discussion))
    _assert_embed_limits(menu_embed(pd.open_discussion(db, "111")))
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        # Cancel keeps quote in content + embed, plus the
        # broken-promise line.
        i1 = FakeInteraction(FakeUser(111, "alice"))
        await cog._discuss_cancel(i1, ctx, discussion)
        cancelled = _last_edit(i1)
        assert reply in cancelled["content"]
        assert "Cancelled" in cancelled["content"]
        assert reply in cancelled["embed"].description
        # Confirm (fresh proposal) keeps quote + executed verdict.
        fresh = pd.create_proposal(db, "111", "aid", gold=250)
        i2 = FakeInteraction(FakeUser(111, "alice"))
        await cog._discuss_confirm(i2, ctx, fresh)
        done = _last_edit(i2)
        assert fresh["reply"] in done["content"]
        assert fresh["reply"] in done["embed"].description
        assert "Executed" in done["embed"].description
        _assert_embed_limits(done["embed"])

    asyncio.run(run())


def test_free_text_counterattack_montenegro_scenario():
    """Exact live bug: Montenegro/NATO leader only repeated the
    greeting (score 45.0, tone +0) to a detailed counterattack
    plan vs the Soviets with a North America safe haven."""
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, "bot:montenegro", "Kingdom of Montenegro",
             gold=20000, soldiers=2500, territories=("Montenegro",),
             is_bot=True, bot_tier="easy", ideology="socialism")
    make_civ(client, 111, "Memberland", gold=6000, soldiers=3000,
             territories=("Germany", "France"))
    make_civ(client, "bot:soviet", "Soviet Union", gold=50000,
             soldiers=2000, territories=("Russia", "Ukraine"),
             is_bot=True, bot_tier="hard", ideology="communism")
    nato = pacts.create_pact(db, "NATO", "bot:montenegro")
    pacts.add_member(db, nato, "111")
    soviet_pact = pacts.create_pact(db, "Warsaw Pact", "bot:soviet")
    message = ("the soviets own nearly everything we have to plan "
               "a counter attack using everything to create safe "
               "haven in north america then rebuild with the "
               "atlantic protecting us")
    parsed = pd.parse_free_text(db, nato, message)
    assert parsed["intent"] == "counterattack"
    assert parsed["target_name"] == "Soviet Union"
    assert parsed["target_pact_name"] == "Warsaw Pact"
    assert "North America" in parsed["regions"]
    assert "Atlantic" in parsed["regions"]
    assert parsed["tone"] > 0 and parsed["strategic"] >= 3

    discussion = pd.create_proposal(db, "111", "message",
                                    message=message)
    # Routed into the real counterattack planner, not "replied".
    assert discussion["topic"] == "counterattack"
    assert discussion["status"] in (
        "accepted_pending_confirm", "counter_proposed", "declined")
    assert discussion["plan"]["enemy_name"] == "Warsaw Pact"
    assert discussion["plan"]["assignments"]
    assert discussion["plan"]["win_probability"] >= 0
    assert "aid_gold" in discussion["plan"]
    assert discussion["proposal"]["regions"] == parsed["regions"]
    # Substantive reply: no greeting repeat, names the enemy,
    # the haven strategy, fronts/odds; tone factor positive.
    reply = discussion["reply"]
    assert "looks after its own — speak" not in reply
    assert "Warsaw Pact" in reply
    assert "North America" in reply and "Atlantic" in reply
    assert "win chance" in reply
    tone_factors = [d for name, d in discussion["factors"]
                    if "tone" in name or "strategic" in name]
    assert tone_factors and all(d > 0 for d in tone_factors)
    view = pd.discussion_view(discussion)
    assert reply in view["description"]
    assert "Counterattack plan" in view["fields"][1]["name"] or \
        any("Counterattack plan" in f["name"]
            for f in view["fields"])


def test_free_text_ambiguous_target_asks_clarification():
    _c, db, _bot, pact, _e, _leader = _world()
    discussion = pd.create_proposal(
        db, "111", "message",
        message="we have to plan a counter attack using "
                "everything to create a safe haven then rebuild")
    assert discussion["status"] == "clarification_needed"
    assert discussion["topic"] == "counterattack"
    assert discussion["plan"] is None
    assert "Enemy Pact" in \
        discussion["proposal"]["clarification_options"]
    assert "Who exactly do we hit?" in discussion["reply"]
    assert "Enemy Pact" in discussion["reply"]
    # Plain chat still replies substantively, tone scored.
    chat = pd.create_proposal(db, "111", "message",
                              message="thank you loyal friend")
    assert chat["topic"] == "message"
    assert chat["status"] == "replied"
    assert "noted" in chat["reply"]
    assert chat["proposal"]["tone"] > 0
