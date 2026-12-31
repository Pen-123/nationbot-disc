"""Website wars/logs/updates/agents smoke tests.

Flask test client over the fake Firestore (conftest db/fake_client),
seeded with an ongoing alliance war, an ended plain war, a province
campaign, world events and AI agents. Also covers empty-DB and
DB-down graceful states and the read-only GET guard.
"""
import pytest


def _seed_civ(fake_client, uid, name, gold=5000, soldiers=100):
    fake_client.seed("civilizations", str(uid), {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": 1000},
        "population": {"citizens": 1000, "happiness": 80},
        "military": {"soldiers": soldiers, "spies": 5},
        "territory": {"land_size": 600_000},
        "owned_territories": [], "union": None,
    })


def _seed_world(fake_client):
    _seed_civ(fake_client, 111, "Testland", gold=12_345,
              soldiers=50_000)
    _seed_civ(fake_client, 222, "Live Empire", soldiers=40_000)
    _seed_civ(fake_client, 333, "Allystan", soldiers=10_000)
    _seed_civ(fake_client, 444, "Foeheim", soldiers=9_000)
    fake_client.seed("wars", "war1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "war_name": "The Great Test War",
        "declared_at": "2026-12-28T10:00:00+00:00",
        "ended_at": None,
        "alliance_war": {"attacker_pact": "Test Pact",
                         "defender_pact": "Foe Pact"},
        "war_score": {
            "points": {"111": 30, "333": 12, "222": 20, "444": 5},
            "battles": 3,
            "losses_inflicted": {"111": 90, "222": 40},
            "territories_taken": {"111": 1},
            "battles_log": [
                {"at": "2026-12-28T11:00:00+00:00",
                 "attacker_id": "111", "defender_id": "222",
                 "attacker_name": "Testland",
                 "defender_name": "Live Empire",
                 "outcome": "attacker", "territory": "France",
                 "attacker_losses": 10, "defender_losses": 30},
                {"at": "2026-12-28T12:00:00+00:00",
                 "attacker_id": "222", "defender_id": "111",
                 "attacker_name": "Live Empire",
                 "defender_name": "Testland",
                 "outcome": "defender", "territory": "Spain",
                 "attacker_losses": 25, "defender_losses": 5},
            ],
            "last_battle": {
                "at": "2026-12-28T13:00:00+00:00",
                "attacker_id": "333", "defender_id": "444",
                "attacker_name": "Allystan",
                "defender_name": "Foeheim",
                "outcome": "attacker", "territory": "Italy",
                "attacker_losses": 2, "defender_losses": 18},
        },
    })
    fake_client.seed("alliance_wars", "war1", {
        "war_id": "war1",
        "attacker_pact_name": "Test Pact",
        "defender_pact_name": "Foe Pact",
        "attacker_leader_id": "111", "defender_leader_id": "222",
        "attacker_members": ["111", "333"],
        "defender_members": ["222", "444"],
        "status": "ongoing",
        "declared_at": "2026-12-28T10:00:00+00:00",
        "ended_at": None,
        "log": [{"at": "2026-12-28T10:05:00+00:00",
                 "text": "Call to arms issued by Test Pact"}],
    })
    fake_client.seed("wars", "war2", {
        "attacker_id": "333", "defender_id": "444",
        "result": "peace", "war_name": "The Short Border War",
        "declared_at": "2026-12-20T10:00:00+00:00",
        "ended_at": "2026-12-22T10:00:00+00:00",
        "war_score": {"points": {"333": 10, "444": 40},
                      "battles": 4, "battles_log": []},
    })
    fake_client.seed("province_campaigns", "111__222__France", {
        "attacker_id": "111", "defender_id": "222",
        "province": "France", "progress": 50.0,
        "wins": 2, "losses": 1, "captured": False,
        "operation": "Operation Test",
        "history": [{"ts": 1_767_000_000, "won": True,
                     "story": "Testland grinds into France."}],
    })
    fake_client.seed("events", "ev1", {
        "title": "Testland mobilises", "description": "Troops move",
        "event_type": "war_declaration", "user_id": "111",
        "timestamp": "2026-12-28T09:00:00+00:00"})
    fake_client.seed("events", "ev2", {
        "title": "Market boom", "description": "Prices rise",
        "event_type": "trade", "user_id": "999",
        "timestamp": "2026-12-27T09:00:00+00:00"})
    # Agent 111 uses the primary schema; 222 the variant field
    # names; 333 is minimal + carries an XSS payload to prove
    # escaping. Both shapes must render the same panel.
    fake_client.seed("ai_agents", "agent-111", {
        "nation_id": "111", "persona": "The Expansionist",
        "since": "2026-12-28T08:00:00+00:00",
        "actions": 7, "status": "active",
        "last_action": "Raised taxes",
        "last_action_at": "2026-12-28T12:30:00+00:00",
        "power": 123_456,
        "goal": "expand", "goal_progress": 0.65,
        "thinking": "Foe Pact is stretched thin; taking France "
                    "first breaks their supply line.",
        "plan": [
            {"step": "Fortify the border", "payoff": "safety",
             "risk": "low", "score": 3},
            {"step": "Invade France", "payoff": "+2 provinces",
             "risk": "medium", "score": 9},
            {"step": "Offer Allystan a pact", "payoff": "ally",
             "risk": "none", "score": 5},
        ],
        "threats": [
            {"name": "Live Empire", "level": "high",
             "detail": "Massing on the border"},
            "Foeheim raiders",
        ],
        "chosen_action": "Invade France",
        "why": "Highest payoff while they are distracted",
        "next_moves": ["Reinforce France",
                       {"move": "Tax the new province",
                        "when": "next tick"}],
    })
    fake_client.seed("ai_agents", "agent-222", {
        "nation_id": "222", "persona": "The Diplomat",
        "since": "2026-12-28T08:00:00+00:00",
        "actions": 7, "status": "active",
        "last_action": "Raised taxes",
        "last_action_at": "2026-12-28T12:30:00+00:00",
        "goal": {"name": "become superpower", "progress": 42,
                 "description": "Outgrow Testland"},
        "rationale": "War is expensive; buy time, then strike.",
        "optimal_plan": {"summary": "Diplomacy first",
                         "steps": [
                             {"action": "Ceasefire offer",
                              "expected_payoff": 500,
                              "risk": "looks weak"},
                             "Rebuild the army"]},
        "threat_assessment": {
            "summary": "Testland is the main danger",
            "items": [{"nation": "Testland", "severity": 8,
                       "description": "Winning the alliance war"}]},
        "chosen_action": {"action": "Offer a ceasefire",
                          "why": "Army needs rebuilding"},
        "next_moves": [{"action": "Recruit soldiers",
                        "why": "Close the power gap"}],
        "wars": [{"id": "war-secret", "name": "The Secret War",
                  "status": "ongoing", "opponent": "Allystan"}],
    })
    fake_client.seed("ai_agents", "agent-333", {
        "nation_id": "333", "persona": "The Merchant",
        "since": "2026-12-28T08:00:00+00:00",
        "actions": 7, "status": "active",
        "last_action": "Raised taxes",
        "last_action_at": "2026-12-28T12:30:00+00:00",
        "thinking": "<script>alert(1)</script> trade routes",
        "goal": "economy", "goal_progress": "30%",
    })
    fake_client.seed("ai_agents", "agent-old", {
        "nation_id": "444", "persona": "The Fallen",
        "since": "2026-12-01T08:00:00+00:00", "actions": 99,
        "status": "retired", "last_action": "Died bravely"})
    fake_client.seed("ai_agent_log", "log1", {
        "timestamp": "2026-12-28T12:30:00+00:00",
        "agent_id": "111", "action": "tax",
        "text": "Testland raised taxes to fund the war"})
    fake_client.seed("ai_agent_log", "log2", {
        "timestamp": "2026-12-28T12:40:00+00:00",
        "agent": "222", "action": "diplomacy",
        "text": "Live Empire offered a ceasefire"})


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager

    _seed_world(fake_client)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._UPDATE_LOG_CACHE.update(mtime=None, value=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)


# ---------------------------------------------------------------- wars

def test_wars_page_and_nav(dash):
    _dashboard, client = dash
    page = client.get("/wars")
    assert page.status_code == 200
    assert b"The Great Test War" in page.data
    assert b"Alliance Wars" in page.data
    assert b"Active Wars" in page.data
    assert b"Past Wars" in page.data
    assert b"Test Pact" in page.data and b"Foe Pact" in page.data
    for link in (b'href="/wars"', b'href="/logs"',
                 b'href="/updates"', b'href="/agents"'):
        assert link in page.data


def test_api_wars_shape_and_shared_score(dash):
    _dashboard, client = dash
    data = client.get("/api/wars").get_json()
    assert data["database_available"] is True
    assert data["counts"] == {"total": 2, "ongoing": 1,
                              "ended": 1, "alliance": 1}
    assert len(data["alliance_wars"]) == 1
    war = data["wars"][0]  # ongoing first
    assert war["id"] == "war1" and war["status"] == "ongoing"
    assert war["attacker"]["name"] == "Testland"
    assert war["defender"]["name"] == "Live Empire"
    # Shared alliance score sums every member's points.
    assert war["score"]["attacker_points"] == 42   # 30 + 12
    assert war["score"]["defender_points"] == 25   # 20 + 5
    assert 0 < war["score"]["attacker_pct"] < 100
    assert war["score"]["battles"] == 3
    members = war["alliance"]["attacker_members"]
    assert [m["name"] for m in members] == ["Testland", "Allystan"]
    assert war["declared_at"].startswith("2026-12-28")
    assert war["url"] == "/wars/war1"


def test_power_displayed_as_is_with_commas_and_rank(dash):
    from bot.utils import get_civilization_rank
    _dashboard, client = dash
    war = client.get("/api/wars").get_json()["wars"][0]
    for person in (war["attacker"], war["defender"]):
        assert person["power_display"] == \
            f"{int(person['power_score']):,}"
        assert person["rank"] == \
            get_civilization_rank(person["power_score"])[0]


def test_api_wars_filters(dash):
    _dashboard, client = dash
    ended = client.get("/api/wars?status=ended").get_json()
    assert [w["id"] for w in ended["wars"]] == ["war2"]
    ongoing = client.get("/api/wars?status=ongoing").get_json()
    assert [w["id"] for w in ongoing["wars"]] == ["war1"]
    alliance = client.get("/api/wars?alliance=1").get_json()
    assert [w["id"] for w in alliance["wars"]] == ["war1"]
    search = client.get("/api/wars?q=foe+pact").get_json()
    assert [w["id"] for w in search["wars"]] == ["war1"]
    search = client.get("/api/wars?q=allystan").get_json()
    assert {w["id"] for w in search["wars"]} == {"war1", "war2"}
    none = client.get("/api/wars?q=zzz-no-match").get_json()
    assert none["wars"] == [] and none["counts"]["total"] == 0
    page = client.get("/wars?status=ended")
    assert b"The Short Border War" in page.data
    assert b"The Great Test War" not in page.data


def test_war_detail_page_live_polling(dash):
    _dashboard, client = dash
    page = client.get("/wars/war1")
    assert page.status_code == 200
    assert b"The Great Test War" in page.data
    assert b"Test Pact" in page.data
    assert b"Call to arms issued" in page.data       # alliance log
    assert b"France" in page.data and b"50%" in page.data  # meter
    assert b"12,345 gold" in page.data               # ticker
    assert b'href="/map"' in page.data
    assert b"setInterval(poll, 5000)" in page.data  # 5s polling
    assert b"/api/wars/" in page.data


def test_api_war_detail_shape(dash):
    _dashboard, client = dash
    war = client.get("/api/wars/war1").get_json()
    assert war["live"] is True and war["poll_seconds"] == 5
    assert war["map_url"] == "/map"
    assert war["sides"]["attacker"]["label"] == "Test Pact"
    assert [p["name"] for p in
            war["sides"]["defender"]["participants"]] == \
        ["Live Empire", "Foeheim"]
    battles = [e for e in war["timeline"] if e["type"] == "battle"]
    assert len(battles) == 3  # battles_log (2) + last_battle (1)
    ats = [e["at"] for e in war["timeline"] if e["at"]]
    assert ats == sorted(ats, reverse=True)  # newest first
    assert any(e["type"] == "alliance" for e in war["timeline"])
    assert war["campaigns"][0]["province"] == "France"
    assert war["campaigns"][0]["progress"] == 50.0
    assert any("Testland" in item for item in war["ticker"])
    assert war["ended_summary"] is None


def test_ended_war_detail_summary(dash):
    _dashboard, client = dash
    war = client.get("/api/wars/war2").get_json()
    assert war["live"] is False
    assert "ended (peace)" in war["ended_summary"]
    assert "10–40" in war["ended_summary"]
    page = client.get("/wars/war2")
    assert page.status_code == 200
    assert b"Final record" in page.data


def test_unknown_war_404(dash):
    _dashboard, client = dash
    assert client.get("/wars/nope").status_code == 404
    resp = client.get("/api/wars/nope")
    assert resp.status_code == 404
    assert resp.get_json()["error"] == "war not found"


def test_wars_routes_are_read_only(dash):
    _dashboard, client = dash
    for path in ("/wars", "/api/wars", "/wars/war1", "/logs",
                 "/api/logs", "/updates", "/agents", "/api/agents"):
        assert client.post(path).status_code == 405, path


# ---------------------------------------------------------------- logs

def test_logs_page_and_api(dash):
    _dashboard, client = dash
    page = client.get("/logs")
    assert page.status_code == 200
    assert b"Testland" in page.data
    data = client.get("/api/logs").get_json()
    assert data["database_available"] is True
    assert data["count"] == len(data["logs"]) > 0
    ats = [e["at"] for e in data["logs"] if e["at"]]
    assert ats == sorted(ats, reverse=True)
    types = set(data["types"])
    assert {"battle", "alliance", "ai_agent",
            "war_declaration", "trade"} <= types
    # AI agent actions show in the logs.
    ai = [e for e in data["logs"] if e["type"] == "ai_agent"]
    assert any("raised taxes" in e["text"] for e in ai)


def test_logs_filters(dash):
    _dashboard, client = dash
    battles = client.get("/api/logs?type=battle").get_json()["logs"]
    assert battles and all(e["type"] == "battle" for e in battles)
    events = client.get("/api/logs?type=event").get_json()["logs"]
    assert events and all(e["category"] == "event" for e in events)
    trade = client.get("/api/logs?type=trade").get_json()["logs"]
    assert [e["type"] for e in trade] == ["trade"]
    ai = client.get("/api/logs?type=ai_agent").get_json()["logs"]
    assert len(ai) == 2
    war_logs = client.get("/api/logs?war=war1").get_json()["logs"]
    assert war_logs and all(e["war_id"] == "war1"
                            for e in war_logs)
    search = client.get("/api/logs?q=ceasefire").get_json()["logs"]
    assert len(search) == 1 and search[0]["type"] == "ai_agent"
    capped = client.get("/api/logs?limit=2").get_json()["logs"]
    assert len(capped) == 2
    page = client.get("/logs?type=battle")
    assert page.status_code == 200 and b"Market boom" not in page.data


# ------------------------------------------------------------- updates

def test_updates_page_renders_update_log(dash):
    _dashboard, client = dash
    page = client.get("/updates")
    assert page.status_code == 200
    assert b"2026-12-28" in page.data
    assert b".livewar" in page.data
    assert b"AI agents" in page.data
    assert b"70" in page.data  # town ~70k power rescale
    text = page.data.decode()
    assert "13:00-01:00" in text and "01:00-13:00 GST" in text
    # No IST timezone (word-boundary: REGISTER contains IST).
    assert " IST" not in text and "IST " not in text.replace(
        "REGISTER", "")


def test_update_log_markdown_escapes_html(dash):
    dashboard, _client = dash
    html = str(dashboard._md_inline(
        "<script>alert(1)</script> **bold** `code` "
        "[x](javascript:alert(1)) [ok](/wars)"))
    assert "<script>" not in html and "&lt;script&gt;" in html
    assert "<strong>bold</strong>" in html
    assert "<code>code</code>" in html
    assert "javascript:" not in html
    assert '<a href="/wars">ok</a>' in html


def test_updates_pages_latest_entry():
    from bot.updates_pages import PAGES
    latest = PAGES[0]
    # Logical page may exceed 25 fields / 6000 chars now:
    # build_embeds() splits it under Discord embed limits.
    from bot.updates_pages import build_embeds
    for embed in build_embeds():
        assert len(embed.fields) <= 25
    assert "Cloudflare Worker" in latest["fields"][0][0]
    assert "Render" in latest["fields"][1][0]
    assert "EVERYTHING in the app" in latest["fields"][2][0]
    assert "Operation D-T-A" in latest["fields"][3][0]
    assert "Dropshipping" in latest["fields"][4][0]
    assert "Stronger army wins" in latest["fields"][5][0]
    assert "Live war" in latest["fields"][6][0]
    name, value = latest["fields"][0]
    assert len(value) < 1024 and len(name) <= 256
    assert "seize" in latest["fields"][7][0]
    assert "sneak" in latest["fields"][8][0]
    assert "ideologies" in latest["fields"][9][0]
    name, value = latest["fields"][10]
    assert "Bohemia" in name and "Free Norge" in name
    assert "Offline shield" in value
    name, value = latest["fields"][11]
    assert "Balance audit" in name
    assert "slippage" in value and "2.2g/food" in value


# -------------------------------------------------------------- agents

def test_agents_page_and_api(dash):
    _dashboard, client = dash
    page = client.get("/agents")
    assert page.status_code == 200
    text = page.data.decode()
    assert "The Expansionist" in text
    # GST only: awake 13:00-01:00, asleep 01:00-13:00.
    assert "13:00–01:00 GST" in text
    assert "01:00–13:00 GST" in text
    # No IST timezone (word-boundary: REGISTER contains IST).
    assert " IST" not in text and "IST " not in text.replace(
        "REGISTER", "")
    assert "Next tick estimate" in text
    assert "raised taxes" in text
    assert "The Fallen" in text  # retired section
    # Tabs + select filter, all-agents view.
    assert 'href="/agents"' in text
    assert 'href="/agents?agent=agent-111"' in text
    assert '<select id="agent-select" name="agent"' in text
    # Every panel shows thinking/plan/goal/threats/chosen/next.
    for heading in ("Thinking", "Current goal", "Optimal plan",
                    "Threat assessment", "Chosen action",
                    "Next intended moves", "Wars involving",
                    "Action log"):
        assert heading in text, heading
    assert "Foe Pact is stretched thin" in text
    assert "Invade France" in text and "payoff:" in text
    assert "War is expensive" in text  # variant rationale field
    # Agent-supplied text is escaped, never raw HTML.
    assert "<script>alert(1)</script>" not in text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in text

    data = client.get("/api/agents").get_json()
    assert data["database_available"] is True
    assert data["count"] == 3 and data["total_count"] == 3
    assert len(data["retired"]) == 1
    assert data["selected"] is None
    assert data["filter"] == {"agent": None, "matched": None}
    assert {a["name"] for a in data["available"]} == {
        "Testland", "Live Empire", "Allystan", "Foeheim"}
    names = {a["name"] for a in data["agents"]}
    assert names == {"Testland", "Live Empire", "Allystan"}
    agent = next(a for a in data["agents"]
                 if a["name"] == "Testland")
    assert agent["persona"] == "The Expansionist"
    assert agent["power_score"] == 123_456  # doc power wins
    assert agent["power_display"] == "123,456"
    assert agent["actions"] == 7
    assert agent["recent_actions"]
    assert agent["state"] in ("active", "sleeping")
    assert agent["goal"] == "expand"
    assert agent["goal_progress_pct"] == 65
    assert "supply line" in agent["thinking"]
    # Plan ranked by score, payoff/risk carried through.
    assert [s["step"] for s in agent["plan"]] == [
        "Invade France", "Offer Allystan a pact",
        "Fortify the border"]
    assert [s["rank"] for s in agent["plan"]] == [1, 2, 3]
    assert agent["plan"][0]["payoff"] == "+2 provinces"
    assert agent["plan"][0]["risk"] == "medium"
    assert agent["threats"][0] == {
        "name": "Live Empire", "level": "high",
        "detail": "Massing on the border"}
    assert agent["threats"][1]["name"] == "Foeheim raiders"
    assert agent["chosen_action"] == "Invade France"
    assert "distracted" in agent["chosen_why"]
    assert agent["next_moves"][0]["text"] == "Reinforce France"
    assert agent["next_moves"][1]["detail"] == "next tick"
    assert [w["id"] for w in agent["wars"]] == ["war1"]
    assert agent["wars"][0]["side"] == "attacker"
    assert agent["wars"][0]["url"] == "/wars/war1"

    # Variant schema (rationale/optimal_plan/threat_assessment/
    # chosen_action dict/goal dict/raw wars) normalises the same.
    variant = next(a for a in data["agents"]
                   if a["name"] == "Live Empire")
    assert variant["goal"] == "become superpower"
    assert variant["goal_progress_pct"] == 42
    assert "buy time" in variant["thinking"]
    assert variant["plan_summary"] == "Diplomacy first"
    assert variant["plan"][0]["step"] == "Ceasefire offer"
    assert variant["plan"][0]["payoff"] == "500"
    assert variant["threat_summary"] == \
        "Testland is the main danger"
    assert variant["threats"][0]["name"] == "Testland"
    assert variant["threats"][0]["level"] == "8"
    assert variant["chosen_action"] == "Offer a ceasefire"
    assert variant["chosen_why"] == "Army needs rebuilding"
    assert variant["next_moves"][0]["text"] == "Recruit soldiers"
    assert {w["id"] for w in variant["wars"]} == {
        "war1", "war-secret"}
    minimal = next(a for a in data["agents"]
                   if a["name"] == "Allystan")
    assert minimal["goal"] == "economy"
    assert minimal["goal_progress_pct"] == 30
    assert minimal["plan"] == [] and minimal["threats"] == []
    assert {w["id"] for w in minimal["wars"]} == {"war1", "war2"}

    window = data["window"]
    assert window["state"] in ("active", "sleeping")
    assert window["timezone"] == "Asia/Dubai"
    assert window["active_hours"] == "13:00–01:00 GST"
    assert window["sleep_hours"] == "01:00–13:00 GST"
    assert window["now_gst"].endswith("GST")
    assert window["next_tick_gst"].endswith("GST")
    assert not any("ist" in key for key in window)
    assert window["next_tick_estimate"]
    assert data["log"] and data["log"][0]["agent_name"]


def test_agents_filter_by_id_and_name(dash):
    _dashboard, client = dash
    # By doc id, nation id, name (case-insensitive) and slug.
    for query in ("agent-111", "111", "Testland", "testland"):
        data = client.get(f"/api/agents?agent={query}").get_json()
        assert data["count"] == 1, query
        assert data["selected"]["name"] == "Testland"
        assert data["filter"] == {"agent": query,
                                  "matched": True}
        assert data["total_count"] == 3
        assert len(data["available"]) == 4
        # Log filtered to this agent only.
        assert data["log"]
        assert all(e["agent_name"] == "Testland"
                   for e in data["log"])
    page = client.get("/agents?agent=Live+Empire")
    assert page.status_code == 200
    text = page.data.decode()
    assert "Live Empire — The Diplomat" in text
    assert "Recent actions by Live Empire" in text
    assert "offered a ceasefire" in text
    assert "raised taxes to fund the war" not in text
    # Other agents' panels are gone (their names remain only in
    # the tabs/dropdown).
    assert "Foe Pact is stretched thin" not in text
    assert "The Secret War" in text
    # Retired agents are filterable too.
    retired = client.get("/api/agents?agent=Foeheim").get_json()
    assert retired["count"] == 0
    assert retired["selected"]["status"] == "retired"
    assert [a["name"] for a in retired["retired"]] == ["Foeheim"]
    page = client.get("/agents?agent=agent-old")
    assert page.status_code == 200
    assert "The Fallen" in page.data.decode()


def test_agents_unknown_filter_404(dash):
    _dashboard, client = dash
    resp = client.get("/api/agents?agent=nobody")
    assert resp.status_code == 404
    data = resp.get_json()
    assert data["error"] == "agent not found"
    assert data["agents"] == [] and data["selected"] is None
    assert {a["name"] for a in data["available"]} == {
        "Testland", "Live Empire", "Allystan", "Foeheim"}
    page = client.get("/agents?agent=nobody")
    assert page.status_code == 404
    text = page.data.decode()
    assert "Agent not found" in text
    assert "Testland" in text  # available agents listed
    assert 'href="/agents"' in text


def test_agent_window_boundaries(dash):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    dashboard, _client = dash
    gst = ZoneInfo("Asia/Dubai")

    def at(hour, minute):
        return dashboard._agent_window(
            datetime(2026, 12, 28, hour, minute, tzinfo=gst))

    # Active 13:00-01:00 GST (crosses midnight),
    # sleeping 01:00-13:00 GST.
    assert at(12, 59)["is_active"] is False
    assert at(13, 0)["is_active"] is True
    assert at(23, 59)["is_active"] is True
    assert at(0, 0)["is_active"] is True
    assert at(0, 59)["is_active"] is True
    assert at(1, 0)["is_active"] is False
    # Sleeping: next tick is today's 13:00 GST wake-up (09:00 UTC).
    asleep = at(12, 59)
    assert asleep["next_tick_gst"] == "2026-12-28 13:00 GST"
    assert asleep["next_tick_estimate"].startswith(
        "2026-12-28T09:00")
    assert asleep["active_from_gst"] == "2026-12-28 13:00 GST"
    assert asleep["active_until_gst"] == "2026-12-29 01:00 GST"
    # After the 01:00 close: wake-up later the same GST day.
    assert at(1, 0)["next_tick_gst"] == "2026-12-28 13:00 GST"
    # Awake: next 2-minute boundary (default agent interval);
    # shift ends 01:00 next day.
    awake = at(13, 0)
    assert awake["tick_minutes"] == 2
    assert awake["next_tick_gst"] == "2026-12-28 13:02 GST"
    assert awake["active_until_gst"] == "2026-12-29 01:00 GST"
    # Tick rolls over midnight instead of stopping there.
    assert at(23, 59)["next_tick_gst"] == "2026-12-29 00:00 GST"
    # Last minutes before close roll to today's 13:00 wake-up;
    # the window that started yesterday is reported.
    closing = at(0, 59)
    assert closing["active_from_gst"] == "2026-12-27 13:00 GST"
    assert closing["active_until_gst"] == "2026-12-28 01:00 GST"
    assert closing["next_tick_gst"] == "2026-12-28 13:00 GST"
    assert awake["now_gst"] == "2026-12-28 13:00 GST"
    assert not any("ist" in key for key in awake)


# ------------------------------------------------- empty / DB-down

@pytest.fixture
def empty_dash(fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    from bot.database import Database

    empty_db = Database(client=fake_client, cache_ttl=12)
    monkeypatch.setattr(dashboard, "db", empty_db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(empty_db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)


def test_empty_db_graceful(empty_dash):
    _dashboard, client = empty_dash
    assert client.get("/wars").status_code == 200
    data = client.get("/api/wars").get_json()
    assert data["wars"] == [] and data["alliance_wars"] == []
    assert client.get("/logs").status_code == 200
    assert client.get("/api/logs").get_json()["logs"] == []
    assert client.get("/wars/anything").status_code == 404
    assert client.get("/api/wars/anything").status_code == 404
    assert client.get("/updates").status_code == 200


def test_agents_empty_db(empty_dash):
    _dashboard, client = empty_dash
    page = client.get("/agents")
    assert page.status_code == 200
    assert b"No AI agents on duty yet" in page.data
    data = client.get("/api/agents").get_json()
    assert data["agents"] == [] and data["count"] == 0
    assert data["retired"] == [] and data["log"] == []
    assert data["available"] == [] and data["selected"] is None
    assert data["window"]["state"] in ("active", "sleeping")
    assert data["window"]["next_tick_estimate"]
    # Filtering an empty roster is a clean 404, not a 500.
    resp = client.get("/api/agents?agent=anyone")
    assert resp.status_code == 404
    assert resp.get_json()["available"] == []
    assert client.get("/agents?agent=anyone").status_code == 404


def test_db_down_graceful(dash, monkeypatch):
    dashboard, client = dash
    monkeypatch.setattr(dashboard, "db", None)
    monkeypatch.setattr(dashboard, "civ_manager", None)
    monkeypatch.setattr(dashboard, "initialize_services",
                        lambda: (None, None))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    page = client.get("/wars")
    assert page.status_code == 200
    assert b"Database unavailable" in page.data
    data = client.get("/api/wars").get_json()
    assert data["database_available"] is False
    assert data["wars"] == []
    assert client.get("/logs").status_code == 200
    assert client.get("/agents").status_code == 200
    agents = client.get("/api/agents").get_json()
    assert agents["database_available"] is False
    assert agents["agents"] == []
    assert client.get("/wars/war1").status_code == 503
    resp = client.get("/api/wars/war1")
    assert resp.status_code == 503
    assert resp.get_json()["database_available"] is False
