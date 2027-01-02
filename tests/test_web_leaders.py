"""Website pact leaders: /leaders page + /api/leaders JSON.

Flask test client over the fake Firestore (conftest db/fake_client),
seeded with an AI-led pact (discussions + leader memory) and a
human-led pact.  Also covers the logged-in talk form posting to
/api/app/discussion, the logged-out login/.link hint, empty-DB and
DB-down graceful states, and the /app diplomacy discussion panel
prominence (top of panel, leader quote block, discussion log).
"""
import json
import re
import shutil
import subprocess

import pytest

from test_integration_local import make_civ


def _seed_world(fake_client):
    make_civ(fake_client, "bot:leaderland", "Leaderland",
             gold=20000, soldiers=2500,
             territories=("France", "Belgium"),
             is_bot=True, bot_tier="medium", ideology="democracy")
    make_civ(fake_client, 111, "Memberland", gold=6000,
             soldiers=1500, territories=("Germany",))
    make_civ(fake_client, 333, "Allystan", gold=6000,
             soldiers=900, territories=("Italy",))
    make_civ(fake_client, 222, "Humanland", gold=9000,
             soldiers=2000, territories=("Spain",),
             ideology="monarchy")
    make_civ(fake_client, 444, "Subjectland", gold=4000,
             soldiers=700, territories=("Portugal",))
    fake_client.seed("pacts", "pact1", {
        "name": "Iron Bloc", "leader_id": "bot:leaderland",
        "members": ["bot:leaderland", "111", "333"],
        "color": "#123456", "created_at": "2026-12-20T10:00:00+00:00"})
    fake_client.seed("pacts", "pact2", {
        "name": "Human Pact", "leader_id": "222",
        "members": ["222", "444"],
        "color": "#654321", "created_at": "2026-12-21T10:00:00+00:00"})
    # Five discussions for pact1: only the latest three are kept,
    # each log bounded to five entries.  The newest carries an XSS
    # payload (page must escape it) and a raw member id as the log
    # author (API must scrub it).
    for i in range(1, 6):
        fake_client.seed("pact_discussions", f"disc{i}", {
            "pact_id": "pact1", "pact_name": "Iron Bloc",
            "member_id": "111", "member_name": "Memberland",
            "leader_id": "bot:leaderland",
            "leader_name": "Leaderland", "leader_is_bot": True,
            "topic": "aid" if i < 5 else "message",
            "status": "replied",
            "reply": (f"Leader reply {i}" if i < 5 else
                      "<script>alert(1)</script> noted, friend."),
            "created_at": f"2026-12-2{i}T10:00:00+00:00",
            "log": [{"at": f"2026-12-2{i}T10:0{j}:00+00:00",
                     "who": "111" if j == 0 else "Leaderland",
                     "text": f"log {i}.{j}"} for j in range(8)],
        })
    fake_client.seed("pact_discussions", "disc-human", {
        "pact_id": "pact2", "pact_name": "Human Pact",
        "member_id": "444", "member_name": "Subjectland",
        "leader_id": "222", "leader_name": "Humanland",
        "leader_is_bot": False, "topic": "war",
        "status": "pending_leader",
        "reply": "Proposal sent to your leader.",
        "created_at": "2026-12-25T10:00:00+00:00",
        "log": [{"at": "2026-12-25T10:00:00+00:00",
                 "who": "Subjectland",
                 "text": "Opened war discussion"}],
    })
    fake_client.seed("pact_leader_memory", "pact1__111", {
        "pact_id": "pact1", "member_id": "111",
        "leader_id": "bot:leaderland", "relationship": 40,
        "grievances": [{"text": "late aid", "points": 3}],
        "promises": [{"id": "p1", "kind": "aid", "status": "kept"},
                     {"id": "p2", "kind": "war", "status": "broken"}],
        "counters": {"discussions": 3, "accepted": 2, "declined": 1,
                     "countered": 0, "executed": 1, "messages": 2},
        "recent_log": ["aid: accepted"],
        "updated_at": "2026-12-25T11:00:00+00:00"})
    fake_client.seed("pact_leader_memory", "pact1__333", {
        "pact_id": "pact1", "member_id": "333",
        "leader_id": "bot:leaderland", "relationship": -10,
        "grievances": [{"text": "ignored", "points": 5}],
        "promises": [{"id": "p3", "kind": "aid", "status": "made"}],
        "counters": {"discussions": 1, "accepted": 0, "declined": 1,
                     "countered": 1, "executed": 0, "messages": 1},
        "recent_log": [],
        "updated_at": "2026-12-25T12:00:00+00:00"})


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager

    _seed_world(fake_client)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "bot", None)
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "loop", None)
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._ATTACK_RATE.clear()
    yield dashboard, dashboard.app.test_client()
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._ATTACK_RATE.clear()


@pytest.fixture
def empty_dash(fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    from bot.database import Database

    empty_db = Database(client=fake_client, cache_ttl=12)
    monkeypatch.setattr(dashboard, "db", empty_db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(empty_db))
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)


def _csrf_from_app(client):
    html = client.get("/app").data.decode()
    return re.search(r'name="csrf_token" value="([^"]+)"',
                     html).group(1)


def _login(dash):
    dashboard, client = dash
    from bot import web_login
    code = web_login.issue_code(dashboard.db, "111", "tester",
                                "Tester")
    resp = client.post("/auth/code", data={
        "code": code, "csrf_token": _csrf_from_app(client)})
    assert resp.status_code == 303


def _all_keys(obj):
    if isinstance(obj, dict):
        for key, value in obj.items():
            yield key
            yield from _all_keys(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from _all_keys(value)


# ---------------------------------------------------------------- page

def test_leaders_page_seeded_logged_out(dash):
    _dashboard, client = dash
    page = client.get("/leaders")
    assert page.status_code == 200
    text = page.data.decode()
    # Both pacts, AI + human leaders, tier/ideology/member count.
    assert "Iron Bloc" in text and "Leaderland" in text
    assert "AI leader" in text and "MEDIUM" in text
    assert "Democracy" in text and "3 members" in text
    assert "Human Pact" in text and "Humanland" in text
    assert "Human leader" in text and "Monarchy" in text
    # Greeting voice quoted as a prominent leader quote block.
    assert "leader-quote" in text
    assert "💬 Leaderland says" in text
    assert "Good to see you. Iron Bloc decides together" in text
    assert "You may approach. Speak your petition." in text
    # Personality traits + aggregate memory + discussion log.
    for trait in ("Aggression", "Generosity", "Caution", "Pride",
                  "Pragmatism"):
        assert trait in text
    assert "4 discussions remembered" in text
    assert "average +15" in text
    assert "log 5.7" in text
    # Stored reply is escaped, never raw script.
    assert "<script>alert(1)</script>" not in text
    assert "&lt;script&gt;" in text
    # Logged out: login/.link hint + /app link, no talk form.
    assert ".link" in text and 'href="/app"' in text
    assert 'id="talk-form"' not in text
    # Nav link present (shared _nav).
    assert 'href="/leaders"' in text


def test_api_leaders_shape(dash):
    _dashboard, client = dash
    data = client.get("/api/leaders").get_json()
    assert data["database_available"] is True
    assert data["notice"] is None
    assert data["count"] == 2
    assert data["bot_count"] == 1 and data["human_count"] == 1
    # AI leaders first.
    iron, human = data["leaders"]
    assert iron["pact_name"] == "Iron Bloc"
    assert iron["member_count"] == 3
    assert iron["leader"] == {"name": "Leaderland", "is_bot": True,
                              "kind": "bot", "tier": "medium",
                              "ideology": "democracy"}
    assert human["leader"] == {"name": "Humanland",
                               "is_bot": False, "kind": "human",
                               "tier": None, "ideology": "monarchy"}
    # Personality from personality_for + trait bars.
    personality = iron["personality"]
    assert personality["ideology"] == "democracy"
    assert personality["tier"] == "medium"
    assert [t["name"] for t in iron["traits"]] == [
        "aggression", "generosity", "caution", "pride",
        "pragmatism"]
    for trait in iron["traits"]:
        assert 0 <= trait["value"] <= 1
        assert trait["pct"] == round(trait["value"] * 100)
        assert personality[trait["name"]] == trait["value"]
    assert "Iron Bloc decides together" in iron["greeting"]
    # Latest discussions per pact, bounded, newest first.
    recent = iron["recent_discussions"]
    assert len(recent) == 3
    assert recent[0]["created_at"] > recent[1]["created_at"] \
        > recent[2]["created_at"]
    assert len(recent[0]["log"]) == 5
    assert recent[0]["log"][-1]["text"] == "log 5.7"
    assert iron["discussion_log"]
    assert len(iron["discussion_log"]) <= 8
    assert human["recent_discussions"][0]["status"] == \
        "pending_leader"
    # Aggregate memory: counters/relationship/promises summed.
    memory = iron["memory"]
    assert memory["records"] == 2
    assert memory["counters"] == {
        "discussions": 4, "accepted": 2, "declined": 2,
        "countered": 1, "executed": 1, "messages": 3}
    assert memory["relationship"] == {
        "average": 15.0, "min": -10, "max": 40, "samples": 2}
    assert memory["grievances"] == 2
    assert memory["promises"] == {"made": 1, "kept": 1,
                                   "broken": 1, "blocked": 0}
    assert human["memory"]["records"] == 0
    assert human["memory"]["relationship"]["average"] is None
    # No member/leader ids anywhere in the payload.
    keys = set(_all_keys(data))
    assert "member_id" not in keys and "leader_id" not in keys
    dumped = json.dumps(data)
    for uid in ('"111"', '"333"', '"222"', '"444"',
                "bot:leaderland"):
        assert uid not in dumped


# ------------------------------------------------------- talk form

def test_leaders_talk_form_logged_in_posts_to_discussion(dash):
    dashboard, client = dash
    _login(dash)
    page = client.get("/leaders")
    assert page.status_code == 200
    text = page.data.decode()
    assert 'id="talk-form"' in text
    assert "/api/app/discussion" in text
    assert "Logged in as Tester" in text
    csrf = re.search(r'CSRF_TOKEN="([^"]+)"', text).group(1)
    headers = {"X-CSRF-Token": csrf}
    opened = client.post("/api/app/discussion",
                         json={"action": "open"}, headers=headers)
    assert opened.status_code == 200, opened.data
    opened = opened.get_json()
    assert opened["ok"] is True
    assert opened["leader"]["name"] == "Leaderland"
    assert "Iron Bloc decides together" in opened["greeting"]
    created = client.post(
        "/api/app/discussion",
        json={"action": "create", "topic": "message",
              "message": "thank you, loyal friend"},
        headers=headers)
    assert created.status_code == 200, created.data
    created = created.get_json()
    assert created["ok"] is True
    assert created["discussion"]["reply"]
    assert created["discussion"]["leader_is_bot"] is True
    # The new discussion lands in the leaders roster (cache aside).
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)
    data = client.get("/api/leaders").get_json()
    iron = data["leaders"][0]
    assert iron["recent_discussions"][0]["topic"] == "message"
    assert iron["memory"]["counters"]["messages"] >= 4


# ------------------------------------------------- empty / DB-down

def test_leaders_empty_db_graceful(empty_dash):
    _dashboard, client = empty_dash
    page = client.get("/leaders")
    assert page.status_code == 200
    assert b"No pacts yet" in page.data
    assert b".link" in page.data  # logged-out hint still shows
    data = client.get("/api/leaders").get_json()
    assert data["leaders"] == [] and data["count"] == 0
    assert data["bot_count"] == 0 and data["human_count"] == 0
    assert data["database_available"] is True
    assert data["notice"] is None


def test_leaders_db_down_graceful(dash, monkeypatch):
    dashboard, client = dash
    monkeypatch.setattr(dashboard, "db", None)
    monkeypatch.setattr(dashboard, "civ_manager", None)
    monkeypatch.setattr(dashboard, "initialize_services",
                        lambda: (None, None))
    dashboard._LEADERS_CACHE.update(value=None, ts=0.0, db_id=None)
    page = client.get("/leaders")
    assert page.status_code == 200
    assert b"Database unavailable" in page.data
    data = client.get("/api/leaders").get_json()
    assert data["database_available"] is False
    assert data["leaders"] == [] and data["count"] == 0
    assert "Database unavailable" in data["notice"]


# ------------------------------------------- /app panel + JS parse

def test_activity_discussion_panel_prominence_and_nav(dash):
    _dashboard, client = dash
    html = client.get("/app").data.decode()
    assert 'href="../../leaders"' in html
    # Discussion panel is first inside diplomacyPanel.
    diplomacy = html.split("function diplomacyPanel()")[1]
    assert diplomacy.index("discussionPanel()") < \
        diplomacy.index("Diplomacy actions")
    # Greeting + leader reply render as prominent quote blocks.
    assert "leaderQuote(d.leader.name,d.greeting)" in html
    assert "leaderQuote((d&&d.leader&&d.leader.name)" in html
    assert "💬 " in html and " says" in html
    assert "leader-quote" in html
    # Discussion log shown when present in either payload.
    assert "discussionLog(m.recent_log)" in html
    assert "discussionLog(disc.log||r.log||r.recent_log)" in html


def test_index_nav_has_leaders_link():
    from pathlib import Path
    index = (Path(__file__).resolve().parent.parent
             / "web" / "templates" / "index.html").read_text(
                 encoding="utf-8")
    assert 'href="/leaders"' in index


@pytest.mark.skipif(shutil.which("node") is None,
                    reason="node not available")
def test_leaders_and_activity_js_parses(dash, tmp_path):
    _dashboard, client = dash
    _login(dash)
    for name, path in (("leaders", "/leaders"),
                       ("activity", "/app")):
        html = client.get(path).data.decode()
        scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
        assert scripts, name
        for i, script in enumerate(scripts):
            js = tmp_path / f"{name}.{i}.js"
            js.write_text(script, encoding="utf-8")
            result = subprocess.run(
                ["node", "--check", str(js)],
                capture_output=True, text=True)
            assert result.returncode == 0, (name, result.stderr)
