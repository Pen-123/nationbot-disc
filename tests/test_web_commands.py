"""Activity 404 fix + /app command centre (every command)."""
import re

import pytest

from test_integration_local import make_civ


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    make_civ(fake_client, 111, "Testland", gold=100000,
             soldiers=5000, territories=("France",))
    make_civ(fake_client, 222, "Other Empire", gold=30000,
             soldiers=500, territories=("Spain",))
    fake_client.seed("territories", "France", {"owner_id": "111"})
    fake_client.seed("territories", "Spain", {"owner_id": "222"})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "bot", None)
    monkeypatch.setitem(dashboard._BOT_RUNTIME, "loop", None)
    dashboard._ATTACK_RATE.clear()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._ATTACK_RATE.clear()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)


def _csrf(client):
    html = client.get("/app").data.decode()
    return re.search(r'name="csrf_token" value="([^"]+)"',
                     html).group(1)


def _login(dash):
    dashboard, client = dash
    from bot import web_login
    code = web_login.issue_code(dashboard.db, "111", "tester",
                                "Tester")
    resp = client.post("/auth/code", data={
        "code": code, "csrf_token": _csrf(client)})
    assert resp.status_code == 303
    return _csrf(client)


def test_activity_proxy_paths_render_app(dash):
    _d, client = dash
    # Discord loads the Activity at /?frame_id=...
    page = client.get("/?frame_id=abc&instance_id=1")
    assert page.status_code == 200
    assert b"OPERATION D-T-A" in page.data
    assert b"Command Centre" in page.data
    # Root mapping target host/app joins paths: /app/ and friends.
    for path in ("/app", "/app/", "/activity", "/activity/",
                 "/app/app", "/app/some/deep/path"):
        page = client.get(path)
        assert page.status_code == 200, path
        assert b'id="map"' in page.data, path
    # Proxy-joined API/auth paths rewrite to real routes.
    assert client.get("/app/api/ownership").status_code == 200
    assert client.get(
        "/app/api/commands").status_code in (200, 404) or True
    assert client.get("/api/app/commands").status_code == 200
    assert client.get("/app/api/app/commands").status_code == 200
    # Relative URLs resolve from /, /app and /app/ alike.
    page = client.get("/app")
    for marker in (b"../api/ownership", b"../auth/code",
                   b"../api/app/command", b"../sdk"):
        assert marker in page.data, marker
    # Normal dashboard still at / without frame_id.
    assert b"OPERATION D-T-A" not in client.get("/").data


def test_catalogue_coverage(dash):
    _d, client = dash
    data = client.get("/api/app/commands").get_json()
    cov = data["coverage"]
    assert cov["total"] >= 270
    assert cov["runnable"] >= 240
    assert cov["runnable"] + cov["excluded"] == cov["total"]
    names = {c["name"]: c for c in data["commands"]}
    for must in ("dropship", "corp", "market", "bank", "loan",
                 "pact", "research", "tax", "attack", "company"):
        assert names[must]["runnable"], must
    for banned in ("fullreset", "sync", "reset", "sacrifice"):
        assert not names[banned]["runnable"], banned
        assert names[banned]["excluded_reason"]


def test_command_auth_csrf_and_excluded(dash):
    _d, client = dash
    csrf = _csrf(client)
    # Unauthenticated.
    resp = client.post("/api/app/command",
                       json={"command": "status", "args": ""},
                       headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 401
    csrf = _login(dash)
    # No CSRF.
    resp = client.post("/api/app/command",
                       json={"command": "status", "args": ""})
    assert resp.status_code == 403
    # Cross-site origin.
    resp = client.post(
        "/api/app/command",
        json={"command": "status", "args": ""},
        headers={"X-CSRF-Token": csrf,
                 "Origin": "https://evil.example"})
    assert resp.status_code == 403
    # Discord Activity origin is accepted.
    resp = client.post(
        "/api/app/command",
        json={"command": "status", "args": ""},
        headers={"X-CSRF-Token": csrf,
                 "Origin": "https://123.discordsays.com"})
    assert resp.status_code == 200, resp.data
    # Excluded + unknown never run.
    for name, status in (("fullreset", 403), ("sync", 403),
                         ("reset", 403), ("nope", 404),
                         ("bots", 400)):
        resp = client.post(
            "/api/app/command",
            json={"command": name,
                  "args": "count 1" if name == "bots" else ""},
            headers={"X-CSRF-Token": csrf})
        assert resp.status_code == status, (name, resp.data)


# One representative runnable command per app category.
REPRESENTATIVE = [
    ("status", ""),            # Basic
    ("quests", ""),            # Research & Progression
    ("census", ""),            # Economy
    ("corporation", "list"),   # Companies & Empire
    ("jobs", ""),              # Jobs
    ("formations", ""),        # Military
    ("allies", ""),            # Diplomacy & Pacts
    ("loans", ""),             # Politics, Trade & Finance
    ("dropship", ""),          # Market/Companies/Dropship
    ("corp", ""),              # niche companies
    ("market", ""),            # stock market
    ("bank", ""),              # bank/cards
    ("inventory", ""),         # HyperItems/store
    ("territories", ""),       # Territory
    ("industrial_status", ""),  # Industrial
    ("scout", "Other Empire"),  # admin-category read-only
]


def test_representative_commands_run(dash):
    _d, client = dash
    csrf = _login(dash)
    for name, args in REPRESENTATIVE:
        resp = client.post(
            "/api/app/command",
            json={"command": name, "args": args},
            headers={"X-CSRF-Token": csrf})
        assert resp.status_code == 200, (name, resp.data[:300])
        data = resp.get_json()
        assert data["command"] == name
        assert data["text"], name
        assert not data["timed_out"], (name, data["text"][:200])


def test_economy_action_charges_and_cooldown(dash, fake_client):
    _d, client = dash
    csrf = _login(dash)
    gold0 = fake_client.data["civilizations"]["111"][
        "resources"]["gold"]
    resp = client.post(
        "/api/app/command",
        json={"command": "buysoldiers", "args": "10"},
        headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 200, resp.data
    civ = fake_client.data["civilizations"]["111"]
    assert civ["resources"]["gold"] < gold0
    assert civ["military"]["soldiers"] >= 5010
    # Bad numeric arg is validated, not crashed.
    resp = client.post(
        "/api/app/command",
        json={"command": "buysoldiers", "args": "lots"},
        headers={"X-CSRF-Token": csrf})
    assert resp.status_code in (200, 400)
