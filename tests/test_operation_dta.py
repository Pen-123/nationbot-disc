"""Operation D-T-A: /app Activity map routes + OAuth exchange."""
import re
import shutil
import subprocess

import pytest


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    fake_client.seed("civilizations", "111", {
        "name": "Testland", "ideology": "democracy",
        "resources": {"gold": 5000},
        "population": {"citizens": 1000, "happiness": 80},
        "military": {"soldiers": 500, "tech_level": 3},
        "owned_territories": ["France"], "union": None})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)


def test_app_and_activity_render(dash, monkeypatch):
    _d, client = dash
    monkeypatch.delenv("DISCORD_CLIENT_ID", raising=False)
    for path in ("/app", "/activity"):
        page = client.get(path)
        assert page.status_code == 200
        for marker in (b"OPERATION D-T-A", b'id="map"',
                       b"Diplomacy", b"Economy", b"Military",
                       b"Active fronts", b"/api/ownership",
                       b"/api/wars", b"frame_id",
                       b"/sdk"):
            assert marker in page.data, (path, marker)
        # No secret material ever rendered.
        assert b"CLIENT_SECRET" not in page.data


def test_activity_config_public_only(dash, monkeypatch):
    _d, client = dash
    monkeypatch.setenv("DISCORD_CLIENT_ID", "123456")
    monkeypatch.setenv("DISCORD_CLIENT_SECRET", "shh-secret")
    data = client.get("/api/activity/config").get_json()
    assert data == {"client_id": "123456",
                    "activity_enabled": True,
                    "oauth_enabled": True,
                    "scopes": ["identify"]}
    assert "shh-secret" not in str(data)
    page = client.get("/app")
    assert b"123456" in page.data
    assert b"shh-secret" not in page.data


def test_token_exchange_env_gated_and_secure(dash, monkeypatch):
    dashboard, client = dash
    monkeypatch.delenv("DISCORD_CLIENT_ID", raising=False)
    monkeypatch.delenv("DISCORD_CLIENT_SECRET", raising=False)
    assert client.post("/api/activity/token",
                       json={"code": "abc"}).status_code == 503
    monkeypatch.setenv("DISCORD_CLIENT_ID", "123456")
    monkeypatch.setenv("DISCORD_CLIENT_SECRET", "shh-secret")
    assert client.post("/api/activity/token",
                       json={}).status_code == 400
    seen = {}
    monkeypatch.setattr(
        dashboard, "_discord_token_exchange",
        lambda code: seen.update(code=code) or "tok-xyz")
    resp = client.post("/api/activity/token", json={"code": "abc"})
    assert resp.status_code == 200
    assert resp.get_json() == {"access_token": "tok-xyz"}
    assert resp.headers["Cache-Control"] == "no-store"
    assert seen == {"code": "abc"}
    # Read-only guard still blocks every other POST.
    assert client.post("/api/wars", json={}).status_code == 405
    assert client.post("/app", json={}).status_code == 405


def test_activity_js_syntax(dash):
    _d, client = dash
    html = client.get("/app").data.decode()
    scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
    assert scripts
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    for script in scripts:
        # Parse-only check (top-level await in the SDK loader
        # means Function() would reject it; vm.SourceTextModule
        # parses module syntax without executing).
        proc = subprocess.run(
            [node, "--experimental-vm-modules", "-e",
             "const vm=require('vm');"
             "new vm.SourceTextModule("
             "require('fs').readFileSync(0,'utf8'))"],
            input=script.encode(), capture_output=True)
        assert proc.returncode == 0, proc.stderr.decode()[:500]


def _csrf(client):
    html = client.get("/app").data.decode()
    return re.search(r'name="csrf_token" value="([^"]+)"',
                     html).group(1)


def test_website_oauth_login_flow(dash, monkeypatch):
    dashboard, client = dash
    monkeypatch.setenv("DISCORD_CLIENT_ID", "123456")
    monkeypatch.setenv("DISCORD_CLIENT_SECRET", "shh-secret")
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    page = client.get("/app")
    assert b"Login with Discord" in page.data
    assert b".link code" in page.data
    start = client.get("/auth/discord")
    assert start.status_code == 303
    location = start.headers["Location"]
    assert location.startswith(
        "https://discord.com/oauth2/authorize?")
    assert "redirect_uri=https%3A%2F%2Fmap.example.com" \
           "%2Fauth%2Fdiscord%2Fcallback" in location
    assert "scope=identify" in location
    state = re.search(r"state=([^&]+)", location).group(1)
    cookie = start.headers.get("Set-Cookie", "")
    assert "nb_oauth_state=" in cookie and "HttpOnly" in cookie
    # Wrong state = CSRF rejection, no session.
    bad = client.get(
        f"/auth/discord/callback?code=abc&state=wrong")
    assert "login=bad_state" in bad.headers["Location"]
    assert b"Logout" not in client.get("/app").data
    seen = {}
    monkeypatch.setattr(
        dashboard, "_discord_token_exchange",
        lambda code, redirect_uri=None: seen.update(
            code=code, redirect_uri=redirect_uri) or "tok")
    monkeypatch.setattr(
        dashboard, "_discord_fetch_user",
        lambda token: {"user_id": "111", "username": "tester",
                       "display_name": "Tester"})
    # Fresh state (the bad attempt cleared the cookie).
    start = client.get("/auth/discord")
    state = re.search(r"state=([^&]+)",
                      start.headers["Location"]).group(1)
    done = client.get(
        f"/auth/discord/callback?code=abc&state={state}")
    assert done.status_code == 303
    assert seen == {"code": "abc", "redirect_uri":
                    "https://map.example.com/auth/discord/callback"}
    set_cookie = done.headers.get("Set-Cookie", "")
    assert "nb_session=" in set_cookie and "HttpOnly" in set_cookie
    assert "shh-secret" not in set_cookie
    page = client.get("/app")
    assert b"Discord: Tester" in page.data
    assert b"Logout" in page.data
    # Logout needs CSRF, then session is gone.
    assert client.post("/auth/logout", data={}).status_code == 303
    assert b"Logout" in client.get("/app").data
    out = client.post("/auth/logout",
                      data={"csrf_token": _csrf(client)})
    assert "login=logged_out" in out.headers["Location"]
    assert b"Logout" not in client.get("/app").data


def test_oauth_unconfigured_falls_back_to_code(dash, monkeypatch):
    _d, client = dash
    monkeypatch.delenv("DISCORD_CLIENT_ID", raising=False)
    monkeypatch.delenv("DISCORD_CLIENT_SECRET", raising=False)
    resp = client.get("/auth/discord")
    assert "login=oauth_unconfigured" in resp.headers["Location"]
    page = client.get("/app")
    assert b"Login with Discord" not in page.data
    assert b".link code" in page.data


def test_link_code_login_one_time_hashed(dash, fake_client):
    from bot import web_login
    _d, client = dash
    fake_client.seed("territories", "France", {"owner_id": "111"})
    code = web_login.issue_code(_d.db, "111", "tester", "Tester")
    assert re.fullmatch(r"[A-Z2-9]{4}-[A-Z2-9]{4}", code)
    stored = fake_client.data["web_login_codes"]
    assert len(stored) == 1
    digest, doc = next(iter(stored.items()))
    assert code.replace("-", "") not in digest
    assert code not in str(doc)          # plain code never stored
    assert doc["user_id"] == "111"
    # No CSRF token = rejected, code not consumed.
    resp = client.post("/auth/code", data={"code": code})
    assert "login=bad_state" in resp.headers["Location"]
    assert len(fake_client.data["web_login_codes"]) == 1
    # Cross-site Origin rejected too.
    resp = client.post("/auth/code",
                       data={"code": code,
                             "csrf_token": _csrf(client)},
                       headers={"Origin": "https://evil.example"})
    assert "login=bad_state" in resp.headers["Location"]
    # Correct code (lowercase, no hyphen) logs in, shows nation.
    resp = client.post(
        "/auth/code",
        data={"code": code.replace("-", "").lower(),
              "csrf_token": _csrf(client)})
    assert resp.status_code == 303
    assert resp.headers["Location"].endswith("/app")
    page = client.get("/app")
    assert b"Discord: Tester" in page.data
    assert b"Testland" in page.data
    # One-time: same code again is dead.
    client.post("/auth/logout",
                data={"csrf_token": _csrf(client)})
    resp = client.post("/auth/code",
                       data={"code": code,
                             "csrf_token": _csrf(client)})
    assert "login=bad_code" in resp.headers["Location"]
    assert b"Logout" not in client.get("/app").data


def test_link_code_expiry_replace_and_rate_limit(dash, fake_client):
    import time as _time
    from bot import web_login
    dashboard, client = dash
    old = web_login.issue_code(dashboard.db, "111", "tester")
    new = web_login.issue_code(dashboard.db, "111", "tester")
    assert old != new
    assert len(fake_client.data["web_login_codes"]) == 1
    assert web_login.redeem_code(dashboard.db, old) is None
    expired = web_login.issue_code(
        dashboard.db, "222", "ghost",
        now=_time.time() - web_login.CODE_TTL_SECONDS - 1)
    assert web_login.redeem_code(dashboard.db, expired) is None
    assert web_login.redeem_code(dashboard.db, "!!!!") is None
    # Rate limit: 10 failures from one IP locks the form briefly.
    dashboard._CODE_FAILURES.clear()
    csrf = _csrf(client)
    for _ in range(10):
        resp = client.post("/auth/code",
                           data={"code": "AAAA-AAAA",
                                 "csrf_token": csrf})
        assert "login=bad_code" in resp.headers["Location"]
    resp = client.post("/auth/code",
                       data={"code": new, "csrf_token": csrf})
    assert "login=rate_limited" in resp.headers["Location"]
    dashboard._CODE_FAILURES.clear()


def test_session_cookie_tamper_rejected(dash):
    _d, client = dash
    client.set_cookie("nb_session", "forged.value")
    page = client.get("/app")
    assert b"Logout" not in page.data
    assert b".link code" in page.data
