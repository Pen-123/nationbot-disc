"""Website attacking commands: /app Attack panel endpoints.

Auth (OAuth/.link session) + CSRF + same-origin + rate limit in
front of the real Discord justify/declare/tactics-launch callbacks
(bot/web_attack.py) — guards/cooldowns/campaign gate re-run
server-side, preview is the Discord .tactics plan verbatim.
"""
import re
from datetime import datetime, timedelta, timezone

import pytest

from test_integration_local import justify_ready, make_civ


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    make_civ(fake_client, 111, "Testland", gold=50000,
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


PAYLOAD = {"province": "Spain", "target_id": "222",
           "domain": "land", "formation": "concentrated",
           "level": 5}


def test_unauth_blocked(dash):
    _d, client = dash
    csrf = _csrf(client)
    for path, body in (
            ("/api/app/attack/preview", PAYLOAD),
            ("/api/app/attack/action",
             {"action": "attack", **PAYLOAD})):
        resp = client.post(path, json=body,
                           headers={"X-CSRF-Token": csrf})
        assert resp.status_code == 401, path
        assert resp.get_json()["login_required"] is True
    # Attack tab still renders with the login prompt.
    page = client.get("/app")
    assert b"Attack" in page.data
    assert b"Log in first (top bar) to attack" in page.data


def test_csrf_and_origin_required(dash):
    _d, client = dash
    csrf = _login(dash)
    # No CSRF token.
    resp = client.post("/api/app/attack/preview", json=PAYLOAD)
    assert resp.status_code == 403
    # Wrong CSRF token.
    resp = client.post("/api/app/attack/preview", json=PAYLOAD,
                       headers={"X-CSRF-Token": "forged"})
    assert resp.status_code == 403
    # Cross-site Origin even with a valid token.
    resp = client.post(
        "/api/app/attack/action",
        json={"action": "attack", **PAYLOAD},
        headers={"X-CSRF-Token": csrf,
                 "Origin": "https://evil.example"})
    assert resp.status_code == 403
    # Read-only guard still blocks everything else.
    assert client.post("/api/wars", json={}).status_code == 405


def test_preview_matches_discord_tactics(dash):
    dashboard, client = dash
    csrf = _login(dash)
    resp = client.post("/api/app/attack/preview", json=PAYLOAD,
                       headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 200, resp.data
    data = resp.get_json()
    assert data["target"] == {"id": "222", "name": "Other Empire",
                              "is_bot": False, "bot_tier": None}
    assert data["province"] == "Spain"
    assert data["feasible"] is True
    assert 0 < data["win_probability"] <= 1
    assert data["war"]["at_war"] is False
    assert data["war"]["can_justify"] is True
    assert data["campaign"]["province"] == "Spain"
    assert data["formation_options"]
    # Identical numbers to calling plan_offense directly with the
    # same inputs the Discord .tactics menu builds.
    from bot.tactics import plan_offense
    civ = dashboard.db.get_civilization("111")
    target = dashboard.db.get_civilization("222")
    plan = plan_offense(
        civ, target, level=5, domain="land",
        formation="concentrated",
        attacker_provinces=["France"],
        defender_provinces=["Spain"], at_war=False)
    assert data["win_probability"] == \
        plan["chosen_formation"]["probability"]
    assert data["land_win_probability"] == \
        plan["win_probability"]
    assert data["chosen_formation"]["own_losses"] == \
        plan["chosen_formation"]["own_losses"]
    # Invalid inputs are validated, not trusted.
    for bad in ({"domain": "space"}, {"level": 99},
                {"formation": "nope"}, {"strategy": "nope"}):
        resp = client.post("/api/app/attack/preview",
                           json={**PAYLOAD, **bad},
                           headers={"X-CSRF-Token": csrf})
        assert resp.status_code == 400, bad


def test_justify_declare_attack_flow(dash, fake_client):
    _d, client = dash
    csrf = _login(dash)

    def act(action, **extra):
        return client.post(
            "/api/app/attack/action",
            json={"action": action, **PAYLOAD, **extra},
            headers={"X-CSRF-Token": csrf})

    # Attack before war: real guard blocks, nothing charged.
    gold0 = fake_client.data["civilizations"]["111"][
        "resources"]["gold"]
    resp = act("attack")
    assert resp.status_code == 200
    assert resp.get_json()["blocked"] is True
    assert fake_client.data["civilizations"]["111"][
        "resources"]["gold"] == gold0
    # Justify (1 minute), declare too early blocked by real gate.
    resp = act("justify", goal="conquest")
    assert resp.get_json()["ok"] is True
    assert "Justifying" in resp.get_json()["text"]
    resp = act("declare")
    assert resp.get_json()["blocked"] is True
    assert "brewing" in resp.get_json()["text"]
    # Fast-forward the justification, declare for real.
    justify_ready(fake_client, 111, "222")
    resp = act("declare")
    data = resp.get_json()
    assert data["ok"] is True, data["text"]
    assert data["war"]["at_war"] is True
    # Launch: battle resolves, costs charged, campaign meter and
    # audit event recorded, cooldown now running.
    resp = act("attack")
    data = resp.get_json()
    assert data["ok"] is True, data["text"]
    assert "Victory" in data["text"] or "Defeat" in data["text"]
    assert data["campaign"]["province"] == "Spain"
    assert data["cooldown_seconds"] > 0
    civ = fake_client.data["civilizations"]["111"]
    # Spoils can exceed the attack cost on a win; the launched
    # attack is proven by history + cooldown, not net gold.
    assert len(civ.get("attack_history") or []) == 1
    events = [e for e in fake_client.data.get("events", {}).values()
              if e.get("event_type") == "web_attack"]
    assert events and events[-1]["effects"]["source"] == "web_app"
    # Immediate relaunch hits the shared 5s attack cooldown.
    resp = act("attack")
    assert resp.get_json()["blocked"] is True
    assert "wait" in resp.get_json()["text"].lower()


def test_truce_blocks_attack(dash, fake_client):
    _d, client = dash
    csrf = _login(dash)
    # At war, but a live truce is recorded on both civ docs.
    fake_client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "war_name": "Truce War"})
    until = (datetime.now(timezone.utc)
             + timedelta(hours=3)).isoformat()
    fake_client.data["civilizations"]["111"]["truces"] = {
        "222": until}
    fake_client.data["civilizations"]["222"]["truces"] = {
        "111": until}
    resp = client.post("/api/app/attack/preview", json=PAYLOAD,
                       headers={"X-CSRF-Token": csrf})
    war = resp.get_json()["war"]
    assert war["truce_until"] is not None
    assert war["can_attack"] is False
    gold0 = fake_client.data["civilizations"]["111"][
        "resources"]["gold"]
    resp = client.post(
        "/api/app/attack/action",
        json={"action": "attack", **PAYLOAD},
        headers={"X-CSRF-Token": csrf})
    data = resp.get_json()
    assert data["blocked"] is True
    assert "truce" in data["text"].lower()
    assert fake_client.data["civilizations"]["111"][
        "resources"]["gold"] == gold0


def test_bot_target_included(dash, fake_client):
    import random
    from bot import bot_countries as bc
    dashboard, client = dash
    bc.seed_bots(dashboard.db, rng=random.Random(1))
    csrf = _login(dash)
    egypt = bc.find_bot_by_name(dashboard.db, "Kingdom of Egypt")
    assert egypt
    province = (egypt.get("owned_territories") or [None])[0]
    resp = client.post(
        "/api/app/attack/preview",
        json={"province": province,
              "target_id": str(egypt["user_id"]),
              "domain": "land", "level": 5},
        headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 200, resp.data
    data = resp.get_json()
    assert data["target"]["is_bot"] is True
    assert data["target"]["name"] == "Kingdom of Egypt"


def test_rate_limit(dash, monkeypatch):
    dashboard, client = dash
    csrf = _login(dash)
    monkeypatch.setitem(dashboard._ATTACK_RATE_LIMITS,
                        "preview", (2, 60))
    for _ in range(2):
        resp = client.post("/api/app/attack/preview",
                           json=PAYLOAD,
                           headers={"X-CSRF-Token": csrf})
        assert resp.status_code == 200
    resp = client.post("/api/app/attack/preview", json=PAYLOAD,
                       headers={"X-CSRF-Token": csrf})
    assert resp.status_code == 429
