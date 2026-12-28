"""War livestream player + roadmap page/API tests."""
import pytest


def _seed(fake_client):
    for uid, name in ((111, "Testland"), (222, "Live Empire")):
        fake_client.seed("civilizations", str(uid), {
            "name": name, "ideology": "democracy",
            "region": "Europe",
            "resources": {"gold": 5000, "food": 1000},
            "population": {"citizens": 1000, "happiness": 80},
            "military": {"soldiers": 1000, "spies": 5},
            "territory": {"land_size": 600_000},
            "owned_territories": [], "union": None})
    fake_client.seed("wars", "war1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "war_name": "The Great Test War",
        "declared_at": "2026-12-28T10:00:00+00:00",
        "war_score": {"points": {"111": 30, "222": 20},
                      "battles": 2, "battles_log": []}})
    fake_client.seed("province_campaigns", "111__222__France", {
        "attacker_id": "111", "defender_id": "222",
        "province": "France", "progress": 50.0, "wins": 2,
        "losses": 0, "captured": False, "operation": "Op Test",
        "history": [
            {"ts": 1000, "won": True, "before": 0, "after": 25,
             "story": "Foothold in France."},
            {"ts": 2000, "won": True, "before": 25, "after": 50,
             "story": "Half of France contested."}]})


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    _seed(fake_client)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._PREVIEW_CACHE.clear()
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._PREVIEW_CACHE.clear()


def test_roadmap_data_shape():
    from bot.roadmap import roadmap_payload, roadmap_summary_lines
    payload = roadmap_payload()
    assert [s["id"] for s in payload["sections"]] == [
        "done", "in_progress", "next", "later"]
    assert payload["done"] >= 5 and payload["total"] > payload["done"]
    for section in payload["sections"]:
        for item in section["items"]:
            assert 0 <= item["progress"] <= 100
            assert item["status_label"]
    assert any("Alliance wars" in line
               for line in roadmap_summary_lines())


def test_roadmap_page_and_api(dash):
    _dashboard, client = dash
    page = client.get("/roadmap")
    assert page.status_code == 200
    assert b"Roadmap" in page.data
    assert b"Alliance wars" in page.data
    assert b'href="/roadmap"' in page.data  # nav
    data = client.get("/api/roadmap").get_json()
    assert data["sections"][0]["id"] == "done"
    assert data["overall_pct"] > 0


def test_war_frames_from_campaign_history(dash):
    _dashboard, client = dash
    war = client.get("/api/wars/war1").get_json()
    frames = war["frames"]
    # Declaration + 2 recorded offensives + Now.
    assert len(frames) == 4
    assert frames[1]["campaigns"][0]["progress"] == 25
    assert frames[2]["text"] == "Half of France contested."
    assert frames[-1]["label"] == "Now"
    assert war["preview_gif_url"] == "/api/wars/war1/preview.gif"
    assert war["live_url"] == "/wars/war1/live"
    assert war["preview_version"]


def test_war_live_player_page(dash):
    _dashboard, client = dash
    for path in ("/wars/war1/live", "/wars/war1"):
        page = client.get(path)
        assert page.status_code == 200
        assert b"War livestream" in page.data
        assert b"preview-gif" in page.data
        assert b'id="scrub"' in page.data
        assert b"Go live" in page.data
        assert b"warpreview" in page.data
    assert client.get("/wars/nope/live").status_code == 404


def test_preview_gif_endpoint_uses_war_preview(dash, monkeypatch):
    dashboard, client = dash
    calls = {}
    import bot.war_preview as war_preview
    monkeypatch.setattr(
        war_preview, "assemble_preview_data",
        lambda db, war: {"war_id": war["id"], "battles": 2})
    def fake_render(data):
        calls["rendered"] = data
        return b"GIF89a-fake"
    monkeypatch.setattr(war_preview, "render_war_preview_gif",
                        fake_render)
    resp = client.get("/api/wars/war1/preview.gif")
    assert resp.status_code == 200
    assert resp.mimetype == "image/gif"
    assert resp.data == b"GIF89a-fake"
    assert calls["rendered"]["war_id"] == "war1"
    # Cached by data hash: second hit does not re-render.
    calls.clear()
    assert client.get(
        "/api/wars/war1/preview.gif").status_code == 200
    assert "rendered" not in calls
    assert client.get(
        "/api/wars/nope/preview.gif").status_code == 404
