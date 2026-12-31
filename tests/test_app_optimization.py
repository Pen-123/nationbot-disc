"""Whole-/app optimization: slim polls, lazy geometry/catalogue,
ETag/cache headers, batched canvas rendering markers."""
import json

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
    dashboard._OWNERSHIP_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._OWNERSHIP_CACHE.update(value=None, ts=0.0, db_id=None)


def test_app_html_no_inline_geometry_or_catalogue(dash):
    _d, client = dash
    html = client.get("/app").get_data(as_text=True)
    # Geometry (~160KB) and catalogue (~51KB) are lazy endpoints now.
    assert "api/map/geometry" in html
    assert "api/app/commands" in html
    assert len(html) < 120_000


def test_geometry_endpoint_cached_and_etag(dash):
    _d, client = dash
    resp = client.get("/api/map/geometry")
    assert resp.status_code == 200
    assert "max-age=86400" in resp.headers["Cache-Control"]
    data = resp.get_json()
    assert len(data["countries"]) > 200
    again = client.get(
        "/api/map/geometry",
        headers={"If-None-Match": resp.headers["ETag"]})
    assert again.status_code == 304
    assert again.data == b""


def test_commands_endpoint_etag(dash):
    _d, client = dash
    resp = client.get("/api/app/commands")
    assert resp.status_code == 200
    assert len(resp.get_json()["commands"]) > 200
    again = client.get(
        "/api/app/commands",
        headers={"If-None-Match": resp.headers["ETag"]})
    assert again.status_code == 304


def test_ownership_slim_shape_and_version(dash):
    dashboard, client = dash
    full = client.get("/api/ownership").get_json()
    slim_resp = client.get("/api/ownership?slim=1")
    slim = slim_resp.get_json()
    assert slim["version"]
    synthetic = {"owners": [{
        "id": "1", "name": "A", "slug": "a",
        "owner_username": "u", "owner_usernames": ["u"],
        "color": "#fff", "flag": "data:image/png;base64," + "A" * 2000,
        "pact": None, "province_count": 1, "provinces": ["France"],
        "stats": {}, "markers": []}],
        "provinces": {"France": {
            "owner_id": "1", "owner_name": "A",
            "owner_username": "u", "owner_usernames": ["u"],
            "slug": "a", "color": "#fff", "pact_name": "",
            "pact_color": "", "flag_owner": "1", "rebel": False}},
        "markers": [], "unowned_color": "#888",
        "database_available": True}
    assert len(json.dumps(dashboard._slim_ownership(synthetic))) \
        < len(json.dumps(synthetic)) // 2
    for owner in slim["owners"]:
        assert "flag" not in owner
        assert "slug" not in owner
        assert "markers" not in owner
    for info in slim["provinces"].values():
        assert set(info) == {"owner_id", "owner_name", "color",
                             "rebel"}
    again = client.get(
        "/api/ownership?slim=1",
        headers={"If-None-Match": slim_resp.headers["ETag"]})
    assert again.status_code == 304
    # Version is stable for unchanged data, changes with data.
    assert dashboard._slim_ownership(full)["version"] == \
        slim["version"]


def test_wars_slim_shape(dash):
    _d, client = dash
    resp = client.get("/api/wars?status=ongoing&slim=1")
    data = resp.get_json()
    assert "version" in data and "alliance_wars" not in data
    for war in data["wars"]:
        assert set(war) == {"id", "name", "status", "attacker",
                            "defender", "score"}
        assert set(war["score"]) == {
            "attacker_points", "defender_points",
            "attacker_pct", "battles"}


def test_client_render_optimization_markers(dash):
    _d, client = dash
    html = client.get("/app").get_data(as_text=True)
    for marker in (
            "requestAnimationFrame",      # rAF-coalesced draws
            "colorPaths",                 # batched colour fills
            "addPath",                    # combined Path2D batches
            "provinceByName",             # O(1) lookups
            "bbox cull",                  # pick culling
            "resizeDebounced",            # debounced resize
            "document.hidden",            # no background polls
            "ownership?slim=1",           # slim poll
            "wars?status=ongoing&slim=1",
            "ownChanged",                 # version-skipped rerender
            "ensureCommands",             # lazy catalogue
            "Show more",                  # capped command DOM rows
            "one label per nation",       # label culling/dedupe
    ):
        assert marker in html, marker
    # Old per-frame linear scans / full redraw paths are gone.
    assert "provinces.find" not in html
    assert "setInterval(draw" not in html
    assert "setInterval(clock,1000)" not in html
