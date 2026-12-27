"""Dashboard identity: @username next to nations + server list.

Stored discord_username (creation/backfill) -> live snapshot
(main.py publishes guilds/usernames, zero DB) -> omit gracefully.
"""
from types import SimpleNamespace

import pytest

from bot.identity import UsernameRefresher


def _seed_civ(fake_client, uid, name, territories=(), **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": 5000, "food": 1000},
        "population": {"citizens": 1000, "happiness": 80},
        "military": {"soldiers": 100, "spies": 5},
        "territory": {"land_size": 600_000},
        "owned_territories": list(territories), "union": None,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    for province in territories:
        fake_client.seed("territories", province, {"owner_id": str(uid)})


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager

    _seed_civ(fake_client, 111, "Testland", ("France",),
              discord_username="storeduser",
              discord_display_name="Stored User")
    _seed_civ(fake_client, 222, "Live Empire", ("Spain",))
    _seed_civ(fake_client, 333, "Mysteryland", ("Italy",))
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager", CivilizationManager(db))
    monkeypatch.setattr(dashboard, "_MAP_CACHE",
                        {"key": None, "png": None, "ts": 0.0})
    dashboard._HOME_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._STATS_CACHE.update(value=None, ts=0.0)
    dashboard.clear_bot_snapshot()
    dashboard.BOT_STATE["connected"] = None
    yield dashboard, dashboard.app.test_client()
    dashboard.clear_bot_snapshot()
    dashboard.BOT_STATE["connected"] = None
    dashboard._HOME_CACHE.update(value=None, ts=0.0, db_id=None)


def _publish(dashboard):
    dashboard.publish_bot_snapshot(
        guilds=[{"name": "Alpha Server", "member_count": 1234,
                 "icon_url": None},
                {"name": "Beta Guild", "member_count": 56,
                 "icon_url": "https://cdn.example/icon.png"}],
        usernames={"222": {"username": "liveuser",
                           "display_name": "Live User"},
                   # Stored value must win over a stale live entry.
                   "111": {"username": "wronglive",
                           "display_name": "Wrong"}})


# ---------------------------------------------------------- fallback chain

def test_resolve_username_fallback_chain(dash):
    dashboard, _ = dash
    _publish(dashboard)
    assert dashboard.resolve_username(
        {"user_id": "111", "discord_username": "storeduser"})[0] \
        == "storeduser"
    assert dashboard.resolve_username({"user_id": "222"}) == \
        ("liveuser", "Live User")
    # Neither stored nor live: omit, never the raw user_id.
    assert dashboard.resolve_username({"user_id": "333"}) == (None, None)
    assert dashboard.resolve_username(None) == (None, None)
    assert dashboard.resolve_username({}) == (None, None)


# ------------------------------------------------------------- rendering

def test_homepage_username_and_servers(dash):
    dashboard, client = dash
    _publish(dashboard)
    page = client.get("/")
    assert page.status_code == 200
    assert b"Testland" in page.data and b"(@storeduser)" in page.data
    assert b"(@liveuser)" in page.data          # live snapshot fallback
    assert b"wronglive" not in page.data         # stored wins
    assert b"@333" not in page.data              # no raw id as username
    assert b"Alpha Server" in page.data
    assert b"Beta Guild" in page.data
    assert b"1,234 members" in page.data
    assert b"Servers" in page.data


def test_homepage_servers_offline_empty_state(dash):
    dashboard, client = dash
    # Bot never connected: honest empty state, page still fine.
    page = client.get("/")
    assert page.status_code == 200
    assert b"Server list unavailable" in page.data
    # Connected then disconnected: stale list must not linger.
    _publish(dashboard)
    assert b"Alpha Server" in client.get("/").data
    dashboard.clear_bot_snapshot()
    page = client.get("/")
    assert b"Alpha Server" not in page.data
    assert b"Server list unavailable" in page.data
    # Stored username still shows with the bot offline.
    assert b"(@storeduser)" in page.data


def test_overview_led_by_username(dash):
    dashboard, client = dash
    _publish(dashboard)
    page = client.get("/testland")
    assert page.status_code == 200
    assert b"Led by @storeduser" in page.data
    assert b"(Stored User)" in page.data
    page = client.get("/live-empire")
    assert b"Led by @liveuser" in page.data
    page = client.get("/mysteryland")
    assert page.status_code == 200 and b"Led by" not in page.data


def test_map_legend_and_tooltip_username(dash):
    dashboard, client = dash
    _publish(dashboard)
    page = client.get("/map")
    assert page.status_code == 200
    assert b"(@storeduser)" in page.data         # legend
    assert b"owner_username" in page.data        # tooltip JS uses it
    assert b"@liveuser" in page.data             # provinces JSON


# ------------------------------------------------------------------- APIs

def test_api_civilizations_username_field(dash):
    dashboard, client = dash
    _publish(dashboard)
    civs = {c["name"]: c for c in client.get("/api/civilizations")
            .get_json()}
    assert civs["Testland"]["username"] == "storeduser"
    assert civs["Testland"]["discord_username"] == "storeduser"
    assert civs["Live Empire"]["username"] == "liveuser"
    assert civs["Mysteryland"]["username"] is None


def test_api_ownership_owner_username(dash):
    dashboard, client = dash
    _publish(dashboard)
    payload = client.get("/api/ownership").get_json()
    owners = {o["name"]: o for o in payload["owners"]}
    assert owners["Testland"]["owner_username"] == "storeduser"
    assert owners["Live Empire"]["owner_username"] == "liveuser"
    assert owners["Mysteryland"]["owner_username"] is None
    assert payload["provinces"]["Île-de-France (France)"]["owner_username"] \
        == "storeduser"
    assert payload["provinces"]["Lazio (Italy)"]["owner_username"] is None


def test_health_guild_count(dash):
    dashboard, client = dash
    assert client.get("/health").get_json()["guilds"] == 0
    _publish(dashboard)
    assert client.get("/health").get_json()["guilds"] == 2


# ------------------------------------------------------- capture / backfill

def test_civ_creation_stores_username(db, fake_client):
    assert db.create_civilization(
        "999", "Newland", discord_username="newuser",
        discord_display_name="New User")
    civ = db.get_civilization("999")
    assert civ["discord_username"] == "newuser"
    assert civ["discord_display_name"] == "New User"
    # Legacy callers without identity still work.
    assert db.create_civilization("998", "Oldland")
    assert db.get_civilization("998")["discord_username"] is None


class _StubDB:
    def __init__(self, civ=None, breaker_open=False):
        self.civ = civ
        self.writes = []
        self.reads = 0
        self.breaker = SimpleNamespace(is_open=lambda: breaker_open)

    def get_civilization(self, user_id):
        self.reads += 1
        return self.civ

    def update_civilization(self, user_id, updates):
        self.writes.append((user_id, dict(updates)))
        if self.civ is not None:
            self.civ.update(updates)
        return True


def _author(uid=111, name="alice", display="Alice", bot=False):
    return SimpleNamespace(id=uid, name=name, display_name=display,
                           bot=bot)


def test_refresher_backfills_missing_and_throttles():
    now = [1000.0]
    stub = _StubDB(civ={"name": "Testland"})
    refresher = UsernameRefresher(stub, interval=86400,
                                  clock=lambda: now[0])
    assert refresher.maybe_refresh(_author()) is True
    assert stub.writes == [("111", {"discord_username": "alice",
                                     "discord_display_name": "Alice"})]
    # Spam within the window: no read, no write.
    assert refresher.maybe_refresh(_author()) is False
    assert stub.reads == 1 and len(stub.writes) == 1
    # Next day, unchanged: one read, still no write.
    now[0] += 86401
    assert refresher.maybe_refresh(_author()) is False
    assert stub.reads == 2 and len(stub.writes) == 1
    # Renamed: writes the change.
    now[0] += 86401
    assert refresher.maybe_refresh(
        _author(name="alice2", display="Alice Two")) is True
    assert stub.writes[-1][1]["discord_username"] == "alice2"


def test_refresher_skips_breaker_open_without_consuming_throttle():
    stub = _StubDB(civ={"name": "Testland"}, breaker_open=True)
    refresher = UsernameRefresher(stub, clock=lambda: 0.0)
    assert refresher.maybe_refresh(_author()) is False
    assert stub.reads == 0 and stub.writes == []
    stub.breaker = SimpleNamespace(is_open=lambda: False)
    assert refresher.maybe_refresh(_author()) is True  # retries at once


def test_refresher_no_civ_bot_and_failures_never_raise():
    refresher = UsernameRefresher(_StubDB(civ=None), clock=lambda: 0.0)
    assert refresher.maybe_refresh(_author()) is False
    assert refresher.maybe_refresh(_author(bot=True)) is False
    assert refresher.maybe_refresh(None) is False

    class ExplodingDB(_StubDB):
        def get_civilization(self, user_id):
            raise RuntimeError("firestore down")

    refresher = UsernameRefresher(ExplodingDB(), clock=lambda: 0.0)
    assert refresher.maybe_refresh(_author()) is False


def test_map_page_hoi4_panel_and_toggle(dash):
    dashboard, client = dash
    html = client.get("/map").get_data(as_text=True)
    for marker in ('id="mode-flags"', 'id="mode-colors"', 'id="panel"',
                   'id="world-map"', "drawLabels", "refreshLive",
                   "zoomAt", "pinchDist", "markerClusters",
                   "computeWarFront", "fitNation"):
        assert "textPath" not in html  # black-bar labels are gone
        assert marker in html, marker


def test_ownership_payload_includes_panel_stats(dash, fake_client):
    dashboard, client = dash
    fake_client.seed("navy", "111", {"frigate": 3, "destroyer": 1})
    fake_client.seed("airforce", "111", {"fighter": 5})
    payload = client.get("/api/ownership").get_json()
    owner = next(o for o in payload["owners"] if o["name"] == "Testland")
    stats = owner["stats"]
    assert stats["population"] == 1000
    assert stats["soldiers"] == 100
    assert stats["gold"] == 5000
    assert stats["happiness"] == 80
    assert stats["navy"] == 4
    assert stats["airforce"] == 5
    assert stats["is_bot"] is False


def test_map_png_flags_mode(dash):
    dashboard, client = dash
    colors = client.get("/map.png").data
    flags = client.get("/map.png?mode=flags").data
    assert colors[:8] == b"\x89PNG\r\n\x1a\n"
    assert flags[:8] == b"\x89PNG\r\n\x1a\n"
    assert flags != colors


def test_dashboard_is_read_only(dash):
    dashboard, client = dash
    assert client.post("/map").status_code == 405
    assert client.put("/api/ownership").status_code == 405
    assert client.delete("/").status_code == 405
    assert client.get("/map").status_code == 200
