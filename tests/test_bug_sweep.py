"""Regression tests for the 2026-12-28 full bug sweep + advisor."""
import time

import pytest


def test_advisor_prompt_generated_catalogue():
    from bot.advisor import build_system_prompt, command_catalogue
    from bot.slash_commands import SLASH_GROUPS
    total, catalogue = command_catalogue()
    assert total == sum(len(c) for _d, c in SLASH_GROUPS.values())
    prompt = build_system_prompt("PLAYER STATE: provinces: 3")
    for group in SLASH_GROUPS:
        assert f"/{group}" in prompt
    for cmd in (".move", ".forcepeace", ".buildport", ".start",
                ".tutorial", ".expand", ".attack", ".warhelp"):
        assert cmd in prompt
    for number in ("15,000", "25,000", "5,000", "60%", "5 seconds"):
        assert number in prompt
    assert len(prompt) < 12000  # bounded
    assert "never invent" in prompt


def test_tunnel_url_validation(monkeypatch):
    from bot.tunnel import configured_dashboard_url
    monkeypatch.setenv("DASHBOARD_URL", "map.example.com")
    monkeypatch.delenv("WEBSITE_URL", raising=False)
    for var in ("RENDER", "RENDER_EXTERNAL_URL",
                "RENDER_EXTERNAL_HOSTNAME", "RENDER_SERVICE_ID"):
        monkeypatch.delenv(var, raising=False)
    assert configured_dashboard_url() is None
    monkeypatch.setenv("DASHBOARD_URL",
                       "HTTPS://map.example.com/some/path")
    assert configured_dashboard_url() == "https://map.example.com"
    monkeypatch.setenv("DASHBOARD_URL", "https://x.com/?a=b")
    assert configured_dashboard_url() is None


def test_dashboard_ttl_parse(monkeypatch):
    monkeypatch.setenv("MAP_CACHE_TTL", "not-a-number")
    import importlib
    import web.dashboard as dash
    importlib.reload(dash)
    assert dash.CACHE_TTL == 300
    monkeypatch.setenv("MAP_CACHE_TTL", "-50")
    importlib.reload(dash)
    assert dash.CACHE_TTL == 0
    monkeypatch.delenv("MAP_CACHE_TTL")
    importlib.reload(dash)


def test_resolve_bot_slug():
    from bot.bot_countries import resolve_target
    class DB:
        def get_civilization(self, cid):
            return {"name": "British Empire"} \
                if cid == "bot:british-empire" else None
    assert resolve_target(DB(), "bot:british-empire")[0] == \
        "bot:british-empire"
    assert resolve_target(DB(), "<@bot:british-empire>")[0] == \
        "bot:british-empire"
    assert resolve_target(DB(), "bot:nope") == (None, None)


def test_peace_cooldown_shared():
    from bot.ally_calls import peace_cooldown_left
    from datetime import timedelta
    from bot.utils import iso_utc, utcnow
    civ = {"peace_reject_cooldowns":
           {"bot:x": iso_utc(utcnow() + timedelta(minutes=30))}}
    left = peace_cooldown_left(civ, "bot:x")
    assert left is not None and 0 < left.total_seconds() <= 1800
    assert peace_cooldown_left(civ, "bot:y") is None
    assert peace_cooldown_left(None, "bot:x") is None


def test_map_render_normalizes_ownership():
    from bot.map_render import render_map_png
    png = render_map_png({123: None, "456": {"name": "X",
                                             "provinces": "France"}})
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert render_map_png(None)[:8] == b"\x89PNG\r\n\x1a\n"


def test_investment_persistence_roundtrip():
    from datetime import timedelta
    from bot import investments
    from bot.utils import iso_utc, utcnow
    docs = {}

    class Ref:
        def __init__(self, cid):
            self.cid = cid
        def set(self, data):
            docs[self.cid] = dict(data)
        def delete(self):
            docs.pop(self.cid, None)

    class Doc:
        def __init__(self, cid, data):
            self.id = cid
            self._data = data
            self.reference = Ref(cid)
        def to_dict(self):
            return dict(self._data)

    class Coll:
        def document(self, cid):
            return Ref(cid)
        def stream(self):
            return [Doc(k, v) for k, v in docs.items()]

    class Client:
        def collection(self, name):
            return Coll()

    class DB:
        client = Client()
        def create_document(self, coll, data):
            docs["inv1"] = dict(data)
            return "inv1"

    class Civ:
        gold = 0
        def update_resources(self, uid, delta):
            self.gold += delta["gold"]
            return True

    db, civ = DB(), Civ()
    inv_id = investments.create_investment(db, "42", 1000)
    assert inv_id in docs
    assert investments.settle_due(db, civ) == []  # not due
    docs[inv_id]["due_at"] = iso_utc(utcnow() - timedelta(minutes=1))
    settled = investments.settle_due(db, civ)
    assert len(settled) == 1 and settled[0][0] == "42"
    assert civ.gold > 0
    assert investments.settle_due(db, civ) == []  # no double-pay
