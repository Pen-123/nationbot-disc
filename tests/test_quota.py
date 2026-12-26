"""Quota survival: 429 circuit breaker, stale serving, loop gating.

Fake 429s are injected by class name (ResourceExhausted) exactly how
firebase-admin surfaces them; breaker clock is fake/injected.
"""
import asyncio
import logging

import pytest

from bot.database import Database
from bot.quota import (QuotaCircuitBreaker, QuotaExceededError,
                       is_quota_error)
from conftest import FakeFirestoreClient


class ResourceExhausted(Exception):
    """Mimics google.api_core.exceptions.ResourceExhausted (429)."""
    code = 429


def make_db(client=None, clock=None):
    client = client or FakeFirestoreClient()
    now = clock if clock is not None else [0.0]
    breaker = QuotaCircuitBreaker(clock=lambda: now[0])
    return Database(client=client, cache_ttl=12, breaker=breaker), client, now


def seed_civ(client, uid=111, name="Testland"):
    client.seed("civilizations", str(uid), {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": 5000, "food": 1000, "wood": 100, "stone": 100},
        "population": {"citizens": 1000, "employed": 500,
                       "happiness": 80, "hunger": 0},
        "military": {"soldiers": 100, "spies": 5, "tech_level": 1},
        "territory": {"land_size": 600_000},
        "owned_territories": ["France"], "union": None, "bonuses": {},
    })


# ------------------------------------------------------------- detection
def test_is_quota_error_variants():
    assert is_quota_error(ResourceExhausted("Quota exceeded."))
    assert is_quota_error(Exception("429 RESOURCE_EXHAUSTED: quota"))
    assert is_quota_error(QuotaExceededError())
    err = Exception("boom"); err.code = 429
    assert is_quota_error(err)
    assert not is_quota_error(ValueError("nope"))
    assert not is_quota_error(None)


# --------------------------------------------------------------- breaker
def test_breaker_backoff_escalates_and_recovers():
    now = [0.0]
    breaker = QuotaCircuitBreaker(clock=lambda: now[0])
    assert not breaker.is_open()
    assert breaker.record_failure(ResourceExhausted()) is True
    assert breaker.is_open() and breaker.remaining_seconds() == 300
    # Repeat failures inside the window: no re-log, no extension.
    assert breaker.record_failure(ResourceExhausted()) is False
    assert breaker.remaining_seconds() == 300
    now[0] += 301  # half-open probe allowed
    assert not breaker.is_open()
    assert breaker.record_failure(ResourceExhausted()) is True
    assert breaker.remaining_seconds() == 900  # escalated 5 -> 15 min
    now[0] += 901
    breaker.record_failure(ResourceExhausted())
    assert breaker.remaining_seconds() == 3600  # capped at 60 min
    now[0] += 3601
    breaker.record_success()  # probe succeeded: fully closed/reset
    assert not breaker.is_open()
    breaker.record_failure(ResourceExhausted())
    assert breaker.remaining_seconds() == 300  # back to first step


def test_breaker_logs_once_per_window(caplog):
    now = [0.0]
    breaker = QuotaCircuitBreaker(clock=lambda: now[0])
    with caplog.at_level(logging.WARNING, logger="bot.quota"):
        for _ in range(5):
            breaker.note_error(ResourceExhausted("Quota exceeded"), "test")
    warnings = [r for r in caplog.records if "quota" in r.message.lower()]
    assert len(warnings) == 1


# ------------------------------------------------------------ bulk reads
def test_bulk_stale_snapshot_served_without_query():
    db, client, now = make_db()
    seed_civ(client)
    assert db.get_all_civilizations()[0]["name"] == "Testland"
    reads = client.reads
    db.invalidate_bulk_cache("civilizations")  # a write happened
    # Loop-style read: snapshot younger than 15 min, zero queries.
    civs = db.get_all_civilizations(max_stale_age=900)
    assert civs[0]["name"] == "Testland" and client.reads == reads
    # Normal read still re-queries after invalidation (freshness kept).
    db.get_all_civilizations()
    assert client.reads == reads + 1


def test_bulk_quota_serves_stale_and_stops_querying():
    db, client, now = make_db()
    seed_civ(client)
    db.get_all_civilizations()  # prime snapshot
    db.invalidate_bulk_cache("civilizations")

    attempts = []
    real_collection = client.collection

    def exploding(name):
        attempts.append(name)
        raise ResourceExhausted("Quota exceeded.")

    client.collection = exploding
    civs = db.get_all_civilizations()  # 429 -> stale, breaker opens
    assert civs[0]["name"] == "Testland"
    assert db.breaker.is_open()
    civs = db.get_all_civilizations()  # breaker open: NO new attempt
    assert civs[0]["name"] == "Testland"
    assert len(attempts) == 1  # <=1 query attempt per backoff window
    now[0] += 301  # window over: probe allowed again
    client.collection = real_collection
    assert db.get_all_civilizations()[0]["name"] == "Testland"
    assert not db.breaker.is_open()  # success closed it


def test_bulk_quota_no_stale_raises_friendly():
    db, client, _now = make_db()

    def exploding(name):
        raise ResourceExhausted("Quota exceeded.")

    client.collection = exploding
    with pytest.raises(QuotaExceededError):
        db.get_all_civilizations()
    with pytest.raises(QuotaExceededError):
        db.get_all_territories()


def test_get_civilization_quota_raises_not_none():
    db, client, _now = make_db()
    seed_civ(client)

    def exploding(name):
        raise ResourceExhausted("Quota exceeded.")

    client.collection = exploding
    with pytest.raises(QuotaExceededError):
        db.get_civilization("111")


def test_command_error_quota_friendly():
    from discord.ext import commands
    from bot.utils import describe_command_error
    msg, unexpected = describe_command_error(
        commands.CommandInvokeError(QuotaExceededError()))
    assert "quota" in msg.lower() and not unexpected


# -------------------------------------------------------------- dashboard
@pytest.fixture
def dashboard_env(monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    db, client, now = make_db()
    seed_civ(client)
    client.seed("territories", "France", {"owner_id": "111"})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager", CivilizationManager(db))
    dashboard._HOME_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._STATS_CACHE.update(value=None, ts=0.0)
    dashboard._LIST_CACHE.clear()
    return dashboard, db, client, now


def test_dashboard_homepage_cached_and_quota_notice(dashboard_env):
    dashboard, db, client, _now = dashboard_env
    http = dashboard.app.test_client()
    page = http.get("/")
    assert page.status_code == 200 and b"Testland" in page.data
    reads = client.reads
    page = http.get("/")  # bundle cache: zero new queries
    assert page.status_code == 200 and client.reads == reads
    # Quota hits: stale bundle + honest notice, still 200, no queries.
    db.breaker.record_failure(ResourceExhausted())
    dashboard._HOME_CACHE["ts"] = 0.0  # force expiry
    page = http.get("/")
    assert page.status_code == 200
    assert b"quota" in page.data.lower()
    assert b"Testland" in page.data  # stale, not fake-empty
    assert client.reads == reads
    health = http.get("/health").get_json()
    assert health["status"] == "degraded"
    assert health["database"] == "quota_exceeded"
    assert health["quota_breaker_open"] is True


def test_dashboard_homepage_quota_no_cache_still_200(dashboard_env):
    dashboard, db, client, _now = dashboard_env
    db.breaker.record_failure(ResourceExhausted())
    http = dashboard.app.test_client()
    reads = client.reads
    page = http.get("/")
    assert page.status_code == 200
    assert b"quota" in page.data.lower()
    assert client.reads == reads  # zero queries while breaker open


def test_dashboard_routes_and_404_nav(dashboard_env):
    dashboard, db, client, _now = dashboard_env
    http = dashboard.app.test_client()
    for route in ("/", "/map", "/market", "/auctions", "/testland",
                  "/country/testland", "/api/stats", "/api/civilizations",
                  "/api/events", "/api/ownership", "/health"):
        assert http.get(route).status_code == 200, route
    assert http.get("/map.png").status_code == 200
    missing = http.get("/no-such-country-xyz")
    assert missing.status_code == 404
    assert b'href="/map"' in missing.data  # helpful nav links
    home = http.get("/")
    for link in (b'href="/map"', b'href="/market"', b'href="/auctions"'):
        assert link in home.data


# ------------------------------------------------------------------ loops
def test_auction_sweep_idle_zero_queries():
    from types import SimpleNamespace
    from bot.commands.auction import AuctionCog
    db, client, _now = make_db()
    bot = SimpleNamespace(db=db)
    cog = AuctionCog(bot)
    assert asyncio.run(cog.settle_expired_once()) == []
    reads = client.reads
    assert reads >= 1  # first sweep queried once
    for _ in range(5):  # idle: next-end cache gates all queries
        assert asyncio.run(cog.settle_expired_once()) == []
    assert client.reads == reads


def test_happiness_passed_civ_zero_doc_reads():
    from bot.civilization import CivilizationManager
    db, client, _now = make_db()
    seed_civ(client)
    # Mid happiness: no flee/desert/growth branch fires (those write).
    client.data["civilizations"]["111"]["population"]["happiness"] = 50
    manager = CivilizationManager(db)
    civ = db.get_all_civilizations()[0]
    doc_reads = client.doc_reads
    manager.apply_happiness_effects("111", civ=civ)
    assert client.doc_reads == doc_reads  # bulk dict used, no re-read


def test_merged_extra_economy_one_stream():
    db, client, _now = make_db()
    client.seed("extra_economy", "111",
                {"inventory": ["crypto_miner"], "products": {"messenger": "flop"}})
    reads = client.reads
    inventories, products = db.get_all_extra_economy()
    assert client.reads == reads + 1  # one stream, not two
    assert inventories == {"111": ["crypto_miner"]}
    assert products == {"111": {"messenger": "flop"}}
