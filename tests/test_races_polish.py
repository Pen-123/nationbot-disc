"""Leftover races/polish round: union shared-pool double-spend,
peace-accept escrow rollback, starter-grant top-up clobber,
tunnel bad-token fallback, dashboard malformed docs, and
MaxConcurrency/Forbidden error wording.

Concurrency note: the fake Firestore applies transaction writes
immediately with no locking, unlike real Firestore (retry on
contention) and the Turso shim (client lock held for the whole
transaction callback). Threaded tests therefore wrap the fake's
run_transaction in a lock to simulate the real backends; the
logic under test is that the balance check + write happen inside
one transaction over every member doc.
"""
import asyncio
import copy
import logging
import random
import threading
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from discord.ext import commands

import bot.tunnel as tunnel
from bot import starter_land
from bot.civilization import CivilizationManager
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.unions import UnionCommands
from bot.database import Database
from bot.utils import (describe_app_command_error,
                       describe_command_error)
from conftest import FakeFirestoreClient, FakeTransaction
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


def _locking_transactions(client):
    """Make the fake's transactions atomic like the real backends."""
    lock = threading.Lock()

    def run_transaction(fn):
        with lock:
            return fn(FakeTransaction())

    client.run_transaction = run_transaction


def _union_world(gold=1000):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    union = {"id": "u1", "name": "Unionia", "members": ["111", "222"]}
    for uid, name, terr in ((111, "Unionia", ("France",)),
                            (222, "Unionia", ("Spain",))):
        make_civ(client, uid, name, gold=gold, territories=terr,
                 union=copy.deepcopy(union), leaders=["111", "222"])
        client.seed("territories", terr[0], {"owner_id": str(uid)})
    bot = FakeBot(db)
    return client, db, bot


def _gold(client, uid):
    return client.data["civilizations"][str(uid)]["resources"]["gold"]


# ---------------------------------------------------------- 1. union pool

def test_union_two_members_cannot_double_spend_pool():
    client, db, bot = _union_world(gold=1000)
    _locking_transactions(client)
    UnionCommands(bot)  # installs merged-read hook
    results = []
    barrier = threading.Barrier(2)

    def spend(uid):
        barrier.wait(timeout=5)
        results.append(bot.civ_manager.spend_resources(
            uid, {"gold": 800}))

    threads = [threading.Thread(target=spend, args=(uid,))
               for uid in ("111", "222")]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    # Exactly one 800 spend fits in the 1000 pool; both member
    # copies agree afterwards.
    assert sorted(results) == [False, True]
    assert _gold(client, 111) == _gold(client, 222) == 200


def test_union_concurrent_earn_and_spend_both_land():
    client, db, bot = _union_world(gold=1000)
    _locking_transactions(client)
    UnionCommands(bot)
    barrier = threading.Barrier(2)

    def earn():
        barrier.wait(timeout=5)
        bot.civ_manager.update_resources("111", {"gold": 500})

    def spend():
        barrier.wait(timeout=5)
        bot.civ_manager.spend_resources("222", {"gold": 300})

    threads = [threading.Thread(target=earn),
               threading.Thread(target=spend)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert _gold(client, 111) == _gold(client, 222) == 1200


def test_union_spend_missing_resource_and_remove_gold_shared():
    client, db, bot = _union_world(gold=1000)
    cog = UnionCommands(bot)
    # A resource absent from the pool is 0, not free.
    assert not bot.civ_manager.spend_resources("111", {"gems": 1})
    assert cog._remove_gold("222", 250)
    assert _gold(client, 111) == _gold(client, 222) == 750
    assert not cog._remove_gold("111", 751)


def test_union_write_reaggregates_fresh_balances():
    """A spend between the caller's aggregate snapshot and
    _write_union must not be clobbered by the stale snapshot."""
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Aland", gold=1000, territories=("France",))
    make_civ(client, 222, "Bland", gold=500, territories=("Spain",))
    bot = FakeBot(db)
    cog = UnionCommands(bot)
    stale_agg = cog._aggregate(["111", "222"])  # gold 1500 snapshot
    assert bot.civ_manager.spend_resources("111", {"gold": 400})
    union = {"id": "u9", "name": "Fresh Union",
             "members": ["111", "222"]}
    assert cog._write_union(["111", "222"], union, stale_agg)
    assert _gold(client, 111) == _gold(client, 222) == 1100


def test_union_leave_splits_fresh_pool():
    client, db, bot = _union_world(gold=13000)
    cog = UnionCommands(bot)
    # Another leader spends after any snapshot the leaver took.
    assert bot.civ_manager.spend_resources("222", {"gold": 1000})
    result = cog._leave_union_txn("111", ["111", "222"])
    assert result["status"] == "left"
    # (12000 / 2) - 500 fine for the leaver, 6000 stays.
    assert _gold(client, 111) == 5500
    assert _gold(client, 222) == 6000


# ---------------------------------------------------------- 2. peace escrow

def _peace_world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=5000,
             territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", gold=3000,
             territories=("Spain", "Italy"))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222"), ("Italy", "222")]:
        client.seed("territories", province, {"owner_id": owner})
    client.seed("wars", "w1", {"attacker_id": "111",
                               "defender_id": "222",
                               "result": "ongoing",
                               "war_type": "standard"})
    return client, db, FakeBot(db)


def _offer(db, terms):
    offer_id = db.create_peace_offer("111", "222", offer_type="peace",
                                     terms=terms)
    db.update_document("peace_offers", offer_id,
                       {"expires_at": "2999-01-01T00:00:00"})
    return offer_id


def test_peace_annex_rollback_refunds_escrow_offerer_never_credited():
    """Annex fails mid-deal: receiver refunded from escrow, offerer
    was never credited (so nothing to claw back / create), offer
    reopens, transferred province returns."""
    client, db, bot = _peace_world()
    cog = DiplomacyCommands(bot)
    # Spain annexes fine; Italy is listed but owned by 222 in the
    # civ doc while its territory doc says someone else, so the
    # conquer step fails after Spain already moved.
    client.data["territories"]["Italy"]["owner_id"] = "999"
    offer_id = _offer(db, {"gold": 2000,
                           "annex_territories": ["Spain", "Italy"],
                           "ceasefire_hours": 0})

    async def run():
        ctx = FakeCtx(FakeUser(222, "bob"))
        await cog.accept_peace.callback(cog, ctx)
        return ctx.sent[-1]["content"]

    text = asyncio.run(run())
    assert "rolled back" in text
    assert _gold(client, 111) == 5000  # never credited
    assert _gold(client, 222) == 3000  # refunded in full
    assert client.data["territories"]["Spain"]["owner_id"] == "222"
    offer = db.get_peace_offer_by_id(offer_id)
    assert offer is not None and offer["status"] == "pending"
    assert client.data["wars"]["w1"]["result"] == "ongoing"


def test_peace_ceasefire_failure_rolls_back_payment_and_annex():
    client, db, bot = _peace_world()
    cog = DiplomacyCommands(bot)
    offer_id = _offer(db, {"gold": 1000,
                           "annex_territories": ["Spain"],
                           "ceasefire_hours": 24})
    bot.adb.sync.create_ceasefire = lambda *a, **k: None

    async def run():
        ctx = FakeCtx(FakeUser(222, "bob"))
        await cog.accept_peace.callback(cog, ctx)
        return ctx.sent[-1]["content"]

    text = asyncio.run(run())
    assert "Couldn't start the ceasefire" in text
    assert (_gold(client, 111), _gold(client, 222)) == (5000, 3000)
    assert client.data["territories"]["Spain"]["owner_id"] == "222"
    assert db.get_peace_offer_by_id(offer_id) is not None


def test_peace_escrow_claim_is_exactly_once():
    client, db, bot = _peace_world()
    cog = DiplomacyCommands(bot)
    offer_id = _offer(db, {"gold": 2000, "annex_territories": [],
                           "ceasefire_hours": 0})
    receiver_civ = db.get_civilization("222")
    first = cog._escrow_txn("claim", offer_id, "tok1", "222", "111",
                            {"gold": 2000}, ["222"])
    second = cog._escrow_txn("claim", offer_id, "tok2", "222", "111",
                             {"gold": 2000}, ["222"])
    assert first["status"] == "ok"
    assert second["status"] == "gone"  # already settling
    assert _gold(client, 222) == 1000  # deducted exactly once
    # Wrong-token rollback/finalize cannot touch the escrow.
    assert cog._escrow_txn("rollback", offer_id, "tok2", "222",
                           "111", {"gold": 2000},
                           ["222"])["status"] == "gone"
    assert cog._escrow_txn("finalize", offer_id, "tok1", "111",
                           "222", {"gold": 2000},
                           ["111"])["status"] == "ok"
    assert (_gold(client, 111), _gold(client, 222)) == (7000, 1000)
    assert db.get_peace_offer_by_id(offer_id) is None
    assert receiver_civ["resources"]["gold"] == 3000  # snapshot only


def test_peace_accept_concurrent_double_click_pays_once():
    client, db, bot = _peace_world()
    _locking_transactions(client)
    cog = DiplomacyCommands(bot)
    _offer(db, {"gold": 2000, "annex_territories": [],
                "ceasefire_hours": 0})

    async def run():
        ctx1, ctx2 = FakeCtx(FakeUser(222)), FakeCtx(FakeUser(222))
        await asyncio.gather(
            cog._peace_decision_text("222",
                                     _only_offer_id(client), True),
            cog._peace_decision_text("222",
                                     _only_offer_id(client), True))
        return ctx1, ctx2

    asyncio.run(run())
    assert (_gold(client, 111), _gold(client, 222)) == (7000, 1000)


def _only_offer_id(client):
    return next(iter(client.data["peace_offers"]))


# ---------------------------------------------------------- 3. starter land

def test_starter_topup_preserves_concurrent_changes(db, fake_client):
    fake_client.seed("civilizations", "111", {
        "name": "Newbie", "user_id": "111", "owned_territories": [],
        "resources": {"gold": 500, "food": 7},
        "military": {"soldiers": 10, "spies": 3}})
    db.invalidate_bulk_cache()
    original_plan = starter_land.plan_starter_land

    def plan_then_earn(db_, user_id, rng=None):
        plan = original_plan(db_, user_id, rng=rng)
        # Concurrent activity between snapshot and commit: gold
        # earned past the floor, food/soldiers/spies changed.
        doc = fake_client.data["civilizations"]["111"]
        doc["resources"] = {"gold": 9000, "food": 42}
        doc["military"] = {"soldiers": 5, "spies": 9}
        return plan

    starter_land.plan_starter_land = plan_then_earn
    try:
        result = starter_land.grant_starter_land(
            db, "111", rng=random.Random(1))
    finally:
        starter_land.plan_starter_land = original_plan
    assert result and len(result["provinces"]) == 3
    civ = db.get_civilization("111")
    assert civ["resources"] == {"gold": 9000, "food": 42}
    # Soldiers topped up to the floor, spies untouched.
    assert civ["military"] == {"soldiers": 75, "spies": 9}


def test_starter_grant_replans_when_province_claimed_mid_grant(
        db, fake_client):
    fake_client.seed("civilizations", "111", {
        "name": "Newbie", "user_id": "111", "owned_territories": [],
        "resources": {"gold": 0}, "military": {"soldiers": 0}})
    db.invalidate_bulk_cache()
    original_plan = starter_land.plan_starter_land
    calls = []

    def plan_then_claim(db_, user_id, rng=None):
        plan = original_plan(db_, user_id, rng=rng)
        calls.append(plan)
        if len(calls) == 1:
            # Someone else claims a planned province mid-grant.
            fake_client.seed("territories", plan["provinces"][0],
                             {"owner_id": "999"})
            db_.invalidate_bulk_cache()
        return plan

    starter_land.plan_starter_land = plan_then_claim
    try:
        result = starter_land.grant_starter_land(
            db, "111", rng=random.Random(3))
    finally:
        starter_land.plan_starter_land = original_plan
    assert result and len(result["provinces"]) == 3
    claimed = calls[0]["provinces"][0]
    assert claimed not in result["provinces"]
    assert fake_client.data["territories"][claimed]["owner_id"] == "999"
    for province in result["provinces"]:
        assert fake_client.data["territories"][province][
            "owner_id"] == "111"


# ---------------------------------------------------------- 4. tunnel

TOKEN = "eyJbad-token-do-not-log"


class _FakeProcess:
    def __init__(self, lines=()):
        self.stdout = iter(lines)

    def poll(self):
        return 0

    def terminate(self):
        pass

    def wait(self):
        return 1


def _mock_tunnel(monkeypatch, named_lines, quick_lines):
    calls, sleeps = [], []

    def fake_popen(argv, **kwargs):
        calls.append(argv)
        if "--token" in argv:
            return _FakeProcess(named_lines)
        return _FakeProcess(quick_lines)

    monkeypatch.setattr(tunnel, "ensure_cloudflared",
                        lambda: "/cache/cloudflared")
    monkeypatch.setattr(tunnel, "subprocess", SimpleNamespace(
        Popen=fake_popen, PIPE="PIPE", STDOUT="STDOUT"))
    monkeypatch.setattr(tunnel, "time",
                        SimpleNamespace(sleep=sleeps.append))
    return calls, sleeps


@pytest.fixture
def tunnel_env(monkeypatch):
    for var in ("CLOUDFLARE_TUNNEL_TOKEN", "TUNNEL_TOKEN",
                "DASHBOARD_URL", "WEBSITE_URL", "NATIONBOT_TUNNEL"):
        monkeypatch.delenv(var, raising=False)
    tunnel._set_tunnel_url(None)
    with tunnel._lock:
        tunnel._state["fallback_quick"] = False
    yield monkeypatch
    tunnel._set_tunnel_url(None)
    with tunnel._lock:
        tunnel._state["fallback_quick"] = False


def test_named_bad_token_falls_back_to_quick(tunnel_env, caplog):
    monkeypatch = tunnel_env
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    calls, sleeps = _mock_tunnel(
        monkeypatch,
        named_lines=[f"ERR invalid token {TOKEN}\n"],
        quick_lines=["INF https://brave-otter-1234.trycloudflare.com\n"])
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=6)
    named = [c for c in calls if "--token" in c]
    quick = [c for c in calls if "--token" not in c]
    assert len(named) == tunnel.MAX_NAMED_ATTEMPTS
    assert len(quick) == tunnel.MAX_QUICK_ATTEMPTS
    assert len(sleeps) == (tunnel.MAX_NAMED_ATTEMPTS - 1
                           + tunnel.MAX_QUICK_ATTEMPTS - 1)
    assert TOKEN not in caplog.text
    assert "falling back to a quick tunnel" in caplog.text
    # After fallback the dead stable hostname no longer shadows
    # the quick URL (cleared here because the fake tunnel exited).
    assert tunnel.public_dashboard_url() is None
    tunnel._set_tunnel_url("https://brave-otter-1234.trycloudflare.com")
    assert tunnel.public_dashboard_url() == \
        "https://brave-otter-1234.trycloudflare.com"


def test_named_registered_then_dying_does_not_fall_back(
        tunnel_env, caplog):
    monkeypatch = tunnel_env
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    calls, _sleeps = _mock_tunnel(
        monkeypatch,
        named_lines=["INF Registered tunnel connection connIndex=0\n"],
        quick_lines=[])
    tunnel._run_tunnel(5000, _max_cycles=3)
    assert len(calls) == tunnel.MAX_NAMED_ATTEMPTS
    assert all("--token" in c for c in calls)
    assert tunnel.public_dashboard_url() == "https://map.example.com"


# ---------------------------------------------------------- 5. dashboard

def _malformed_dashboard(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    # One healthy civ, several malformed docs of every shape.
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("France",))
    fake_client.seed("civilizations", "222", {
        "name": 12345, "user_id": "222", "ideology": ["x"],
        "resources": "lots", "population": None,
        "military": {"soldiers": "many", "tech_level": "high"},
        "territory": [1, 2], "owned_territories": "Spain",
        "union": "not-a-dict", "civil_war": [1],
        "hyper_items": 7, "discord_username": 42})
    fake_client.seed("civilizations", "333", {
        "name": "Broken Union", "user_id": "333",
        "resources": {"gold": None, "food": True},
        "population": {"citizens": "100", "happiness": "happy"},
        "military": {}, "territory": {},
        "owned_territories": ["Italy"],
        "union": {"name": 9, "members": "333"},
        "map_color": 123, "flag_image_b64": 456})
    fake_client.seed("territories", "France", {"owner_id": "111"})
    fake_client.seed("territories", "Spain", {"owner_id": "222"})
    fake_client.seed("territories", "Italy", "garbage")
    fake_client.seed("alliances", "a1", {
        "name": 5, "members": "111", "leader_id": {"x": 1}})
    fake_client.seed("alliances", "a2", {
        "name": "Real Alliance", "members": ["111", "222"]})
    fake_client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "war_name": 7, "war_score": "lots"})
    fake_client.seed("events", "e1", {
        "title": 1, "description": None, "event_type": ["x"],
        "timestamp": {"bad": True}, "user_id": "111",
        "effects": "none"})
    fake_client.seed("navy", "111", {"frigate": "two"})
    fake_client.seed("market_listings", "m1", {
        "status": "active", "resource": 9, "amount": "lots",
        "price": None, "seller_name": 3, "expires_at": 12345})
    fake_client.seed("auctions", "au1", {
        "status": "active", "resource": None, "amount": [],
        "current_bid": "high", "starting_price": None,
        "buyout_price": "soon", "seller_name": None,
        "ends_at": 999})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    for cache in (dashboard._HOME_CACHE, dashboard._STATS_CACHE,
                  dashboard._HOF_CACHE):
        cache.update(value=None, ts=0.0)
        if "db_id" in cache:
            cache["db_id"] = None
    dashboard._LIST_CACHE.clear()
    db.invalidate_bulk_cache()
    return dashboard


def test_dashboard_malformed_docs_never_500(db, fake_client,
                                            monkeypatch):
    dashboard = _malformed_dashboard(db, fake_client, monkeypatch)
    client = dashboard.app.test_client()
    for path in ("/", "/api/stats", "/api/civilizations",
                 "/api/events", "/api/ownership", "/map",
                 "/market", "/auctions", "/health",
                 "/api/leaderboard/power",
                 "/api/leaderboard/population",
                 "/api/leaderboard/military",
                 "/api/leaderboard/resources",
                 "/api/leaderboard/happiness",
                 "/testland", "/broken-union"):
        response = client.get(path)
        assert response.status_code == 200, (path, response.status_code)


def test_dashboard_get_is_read_only_and_writes_rejected(
        db, fake_client, monkeypatch):
    dashboard = _malformed_dashboard(db, fake_client, monkeypatch)
    client = dashboard.app.test_client()
    writes_before = fake_client.writes
    for path in ("/", "/api/stats", "/api/ownership", "/map",
                 "/market", "/auctions"):
        assert client.get(path).status_code == 200
    assert fake_client.writes == writes_before
    for method in ("post", "put", "patch", "delete"):
        response = getattr(client, method)("/api/stats")
        assert response.status_code == 405
        assert "GET" in response.headers.get("Allow", "")
    assert fake_client.writes == writes_before


def test_dashboard_pure_helpers_tolerate_garbage():
    import web.dashboard as dashboard
    assert dashboard._civilization_stats("nope")["gold"] == 0
    assert dashboard._civilization_stats(
        {"resources": [1], "population": "x"})["population"] == 0
    assert "Unknown" in dashboard._generate_overview(None)
    assert dashboard._format_events([None, "x", {}])[0]["title"] \
        == "Event"
    assert dashboard.get_time_ago(None) == "Unknown"
    assert dashboard.get_time_ago({"bad": 1}) == "Unknown"
    assert dashboard._alliance_info_from(
        [None], [None], [None, {"members": "111"}])[0][
            "member_count"] == 0
    stats = dashboard._compute_dashboard_stats(
        civilizations=[None, {"resources": {"gold": "x"},
                              "population": []}],
        wars=[None], alliance_count="many", raw_events=[None, {}])
    assert stats["total_civilizations"] == 1
    assert stats["total_resources"] == 0


# ---------------------------------------------------------- 6. error wording

def _http_error(cls, status, message="secret discord detail"):
    response = SimpleNamespace(status=status, reason="x")
    return cls(response, message)


def test_max_concurrency_wording():
    error = commands.MaxConcurrencyReached(1, commands.BucketType.user)
    message, unexpected = describe_command_error(error)
    assert "already running per person" in message
    assert not unexpected
    error = commands.MaxConcurrencyReached(
        3, commands.BucketType.guild)
    message, _ = describe_command_error(error)
    assert "3 times in this server" in message
    # Wrapped in CommandInvokeError too.
    wrapped = commands.CommandInvokeError(
        commands.MaxConcurrencyReached(1, commands.BucketType.channel))
    message, unexpected = describe_command_error(wrapped)
    assert "already running in this channel" in message
    assert not unexpected


def test_forbidden_notfound_http_wording_no_leak():
    for error, needle in (
            (_http_error(discord.Forbidden, 403), "missing access"),
            (_http_error(discord.NotFound, 404), "disappeared"),
            (_http_error(discord.HTTPException, 429), "rate-limiting"),
            (_http_error(discord.HTTPException, 503), "Discord is having")):
        for describe in (
                lambda e: describe_command_error(
                    commands.CommandInvokeError(e)),
                lambda e: describe_command_error(e)):
            message, unexpected = describe(error)
            assert needle in message
            assert "secret discord detail" not in message
            assert not unexpected


def test_app_command_forbidden_and_timeout_wording():
    @app_commands.command(name="pay")
    async def pay(interaction, amount: int):
        pass

    message, unexpected = describe_app_command_error(
        app_commands.CommandInvokeError(
            pay, _http_error(discord.Forbidden, 403)))
    assert "missing access" in message and not unexpected
    message, unexpected = describe_app_command_error(
        app_commands.CommandInvokeError(pay, TimeoutError("slow db")))
    assert "timed out" in message and "slow db" not in message
    assert not unexpected
    message, unexpected = describe_command_error(
        commands.CommandInvokeError(TimeoutError("slow db")))
    assert "timed out" in message and not unexpected
