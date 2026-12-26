"""Regressions for the final-polish Phase 1 bug hunt."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot.utils import CooldownManager, iso_utc, parse_iso_utc, utcnow, \
    utcnow_naive


# ------------------------------------------------------------- time helpers

def test_utcnow_is_aware_and_naive_variant_matches():
    now = utcnow()
    assert now.tzinfo is not None
    assert abs((now.replace(tzinfo=None) - utcnow_naive()).total_seconds()) < 5


def test_parse_iso_utc_accepts_legacy_naive_aware_and_z():
    naive = parse_iso_utc("2026-01-01T12:00:00")          # legacy stored
    aware = parse_iso_utc("2026-01-01T12:00:00+00:00")   # newer stored
    zulu = parse_iso_utc("2026-01-01T12:00:00Z")
    offset = parse_iso_utc("2026-01-01T14:00:00+02:00")
    assert naive == aware == zulu == offset
    assert naive.tzinfo is not None
    assert parse_iso_utc("not a date") is None
    assert parse_iso_utc(None) is None
    assert parse_iso_utc("") is None


def test_iso_utc_round_trip_and_old_parser_compatible():
    moment = datetime(2026, 6, 1, 8, 30, tzinfo=timezone.utc)
    stored = iso_utc(moment)
    # Canonical stored format is naive UTC ISO: old code doing
    # datetime.fromisoformat(s) and comparing against a naive now
    # keeps working (rollback / mixed-deploy safety).
    assert stored == "2026-06-01T08:30:00"
    assert datetime.fromisoformat(stored) == moment.replace(tzinfo=None)
    assert parse_iso_utc(stored) == moment
    # Aware non-UTC input is converted, not just stripped.
    plus2 = datetime(2026, 6, 1, 10, 30,
                     tzinfo=timezone(timedelta(hours=2)))
    assert iso_utc(plus2) == "2026-06-01T08:30:00"


def test_cooldown_round_trip_aware(db, fake_client):
    fake_client.seed("civilizations", "111", {"name": "Testland"})
    assert db.set_command_cooldown("111", "gather", utcnow())
    last = db.get_command_cooldown("111", "gather")
    assert last is not None and last.tzinfo is not None
    assert abs((utcnow() - last).total_seconds()) < 5
    # Legacy naive stored value still parses to aware.
    fake_client.seed("civilizations/111/cooldowns", "work",
                     {"last_used_at": "2026-01-01T00:00:00"})
    legacy = db.get_command_cooldown("111", "work")
    assert legacy == datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_cooldown_manager_uses_real_db_methods(db, fake_client):
    # Used to call db.set_cooldown/db.check_cooldown, which never
    # existed — any use would have raised AttributeError.
    fake_client.seed("civilizations", "111", {"name": "Testland"})
    manager = CooldownManager(db)
    manager.set_dynamic_cooldown("111", "gather", 5)
    context = manager.get_cooldown_with_context("111", "gather")
    assert context["on_cooldown"] is True
    assert context["time_left"].total_seconds() > 0
    assert manager.get_cooldown_with_context("111", "never") == {
        "on_cooldown": False}


# ------------------------------------------- ExtraEconomy persistence (new)

def test_inventory_and_products_persist(db):
    # Database.get_inventory/update_inventory/get_products/
    # update_products/get_all_* never existed; ExtraEconomy's
    # hasattr fallbacks silently dropped every purchase and product,
    # so crypto miners / messenger products could never pay out.
    assert db.get_inventory("111") == []
    assert db.update_inventory("111", ["ak", "crypto_miner"])
    assert db.get_inventory("111") == ["ak", "crypto_miner"]
    assert db.update_products("111", {"messenger": "viral"})
    assert db.get_products("111") == {"messenger": "viral"}
    # Updating one must not wipe the other.
    assert db.update_inventory("111", ["ak"])
    assert db.get_products("111") == {"messenger": "viral"}
    assert db.get_all_inventories() == {"111": ["ak"]}
    assert db.get_all_products() == {"111": {"messenger": "viral"}}


def test_extra_economy_gold_transactional_and_no_clobber(db, fake_client,
                                                          tmp_path):
    from bot.commands.ExtraEconomy import EconomyManager
    fake_client.seed("civilizations", "111", {
        "name": "Testland",
        "resources": {"gold": 100, "food": 7},
        "population": {"citizens": 42},
    })
    manager = EconomyManager(storage_dir=str(tmp_path), db=db, bot=None)
    assert manager.try_withdraw_gold("111", 60) is True
    assert manager.try_withdraw_gold("111", 60) is False  # only 40 left
    assert manager.add_gold("111", 10) is True
    civ = fake_client.data["civilizations"]["111"]
    assert civ["resources"] == {"gold": 50, "food": 7}
    # Unrelated fields untouched (old code rewrote the whole civ dict).
    assert civ["population"] == {"citizens": 42}
    assert manager.set_gold("111", 5) is True
    assert fake_client.data["civilizations"]["111"]["resources"]["gold"] == 5
    # Inventory round-trips through the manager now.
    manager.update_inventory("111", ["glock17"])
    assert manager.get_inventory("111") == ["glock17"]


def test_full_reset_wipes_extra_economy_and_proposals(db, fake_client):
    for collection in ("extra_economy", "alliance_proposals",
                       "trade_proposals", "military_tech", "training",
                       "borders", "player_countryballs", "active_managers",
                       "civilizations"):
        fake_client.seed(collection, "111", {"x": 1})
    fake_client.seed("config", "testing_mode", {"enabled": True})
    assert db.full_reset() is True
    for collection in ("extra_economy", "alliance_proposals",
                       "trade_proposals", "military_tech", "training",
                       "borders", "player_countryballs", "active_managers",
                       "civilizations"):
        assert fake_client.data.get(collection) in (None, {}), collection
    # config (testing-mode flags) deliberately survives.
    assert fake_client.data["config"]["testing_mode"] == {"enabled": True}


def test_events_cog_tolerates_naive_stored_expiry(db, fake_client):
    """A pending choice event stored with a legacy naive expires_at
    used to crash .event with TypeError (naive - aware)."""
    from bot.commands.events_cog import EventsCog
    from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

    make_civ(fake_client, 111, "Testland")
    bot = FakeBot(db)
    cog = EventsCog(bot)

    import bot.commands.events_cog as events_cog_mod
    original = events_cog_mod.start_choice_event
    naive_expiry = (utcnow_naive() + timedelta(minutes=5)).isoformat()
    from bot.events import CHOICE_EVENTS
    events_cog_mod.start_choice_event = lambda db_, uid: {
        "status": "resumed",
        "event": CHOICE_EVENTS[0],
        "instance_id": "i1",
        "expires_at": naive_expiry,
    }
    try:
        ctx = FakeCtx(FakeUser(111))
        asyncio.run(cog.event.callback(cog, ctx))
    finally:
        events_cog_mod.start_choice_event = original
    assert len(ctx.sent) == 1  # rendered instead of crashing
