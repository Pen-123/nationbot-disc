import asyncio
import time

from bot.async_db import AsyncDatabase, AsyncFacade
from bot.cache import TTLCache


def test_ttl_cache_expiry_and_copy_isolation():
    now = [100.0]
    cache = TTLCache(ttl_seconds=10, clock=lambda: now[0])
    cache.set("k", {"a": [1]})
    got = cache.get("k")
    got["a"].append(99)  # mutating the copy must not corrupt the cache
    assert cache.get("k") == {"a": [1]}
    now[0] += 11
    assert cache.get("k") is None


def test_bulk_reads_cached_and_invalidated_on_write(db, fake_client):
    fake_client.seed("civilizations", "1", {"name": "A", "resources": {"gold": 5}})
    fake_client.seed("territories", "France", {"owner_id": "1"})

    civs = db.get_all_civilizations()
    assert [c["name"] for c in civs] == ["A"]
    reads_after_first = fake_client.reads
    db.get_all_civilizations()
    db.get_all_civilizations()
    assert fake_client.reads == reads_after_first  # served from cache

    territories = db.get_all_territories()
    territories["France"]["owner_id"] = "hacked"
    assert db.get_all_territories()["France"]["owner_id"] == "1"

    # A write through Database invalidates the civ cache.
    db.update_civilization("1", {"name": "B"})
    assert db.get_all_civilizations()[0]["name"] == "B"


def test_async_facade_runs_sync_methods():
    class Sync:
        def add(self, a, b=0):
            time.sleep(0.01)
            return a + b

        value = 42

    async def run():
        facade = AsyncFacade(Sync())
        assert await facade.add(2, b=3) == 5
        assert facade.value == 42  # non-callables pass through
        assert isinstance(AsyncDatabase(object()), AsyncFacade)

    asyncio.run(run())


def test_async_database_against_fake(db):
    async def run():
        adb = AsyncDatabase(db)
        assert await adb.get_all_civilizations() == []
        assert await adb.get_daily_quest_state("u1", "2026-12-26") == {
            "counters": {}, "claimed": []}

    asyncio.run(run())
