"""Async facade over the synchronous Firestore Database.

firebase_admin's Firestore client is blocking. Calling it directly from a
Discord command freezes the event loop for every guild until the query
returns. AsyncDatabase wraps a Database and runs every method in a worker
thread via asyncio.to_thread, so commands can simply:

    civ = await bot.adb.get_civilization(user_id)

The sync Database (bot.db) stays for the Flask dashboard (already threaded)
and for sync helper code that runs inside a worker thread itself.
"""
import asyncio
import functools


class AsyncFacade:
    """Wrap any sync object so its methods become awaitable (to_thread)."""

    def __init__(self, target):
        object.__setattr__(self, "_target", target)

    @property
    def sync(self):
        """The wrapped synchronous object."""
        return object.__getattribute__(self, "_target")

    def __getattr__(self, name):
        attr = getattr(self.sync, name)
        if not callable(attr):
            return attr

        @functools.wraps(attr)
        async def _call(*args, **kwargs):
            return await asyncio.to_thread(attr, *args, **kwargs)

        return _call


class AsyncDatabase(AsyncFacade):
    """Async facade specifically for bot.database.Database."""


class UserLockRegistry:
    """One asyncio.Lock per user, for economy-mutating commands.

    Firestore transactions cover balance races, but cooldown
    check-then-set and multi-step flows (spend -> grant -> announce)
    can still double-fire when a player double-invokes a command.
    Serializing per user (not globally) closes that without slowing
    anyone else down.

        async with bot.user_locks.lock(user_id):
            ...
    """

    def __init__(self):
        self._locks = {}
        self._guard = asyncio.Lock()

    async def _get(self, user_id):
        key = str(user_id)
        async with self._guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = self._locks[key] = asyncio.Lock()
            return lock

    def lock(self, user_id):
        registry = self

        class _Ctx:
            async def __aenter__(self):
                self._lock = await registry._get(user_id)
                await self._lock.acquire()
                return self._lock

            async def __aexit__(self, *exc):
                self._lock.release()
                return False

        return _Ctx()
