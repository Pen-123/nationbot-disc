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
