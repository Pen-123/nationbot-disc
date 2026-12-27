"""Ping diagnostics + tactics registration."""
import asyncio
from types import SimpleNamespace

from bot.commands.basic import BasicCommands, ping_verdict
from bot.commands.military import MilitaryCommands


def test_ping_verdicts():
    assert "event-loop" in ping_verdict(50, 100, 100, 500)
    assert "Database" in ping_verdict(50, 100, 2000, 5)
    assert "Host/network" in ping_verdict(900, 100, 100, 5)
    assert "Host/network" in ping_verdict(50, 2000, 100, 5)
    assert "looks fine" in ping_verdict(50, 100, 100, 5)


def test_ping_and_tactics_registered_hybrid():
    assert BasicCommands.ping.name == "ping"
    assert MilitaryCommands.tactics.name == "tactics"
    # hybrid => slash app command attached
    assert BasicCommands.ping.app_command is not None
    assert MilitaryCommands.tactics.app_command is not None


def test_ping_command_output():
    sent = []

    class Msg:
        async def edit(self, content=None):
            sent.append(content)

    class Ctx:
        author = SimpleNamespace(id=111)
        async def send(self, content=None, **kw):
            sent.append(content)
            return Msg()

    async def fake_get_civ(uid):
        return {"name": "Testland"}

    bot = SimpleNamespace(
        db=SimpleNamespace(), civ_manager=SimpleNamespace(),
        latency=0.05,
        adb=SimpleNamespace(get_civilization=fake_get_civ))
    cog = BasicCommands.__new__(BasicCommands)
    cog.bot, cog.db = bot, bot.db
    asyncio.run(BasicCommands.ping.callback(cog, Ctx()))
    out = "\n".join(x for x in sent if x)
    for label in ("Gateway", "REST round-trip", "Database read",
                  "Event-loop lag", "looks fine"):
        assert label in out
