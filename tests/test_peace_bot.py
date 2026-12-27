"""Regression: .peace vs a bot country crashed live (2026-12-27,
Aahil's X Systems log) — ProposalView(int('bot:british-empire')).
Bots decide peace instantly (same odds as .simplepeace); the
.wars tribute/white/goodwill buttons had the same crash class.
Also: AuthorOnlyView must never crash on a bot-country id, and
the battle-report PNG must not use optimize=True (attack latency).
"""
import asyncio

import bot.commands.military as military
import bot.commands.war_depth as war_depth
from bot import bot_countries as bc
from bot.commands.military import MilitaryCommands
from bot.commands.war_depth import WarDepthCog
from bot.database import Database
from bot.views import ProposalView
from conftest import FakeFirestoreClient
from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                    FakeUser, make_civ)

BOT_ID = "bot:british-empire"


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Concrete", soldiers=5000, gold=50000,
             territories=("Iceland",))
    make_civ(client, BOT_ID, "British Empire", soldiers=3000,
             gold=40000, territories=("England",), is_bot=True,
             bot_tier="hard", identity_version=bc.IDENTITY_VERSION,
             balance_version=2, flag_version=bc.FLAG_VERSION)
    client.seed("territories", "Iceland", {"owner_id": "111"})
    client.seed("territories", "England", {"owner_id": BOT_ID})
    client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": BOT_ID,
        "result": "ongoing", "war_type": "standard",
        "war_score": {"points": {"111": 40, BOT_ID: 5}}})
    return client, db, FakeBot(db)


def _texts(ctx):
    out = []
    for sent in ctx.sent:
        if sent.get("content"):
            out.append(sent["content"])
        embed = sent.get("embed")
        if embed is not None:
            out.append((embed.title or "") + " "
                       + (embed.description or ""))
    return "\n".join(out)


def test_peace_vs_bot_accept_roll_ends_war(monkeypatch):
    client, db, bot = _world()
    cog = MilitaryCommands(bot)
    monkeypatch.setattr(military.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.make_peace.callback(
            cog, ctx, target="British Empire")
        text = _texts(ctx)
        assert "Something went wrong" not in text, text
        assert "accepted" in text and "chance" in text, text
        assert "Peace achieved" in text, text

    asyncio.run(run())
    assert client.data["wars"]["w1"]["result"] == "peace"
    offers = list(client.data["peace_offers"].values())
    assert offers and offers[0]["status"] == "accepted"


def test_peace_vs_bot_reject_roll_war_continues(monkeypatch):
    client, db, bot = _world()
    cog = MilitaryCommands(bot)
    monkeypatch.setattr(military.random, "random", lambda: 0.999)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.make_peace.callback(
            cog, ctx, target="British Empire")
        text = _texts(ctx)
        assert "Something went wrong" not in text, text
        assert "rejected" in text and "chance" in text, text

    asyncio.run(run())
    assert client.data["wars"]["w1"]["result"] == "ongoing"
    offers = list(client.data["peace_offers"].values())
    assert offers and offers[0]["status"] == "rejected"


def test_peace_vs_bot_reuses_crashed_pending_offer(monkeypatch):
    """The live crash left a pending offer behind; the next .peace
    must decide it, not block for 24h."""
    client, db, bot = _world()
    client.seed("peace_offers", "stuck1", {
        "offerer_id": "111", "receiver_id": BOT_ID,
        "status": "pending", "type": "peace", "terms": {},
        "offered_at": "2999-01-01T00:00:00+00:00"})
    cog = MilitaryCommands(bot)
    monkeypatch.setattr(military.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.make_peace.callback(
            cog, ctx, target="British Empire")
        text = _texts(ctx)
        assert "already have a pending" not in text, text
        assert "accepted" in text, text

    asyncio.run(run())
    assert client.data["peace_offers"]["stuck1"]["status"] == "accepted"
    assert client.data["wars"]["w1"]["result"] == "peace"


def test_proposal_view_bot_id_never_crashes():
    async def _noop(_interaction):
        return "ok"
    view = ProposalView(BOT_ID, _noop, _noop, timeout=60)
    assert view.author_id == BOT_ID
    view2 = ProposalView("123456789", _noop, _noop, timeout=60)
    assert view2.author_id == 123456789


def test_wars_tribute_offer_vs_bot_decides(monkeypatch):
    client, db, bot = _world()
    cog = WarDepthCog(bot)
    monkeypatch.setattr(war_depth.random, "random", lambda: 0.0)
    row = {
        "opponent_id": BOT_ID, "opponent_name": "British Empire",
        "my_name": "Concrete", "suggested_tribute": 500,
        "suggested_goodwill": 500,
        "score": {"points": {"111": 40, BOT_ID: 5}},
    }

    async def run():
        interaction = FakeInteraction(FakeUser(111, "alice"))
        await cog.send_peace_offer(interaction, row, "tribute")
        msgs = interaction.response.messages
        assert msgs, "no response sent"
        text = msgs[0]["content"]
        assert "accepted" in text and "chance" in text, text

    asyncio.run(run())
    assert client.data["wars"]["w1"]["result"] == "peace"
    # Tribute moved receiver -> offerer exactly once.
    assert client.data["civilizations"]["111"]["resources"][
        "gold"] == 50500
    assert client.data["civilizations"][BOT_ID]["resources"][
        "gold"] == 39500


def test_battle_report_png_no_optimize(monkeypatch):
    """optimize=True quadrupled PNG encode time on every attack."""
    from PIL import Image
    from bot.battle_report import render_battle_report_png
    seen = {}
    real_save = Image.Image.save

    def spy(self, fp, format=None, **kwargs):
        seen.update(kwargs)
        return real_save(self, fp, format=format, **kwargs)

    monkeypatch.setattr(Image.Image, "save", spy)
    png = render_battle_report_png(
        attacker_name="Concrete", defender_name="British Empire",
        attacker_forces=100, defender_forces=90, attacker_losses=5,
        defender_losses=20, outcome="attacker", tactic="flank")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert not seen.get("optimize")
