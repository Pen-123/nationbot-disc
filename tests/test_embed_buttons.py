"""Embed buttons: market/print/forge/buildings/focus/congress/
rebels views — owner-only, double-click guard, real spends."""
import asyncio

import discord

from bot.commands.economy_views import (
    AppraiserView, ForgeView, FrontCompanyView, InflationView,
    MarketView, PrintGoldView)
from bot.commands.living_economy import LivingEconomyCog
from bot.commands.roadmap_round import BuildingsView, _RefreshView
from bot.commands.round4 import CongressView, Round4Cog
from bot.commands.round5 import FocusView, Round5Cog
from bot.commands.round6 import RebelsView, Round6Cog
from test_integration_local import FakeBot, FakeCtx, FakeUser
from test_living_economy import seed_market
from test_round4 import civ, make_civ


class FakeResponse:
    def __init__(self):
        self.deferred = False
        self.edits = []
        self.messages = []

    async def defer(self):
        self.deferred = True

    async def edit_message(self, **kw):
        self.edits.append(kw)

    async def send_message(self, content=None, **kw):
        self.messages.append((content, kw))


class FakeFollowup:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kw):
        self.sent.append((content, kw))


class FakeInteraction:
    def __init__(self, uid=111, values=None):
        self.user = FakeUser(uid)
        self.response = FakeResponse()
        self.followup = FakeFollowup()
        self.data = {"values": values or []}
        self.edits = []

    async def edit_original_response(self, **kw):
        self.edits.append(kw)


def labels(view):
    return [getattr(c, "label", None) for c in view.children]


def test_market_view_buy_button_and_double_click_guard(
        db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Playerland", gold=9000)
    cog = LivingEconomyCog(FakeBot(db))

    async def run():
        embed, file, rows, featured = await cog.market_payload("111")
        view = MarketView(cog, 111, rows,
                          selected=rows[0]["ticker"], amount=100)
        assert "Buy" in labels(view) and "Sell" in labels(view)
        assert "1D" in labels(view) and "1W" in labels(view)
        selects = [c for c in view.children
                   if isinstance(c, discord.ui.Select)]
        assert len(selects) == 2          # asset + amount
        gold_before = civ(fake_client, 111)["resources"]["gold"]
        # Two simultaneous Buy clicks: only one may charge.
        await asyncio.gather(view._buy(FakeInteraction()),
                             view._buy(FakeInteraction()))
        spent = gold_before - civ(fake_client, 111)["resources"]["gold"]
        assert 0 < spent < 1000           # one 100-food buy only
        # Owner-only: stranger is denied.
        stranger = FakeInteraction(uid=999)
        assert await view.interaction_check(stranger) is False
        assert stranger.response.messages

    asyncio.run(run())


def test_printgold_amount_then_confirm(db, fake_client):
    make_civ(fake_client, 111, "Playerland", gold=1000)
    cog = LivingEconomyCog(FakeBot(db))
    view = PrintGoldView(cog, 111)

    async def run():
        pick = view._pick(1000)
        await pick(FakeInteraction())
        assert view.pending == 1000
        assert any("Confirm" in (l or "") for l in labels(view))
        await view._confirm(FakeInteraction())
        assert civ(fake_client, 111)["resources"]["gold"] == 2000
        assert view.pending is None

    asyncio.run(run())


def test_forge_appraiser_front_inflation_views(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Playerland", gold=9000)
    cog = LivingEconomyCog(FakeBot(db))

    async def run():
        forge = ForgeView(cog, 111)
        await forge._forge(FakeInteraction())
        assert civ(fake_client, 111)["forged"]["stone"] == 500
        appraiser = AppraiserView(cog, 111)
        await appraiser._hire(FakeInteraction())
        assert civ(fake_client, 111).get("appraiser")
        front = FrontCompanyView(cog, 111, [])
        assert "📋 Intel reports" in labels(front)
        inflation = InflationView(cog, 111)
        await inflation._refresh(FakeInteraction())

    asyncio.run(run())


def test_buildings_focus_congress_rebels_views(db, fake_client):
    make_civ(fake_client, 111, "Playerland", gold=9000,
             owned_territories=["Egypt"], capital_province="Egypt",
             resources={"gold": 9000, "stone": 5000, "wood": 5000, "food": 5000})
    bot = FakeBot(db)

    async def run():
        from bot.commands.roadmap_round import RoadmapRoundCog
        rcog = RoadmapRoundCog(bot)
        embed, civ_doc = await rcog._buildings_embed("111")
        view = BuildingsView(rcog, 111, civ_doc)
        await view._build_it(FakeInteraction())
        assert civ(fake_client, 111)["capital_buildings"]

        refresh = _RefreshView(rcog, 111, "worldevents")
        await refresh._refresh(FakeInteraction())

        fcog = Round5Cog(bot)
        embed, settled, civ_doc = await fcog._focus_embed("111")
        fview = FocusView(fcog, 111, civ_doc)
        assert "▶️ Start focus" in labels(fview)
        await fview._start(FakeInteraction())

        ccog = Round4Cog(bot)
        cview = CongressView(ccog, 111)
        assert "✅ Vote YES" in labels(cview)
        await cview._refresh(FakeInteraction())

        rcog6 = Round6Cog(bot)
        embed, wars, hotspots = await rcog6._rebels_embed("111")
        rview = RebelsView(rcog6, 111, wars, hotspots)
        assert "⚔️ Attack" in labels(rview)
        await rview._refresh(FakeInteraction())

    asyncio.run(run())


def test_commands_attach_views(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Playerland", gold=9000,
             owned_territories=["Egypt"], capital_province="Egypt")
    bot = FakeBot(db)
    ctx = FakeCtx(FakeUser(111))

    async def run():
        cog = LivingEconomyCog(bot)
        await cog.market.callback(cog, ctx, query=None)
        await cog.printgold.callback(cog, ctx, amount=None)
        await cog.inflation.callback(cog, ctx, nation=None)
        await cog.forge.callback(cog, ctx, query=None)
        await cog.appraiser.callback(cog, ctx, query=None)
        await cog.frontcompany.callback(cog, ctx, query=None)
        from bot.commands.roadmap_round import RoadmapRoundCog
        rcog = RoadmapRoundCog(bot)
        await rcog.buildings.callback(rcog, ctx, query=None)
        await rcog.worldevents.callback(rcog, ctx)
        fcog = Round5Cog(bot)
        await fcog.focus.callback(fcog, ctx, query=None)
        ccog = Round4Cog(bot)
        await ccog.congress.callback(ccog, ctx, query=None)
        rcog6 = Round6Cog(bot)
        await rcog6.rebels.callback(rcog6, ctx, query=None)

    asyncio.run(run())
    views = [s.get("view") for s in ctx.sent]
    assert all(v is not None for v in views), views
    assert all(v.timeout == 180 for v in views)
