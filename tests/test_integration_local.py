"""Local integration tests: real cogs + real command callbacks + real
button/select callbacks, driven by fake Discord ctx/interaction objects
against the fake Firestore from conftest. This is as close to a live
Discord session as we can get without a bot token: everything except
the gateway, slash-command sync, and real Firestore retries runs for
real (embeds, views, transactions, map rendering, economy math).
"""
import asyncio
from datetime import datetime, timezone

import discord
import pytest

from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager

# ---------------------------------------------------------------- fakes


class FakeUser:
    def __init__(self, uid, name=None):
        self.id = int(uid)
        self.name = name or f"user{uid}"
        self.display_name = self.name
        self.bot = False
        self.mention = f"<@{uid}>"


class FakeMessage:
    def __init__(self, channel=None):
        self.channel = channel
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)
        return self


class FakeChannel:
    def __init__(self, name="general"):
        self.name = name
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage(self)
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeCtx:
    def __init__(self, author, channel=None):
        self.author = author
        self.channel = channel or FakeChannel()
        self.guild = object()
        self.interaction = None
        self.command = None
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage(self.channel)
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeResponse:
    def __init__(self):
        self.messages = []
        self.edits = []
        self.deferred = False

    async def send_message(self, content=None, **kwargs):
        self.messages.append({"content": content, **kwargs})

    async def edit_message(self, **kwargs):
        self.edits.append(kwargs)

    async def defer(self, **kwargs):
        self.deferred = True


class FakeFollowup:
    def __init__(self):
        self.sent = []

    async def send(self, content=None, **kwargs):
        msg = FakeMessage()
        self.sent.append({"content": content, "message": msg, **kwargs})
        return msg


class FakeInteraction:
    def __init__(self, user, channel=None, data=None):
        self.user = user
        self.channel = channel or FakeChannel()
        self.data = data or {}
        self.response = FakeResponse()
        self.followup = FakeFollowup()
        self.original_edits = []

    async def edit_original_response(self, **kwargs):
        self.original_edits.append(kwargs)
        return FakeMessage(self.channel)


class FakeBot:
    def __init__(self, db):
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()
        self._cogs = {}

    def add_cog(self, cog):
        self._cogs[type(cog).__name__] = cog
        return cog

    def get_cog(self, name):
        return self._cogs.get(name)

    def remove_command(self, name):
        return None

    async def fetch_user(self, uid):
        return FakeUser(uid)


def make_civ(fake_client, uid, name, gold=5000, wood=1000, stone=1000,
             food=1000, citizens=1000, soldiers=100, land=600_000,
             territories=("France",), **extra):
    data = {
        "name": name,
        "ideology": "democracy",
        "region": "Europe",
        "resources": {"gold": gold, "food": food, "wood": wood,
                      "stone": stone},
        "population": {"citizens": citizens, "employed": citizens // 2,
                       "happiness": 80, "hunger": 10},
        "military": {"soldiers": soldiers, "spies": 5, "tech_level": 2},
        "territory": {"land_size": land},
        "owned_territories": list(territories),
        "bonuses": {},
        "hyper_items": [],
        "union": None,
        "victory_achieved": False,
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


def justify_ready(fake_client, uid, target_id):
    """Seed a ready war justification (declare gate, 2026-12-28)."""
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc)
    doc = fake_client.data["civilizations"][str(uid)]
    doc.setdefault("war_justifications", {})[str(target_id)] = {
        "goal": "conquest",
        "created_at": (now - timedelta(minutes=2)).isoformat(),
        "ready_at": (now - timedelta(minutes=1)).isoformat(),
        "expires_at": (now + timedelta(minutes=29)).isoformat()}


@pytest.fixture
def world(db, fake_client):
    """Bot + 3 seeded civs owning real map provinces."""
    make_civ(fake_client, 111, "Testland", gold=5000,
             territories=("France", "Germany"))
    make_civ(fake_client, 222, "Other Empire", gold=3000,
             territories=("Spain",))
    make_civ(fake_client, 333, "Poorland", gold=10, wood=0, stone=0,
             territories=("Italy",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222"), ("Italy", "333")]:
        fake_client.seed("territories", province, {"owner_id": owner})
    return FakeBot(db)


def run(coro):
    return asyncio.run(coro)


def gold_of(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]["resources"]["gold"]


def button(view, label):
    return next(c for c in view.children
                if isinstance(c, discord.ui.Button) and c.label == label)


# ---------------------------------------------------------------- quests


def test_quests_render_claim_once_and_second_claim_rejected(world, fake_client):
    from bot.commands.quests import QuestsCog
    from bot.quests import daily_quests

    cog = world.add_cog(QuestsCog(world))
    today = datetime.now(timezone.utc).date()
    quests = daily_quests("111", today)
    # Seed counters completing every quest today.
    counters = {q["counter"]: q["target"] for q in quests}
    fake_client.seed("daily_quests", f"111_{today.isoformat()}",
                     {"counters": counters, "claimed": []})

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.quests.callback(cog, ctx)
        assert len(ctx.sent) == 1
        embed = ctx.sent[0]["embed"]
        assert "Daily Quests" in embed.title
        assert len(embed.fields) == 3
        assert all("Ready to claim" in f.name for f in embed.fields)
        view = ctx.sent[0]["view"]
        assert view is not None

        # Click the real Claim button.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Claim rewards").callback(interaction)
        assert interaction.response.deferred
        assert "Claimed 3 quest(s)" in interaction.original_edits[0]["content"]
        gold_after_first = gold_of(fake_client, 111)
        assert gold_after_first > 5000  # rewards + streak bonus landed

        # Second claim via command: nothing left, gold unchanged.
        ctx2 = FakeCtx(FakeUser(111))
        await cog.questclaim.callback(cog, ctx2)
        assert "No completed quests" in ctx2.sent[0]["content"]
        assert gold_of(fake_client, 111) == gold_after_first
        return gold_after_first

    run(scenario())


def test_quests_no_civ_message(world):
    from bot.commands.quests import QuestsCog
    cog = QuestsCog(world)

    async def scenario():
        ctx = FakeCtx(FakeUser(999))
        await cog.quests.callback(cog, ctx)
        assert "need a civilization" in ctx.sent[0]["content"]

    run(scenario())


# ---------------------------------------------------------------- achievements


def test_achievements_render_and_unlock_grants_once(world, fake_client):
    from bot.commands.achievements import AchievementsCog

    cog = world.add_cog(AchievementsCog(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.achievements.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Achievements — Testland" in embed.title
        # Testland: 2 territories, 600k km2, 1000 citizens, 80 happiness
        # -> several unlocks announced + paid.
        announcements = [s for s in ctx.channel.sent
                         if s["content"] and "unlocked" in s["content"]]
        assert announcements, "expected an unlock announcement"
        gold_after = gold_of(fake_client, 111)
        assert gold_after > 5000
        unlocked = set(fake_client.data["achievements"]["111"].keys()) \
            if "achievements" in fake_client.data else set()
        # get_achievements shape may nest; use the DB API instead.
        unlocked = set(world.db.get_achievements("111"))
        assert "first_steps" in unlocked
        assert "vast_lands" in unlocked

        # Running it again grants nothing new.
        ctx2 = FakeCtx(FakeUser(111))
        await cog.achievements.callback(cog, ctx2)
        assert gold_of(fake_client, 111) == gold_after
        assert not [s for s in ctx2.channel.sent
                    if s["content"] and "unlocked" in s["content"]]

    run(scenario())


# ---------------------------------------------------------------- map


def test_map_sends_png_and_refresh_rerenders(world, fake_client):
    from bot.commands.map_cog import MapCog

    cog = world.add_cog(MapCog(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.show_map.callback(cog, ctx)
        sent = ctx.sent[0]
        assert "world map" in sent["content"]
        png_file = sent["file"]
        assert png_file.filename == "world_map.png"
        data = png_file.fp.read()
        assert data[:8] == b"\x89PNG\r\n\x1a\n"
        assert len(data) > 10_000

        # Spain changes hands; refresh (past the 10s rate limit) must
        # re-render and edit the message with a fresh attachment.
        fake_client.data["territories"]["Spain"]["owner_id"] = "111"
        world.db._bulk_cache.invalidate("territories")
        view = sent["view"]
        view._last_refresh = 0.0
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Refresh map").callback(interaction)
        assert interaction.response.deferred
        edit = interaction.original_edits[0]
        assert edit["attachments"][0].filename == "world_map.png"
        new_data = edit["attachments"][0].fp.read()
        assert new_data[:8] == b"\x89PNG\r\n\x1a\n"
        assert new_data != data  # ownership change recoloured the map

        # Immediate second refresh is rate-limited.
        interaction2 = FakeInteraction(FakeUser(111))
        await button(view, "Refresh map").callback(interaction2)
        assert "just refreshed" in interaction2.response.messages[0]["content"]

    run(scenario())


# ---------------------------------------------------------------- warhelp


def test_warhelp_and_category_select(world):
    from bot.commands.basic import BasicCommands

    cog = world.add_cog(BasicCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.warhelp.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Command Categories" in embed.title
        view = ctx.sent[0]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        values = [o.value for o in select.options]
        assert "basic" in values and "military" in values

        interaction = FakeInteraction(
            FakeUser(111), data={"values": ["military"]})
        await select.callback(interaction)
        edited = interaction.response.edits[0]["embed"]
        assert "Military" in edited.title
        assert any("attack" in f.value or "train" in f.value
                   for f in edited.fields)

        # Direct category argument still works.
        ctx2 = FakeCtx(FakeUser(111))
        await cog.warhelp.callback(cog, ctx2, category="basic")
        assert "Basic" in ctx2.sent[0]["embed"].title

    run(scenario())


# ---------------------------------------------------------------- store


def test_store_select_buy_and_insufficient_gold(world, fake_client):
    from bot.commands.store import StoreCommands

    cog = world.add_cog(StoreCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.view_store.callback(cog, ctx)
        assert "Civilization Store" in ctx.sent[0]["embed"].title
        view = ctx.sent[0]["view"]
        buy = button(view, "Buy")
        assert buy.disabled is True  # nothing selected yet

        # Select farm_upgrade (500 gold + 200 wood), then Buy.
        select = view.item_select
        select._values = ["farm_upgrade"]
        interaction = FakeInteraction(FakeUser(111))
        await select.callback(interaction)
        assert view.selected == "farm_upgrade"
        assert buy.disabled is False
        assert "Selected:" in interaction.response.edits[0]["embed"].fields[-1].name

        interaction2 = FakeInteraction(FakeUser(111))
        await buy.callback(interaction2)
        embed = interaction2.original_edits[0]["embed"]
        assert "Purchase Successful" in embed.title
        civ = fake_client.data["civilizations"]["111"]
        assert civ["resources"]["gold"] == 4500
        assert civ["resources"]["wood"] == 800
        assert civ["bonuses"]["farm_bonus"] == 0.25

        # Re-buying the same upgrade is rejected, balance untouched.
        ok, result = await cog.purchase_upgrade("111", "farm_upgrade")
        assert ok is False and "already own" in result
        assert gold_of(fake_client, 111) == 4500

        # Poorland can't afford it: rejected, nothing deducted/applied.
        ok, result = await cog.purchase_upgrade("333", "farm_upgrade")
        assert ok is False and "Cannot afford" in result
        assert gold_of(fake_client, 333) == 10
        assert "farm_bonus" not in (
            fake_client.data["civilizations"]["333"].get("bonuses") or {})

    run(scenario())


# ---------------------------------------------------------------- leaderboard + status


def test_leaderboard_pagination(world, fake_client):
    from bot.commands.basic import BasicCommands

    for i in range(9):  # 3 seeded + 9 = 12 civs -> 2 pages
        make_civ(fake_client, 400 + i, f"Extra{i}", gold=100 * i,
                 territories=())
    cog = world.add_cog(BasicCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.leaderboard.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Leaderboard" in embed.title
        assert embed.footer.text == "Page 1/2"
        assert "Testland" in embed.description  # richest/biggest = #1
        view = ctx.sent[0]["view"]
        assert view is not None

        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Next ▶").callback(interaction)
        page2 = interaction.response.edits[0]["embed"]
        assert page2.footer.text == "Page 2/2"
        assert view.index == 1
        assert button(view, "Next ▶").disabled is True

        interaction2 = FakeInteraction(FakeUser(111))
        await button(view, "◀ Prev").callback(interaction2)
        assert interaction2.response.edits[0]["embed"].footer.text == "Page 1/2"
        assert view.index == 0

    run(scenario())


def test_status_buttons_row_and_callbacks(world, fake_client):
    from bot.commands.achievements import AchievementsCog
    from bot.commands.basic import BasicCommands
    from bot.commands.map_cog import MapCog
    from bot.commands.quests import QuestsCog
    from bot.commands.unions import UnionCommands

    world.add_cog(BasicCommands(world))
    world.add_cog(MapCog(world))
    world.add_cog(QuestsCog(world))
    world.add_cog(AchievementsCog(world))
    cog = world.add_cog(UnionCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.status.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Testland" in embed.title
        view = ctx.sent[0]["view"]
        labels = {c.label for c in view.children
                  if isinstance(c, discord.ui.Button)}
        assert labels == {"Map", "Quests", "Achievements", "Leaderboard",
                          "Wonders", "Market", "Auction", "Card"}

        # Quests button -> ephemeral followup embed.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Quests").callback(interaction)
        assert interaction.response.deferred
        assert "Daily Quests" in interaction.followup.sent[0]["embed"].title

        # Leaderboard button -> ephemeral followup embed.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Leaderboard").callback(interaction)
        assert "Leaderboard" in interaction.followup.sent[0]["embed"].title

        # Map button -> followup with PNG attachment.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Map").callback(interaction)
        assert interaction.followup.sent[0]["file"].filename == "world_map.png"

        # Achievements button -> ephemeral followup embed.
        interaction = FakeInteraction(FakeUser(111))
        await button(view, "Achievements").callback(interaction)
        assert "Achievements" in interaction.followup.sent[0]["embed"].title

        # Another user clicking gets denied by interaction_check.
        stranger = FakeInteraction(FakeUser(222))
        assert await view.interaction_check(stranger) is False
        assert stranger.response.messages[0]["ephemeral"] is True

    run(scenario())


# ---------------------------------------------------------------- trade proposal buttons


def test_trade_proposal_accept_button_swaps_once(world, fake_client):
    from bot.commands.diplomacy import DiplomacyCommands

    cog = world.add_cog(DiplomacyCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.propose_trade.callback(
            cog, ctx, target=FakeUser(222), offer_resource="gold",
            offer_amount=500, request_resource="food", request_amount=200)
        # First send is the proposal (embed+view), then confirmation.
        proposal = next(s for s in ctx.sent if s.get("view") is not None)
        assert "Trade Proposal" in proposal["embed"].title
        view = proposal["view"]

        # Proposer can't accept their own proposal (recipient-only view).
        wrong = FakeInteraction(FakeUser(111))
        assert await view.interaction_check(wrong) is False

        # Recipient clicks Accept: 500 gold 111->222, 200 food 222->111.
        interaction = FakeInteraction(FakeUser(222))
        await button(view, "Accept").callback(interaction)
        assert "Trade Accepted" in interaction.original_edits[0]["content"]
        assert gold_of(fake_client, 111) == 4500
        assert gold_of(fake_client, 222) == 3500
        assert fake_client.data["civilizations"]["111"]["resources"]["food"] == 1200
        assert fake_client.data["civilizations"]["222"]["resources"]["food"] == 800

        # Second click is a no-op (already decided), balances unchanged.
        interaction2 = FakeInteraction(FakeUser(222))
        await button(view, "Accept").callback(interaction2)
        assert "Already decided" in interaction2.response.messages[0]["content"]
        assert gold_of(fake_client, 111) == 4500

    run(scenario())


# ---------------------------------------------------------------- economy + conquer


def test_economy_census_and_gather(world, fake_client):
    from bot.commands.economy import EconomyCommands

    cog = world.add_cog(EconomyCommands(world))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.show_census.callback(cog, ctx)
        embed = ctx.sent[0]["embed"]
        assert "Census" in embed.title
        assert "5.0K" in embed.fields[0].value  # format_number compacts

        before = dict(fake_client.data["civilizations"]["111"]["resources"])
        ctx2 = FakeCtx(FakeUser(111))
        await cog.gather_resources.callback(cog, ctx2)
        assert ctx2.sent, "gather should reply"
        after = fake_client.data["civilizations"]["111"]["resources"]
        # Gathering never removes resources.
        assert all(after[r] >= before[r] for r in before)

    run(scenario())


def test_conquer_territory_transfer(world, fake_client):
    async def scenario():
        ok = await world.adb.conquer_territory("111", "222", "Spain")
        assert ok is True
        assert fake_client.data["territories"]["Spain"]["owner_id"] == "111"
        owned111 = fake_client.data["civilizations"]["111"]["owned_territories"]
        assert "Castile (Spain)" in owned111  # legacy parent = all regions
        assert not any(p.endswith("(Spain)") for p in
                       fake_client.data["civilizations"]["222"]["owned_territories"])

    run(scenario())


# ---------------------------------------------------------------- full bot assembly


def test_all_cogs_load_on_real_bot_offline(db, tmp_path):
    """Every cog main.py loads, on a real discord.py Bot (no gateway):
    catches duplicate command names, hybrid/slash registration errors,
    and invalid app-command payloads that would fail slash sync."""
    from discord.ext import commands as ext_commands

    async def scenario():
        intents = discord.Intents.default()
        intents.message_content = True
        intents.members = True
        bot = ext_commands.Bot(command_prefix=".", intents=intents)
        bot.db = db
        bot.adb = AsyncDatabase(db)
        bot.civ_manager = CivilizationManager(db)
        bot.aciv = AsyncFacade(bot.civ_manager)
        bot.user_locks = UserLockRegistry()

        # Mirror WarBot.add_cog (main.py): organize slash groups
        # after every cog, else 217 hybrids trip discord.py's
        # 100-top-level CommandLimitReached during cog load.
        from bot.slash_commands import organize_app_commands
        _add_cog = bot.add_cog

        async def _add_cog_grouped(cog, **kwargs):
            await _add_cog(cog, **kwargs)
            organize_app_commands(bot.tree)

        bot.add_cog = _add_cog_grouped

        from bot.commands.ExtraEconomy import setup as setup_extra_economy
        from bot.commands.achievements import AchievementsCog
        from bot.commands.admin import AdminCommands
        from bot.commands.basic import BasicCommands
        from bot.commands.countryballs import CountryballCog
        from bot.commands.diplomacy import DiplomacyCommands
        from bot.commands.economy import EconomyCommands
        from bot.commands.hyperitems import HyperItemCommands
        from bot.commands.industrial import IndustrialCog
        from bot.commands.map_cog import MapCog
        from bot.commands.military import MilitaryCommands
        from bot.commands.quests import QuestsCog
        from bot.commands.store import StoreCommands
        from bot.commands.territory import TerritoryCog
        from bot.commands.unions import UnionCommands
        from bot.commands.wonders import WondersCog
        from bot.commands.espionage import EspionageCog
        from bot.commands.events_cog import EventsCog
        from bot.commands.seasons import SeasonsCog
        from bot.commands.tutorial import TutorialCog, DailyCog
        from bot.commands.market import MarketCog
        from bot.commands.auction import AuctionCog
        from bot.commands.war_depth import WarDepthCog
        from bot.commands.tech import TechCog
        from bot.commands.prestige import PrestigeCog
        from bot.commands.war_goals import WarGoalsCog

        # Same order as main.py setup_hook.
        await bot.add_cog(BasicCommands(bot))
        await bot.add_cog(EconomyCommands(bot))
        await setup_extra_economy(bot, db=db, storage_dir=str(tmp_path))
        for cls in (MilitaryCommands, DiplomacyCommands, StoreCommands,
                    HyperItemCommands, AdminCommands, IndustrialCog,
                    TerritoryCog, MapCog, CountryballCog, UnionCommands,
                    QuestsCog, AchievementsCog, WondersCog, EspionageCog,
                    EventsCog, SeasonsCog, TutorialCog, DailyCog,
                    MarketCog, AuctionCog, WarDepthCog, TechCog,
                    PrestigeCog, WarGoalsCog):
            await bot.add_cog(cls(bot))

        names = [c.name for c in bot.commands]
        assert len(names) == len(set(names)), "duplicate command names"
        assert len(names) >= 170
        assert bot.get_command("status").cog.__class__.__name__ == "UnionCommands"
        for name in ("quests", "questclaim", "achievements", "map",
                     "warhelp", "store", "leaderboard", "status",
                     "wonders", "spy", "spyname", "event", "season",
                     "seasonclaim", "tutorial", "daily", "market",
                     "marketinfo", "auction", "wars", "lastbattle",
                     "techtree",
                     "prestige"):
            assert bot.get_command(name) is not None, name

        app_commands = bot.tree.get_commands()
        from bot.slash_commands import SLASH_GROUPS
        assert len(app_commands) == len(SLASH_GROUPS)
        for cmd in app_commands:  # payload sync would send to Discord
            payload = cmd.to_dict(bot.tree)
            assert payload["name"] == cmd.name

        for cog_name in list(bot.cogs):
            await bot.remove_cog(cog_name)
        await bot.close()

    run(scenario())


# ---------------------------------------------------------------- dashboard with data


def test_dashboard_with_seeded_data(world, fake_client, monkeypatch):
    """Flask dashboard against seeded fake Firestore (Database injected):
    home, country page, map and APIs serve real seeded numbers."""
    import web.dashboard as dashboard

    monkeypatch.setattr(dashboard, "db", world.db)
    monkeypatch.setattr(dashboard, "civ_manager", world.civ_manager)
    monkeypatch.setattr(dashboard, "_MAP_CACHE",
                        {"key": None, "png": None, "ts": 0.0})
    client = dashboard.app.test_client()

    health = client.get("/health")
    assert health.status_code == 200
    assert health.get_json()["database"] == "connected"

    home = client.get("/")
    assert home.status_code == 200
    assert b"Testland" in home.data

    country = client.get("/testland")
    assert country.status_code == 200
    assert b"Testland" in country.data

    stats = client.get("/api/stats")
    assert stats.status_code == 200
    assert stats.get_json()["total_civilizations"] == 3

    civs = client.get("/api/civilizations")
    assert civs.status_code == 200
    assert {c["name"] for c in civs.get_json()} == {
        "Testland", "Other Empire", "Poorland"}

    map_png = client.get("/map.png")
    assert map_png.status_code == 200
    assert map_png.mimetype == "image/png"
    assert map_png.data[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(map_png.data) > 10_000

    assert client.get("/no-such-country").status_code == 404
