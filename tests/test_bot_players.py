"""Bots as actual players: every targeting command resolves bot
names, effects land on the bot civ, bots react (backfire/provoke/
grudge), anti-farm, bot peace/annex decisions, bots use systems."""
import asyncio
import random

import bot.commands.diplomacy as diplo
import bot.commands.hyperitems as hyper
from bot import bot_countries as bc
from bot import bot_reactions as br
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.hyperitems import HyperItemCommands
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

BOT_ID = "bot:republic-of-venice"


def _world(tier="easy", bot_soldiers=400, bot_gold=8000,
           player_items=()):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", soldiers=600, gold=9000,
             territories=("France",),
             hyper_items=list(player_items))
    make_civ(client, BOT_ID, "Republic of Venice",
             soldiers=bot_soldiers, gold=bot_gold,
             territories=("Italy",), is_bot=True, bot_tier=tier,
             identity_version=bc.IDENTITY_VERSION,
             balance_version=2, flag_version=bc.FLAG_VERSION)
    for province, owner in [("France", "111"), ("Italy", BOT_ID)]:
        client.seed("territories", province, {"owner_id": owner})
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


def test_resolve_and_farm_and_provoke_units():
    client, db, bot = _world(tier="hard")
    resolved = br.resolve_target_arg(db, "Republic of Venice")
    assert resolved.id == BOT_ID
    assert br.resolve_target_arg(db, "venice").id == BOT_ID
    assert br.resolve_target_arg(db, "nope nation") is None
    civ = db.get_civilization(BOT_ID)
    assert br.farm_factor(civ, "111", "rob") == 1.0
    br.record_farm(db, BOT_ID, "111", "rob")
    civ = db.get_civilization(BOT_ID)
    assert br.farm_factor(civ, "111", "rob") < 0.7
    # HARD threshold 2: second provocation sets grudge.
    assert br.provoke(db, BOT_ID, civ, "111", "rob") is not None
    warning = br.provoke(db, BOT_ID, civ, "111", "rob")
    assert "grudge" in warning
    assert db.get_civilization(BOT_ID)["grudge_target"] == "111"


def test_propaganda_vs_bot_by_name_and_cooldown(monkeypatch):
    client, db, bot = _world(player_items=["Propaganda Kit"] * 2)
    cog = HyperItemCommands(bot)
    async def _yes(ctx, *a, **k):
        return True
    cog._confirm = _yes
    monkeypatch.setattr(hyper.random, "random", lambda: 0.99)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.propaganda_campaign.callback(
            cog, ctx, target="Republic of Venice")
        assert "Propaganda Campaign Success" in _texts(ctx)
        # Second run: 12h per-target cooldown, kit kept.
        ctx2 = FakeCtx(FakeUser(111, "alice"))
        await cog.propaganda_campaign.callback(
            cog, ctx2, target="Republic of Venice")
        assert "inoculated" in _texts(ctx2)

    asyncio.run(run())
    bot_civ = client.data["civilizations"][BOT_ID]
    assert bot_civ["military"]["soldiers"] < 400
    player = client.data["civilizations"]["111"]
    assert player["military"]["soldiers"] > 600
    assert player["hyper_items"].count("Propaganda Kit") == 1


def test_propaganda_backfire_hard_bot(monkeypatch):
    client, db, bot = _world(tier="hard",
                             player_items=["Propaganda Kit"])
    cog = HyperItemCommands(bot)
    async def _yes(ctx, *a, **k):
        return True
    cog._confirm = _yes
    monkeypatch.setattr(hyper.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.propaganda_campaign.callback(
            cog, ctx, target="venice")
        assert "BACKFIRED" in _texts(ctx)

    asyncio.run(run())
    assert client.data["civilizations"]["111"]["military"][
        "soldiers"] < 600


def test_rob_bot_by_name_antifarm_provoke(monkeypatch):
    from bot.commands.ExtraEconomy import EconomyCog
    import bot.commands.ExtraEconomy as ee
    client, db, bot = _world(tier="hard")
    cog = EconomyCog(bot, db=db, storage_dir="/tmp")
    monkeypatch.setattr(ee.random, "random", lambda: 0.0)
    monkeypatch.setattr(ee.random, "randint", lambda a, b: 300)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.rob.callback(cog, ctx,
                               target="Republic of Venice")
        assert "Robbed" in _texts(ctx)
        cog.cooldowns.clear()
        ctx2 = FakeCtx(FakeUser(111, "alice"))
        await cog.rob.callback(cog, ctx2,
                               target="Republic of Venice")
        # Diminishing: second haul smaller; grudge warning shown.
        assert "grudge" in _texts(ctx2) or "furious" in _texts(ctx2)

    asyncio.run(run())
    assert client.data["civilizations"][BOT_ID]["resources"][
        "gold"] < 8000


def test_peace_offer_bot_decides(monkeypatch):
    client, db, bot = _world()
    client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": BOT_ID,
        "result": "ongoing", "war_type": "standard"})
    cog = DiplomacyCommands(bot)
    monkeypatch.setattr(diplo.random, "random", lambda: 0.0)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.simple_peace.callback(
            cog, ctx, target="Republic of Venice")
        text = _texts(ctx)
        assert "accepted" in text and "chance" in text

    asyncio.run(run())


def test_send_and_mail_to_bot_by_name():
    client, db, bot = _world()
    cog = DiplomacyCommands(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.send_resources.callback(
            cog, ctx, "Republic", "of", "Venice", rest="gold 500")
        assert client.data["civilizations"][BOT_ID][
            "resources"]["gold"] > 8000
        ctx2 = FakeCtx(FakeUser(111, "alice"))
        await cog.send_diplomatic_message.callback(
            cog, ctx2, "Republic", message="of Venice hello there")
        assert "hello" in _texts(ctx2) or "sent" in _texts(ctx2).lower() \
            or "Republic of Venice" in _texts(ctx2)

    asyncio.run(run())


def test_annex_bot_province_decides(monkeypatch):
    from bot.commands.unions import UnionCommands
    client, db, bot = _world()
    cog = UnionCommands(bot)
    monkeypatch.setattr(random, "random", lambda: 0.999)

    async def run():
        ctx = FakeCtx(FakeUser(111, "alice"))
        await cog.annex.callback(cog, ctx, country="Italy")
        text = _texts(ctx)
        assert "Republic of Venice" in text
        assert "rejected" in text or "accepted" in text

    asyncio.run(run())
    # No hanging pending request either way.
    reqs = client.data.get("annex_requests") or {}
    assert all(r.get("status") != "pending" for r in reqs.values())


def test_espionage_hard_bot_detection_and_provoke():
    from bot import espionage
    client, db, bot = _world(tier="hard")
    easy = {"is_bot": True, "bot_tier": "easy",
            "military": {"spies": 5, "soldiers": 400,
                         "tech_level": 2},
            "resources": {"gold": 8000}}
    hard = dict(easy, bot_tier="hard")
    attacker = {"military": {"spies": 5, "soldiers": 600,
                             "tech_level": 2},
                "resources": {"gold": 9000}}
    assert espionage.success_chance("steal", attacker, hard) < \
        espionage.success_chance("steal", attacker, easy)
    # Caught vs bot -> provocation recorded.
    class Rng:
        def random(self):
            return 0.999
    result = espionage.execute_operation(
        db, "111", BOT_ID, "steal", rng=Rng())
    assert result["status"] == "caught"
    civ = db.get_civilization(BOT_ID)
    assert (civ.get("provocations") or {}).get("111")


def test_bot_tick_uses_systems_and_grudge_war():
    client, db, bot = _world(tier="hard", bot_gold=40000)
    # Player borders bot (France/Italy are not adjacent in state
    # data necessarily; put player in Austria? use Germany/Italy
    # adjacency via owned territories swap).
    client.data["civilizations"]["111"]["owned_territories"] = [
        "Austria"]
    client.data["civilizations"][BOT_ID]["grudge_target"] = "111"
    events = []
    for seed in range(30):
        result = bc.tick(db, rng=random.Random(seed), force=True)
        events.extend(result["events"])
        if any("grudge" in e for e in events):
            break
        # reset war if declared without grudge text etc.
    wars = client.data.get("wars") or {}
    assert any(w.get("attacker_id") == BOT_ID
               and w.get("defender_id") == "111"
               for w in wars.values()), (events, wars)


def test_bot_tick_blackmarket_and_propaganda_events():
    client, db, bot = _world(tier="hard", bot_gold=60000,
                             bot_soldiers=1500)
    client.data["civilizations"]["111"]["owned_territories"] = [
        "Austria"]
    seen = set()
    for seed in range(200):
        # keep gold topped up so BM can fire
        client.data["civilizations"][BOT_ID]["resources"][
            "gold"] = 60000
        result = bc.tick(db, rng=random.Random(seed), force=True)
        for e in result["events"]:
            if "black market" in e:
                seen.add("bm")
            if "propaganda swayed" in e:
                seen.add("prop")
        if seen == {"bm", "prop"}:
            break
        # clear wars so tick keeps acting
        for w in (client.data.get("wars") or {}).values():
            w["result"] = "peace"
    assert seen == {"bm", "prop"}, seen
    assert client.data["civilizations"][BOT_ID].get("hyper_items")
