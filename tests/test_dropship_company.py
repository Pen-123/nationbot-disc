"""Dropship + niche companies + bot commerce."""
import random
from datetime import datetime, timedelta, timezone

from bot import dropship as ds
from bot import living_economy as le

NOW = datetime(2026, 12, 31, 12, tzinfo=timezone.utc)


def seed(client, uid, name="Spain", gold=100000, bot=False, **kw):
    doc = {"name": name, "user_id": uid,
           "resources": {"gold": gold, "food": 0, "wood": 0,
                         "stone": 0},
           "owned_territories": ["Madrid"], "is_bot": bot, **kw}
    client.seed("civilizations", uid, doc)
    return doc


def civ(db, uid):
    return db.get_civilization(uid)


def test_reject_roast_and_approve_fallback_and_llm():
    for bad in ("a literal cloud", "nuclear warhead", "air"):
        r = ds.evaluate_product(bad, "trust me bro")
        assert not r["approved"]
        assert r["verdict"].startswith("HELL NAH")
    ok = ds.evaluate_product("Sunset Lamp", "viral cozy lamp",
                             llm_fn=lambda p: None)
    assert ok["approved"] and 1 <= ok["hype"] <= 100
    assert 24 <= ok["lifespan_h"] <= 72 and ok["niche"] == "home"
    llm = ds.evaluate_product(
        "Smart Mug", "heats itself",
        llm_fn=lambda p: '{"approved":true,"hype":999,"margin":40,'
                         '"lifespan_h":48,"niche":"tech",'
                         '"verdict":"hot"}')
    assert llm["hype"] == 100 and llm["niche"] == "tech"  # clamped
    rej = ds.evaluate_product(
        "Mystery Box", "???",
        llm_fn=lambda p: '{"approved":false,"verdict":"scam"}')
    assert rej["verdict"].startswith("HELL NAH")


def test_income_trend_decay_and_collect_tax_tariff(db, fake_client):
    seed(fake_client, "1")
    seed(fake_client, "2", "France")
    ds.register_company(db, "1", "home", host_id="2",
                        host_name="France", now=NOW)
    ds.set_policy(db, "2", tax=10, tariff=20)
    ev = {"approved": True, "name": "Sunset Lamp", "niche": "home",
          "hype": 100, "margin": 50, "lifespan_h": 24,
          "verdict": "ok"}
    r = ds.add_product(db, "1", ev, source_id="3",
                       source_name="Elsewhere", now=NOW)
    assert r["status"] == "ok" and r["hourly"] > 0
    # 24h trend + 24h decayed at 10%
    later = NOW + timedelta(hours=48)
    c = civ(db, "1")
    hourly_now = ds.product_hourly(c, ds.store_of(c),
                                   ds.store_of(c)["products"][0],
                                   now=later)
    assert hourly_now == round(r["hourly"] * 0.1, 2)
    out = ds.collect(db, "1", now=later)
    assert out["status"] == "ok" and out["net"] > 0
    assert out["tax"] > 0 and out["tariff"] > 0
    assert out["refunds"] > 0  # sea mail
    # host treasury received tax+tariff
    # +1000 LLC registration fee + tax/tariff treasury
    assert ds.gold_of(civ(db, "2")) == 101000 + out["treasury"]


def test_slots_store_logistics_marketing(db, fake_client):
    seed(fake_client, "1")
    assert ds.upgrade(db, "1", "logistics")["status"] == "ok"
    assert ds.upgrade(db, "1", "logistics")["reason"] == "need_tier"
    assert ds.upgrade(db, "1", "store")["status"] == "ok"
    assert ds.upgrade(db, "1", "logistics")["status"] == "ok"
    assert ds.upgrade(db, "1", "marketing:viral",
                      now=NOW)["status"] == "ok"
    for _ in range(9):
        assert ds.upgrade(db, "1", "slot")["status"] == "ok"
    assert ds.store_of(civ(db, "1"))["slots"] == 10
    assert ds.upgrade(db, "1", "slot")["reason"] == "max"
    # drone zero refunds at tier>=2
    ds.upgrade(db, "1", "store")
    r = ds.upgrade(db, "1", "logistics")
    assert r["status"] == "ok" and "Drone" in r["label"]
    assert ds.LOGISTICS[3][2] == 0


def test_sponsor_offer_accept_events(db, fake_client):
    seed(fake_client, "1")
    ev = ds.evaluate_product("Sunset Lamp", "viral lamp",
                             llm_fn=lambda p: None)
    ds.add_product(db, "1", ev, now=NOW)
    offer = ds.sponsor_offer(db, "1", llm_fn=lambda p: None,
                             rng=random.Random(3))
    assert offer["status"] == "ok" and offer["offer"]["cost"] > 0
    r = ds.accept_sponsor(db, "1", now=NOW, rng=random.Random(3))
    assert r["status"] == "ok"
    assert r["event"] in ("smooth", "controversy", "viral_boom")
    assert ds.store_of(civ(db, "1"))["sponsor"]["name"]


def test_multi_niche_companies_factory_staff_ipo(db, fake_client):
    seed(fake_client, "1")
    seed(fake_client, "2", "Buyer")
    for niche in ("tech", "fashion", "food", "military", "luxury"):
        r = ds.register_company(db, "1", niche, now=NOW)
        assert r["status"] == "ok", niche
    assert ds.register_company(db, "1", "tech")["reason"] == \
        "niche_taken"
    assert len(ds.companies_of(civ(db, "1"))) == 5
    assert ds.build_factory(db, "1", "tech")["status"] == "ok"
    hire = ds.hire_staff(db, "1", "tech", "cmo", name="Maya",
                         rng=random.Random(1))
    assert hire["status"] == "ok"
    assert ds.hire_staff(db, "1", "tech", "cmo")["reason"] == "filled"
    ev = {"approved": True, "name": "Smart Watch", "niche": "tech",
          "hype": 90, "margin": 50, "lifespan_h": 72, "verdict": "ok"}
    ds.add_product(db, "1", ev, now=NOW)
    ipo = ds.ipo(db, "1", "tech", now=NOW)
    assert ipo["status"] == "ok", ipo
    listing = le.resolve_listing(db, ipo["listing"]["ticker"], now=NOW)
    assert listing and listing["kind"] == "dropship"
    buy = le.buy_shares(db, "2", listing["id"], 10, now=NOW)
    assert buy["status"] == "ok"
    sell = le.sell_shares(db, "2", listing["id"], 5, now=NOW)
    assert sell["status"] == "ok"
    fund, dormant = le.share_fundamental(listing, civ(db, "1"))
    assert fund > 2 and not dormant


def test_policy_trade_war_sabotage(db, fake_client):
    seed(fake_client, "1")
    seed(fake_client, "2", "Rival")
    ev = ds.evaluate_product("Sunset Lamp", "viral lamp",
                             llm_fn=lambda p: None)
    ds.add_product(db, "2", ev, now=NOW)
    ds.set_policy(db, "1", tax=15, tariff=25)
    assert ds.policy_of(civ(db, "1"))["tariff_rate"] == 25
    ds.declare_trade_war(db, "1", "2", "Rival")
    assert "2" in ds.policy_of(civ(db, "1"))["trade_wars"]
    # forced success sabotage
    class Win(random.Random):
        def random(self):
            return 0.0
    r = ds.sabotage(db, "1", "2", "ddos", now=NOW, rng=Win())
    assert r["success"] and ds.store_hourly(civ(db, "2"), NOW) == 0
    r = ds.sabotage(db, "1", "2", "smear", now=NOW, rng=Win())
    assert r["success"]
    hype = ds.store_of(civ(db, "2"))["products"][0]["hype"]
    assert hype == max(1, ev["hype"] - 20)


def test_bot_commerce_tariff_company_tradewar_sabotage(
        db, fake_client):
    bot = seed(fake_client, "bot:1", "British Empire", gold=50000,
               bot=True, bot_tier="hard", ideology="capitalism")
    seed(fake_client, "9", "Humanland", gold=80000)
    ev = ds.evaluate_product("Sunset Lamp", "viral lamp",
                             llm_fn=lambda p: None)
    ds.add_product(db, "9", ev, now=NOW)
    rng = random.Random(7)
    events = []
    for _ in range(30):
        civs = db.get_all_civilizations()
        events += ds.bot_tick(db, civs, {"bot:1"}, rng=rng, now=NOW)
    b = civ(db, "bot:1")
    assert "corp_policy" in b  # bot set tax/tariff
    assert ds.companies_of(b)  # bot registered niche company(ies)
    assert ds.store_of(b)["products"] or \
        ds.store_of(b).get("lifetime_earned") is not None
    text = " ".join(events)
    assert "corporate tax" in text or "tariff" in text
    # bot can trade-war + sabotage explicitly via same paths
    ds.declare_trade_war(db, "bot:1", "9", "Humanland")
    assert "9" in ds.policy_of(civ(db, "bot:1"))["trade_wars"]


def test_embeds_within_limits(db, fake_client):
    seed(fake_client, "1")
    for niche in ds.NICHES:
        ds.register_company(db, "1", niche, now=NOW)
    ds.upgrade(db, "1", "slot")
    from bot.commands.dropship import corp_embed, store_embed
    for embed in (store_embed(civ(db, "1")), corp_embed(civ(db, "1"))):
        assert len(embed.title) <= 256
        assert len(embed.description) <= 4096
        assert len(embed.fields) <= 25


def test_registration_harness():
    import asyncio
    import discord
    from discord.ext import commands
    from bot.commands.dropship import DropshipCog
    from bot.slash_commands import SLASH_GROUPS, organize_app_commands

    class FakeDB:
        pass

    async def main():
        bot = commands.Bot(command_prefix=".",
                           intents=discord.Intents.none())
        bot.db = FakeDB()
        await bot.add_cog(DropshipCog(bot))
        names = {c.name for c in bot.commands}
        assert {"dropship", "corp"} <= names
        organize_app_commands(bot.tree)
        groups = {g.name: [c.name for c in g.commands]
                  for g in bot.tree.get_commands()}
        assert "dropship" in groups["commerce"]
        assert "corp" in groups["info"]
        for group, (_d, cmds) in SLASH_GROUPS.items():
            assert len(cmds) <= 25, group
        await bot.close()
    asyncio.run(main())
