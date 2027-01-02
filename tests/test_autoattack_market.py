"""Auto-attack, soldier market, spoils nerf, province attack,
faster bot wars, bot market trading."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot import battle_tactics as bt
from bot import bot_countries as bc
from bot import living_economy as le
from bot import soldier_market as sm
from test_living_economy import SeqRng, seed_market
from test_round4 import make_civ

NOW = datetime(2027, 1, 2, 9, 0, tzinfo=timezone.utc)


def test_soldier_market_supply_price_restock(db, fake_client):
    make_civ(fake_client, 111, "Buyer", gold=10_000_000,
             soldiers=100)
    st = sm.get_status(db, now=NOW)
    assert st["supply"] == sm.START_SUPPLY
    assert st["price"] == sm.price_for(sm.START_SUPPLY)
    # Can't buy 20k: supply caps it, nothing charged.
    r = sm.buy(db, "111", 20000, now=NOW)
    assert r["status"] == "error" and r["reason"] == "supply"
    assert db.get_civilization("111")["military"]["soldiers"] == 100
    r = sm.buy(db, "111", 1000, now=NOW, buyer_name="Buyer")
    assert r["status"] == "ok" and r["soldiers"] == 1100
    assert r["supply"] == sm.START_SUPPLY - 1000
    # Price rises as supply drains; hourly restock.
    assert sm.price_for(0) > sm.price_for(10000) == 20
    st = sm.get_status(db, now=NOW + timedelta(hours=3))
    assert st["supply"] == sm.START_SUPPLY - 1000 \
        + 3 * sm.HOURLY_SUPPLY
    # Gold gate.
    make_civ(fake_client, 222, "Poor", gold=10)
    assert sm.buy(db, "222", 100, now=NOW)["reason"] == "gold"


def test_bot_mobilization_draws_same_market():
    bot = {"user_id": "bot:land", "name": "Botland", "is_bot": True,
           "bot_tier": "hard", "ideology": "fascism",
           "owned_territories": ["Libya", "Egypt", "Sudan",
                                 "Chad", "Niger", "Algeria",
                                 "Mali"],
           "resources": {"gold": 500000, "food": 100000,
                         "wood": 0, "stone": 0},
           "military": {"soldiers": 100, "spies": 0},
           "population": {"citizens": 1000, "happiness": 75}}
    market = {"supply": 300, "total_sold": 0}
    bc.bot_military_build(bot, factor=1.0, at_war=True,
                          soldier_market=market)
    bought = bot["military"]["soldiers"] - 100
    assert 0 < bought <= 300
    assert market["supply"] == 300 - bought


def test_spoils_nerfed_and_capped():
    rich = {"resources": {"gold": 10_000_000, "food": 10_000_000,
                          "stone": 10_000_000,
                          "wood": 10_000_000}}
    spoils = bt.spoils_of_war(rich, level=10, mult=0.8)
    assert spoils["gold"] <= 2500
    assert all(spoils[r] <= 1000
               for r in ("food", "stone", "wood"))
    # Even uncapped rate math is small vs old 15%.
    small = {"resources": {"gold": 10000, "food": 10000,
                           "stone": 0, "wood": 0}}
    assert bt.spoils_of_war(small, 10)["gold"] == 600


def test_province_target_resolution(db, fake_client):
    from bot.commands.military import MilitaryCommands
    from test_integration_local import FakeBot
    make_civ(fake_client, "bot:mexico", "Mexican Empire",
             is_bot=True, bot_tier="hard",
             owned_territories=["Central Mexico (Mexico)",
                                "Northern Mexico (Mexico)"])
    fake_client.seed("territories", "Central Mexico (Mexico)",
                     {"owner_id": "bot:mexico"})
    cog = MilitaryCommands(FakeBot(db))
    prov, owner = cog._resolve_province_target("central mexico")
    assert prov == "Central Mexico (Mexico)"
    assert owner == "bot:mexico"
    # Ambiguous fragment never guesses.
    assert cog._resolve_province_target("central") == (None, None)
    # Domain words parse as tactics.
    tokens, lvl, tac = bt.parse_attack_args(
        "central mexico 10 naval".split())
    assert tokens == ["central", "mexico"] and lvl == 10
    assert tac == "naval"
    assert bt.normalize_tactic("land") == "frontal"
    assert bt.normalize_tactic("sea") == "naval"


def test_autoattack_caps_and_stops(db, fake_client):
    from bot.commands import military as mil
    from test_integration_local import FakeBot, FakeCtx, FakeUser
    cog = mil.MilitaryCommands(FakeBot(db))
    calls = []

    async def fake_attack(self, ctx, target=None, level=None,
                          tactic=None, campaign_province=None):
        calls.append((target, level, tactic))
        await ctx.send("⚔️ Victory!")

    orig = cog.attack_civilization.callback
    orig_interval = mil.AUTOATTACK_INTERVAL_SECONDS
    cog.attack_civilization.callback = fake_attack
    mil.AUTOATTACK_INTERVAL_SECONDS = 0
    try:
        async def run():
            ctx = FakeCtx(FakeUser(111, "Tester"))
            await cog.autoattack.callback(
                cog, ctx, target="Soviet Union 10 naval "
                "attacks=99")
            entry = cog._autoattacks.get("111")
            assert entry is not None
            assert entry["max"] == mil.AUTOATTACK_MAX_ATTACKS
            await entry["task"]
            assert len(calls) == mil.AUTOATTACK_MAX_ATTACKS
            assert calls[0] == ("Soviet Union", 10, "naval")
            assert "111" not in cog._autoattacks
            # stop/status forms
            ctx2 = FakeCtx(FakeUser(111, "Tester"))
            await cog.autoattack.callback(cog, ctx2,
                                          target="status")
            assert "No auto-attack" in str(ctx2.sent)
        asyncio.run(run())
    finally:
        cog.attack_civilization.callback = orig
        mil.AUTOATTACK_INTERVAL_SECONDS = orig_interval


def test_autoattack_stops_on_refusal(db, fake_client):
    from bot.commands import military as mil
    from test_integration_local import FakeBot, FakeCtx, FakeUser
    cog = mil.MilitaryCommands(FakeBot(db))
    calls = []

    async def fake_attack(self, ctx, **kw):
        calls.append(1)
        await ctx.send("❌ You're not at war with X")

    orig = cog.attack_civilization.callback
    orig_interval = mil.AUTOATTACK_INTERVAL_SECONDS
    cog.attack_civilization.callback = fake_attack
    mil.AUTOATTACK_INTERVAL_SECONDS = 0
    try:
        async def run():
            ctx = FakeCtx(FakeUser(111, "Tester"))
            await cog.autoattack.callback(
                cog, ctx, target="Soviet Union 5")
            await cog._autoattacks["111"]["task"]
            assert len(calls) == 1
        asyncio.run(run())
    finally:
        cog.attack_civilization.callback = orig
        mil.AUTOATTACK_INTERVAL_SECONDS = orig_interval


def test_bot_wars_faster_constants():
    assert bc.LOOP_SECONDS <= 20
    assert bc.ACTION_INTERVALS["hard"][1] <= 90
    assert bc.ACTION_INTERVALS["medium"][1] <= 150


def test_bot_market_thrives(db, fake_client):
    seed_market(fake_client, prices={"food": 1.0, "wood": 3.0,
                                     "stone": 6.0},
                updated_at=NOW)
    for i in range(12):
        make_civ(fake_client, f"bot:land-{i}", f"Botland {i}",
                 gold=20000, is_bot=True)
    trades = le.bot_market_tick(db, now=NOW, rng=SeqRng([0.0]),
                                max_bots=12)
    # Many bots, both sides (sell dear stone, buy cheap food).
    assert len(trades) >= 12
    actions = {t["action"] for t in trades}
    assert "buy" in actions and "sell" in actions
