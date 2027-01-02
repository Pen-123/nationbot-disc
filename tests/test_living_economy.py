"""Living economy: commodity exchange, print gold/inflation,
forge/appraiser, company shares + chart, listing refunds,
spy front companies."""
import asyncio
import io
from datetime import datetime, timedelta, timezone

from PIL import Image

from bot import living_economy as le
from bot.commands.living_economy import LivingEconomyCog
from test_integration_local import FakeBot, FakeCtx, FakeUser
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def later(**kw):
    return NOW + timedelta(**kw)


class SeqRng:
    """Deterministic rng: queued random() values (last repeats),
    fixed gauss/uniform, first choice, identity shuffle."""

    def __init__(self, randoms=(0.99,), gauss=0.0, uniform=0.3):
        self.randoms = list(randoms)
        self.gauss_value = gauss
        self.uniform_value = uniform

    def random(self):
        if len(self.randoms) > 1:
            return self.randoms.pop(0)
        return self.randoms[0]

    def gauss(self, mu, sigma):
        return self.gauss_value

    def uniform(self, a, b):
        return self.uniform_value

    def choice(self, seq):
        return seq[0]

    def shuffle(self, seq):
        pass


def seed_market(fake_client, prices=None, updated_at=NOW,
                pending_shocks=None):
    prices = prices or dict(le.BASE_PRICES)
    doc = {"prices": prices,
           "history": {r: [prices[r]] for r in le.RESOURCES},
           "updated_at": le._iso(updated_at),
           "last_event": None}
    if pending_shocks is not None:
        doc["pending_shocks"] = pending_shocks
    fake_client.seed("economy_state", "commodity_market", doc)
    return doc


def market_doc(fake_client):
    return fake_client.data["economy_state"]["commodity_market"]


def company_civ(fake_client, uid=111, name="Ownerland", gold=5000,
                level=2):
    return make_civ(
        fake_client, uid, name, gold=gold,
        owned_territories=["Libya", "Egypt"],
        capital_province="Egypt",
        companies=[{"province": "Libya",
                    "name": "Libya Trading Company",
                    "level": level,
                    "chartered_at": le._iso(NOW),
                    "last_claim_at": le._iso(NOW)}])


# ---------------- commodity market tick ----------------
def test_tick_advances_clamps_and_caps_history(db, fake_client):
    seed_market(fake_client,
                prices={"food": 100.0, "wood": 0.01,
                        "stone": 4.0},
                updated_at=later(hours=-1))
    result = le.get_market(db, now=NOW, rng=SeqRng())
    assert result["steps"] == 6
    prices = result["market"]["prices"]
    assert prices["food"] <= 10.0          # 5x base clamp
    assert prices["wood"] >= 0.6           # 0.2x base clamp
    assert len(result["market"]["history"]["food"]) == 7
    # No tick due -> no step, same doc.
    again = le.get_market(db, now=later(minutes=5), rng=SeqRng())
    assert again["steps"] == 0


def test_shock_event_named_and_moves_price(db, fake_client):
    seed_market(fake_client, updated_at=later(minutes=-10))
    # food: shock roll hits, direction up; rest quiet.
    rng = SeqRng(randoms=[0.0, 0.1, 0.99], uniform=0.3)
    result = le.get_market(db, now=NOW, rng=rng)
    assert result["events"]
    event = result["events"][0]
    assert event["resource"] == "food"
    assert event["reason"] in (
        "drought scorches the fields",
        "locusts strip the harvest",
        "war demand empties the granaries")
    assert result["market"]["prices"]["food"] > 2.4
    assert result["market"]["last_event"] == event


def test_pending_shocks_preserved_then_consumed(db, fake_client):
    seed_market(fake_client, updated_at=NOW, pending_shocks=[
        {"resource": "food", "multiplier": 2.0,
         "reason": "famine in the north"}])
    make_civ(fake_client, 111, "Trader", gold=5000)
    # Trade write (no tick due) must not drop the queue.
    le.buy_commodity(db, "111", "wood", 10, now=NOW,
                     rng=SeqRng())
    assert market_doc(fake_client)["pending_shocks"]
    assert market_doc(fake_client)["prices"]["food"] == 2.0
    # Next tick consumes + applies exactly once.
    result = le.get_market(db, now=later(minutes=10),
                           rng=SeqRng())
    assert result["market"]["pending_shocks"] == []
    assert 2.0 < result["market"]["prices"]["food"] < 2.3  # shock capped +10% (round 4)
    assert result["events"][0]["external"] is True
    assert result["events"][0]["reason"] == "famine in the north"
    again = le.get_market(db, now=later(minutes=20),
                          rng=SeqRng())
    assert not [e for e in again["events"] if e.get("external")]


def test_sparkline_and_change():
    assert len(le.sparkline([1, 2, 3, 4, 5])) == 5
    assert le.sparkline([]) == "────"
    assert le.sparkline([None, "x", 2.0])
    assert le.change_pct([100, 110]) == 10.0
    assert le.change_pct([]) == 0.0
    assert le.change_pct([None, None]) == 0.0


# ---------------- trading / portfolio ----------------
def test_buy_sell_spread_portfolio_impact(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Trader", gold=5000)
    bought = le.buy_commodity(db, "111", "food", 100, now=NOW,
                              rng=SeqRng())
    assert bought["status"] == "ok"
    assert bought["gold"] == 205            # spread + slippage
    assert bought["portfolio"]["avg_cost"] == 2.05
    assert bought["new_price"] > 2.0        # impact
    assert civ(fake_client, 111)["resources"]["food"] == 1100
    sold = le.sell_commodity(db, "111", "food", 100, now=NOW,
                             rng=SeqRng())
    assert sold["gold"] == 196              # floor(~200*0.98)
    assert sold["portfolio"]["amount"] == 0
    assert sold["realized"] == -9.0
    assert civ(fake_client, 111)["resources"]["gold"] == 4991


def test_trade_errors_change_nothing(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Poor", gold=10)
    assert le.buy_commodity(db, "111", "food", 100, now=NOW,
                            rng=SeqRng())["reason"] == \
        "insufficient_gold"
    assert le.sell_commodity(db, "111", "food", 5000, now=NOW,
                             rng=SeqRng())["reason"] == \
        "insufficient_goods"
    assert le.buy_commodity(db, "111", "gold", 100, now=NOW,
                            rng=SeqRng())["reason"] == \
        "bad_resource"
    assert le.buy_commodity(db, "111", "food", 5, now=NOW,
                            rng=SeqRng())["reason"] == "bad_amount"
    assert le.buy_commodity(db, "999", "food", 100, now=NOW,
                            rng=SeqRng())["reason"] == "no_civ"
    assert civ(fake_client, 111)["resources"]["gold"] == 10


def test_bot_market_tick_bounded(db, fake_client):
    seed_market(fake_client, prices={"food": 1.0, "wood": 3.0,
                                     "stone": 4.0})
    for i in range(8):
        make_civ(fake_client, f"bot:land-{i}", f"Botland {i}",
                 gold=5000, is_bot=True)
    trades = le.bot_market_tick(db, now=NOW, rng=SeqRng([0.0]),
                                max_bots=3)
    assert 0 < len(trades) <= 3
    assert all(t["amount"] <= 2000 for t in trades)
    assert all(t["action"] == "buy" and t["resource"] == "food"
               for t in trades)


# ---------------- print gold / inflation ----------------
def test_print_gold_inflation_cooldown_decay_effects(
        db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Printer", gold=500)
    result = le.print_gold(db, "111", 1000, now=NOW)
    assert result["status"] == "ok"
    assert result["gold"] == 1500
    assert result["inflation"] == 10.0
    assert le.print_gold(db, "111", 1000,
                         now=later(hours=1))["reason"] == \
        "cooldown"
    assert le.print_gold(db, "111", 50,
                         now=later(hours=7))["reason"] == "range"
    # Inflation surcharge on buys: ceil(100*2*1.02*1.10) = 225.
    bought = le.buy_commodity(db, "111", "food", 100, now=NOW,
                              rng=SeqRng())
    assert bought["gold"] == 225
    # Decay ~1%/hour.
    status = le.settle_inflation(db, "111", now=later(hours=10))
    assert abs(status["inflation"] - 10 * 0.99 ** 10) < 0.01
    # Big print after cooldown: happiness penalty.
    assert le.print_gold(db, "111", 5000,
                         now=later(hours=10))["reason"] == "range"
    big = le.print_gold(db, "111", 2000, now=later(hours=10))
    assert big["happiness_penalty"] == 10
    assert civ(fake_client, 111)["population"]["happiness"] == 70


def test_inflation_board(db, fake_client):
    make_civ(fake_client, 111, "Calm", gold=0)
    make_civ(fake_client, 222, "Wild", gold=0, inflation=30.0,
             inflation_updated_at=le._iso(NOW),
             printed_total=3000)
    board = le.inflation_board(db, now=NOW)
    assert [r["name"] for r in board] == ["Wild"]
    assert board[0]["inflation"] == 30.0


# ---------------- forge / appraiser ----------------
def test_forge_and_exchange_sale(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Forger", gold=5000)
    made = le.forge_create(db, "111", "stone", 500, now=NOW,
                           rng=SeqRng())
    assert made["cost"] == 900              # 45% of 500*4
    assert civ(fake_client, 111)["forged"]["stone"] == 500
    sold = le.forge_sell(db, "111", "stone", 500, now=NOW,
                         rng=SeqRng([0.99]))
    assert sold["caught"] is False
    assert sold["proceeds"] == 2000
    assert civ(fake_client, 111)["resources"]["gold"] == 6100
    assert civ(fake_client, 111)["forged"]["stone"] == 0


def test_forge_caught_fine_clamped(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Forger", gold=1000)
    le.forge_create(db, "111", "stone", 500, now=NOW,
                    rng=SeqRng())
    sold = le.forge_sell(db, "111", "stone", 500, now=NOW,
                         rng=SeqRng([0.0]))
    assert sold["caught"] is True
    assert sold["fine_due"] == 4000
    assert sold["fine_paid"] == 100         # gold on hand
    assert sold["fraud_debt"] == 3900       # rest is debt
    assert civ(fake_client, 111)["resources"]["gold"] == 0
    assert civ(fake_client, 111)["fraud_debt"] == 3900
    assert civ(fake_client, 111)["fraud_caught"] == 1
    assert "FORGERY EXPOSED" in sold["announcement"]


def test_forge_nation_claim_then_appraise(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Forger", gold=5000)
    make_civ(fake_client, 222, "Victim", gold=5000)
    le.forge_create(db, "111", "stone", 100, now=NOW,
                    rng=SeqRng())
    sold = le.forge_sell(db, "111", "stone", 100, buyer_id="222",
                         now=NOW, rng=SeqRng([0.99]))
    assert sold["caught"] is False and sold["proceeds"] == 400
    victim = civ(fake_client, 222)
    assert victim["resources"]["stone"] == 1100
    assert victim["fraud_claims"][0]["status"] == "pending"
    # No appraiser yet.
    assert le.appraise(db, "222", now=NOW,
                       rng=SeqRng([0.0]))["reason"] == \
        "no_appraiser"
    hired = le.hire_appraiser(db, "222", now=NOW)
    assert hired["status"] == "ok" and hired["gold"] == 4100
    audited = le.appraise(db, "222", now=NOW, rng=SeqRng([0.0]))
    assert audited["checked"] == 1
    assert len(audited["detected"]) == 1
    assert audited["refunded"] == 400       # half of 2x fine
    victim = civ(fake_client, 222)
    assert victim["resources"]["stone"] == 1000   # fakes removed
    assert victim["resources"]["gold"] == 4500
    assert victim["fraud_claims"][0]["status"] == "detected"
    assert le.has_fraud_grievance(victim, "111", now=NOW)
    assert civ(fake_client, 111)["fraud_caught"] == 1


def test_auto_appraiser_catches_sale_and_appraise_cooldown(
        db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Forger", gold=5000)
    make_civ(fake_client, 222, "Guarded", gold=5000)
    le.hire_appraiser(db, "222", now=NOW)
    le.forge_create(db, "111", "wood", 100, now=NOW,
                    rng=SeqRng())
    # 0.5 beats the 25% base chance but not the appraiser's 90%.
    sold = le.forge_sell(db, "111", "wood", 100, buyer_id="222",
                         now=NOW, rng=SeqRng([0.5]))
    assert sold["caught"] is True
    assert sold["chance"] == 0.9
    assert sold["compensation"] > 0
    assert civ(fake_client, 222)["resources"]["wood"] == 1000
    # Appraise cooldown stops re-rolling a missed claim.
    make_civ(fake_client, 333, "Sneaky", gold=5000)
    le.forge_create(db, "333", "food", 100, now=NOW,
                    rng=SeqRng())
    le.set_appraiser_auto(db, "222", False, now=NOW)
    le.forge_sell(db, "333", "food", 100, buyer_id="222",
                  now=NOW, rng=SeqRng([0.99]))
    missed = le.appraise(db, "222", now=NOW, rng=SeqRng([0.99]))
    assert missed["checked"] == 1 and not missed["detected"]
    assert le.appraise(db, "222", now=later(minutes=5),
                       rng=SeqRng([0.0]))["reason"] == "cooldown"


# ---------------- company shares ----------------
def test_ipo_buy_sell_dividend(db, fake_client):
    company_civ(fake_client)                # level 2, Libya
    make_civ(fake_client, 222, "Investor", gold=5000)
    ipo = le.ipo(db, "111", "Libya", 30, now=NOW)
    assert ipo["status"] == "ok"
    listing = ipo["listing"]
    assert listing["ticker"] == "LIBY"
    assert listing["price"] == 10.0         # 5 x level 2
    assert listing["float_total"] == 300
    assert ipo["max_raise"] == 3000
    assert le.ipo(db, "111", "Libya", 30,
                  now=NOW)["reason"] == "already_listed"
    bought = le.buy_shares(db, "222", listing["id"], 100,
                           now=NOW, rng=SeqRng())
    assert bought["gold"] == 1026           # spread + slippage
    assert civ(fake_client, 111)["resources"]["gold"] == 6004  # exec price incl. slippage
    assert bought["float_remaining"] == 200
    # Dividends: income 200/day, 25% over 1000 shares,
    # 100 shares x 2 days = 10 gold.
    paid = le.claim_dividends(db, "222", now=later(days=2),
                              rng=SeqRng())
    assert paid["status"] == "ok" and paid["total"] == 10
    sold = le.sell_shares(db, "222", listing["id"], 100,
                          now=later(days=2), rng=SeqRng())
    assert sold["status"] == "ok"
    assert sold["holding"]["shares"] == 0
    assert le.claim_dividends(db, "222", now=later(days=3),
                              rng=SeqRng())["reason"] == \
        "no_shares"


def test_share_price_moves_with_level_and_sentiment(
        db, fake_client):
    company_civ(fake_client, level=1)
    listing = le.ipo(db, "111", "Libya", 30, now=NOW)["listing"]
    moved = le.get_listing(db, listing["id"],
                           now=later(hours=10),
                           rng=SeqRng(gauss=0.1))
    assert moved["price"] != listing["price"]
    assert len(moved["history"]) > 1
    # Upgrade the company -> fundamental jumps to 5 x level 5.
    civ(fake_client, 111)["companies"][0]["level"] = 5
    ticked = le.get_listing(db, listing["id"],
                            now=later(hours=20), rng=SeqRng())
    assert ticked["fundamental"] == 25.0
    assert ticked["price"] > moved["price"]


def test_share_owner_illiquid_and_own_company(db, fake_client):
    company_civ(fake_client, gold=100)
    make_civ(fake_client, 222, "Investor", gold=5000)
    listing = le.ipo(db, "111", "Libya", 30, now=NOW)["listing"]
    assert le.buy_shares(db, "111", listing["id"], 10, now=NOW,
                         rng=SeqRng())["reason"] == "own_company"
    le.buy_shares(db, "222", listing["id"], 100, now=NOW,
                  rng=SeqRng())
    civ(fake_client, 111)["resources"]["gold"] = 0  # spent it
    result = le.sell_shares(db, "222", listing["id"], 100,
                            now=NOW, rng=SeqRng())
    assert result["reason"] == "owner_illiquid"


# ---------------- chart PNG ----------------
def test_chart_png_renders():
    history = [2 + 0.01 * i + (0.1 if i % 7 == 0 else 0)
               for i in range(200)]
    rows = [{"ticker": "FOOD", "name": "Food",
             "price": history[-1],
             "change_pct": le.change_pct(history, 36),
             "history": history},
            {"ticker": "WOOD", "name": "Wood", "price": 2.4,
             "change_pct": -5.0,
             "history": list(reversed(history))}]
    png = le.render_stock_chart("Food", "FOOD", history,
                                range_label="1W", watchlist=rows,
                                subtitle="NationBot Exchange")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    img = Image.open(io.BytesIO(png))
    assert img.size[0] == 1200 and img.size[1] > 900
    colors = img.convert("RGB").getcolors(maxcolors=100000)
    assert colors is None or len(colors) > 50   # non-blank
    # Red/down chart + empty history still render.
    down = le.render_stock_chart("Wood", "WOOD", [],
                                 range_label="1D")
    assert Image.open(io.BytesIO(down)).size[0] == 1200


# ---------------- listing refund migration ----------------
def test_refund_active_listings_idempotent(db, fake_client):
    make_civ(fake_client, 111, "Seller", gold=100)
    make_civ(fake_client, 222, "Partner", gold=100,
             union={"members": ["111", "222"]})
    civ(fake_client, 111)["union"] = {"members": ["111", "222"]}
    for listing_id, amount, status in (
            ("a1", 300, "active"), ("a2", 200, "active"),
            ("a3", 999, "sold")):
        fake_client.seed("market_listings", listing_id, {
            "id": listing_id, "seller_id": "111",
            "resource": "food", "amount": amount, "price": 500,
            "status": status})
    fake_client.seed("market_sellers", "111",
                     {"active_count": 2})
    result = le.refund_active_listings(db, now=NOW)
    assert result["refunded"] == 2
    assert civ(fake_client, 111)["resources"]["food"] == 1500
    assert civ(fake_client, 222)["resources"]["food"] == 1500
    assert fake_client.data["market_listings"]["a1"]["status"] \
        == "refunded"
    assert fake_client.data["market_sellers"]["111"][
        "active_count"] == 0
    again = le.refund_active_listings(db, now=NOW)
    assert again["refunded"] == 0
    assert civ(fake_client, 111)["resources"]["food"] == 1500


# ---------------- front companies ----------------
def test_front_found_intel_reports(db, fake_client):
    make_civ(fake_client, 111, "Spyland", gold=5000)
    make_civ(fake_client, 222, "Hostland", gold=7777,
             owned_territories=["A", "B", "C"],
             war_justifications={
                 "333": {"goal": "conquest"}})
    make_civ(fake_client, 333, "Targetland", gold=100)
    found = le.found_front_company(db, "111", "shipping", "222",
                                   now=NOW)
    assert found["status"] == "ok"
    assert found["company"]["cover_name"] == \
        "Hostland Shipping Lines"
    assert civ(fake_client, 111)["resources"]["gold"] == 3500
    assert le.found_front_company(db, "111", "tech", "222",
                                  now=NOW)["reason"] == \
        "already_there"
    result = le.front_reports(db, "111", now=later(hours=24),
                              rng=SeqRng([0.99]))
    assert not result["events"]
    report = result["reports"][0]
    assert report["intel"] == 48.0          # 2/hour x 24
    assert result["profit"] == 60           # (100-40) x 1 day
    assert report["war_plans"][0]["target_name"] == "Targetland"
    assert report["gold"][0] <= 7777 <= report["gold"][1]


def test_front_exposure_seizes_and_grievance(db, fake_client):
    make_civ(fake_client, 111, "Spyland", gold=5000)
    make_civ(fake_client, 222, "Hostland", gold=1000)
    le.found_front_company(db, "111", "weapons", "222", now=NOW)
    result = le.tick_front_companies(db, "111",
                                     now=later(days=2),
                                     rng=SeqRng([0.0]))
    assert len(result["events"]) == 1
    assert "SPY FRONT EXPOSED" in \
        result["events"][0]["announcement"]
    assert result["companies"][0]["status"] == "seized"
    host = civ(fake_client, 222)
    assert host["resources"]["gold"] == 2000   # seizure value
    assert le.has_fraud_grievance(host, "111", now=NOW)
    assert host["spy_grievance"]["111"]


def test_exposure_chance_defences():
    company = {"type": "shipping"}
    plain = le.exposure_chance(company, {}, 1, now=NOW)
    guarded = le.exposure_chance(
        company,
        {"appraiser": {"hired_at": le._iso(NOW), "auto": True}},
        1, now=NOW)
    shielded = le.exposure_chance(
        company,
        {"counter_intel_until": le._iso(later(days=1))},
        1, now=NOW)
    assert plain < guarded < shielded or plain < shielded
    assert guarded > plain and shielded > plain


def test_hunt_fronts_uncover(db, fake_client):
    make_civ(fake_client, 111, "Spyland", gold=5000)
    make_civ(fake_client, 222, "Hostland", gold=5000)
    le.found_front_company(db, "111", "tech", "222", now=NOW)
    # No defence yet.
    assert le.hunt_fronts(db, "222", "111", now=NOW,
                          rng=SeqRng([0.0]))["reason"] == \
        "no_defence"
    le.hire_appraiser(db, "222", now=NOW)
    result = le.hunt_fronts(db, "222", "111", now=NOW,
                            rng=SeqRng([0.0]))
    assert result["status"] == "ok"
    assert len(result["found"]) == 1
    assert civ(fake_client, 111)["front_companies"][0][
        "status"] == "seized"
    assert civ(fake_client, 222)["resources"]["gold"] == \
        5000 - 500 + le.FRONT_SEIZURE_VALUE


def test_front_ipo_shares_and_dividend(db, fake_client):
    make_civ(fake_client, 111, "Spyland", gold=5000)
    make_civ(fake_client, 222, "Hostland", gold=5000)
    make_civ(fake_client, 333, "Investor", gold=5000)
    le.found_front_company(db, "111", "shipping", "222", now=NOW)
    ipo = le.ipo_front(db, "111", "Hostland", 30, now=NOW)
    assert ipo["status"] == "ok"
    listing = ipo["listing"]
    assert listing["kind"] == "front"
    assert listing["owner_name"] == "Hostland Shipping Lines"
    bought = le.buy_shares(db, "333", listing["id"], 200,
                           now=NOW, rng=SeqRng())
    assert bought["status"] == "ok"
    # Cover income 100/day: 100*.25/1000 * 200 shares x 1d = 5.
    paid = le.claim_dividends(db, "333", now=later(days=1),
                              rng=SeqRng())
    assert paid["status"] == "ok" and paid["total"] == 5
    resolved = le.resolve_listing(db, listing["ticker"], now=NOW,
                                  rng=SeqRng())
    assert resolved["id"] == listing["id"]


# ---------------- cog smoke ----------------
def test_cog_market_print_forge_front(db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Playerland", gold=9000)
    make_civ(fake_client, 222, "Hostland", gold=5000)
    cog = LivingEconomyCog(FakeBot(db))
    ctx = FakeCtx(FakeUser(111))

    async def run():
        await cog.market.callback(cog, ctx, query=None)
        await cog.market.callback(cog, ctx,
                                  query="buy food 100")
        await cog.market.callback(cog, ctx,
                                  query="chart stone 1w")
        await cog.printgold.callback(cog, ctx, amount="1000")
        await cog.inflation.callback(cog, ctx, nation=None)
        await cog.forge.callback(cog, ctx, query="stone 100")
        await cog.appraiser.callback(cog, ctx, query="hire")
        await cog.appraise.callback(cog, ctx, query=None)
        await cog.frontcompany.callback(
            cog, ctx, query="found shipping Hostland")
        await cog.frontcompany.callback(cog, ctx,
                                        query="reports")
        await cog.market.callback(cog, ctx, query="bogus")

    asyncio.run(run())
    sent = ctx.sent
    assert sent[0].get("embed") is not None
    assert sent[0].get("file") is not None      # chart PNG
    texts = " ".join(str(s.get("content") or "") for s in sent)
    assert "Bought 100 food" in texts
    assert "Printed 1,000 gold" in texts
    assert "Forged 100 counterfeit stone" in texts
    assert "Appraiser hired" in texts
    assert "Hostland Shipping Lines" in texts
    assert "Unknown market action" in texts
    # Hybrid names/aliases: market primary, stocks alias.
    assert cog.market.name == "market"
    assert "stocks" in cog.market.aliases


def test_forge_balanced_ev_cooldown_and_debt_garnish(
        db, fake_client):
    # EV at 500 stone: cost 900, proceeds 2000, detect 31.25%
    # -> 0.6875*2000 - 900 - 0.3125*4000 = -775 (not a printer)
    chance = le.detection_chance(500, exchange=True)
    assert chance == 0.3125
    ev = (1 - chance) * 2000 - 900 - chance * 4000
    assert ev < 0
    seed_market(fake_client)
    make_civ(fake_client, 111, "Forger", gold=5000)
    assert le.forge_create(db, "111", "stone", 100, now=NOW,
                           rng=SeqRng())["status"] == "ok"
    again = le.forge_create(db, "111", "stone", 100, now=NOW,
                            rng=SeqRng())
    assert again["reason"] == "cooldown"
    assert le.forge_create(db, "111", "stone", 100,
                           now=later(minutes=61),
                           rng=SeqRng())["status"] == "ok"


def test_fraud_debt_repaid_from_print_and_market_sale(
        db, fake_client):
    seed_market(fake_client)
    make_civ(fake_client, 111, "Debtor", gold=100,
             fraud_debt=1500, resources={"gold": 100,
             "food": 1000, "wood": 100, "stone": 100})
    printed = le.print_gold(db, "111", 1000, now=NOW)
    assert printed["debt_paid"] == 1100
    assert printed["gold"] == 0
    assert printed["fraud_debt"] == 400
    sold = le.sell_commodity(db, "111", "food", 500, now=NOW,
                             rng=SeqRng())
    assert sold["status"] == "ok"
    assert civ(fake_client, 111)["fraud_debt"] < 400
