"""Round 6: playable rebels, dynasties & heirs, trade companies."""
import asyncio
import random
from datetime import datetime, timedelta, timezone

from bot import companies, dynasty, rebels
from bot.commands.round6 import Round6Cog
from test_integration_local import FakeBot, FakeCtx, FakeUser
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def later(**kw):
    return NOW + timedelta(**kw)


class FakeRng:
    """uniform -> high end (rebel-favouring), choice -> first."""

    def __init__(self, random_value=0.0):
        self.random_value = random_value

    def uniform(self, a, b):
        return b

    def choice(self, seq):
        return seq[0]

    def random(self):
        return self.random_value

    def randint(self, a, b):
        return a

    def shuffle(self, seq):
        pass


def civil_war_civ(fake_client, uid=222, name="Govland",
                  loyalist=("Italy", "France", "Spain", "Portugal"),
                  rebel=("Germany", "Poland"), strength=100,
                  soldiers=200, gold=5000, happiness=40):
    make_civ(fake_client, uid, name, gold=gold, soldiers=soldiers,
             happiness=happiness,
             territories=list(loyalist) + list(rebel),
             capital_province=loyalist[0],
             civil_war={"active": True, "started_at": "2027-01-01",
                        "loyalist_territories": list(loyalist),
                        "rebel_territories": list(rebel),
                        "rebel_strength": strength,
                        "player_wins": 0, "rebel_wins": 0})
    for province in list(loyalist) + list(rebel):
        fake_client.seed("territories", province,
                         {"owner_id": str(uid)})


# ---------------- playable rebels ----------------
def test_rebels_list_join_fund_leave(db, fake_client):
    civil_war_civ(fake_client)
    make_civ(fake_client, 111, "Volunteerland", gold=5000,
             soldiers=500, territories=["Egypt"])
    wars = rebels.active_civil_wars(db)
    assert len(wars) == 1 and wars[0]["name"] == "Govland"
    assert rebels.resolve_gov(db, "gov")["gov_id"] == "222"
    assert rebels.resolve_gov(db, "banana") is None

    joined = rebels.join_rebels(db, "111", "222", now=NOW)
    assert joined["status"] == "ok"
    assert civ(fake_client, 111)["rebel_volunteer"]["gov_id"] == "222"
    assert "111" in civ(fake_client, 222)["civil_war"]["volunteers"]
    assert rebels.join_rebels(db, "111", "222",
                              now=NOW)["reason"] == "already"
    assert rebels.join_rebels(db, "222", "222",
                              now=NOW)["reason"] == "own_war"

    funded = rebels.fund_rebels(db, "111", 1000, now=NOW)
    assert funded["status"] == "ok" and funded["gain"] == 100
    assert civ(fake_client, 222)["civil_war"][
        "rebel_strength"] == 200
    assert civ(fake_client, 111)["resources"]["gold"] == 4000
    assert rebels.fund_rebels(db, "111", 50,
                              now=NOW)["reason"] == "range"

    assert rebels.leave_rebels(db, "111")["status"] == "ok"
    assert civ(fake_client, 111)["rebel_volunteer"] is None
    assert rebels.volunteers_of(civ(fake_client, 222)["civil_war"]) == {}
    assert rebels.leave_rebels(db, "111")["reason"] \
        == "not_volunteer"
    # Volunteer's own land untouched throughout.
    assert civ(fake_client, 111)["owned_territories"] == ["Egypt"]


def test_rebel_attack_win_cooldown_and_capital_guard(db, fake_client):
    civil_war_civ(fake_client, soldiers=100)
    make_civ(fake_client, 111, "Volunteerland", soldiers=1000,
             territories=["Egypt"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    # Capital is never a target.
    bad = rebels.attack_rebels(db, "111", "Italy", now=NOW,
                               rng=FakeRng())
    assert bad["reason"] == "bad_province"
    won = rebels.attack_rebels(db, "111", "France", now=NOW,
                               rng=FakeRng())
    assert won["status"] == "ok" and won["victory"] is True
    cw = civ(fake_client, 222)["civil_war"]
    assert "France" in cw["rebel_territories"]
    assert "France" not in cw["loyalist_territories"]
    assert civ(fake_client, 111)["military"]["soldiers"] < 1000
    # 30s regroup cooldown.
    again = rebels.attack_rebels(db, "111", "Spain", now=NOW,
                                 rng=FakeRng())
    assert again["reason"] == "cooldown"
    assert "rebel volunteer" in rebels.rebels_line(
        civ(fake_client, 111)).lower()


def test_rebel_victory_pays_volunteers_and_frees_land(db,
                                                      fake_client):
    # 2 loyalist (incl. capital) vs 5 rebel: one more capture
    # (6/8 = 75%) wins the rebellion.
    civil_war_civ(fake_client, soldiers=50,
                  loyalist=("Italy", "France"),
                  rebel=("Germany", "Poland", "Spain", "Portugal",
                         "Austria"))
    make_civ(fake_client, 111, "Volunteerland", gold=1000,
             soldiers=1000, territories=["Egypt"])
    make_civ(fake_client, 333, "Secondland", gold=0, soldiers=100,
             territories=["Libya"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    rebels.join_rebels(db, "333", "222", now=NOW)
    result = rebels.attack_rebels(db, "111", "France", now=NOW,
                                  rng=FakeRng())
    assert result["war_over"] is True
    assert result["payout"] == 500 + 250  # base + 1 win
    assert civ(fake_client, 111)["resources"]["gold"] == 1750
    assert civ(fake_client, 333)["resources"]["gold"] == 500
    gov = civ(fake_client, 222)
    assert gov["civil_war"] is None
    # Government keeps loyalist land only; rebel land is free.
    assert gov["owned_territories"] == ["Italy"]
    assert "France" not in fake_client.data["territories"]
    assert civ(fake_client, 111)["rebel_volunteer"] is None
    assert civ(fake_client, 333)["rebel_volunteer"] is None


def test_amnesty_keeps_land_and_clears_volunteers(db, fake_client):
    civil_war_civ(fake_client, gold=5000)
    make_civ(fake_client, 111, "Volunteerland", soldiers=500,
             territories=["Egypt"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    result = rebels.amnesty(db, "222", now=NOW)
    assert result["status"] == "ok" and result["cost"] == 600
    gov = civ(fake_client, 222)
    assert gov["civil_war"] is None
    assert len(gov["owned_territories"]) == 6  # nothing lost
    assert gov["resources"]["gold"] == 4400
    assert gov["population"]["happiness"] == 45
    assert civ(fake_client, 111)["rebel_volunteer"] is None
    assert rebels.amnesty(db, "222",
                           now=NOW)["reason"] == "no_war"


def test_amnesty_insufficient_and_stale_volunteer(db, fake_client):
    civil_war_civ(fake_client, gold=100)
    result = rebels.amnesty(db, "222", now=NOW)
    assert result["reason"] == "insufficient"
    assert result["cost"] == 600
    # Government wins via .reclaim path (civil_war cleared):
    # volunteer's next action cleans the stale record.
    make_civ(fake_client, 111, "Volunteerland", soldiers=500)
    rebels.join_rebels(db, "111", "222", now=NOW)
    gov = civ(fake_client, 222)
    gov["civil_war"] = None
    fake_client.seed("civilizations", "222", gov)
    stale = rebels.attack_rebels(db, "111", now=NOW, rng=FakeRng())
    assert stale["reason"] == "war_over"
    assert civ(fake_client, 111)["rebel_volunteer"] is None


# ---------------- dynasties & heirs ----------------
def test_dynasty_founding_is_deterministic(db, fake_client):
    make_civ(fake_client, 111, "Kingland", ideology="monarchy")
    settled = dynasty.settle_dynasty(db, "111", now=NOW)
    assert settled["status"] == "ok" and settled["founded"]
    house = settled["dynasty"]["house"]
    # Re-founding from scratch gives the same house/ruler.
    again = dynasty.found_dynasty(
        {**civ(fake_client, 111), "user_id": "111"}, NOW)
    assert again["house"] == house
    assert again["ruler"]["name"] == \
        settled["dynasty"]["ruler"]["name"]
    line = dynasty.dynasty_line(civ(fake_client, 111), NOW)
    assert house in line
    # Settle again: no re-found, no succession while young.
    settled2 = dynasty.settle_dynasty(db, "111", now=later(days=1))
    assert settled2["status"] == "ok"
    assert not settled2.get("founded")
    assert not settled2.get("event")


def test_dynasty_succession_on_death(db, fake_client):
    make_civ(fake_client, 111, "Oldland", gold=1000, happiness=80)
    dynasty.settle_dynasty(db, "111", now=NOW)
    mine = civ(fake_client, 111)
    mine["dynasty"]["ruler"]["age_at"] = 80
    mine["dynasty"]["ruler"]["lifespan"] = 75
    mine["dynasty"]["heir"] = {
        "name": "Heirina", "female": True, "age_at": 30,
        "trait": "Merchant",
        "stamped_at": mine["dynasty"]["ruler"]["stamped_at"]}
    fake_client.seed("civilizations", "111", mine)
    settled = dynasty.settle_dynasty(db, "111", now=NOW,
                                     rng=random.Random(7))
    event = settled["event"]
    assert event["new_name"] == "Heirina"
    assert event["crisis"] is None
    assert settled["dynasty"]["generation"] == 2
    # Merchant trait pays +800 gold on succession.
    assert civ(fake_client, 111)["resources"]["gold"] == 1800
    assert civ(fake_client, 111)["population"]["happiness"] == 85


def test_dynasty_regency_and_no_heir_crises(db, fake_client):
    make_civ(fake_client, 111, "Youngland", happiness=80)
    dynasty.settle_dynasty(db, "111", now=NOW)
    mine = civ(fake_client, 111)
    mine["dynasty"]["ruler"].update(age_at=90, lifespan=80)
    mine["dynasty"]["heir"] = {
        "name": "Kid", "female": False, "age_at": 8,
        "trait": "Beloved",
        "stamped_at": mine["dynasty"]["ruler"]["stamped_at"]}
    fake_client.seed("civilizations", "111", mine)
    settled = dynasty.settle_dynasty(db, "111", now=NOW,
                                     rng=random.Random(3))
    assert settled["event"]["crisis"] == "regency"
    # Beloved +10, regency -10: net 80.
    assert civ(fake_client, 111)["population"]["happiness"] == 80

    make_civ(fake_client, 222, "Heirless", happiness=80)
    dynasty.settle_dynasty(db, "222", now=NOW)
    mine = civ(fake_client, 222)
    mine["dynasty"]["ruler"].update(age_at=90, lifespan=80)
    mine["dynasty"]["heir"] = None
    fake_client.seed("civilizations", "222", mine)
    settled = dynasty.settle_dynasty(db, "222", now=NOW,
                                     rng=random.Random(3))
    assert settled["event"]["crisis"] == "no_heir"


def test_dynasty_abdicate(db, fake_client):
    make_civ(fake_client, 111, "Abdicaland", happiness=80)
    dynasty.settle_dynasty(db, "111", now=NOW)
    mine = civ(fake_client, 111)
    if not mine["dynasty"].get("heir"):
        mine["dynasty"]["heir"] = {
            "name": "Next", "female": False, "age_at": 25,
            "trait": "Scholar",
            "stamped_at": mine["dynasty"]["ruler"]["stamped_at"]}
        fake_client.seed("civilizations", "111", mine)
    heir_name = civ(fake_client, 111)["dynasty"]["heir"]["name"]
    result = dynasty.abdicate(db, "111", now=NOW,
                              rng=random.Random(5))
    assert result["status"] == "ok"
    assert result["event"]["new_name"] == heir_name
    assert result["event"]["reason"] == "abdicated"


def test_dynasty_marriage_player_flow(db, fake_client):
    make_civ(fake_client, 111, "Alphaland", happiness=50)
    make_civ(fake_client, 222, "Betaland", happiness=50)
    proposed = dynasty.propose_marriage(db, "111", "222", now=NOW)
    assert proposed["status"] == "ok"
    assert proposed["accepted"] is None
    # Second proposal while one waits is refused.
    make_civ(fake_client, 333, "Gammaland")
    blocked = dynasty.propose_marriage(db, "333", "222", now=NOW)
    assert blocked["reason"] == "proposal_pending"
    decided = dynasty.decide_marriage(db, "222", accept=True,
                                      now=NOW)
    assert decided["accepted"] is True
    assert civ(fake_client, 111)["population"]["happiness"] == 60
    assert civ(fake_client, 222)["population"]["happiness"] == 60
    assert civ(fake_client, 111)["dynasty"]["marriages"]
    # 30-day marriage cooldown.
    again = dynasty.propose_marriage(db, "111", "333", now=NOW)
    assert again["reason"] == "cooldown"
    assert dynasty.decide_marriage(
        db, "222", now=NOW)["reason"] == "no_proposal"


def test_dynasty_marriage_bot_dowry(db, fake_client):
    make_civ(fake_client, 111, "Suitorland", gold=2000,
             happiness=50)
    make_civ(fake_client, 999, "Bot Empire", is_bot=True,
             happiness=50)
    result = dynasty.propose_marriage(
        db, "111", "999", now=NOW, rng=FakeRng(0.0))
    assert result["accepted"] is True
    assert civ(fake_client, 111)["resources"]["gold"] == 1500
    # Decline roll: no dowry taken.
    make_civ(fake_client, 112, "Poorsuitor", gold=2000)
    declined = dynasty.propose_marriage(
        db, "112", "999", now=NOW, rng=FakeRng(0.99))
    assert declined["accepted"] is False
    assert civ(fake_client, 112)["resources"]["gold"] == 2000


# ---------------- trade companies ----------------
def test_company_charter_claim_upgrade_revoke(db, fake_client):
    make_civ(fake_client, 111, "Traderland", gold=10000,
             happiness=80, territories=["Italy", "Egypt", "Libya"],
             capital_province="Italy")
    # Capital can't be chartered; foreign land can't either.
    assert companies.charter(db, "111", "Italy",
                             now=NOW)["reason"] == "capital"
    assert companies.charter(db, "111", "France",
                             now=NOW)["reason"] == "not_yours"
    chartered = companies.charter(db, "111", "egypt", now=NOW)
    assert chartered["status"] == "ok" and chartered["cost"] == 1500
    assert civ(fake_client, 111)["population"]["happiness"] == 77
    assert companies.charter(db, "111", "Egypt",
                             now=NOW)["reason"] == "already"
    # Nothing banked on day 0; 3 days later 300 gold.
    assert companies.claim(db, "111", now=NOW)["reason"] == "nothing"
    claimed = companies.claim(db, "111", now=later(days=3))
    assert claimed["amount"] == 300
    assert civ(fake_client, 111)["resources"]["gold"] == 8800
    # Upgrade banks accrued then raises the rate.
    upgraded = companies.upgrade(db, "111", "Egypt",
                                 now=later(days=5))
    assert upgraded["status"] == "ok" and upgraded["banked"] == 200
    assert upgraded["income"] == 200
    # Revoke: refund + banked, happiness back up.
    revoked = companies.revoke(db, "111", "Egypt",
                               now=later(days=6))
    assert revoked["status"] == "ok" and revoked["banked"] == 200
    assert civ(fake_client, 111)["companies"] == []
    assert "No trade companies" in companies.companies_line(
        civ(fake_client, 111))


def test_company_cap_and_dormant(db, fake_client):
    make_civ(fake_client, 111, "Empireland", gold=50000,
             territories=["Italy", "Egypt", "Libya", "Sudan",
                          "Chad"],
             capital_province="Italy")
    for province in ("Egypt", "Libya", "Sudan"):
        assert companies.charter(db, "111", province,
                                 now=NOW)["status"] == "ok"
    assert companies.charter(db, "111", "Chad",
                             now=NOW)["reason"] == "too_many"
    # Lose Egypt: its company goes dormant, others still pay.
    mine = civ(fake_client, 111)
    mine["owned_territories"].remove("Egypt")
    fake_client.seed("civilizations", "111", mine)
    claimed = companies.claim(db, "111", now=later(days=2))
    assert claimed["amount"] == 400  # Libya + Sudan only
    # Claim cap: 30 days later still only 7 days banked x2.
    claimed = companies.claim(db, "111", now=later(days=32))
    assert claimed["amount"] == 1400


# ---------------- cog smoke ----------------
def test_round6_cog_commands(db, fake_client):
    civil_war_civ(fake_client, soldiers=50)
    make_civ(fake_client, 111, "Cogland", gold=10000, soldiers=1000,
             territories=["Egypt", "Libya"],
             capital_province="Egypt")
    bot = FakeBot(db)
    cog = Round6Cog(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.rebels.callback(cog, ctx, query=None)
        assert ctx.sent[-1].get("embed") is not None
        await cog.rebels.callback(cog, ctx, query="join Govland")
        assert "ride with" in ctx.sent[-1]["content"]
        await cog.rebels.callback(cog, ctx, query="fund 500")
        assert "strength" in ctx.sent[-1]["content"]
        await cog.rebels.callback(cog, ctx, query="attack")
        assert "Rebels take" in ctx.sent[-1]["content"] or \
            "held" in ctx.sent[-1]["content"]
        await cog.dynasty.callback(cog, ctx, query=None)
        assert ctx.sent[-1].get("embed") is not None
        await cog.company.callback(cog, ctx, query="charter Libya")
        assert "chartered" in ctx.sent[-1]["content"]
        await cog.company.callback(cog, ctx, query=None)
        assert ctx.sent[-1].get("embed") is not None
        await cog.company.callback(cog, ctx, query="claim")
        assert "Nothing banked" in ctx.sent[-1]["content"]

    asyncio.run(run())


# ---------------- rebel spawns (no-rebels fix) ----------------
def test_bot_rebellion_spawns_and_is_joinable(db, fake_client):
    # Bot empire, no civil war: tick must be able to spawn one.
    make_civ(fake_client, "bot:big", "Big Empire", gold=5000,
             soldiers=400, happiness=60,
             territories=["A", "B", "C", "D", "E", "F", "G", "H",
                          "I", "J", "K", "L"],
             capital_province="A", is_bot=True, rebel_unrest=80)
    make_civ(fake_client, 111, "Volunteerland", gold=5000,
             soldiers=500, territories=["Egypt"])
    civs = db.get_all_civilizations()
    events, touched = [], []
    spawned = rebels.tick_pass(
        civs, touched.append, events, rng=FakeRng(0.0), now=NOW)
    assert spawned == 1
    assert events and "REBELLION in Big Empire" in events[0]
    # Persist like the bot tick diff-write would.
    big = next(c for c in civs if c["name"] == "Big Empire")
    fake_client.seed("civilizations", "bot:big",
                     {k: v for k, v in big.items()
                      if k != "user_id"})
    db.invalidate_bulk_cache("civilizations")
    wars = rebels.active_civil_wars(db)
    assert len(wars) == 1 and wars[0]["is_bot"]
    joined = rebels.join_rebels(db, "111", "bot:big", now=NOW)
    assert joined["status"] == "ok" and joined["rebel"]


def test_incite_sparks_rebellion(db, fake_client):
    make_civ(fake_client, "bot:puppet", "Puppetland", gold=1000,
             soldiers=200, happiness=50,
             territories=["A", "B", "C", "D", "E", "F"],
             capital_province="A", is_bot=True,
             puppet_of="bot:overlord", rebel_unrest=10)
    make_civ(fake_client, 111, "Inciter", gold=5000,
             soldiers=500, territories=["Egypt"])
    hot = rebels.unrest_hotspots(db)
    assert hot and hot[0]["name"] == "Puppetland"
    assert hot[0]["unrest"] >= 35  # puppet bonus visible
    result = rebels.incite_rebels(db, "111", "bot:puppet",
                                  now=NOW, rng=FakeRng(0.0))
    assert result["status"] == "ok" and result["spawned"]
    assert civ(fake_client, 111)["resources"]["gold"] == 4500
    assert rebels.active_civil_wars(db)[0]["name"] == "Puppetland"
    again = rebels.incite_rebels(db, "111", "bot:puppet", now=NOW)
    assert again["reason"] == "already"


def test_rebels_return_home_preserves_original(db, fake_client):
    civil_war_civ(fake_client)
    make_civ(fake_client, 111, "Volunteerland", gold=5000,
             soldiers=500, territories=["Egypt", "Sudan"])
    joined = rebels.join_rebels(db, "111", "222", now=NOW)
    assert joined["home_name"] == "Volunteerland"
    assert joined["home_provinces"] == ["Egypt", "Sudan"]
    rebels.fund_rebels(db, "111", 1000, now=NOW)
    back = rebels.leave_rebels(db, "111")
    assert back["status"] == "ok" and back["crumbled"] is False
    assert back["home_name"] == "Volunteerland"
    assert back["home_provinces"] == ["Egypt", "Sudan"]
    assert back["home_gold"] == 4000  # funded gold stays spent
    assert back["rebels_continue"] is True
    mine = civ(fake_client, 111)
    assert mine["owned_territories"] == ["Egypt", "Sudan"]
    assert mine["rebel_volunteer"] is None
    # Rebels continue as bot faction; rejoin works, no dup farm.
    assert civ(fake_client, 222)["civil_war"]["active"] is True
    assert rebels.join_rebels(db, "111", "222",
                              now=NOW)["status"] == "ok"


def test_rebels_return_after_home_crumbles(db, fake_client):
    civil_war_civ(fake_client)
    make_civ(fake_client, 111, "Volunteerland", gold=5000,
             soldiers=500, territories=["Egypt"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    # Capital fall wipes home land while away.
    fake_client.seed("civilizations", "111",
                     {**civ(fake_client, 111),
                      "owned_territories": []})
    back = rebels.leave_rebels(db, "111")
    assert back["status"] == "ok" and back["crumbled"] is True
    assert back["home_provinces"] == []
    assert civ(fake_client, 111)["rebel_volunteer"] is None


def test_rebel_status_shows_faction_not_home(db, fake_client):
    civil_war_civ(fake_client)
    make_civ(fake_client, 111, "Homeland", gold=3000, soldiers=150,
             territories=["Norway"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    home = civ(fake_client, 111)
    view = rebels.active_view_for(db, "111", home)
    assert view["rebel_name"] == "Free Govland Rebels"
    assert view["gov_name"] == "Govland"
    assert view["rebel_provinces"] == ["Germany", "Poland"]
    assert view["share"] == 2 / 6
    assert view["army"] == 100 + 150  # strength + own soldiers
    text = rebels.status_text(view)
    assert "Free Govland Rebels" in text and "33%" in text
    assert "victory" in text.lower() and "75%" in text
    assert "Home: **Homeland** (regent)" in text
    assert "`.return`" in text
    # Card pseudo-civ is the faction, not home.
    pseudo = rebels.pseudo_civ(view, home)
    assert pseudo["name"] == "Free Govland Rebels"
    assert pseudo["owned_territories"] == ["Germany", "Poland"]
    from bot.profile_card import card_stats
    stats = card_stats(pseudo)
    assert stats["name"] == "Free Govland Rebels"
    assert stats["provinces"] == 2 and stats["soldiers"] == 250
    assert "Rebel faction vs Govland" in stats["subtitle"]
    # After return: no active view, status is home again.
    rebels.leave_rebels(db, "111")
    assert rebels.active_view_for(
        db, "111", civ(fake_client, 111)) is None


def test_rebel_map_focus_splits_faction(db, fake_client):
    civil_war_civ(fake_client)
    make_civ(fake_client, 111, "Homeland", territories=["Norway"])
    rebels.join_rebels(db, "111", "222", now=NOW)
    from bot.commands.map_cog import MapCog
    cog = MapCog.__new__(MapCog)
    cog.db = db
    ownership = {"222": {"provinces": ["Italy", "France", "Spain",
                                        "Portugal", "Germany",
                                        "Poland"],
                         "name": "Govland",
                         "rebel_provinces": ["Germany", "Poland"],
                         "at_war_with": []}}
    out, highlight, view = cog._rebel_focus(ownership, "111")
    assert highlight == "rebels:222"
    assert out["rebels:222"]["name"] == "Free Govland Rebels"
    assert out["rebels:222"]["provinces"] == ["Germany", "Poland"]
    assert "Germany" not in out["222"]["provinces"]
    # Shared cache input untouched.
    assert "Germany" in ownership["222"]["provinces"]
    # Not joined -> unchanged.
    rebels.leave_rebels(db, "111")
    out2, hl2, view2 = cog._rebel_focus(ownership, "111")
    assert hl2 == "111" and view2 is None


def test_rebels_attack_error_none_safe(db, fake_client):
    # Live crash 2026-12-28: error dict eagerly formatted
    # result.get('soldiers') with :, -> TypeError on cooldown etc.
    civil_war_civ(fake_client, soldiers=50)
    make_civ(fake_client, 111, "Cogland", gold=10000, soldiers=1000,
             territories=["Egypt"], capital_province="Egypt")
    cog = Round6Cog(FakeBot(db))

    async def run():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.rebels.callback(cog, ctx, query="join Govland")
        await cog.rebels.callback(cog, ctx, query="attack")
        # Second attack inside cooldown: reason has no 'soldiers'.
        await cog.rebels.callback(cog, ctx, query="attack")
        assert "regrouping" in ctx.sent[-1]["content"]
    asyncio.run(run())
