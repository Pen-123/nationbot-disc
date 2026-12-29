"""Round 4: espionage depth, duels/tournaments, world congress."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot import congress, espionage, tournaments
from bot.commands.round4 import Round4Cog
from test_integration_local import FakeBot, FakeCtx, FakeUser

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


class FakeRng:
    def __init__(self, values=()):
        self.values = list(values)

    def random(self):
        return self.values.pop(0) if self.values else 0.0


def make_civ(fake_client, uid, name, gold=5000, soldiers=500,
             spies=10, tech=2, happiness=80, territories=(),
             **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": 1000, "wood": 1000,
                      "stone": 1000},
        "population": {"citizens": 1000, "employed": 500,
                       "happiness": happiness, "hunger": 10},
        "military": {"soldiers": soldiers, "spies": spies,
                     "tech_level": tech},
        "territory": {"land_size": 600_000},
        "owned_territories": list(territories), "bonuses": {},
        "hyper_items": [], "union": None,
        "victory_achieved": False, "user_id": str(uid),
    }
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


def civ(fake_client, uid):
    return fake_client.data["civilizations"][str(uid)]


# ---------------- espionage depth ----------------

def test_stealtech_gains_level_only_when_behind(db, fake_client):
    make_civ(fake_client, 111, "Attackia", tech=2)
    make_civ(fake_client, 222, "Targetland", tech=5)
    result = espionage.execute_operation(
        db, "111", "222", "stealtech", now=NOW, rng=FakeRng([0.0]))
    assert result["status"] == "ok" and result["tech_gained"] == 1
    assert civ(fake_client, 111)["military"]["tech_level"] == 3
    assert civ(fake_client, 111)["resources"]["gold"] == 4700
    # Now level with a tech-3 target: nothing to copy, no charge.
    make_civ(fake_client, 333, "Peerland", tech=3)
    result = espionage.execute_operation(
        db, "111", "333", "stealtech", now=NOW, rng=FakeRng([0.0]))
    assert result["reason"] == "nothing_to_stealtech"
    assert civ(fake_client, 111)["resources"]["gold"] == 4700


def test_propaganda_happiness_swing(db, fake_client):
    make_civ(fake_client, 111, "Attackia", happiness=50)
    make_civ(fake_client, 222, "Targetland", happiness=80)
    result = espionage.execute_operation(
        db, "111", "222", "propaganda", now=NOW, rng=FakeRng([0.0]))
    assert result["status"] == "ok"
    assert civ(fake_client, 222)["population"]["happiness"] == 72
    assert civ(fake_client, 111)["population"]["happiness"] == 53


def test_counterintel_shield_cuts_chance_and_costs(db, fake_client):
    make_civ(fake_client, 111, "Attackia")
    make_civ(fake_client, 222, "Targetland")
    bought = espionage.buy_counterintel(db, "222", now=NOW)
    assert bought["ok"]
    assert civ(fake_client, 222)["resources"]["gold"] == 4800
    shielded = civ(fake_client, 222)
    assert espionage.counterintel_active(shielded, NOW)
    assert not espionage.counterintel_active(
        shielded, NOW + timedelta(hours=25))
    attacker = civ(fake_client, 111)
    unshielded = {k: v for k, v in shielded.items()
                  if k != "counter_intel_until"}
    plain = espionage.success_chance("steal", attacker,
                                     unshielded, now=NOW)
    cut = espionage.success_chance("steal", attacker, shielded,
                                   now=NOW)
    assert cut < plain
    assert abs((plain - cut)
               - espionage.COUNTERINTEL_PENALTY) < 0.001


# ---------------- duels ----------------

def test_instant_duel_settles_wager_and_record(db, fake_client):
    make_civ(fake_client, 111, "Strongland", soldiers=5000, tech=5)
    make_civ(fake_client, "bot:weak", "Weakland", soldiers=10,
             tech=1, is_bot=True, bot_tier="easy")
    result = tournaments.instant_duel(
        db, "111", "bot:weak", wager=200, rng=FakeRng([0.0]))
    assert result["status"] == "ok"
    assert result["winner_id"] == "111"
    assert civ(fake_client, 111)["resources"]["gold"] == 5200
    assert civ(fake_client, "bot:weak")["resources"]["gold"] == 4800
    assert tournaments.get_record(db, "111")["wins"] == 1
    # Land untouched.
    assert civ(fake_client, "bot:weak")["owned_territories"] == []


def test_duel_challenge_escrow_decline_refunds(db, fake_client):
    make_civ(fake_client, 111, "Attackia")
    make_civ(fake_client, 222, "Targetland")
    made = tournaments.create_challenge(db, "111", "222", 300,
                                        now=NOW)
    assert made["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 4700
    again = tournaments.create_challenge(db, "111", "222", 300,
                                         now=NOW)
    assert again["reason"] == "already_pending"
    declined = tournaments.respond_challenge(
        db, "222", "111", False, now=NOW)
    assert declined["status"] == "declined"
    assert civ(fake_client, 111)["resources"]["gold"] == 5000


def test_duel_challenge_accept_and_expiry(db, fake_client):
    make_civ(fake_client, 111, "Strongland", soldiers=5000, tech=5)
    make_civ(fake_client, 222, "Weakland", soldiers=10, tech=1)
    tournaments.create_challenge(db, "111", "222", 100, now=NOW)
    result = tournaments.respond_challenge(
        db, "222", "111", True, rng=FakeRng([0.0]), now=NOW)
    assert result["winner_id"] == "111"
    assert civ(fake_client, 111)["resources"]["gold"] == 5100
    assert civ(fake_client, 222)["resources"]["gold"] == 4900
    # Expired challenge refunds on respond.
    tournaments.create_challenge(db, "111", "222", 100, now=NOW)
    expired = tournaments.respond_challenge(
        db, "222", "111", True,
        now=NOW + timedelta(hours=25))
    assert expired["reason"] == "expired"
    assert civ(fake_client, 111)["resources"]["gold"] == 5100


def test_duel_insufficient_wager_no_charge(db, fake_client):
    make_civ(fake_client, 111, "Poorland", gold=50)
    make_civ(fake_client, "bot:rich", "Richland", is_bot=True)
    result = tournaments.instant_duel(db, "111", "bot:rich", 500)
    assert result["reason"] == "insufficient"
    assert civ(fake_client, 111)["resources"]["gold"] == 50


# ---------------- tournament ----------------

def test_tournament_join_fill_start(db, fake_client):
    make_civ(fake_client, 111, "Playerland", soldiers=9000, tech=8)
    for i in range(5):
        make_civ(fake_client, f"bot:b{i}", f"Botland {i}",
                 soldiers=100 * (i + 1), is_bot=True,
                 bot_tier="easy")
    joined = tournaments.join_tournament(db, "111", now=NOW)
    assert joined["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 4900
    assert tournaments.join_tournament(
        db, "111")["reason"] == "already_in"
    early = tournaments.start_tournament(db, "111")
    assert early["reason"] == "not_enough"
    filled = tournaments.fill_with_bots(db, max_bots=3)
    assert filled["entrants"] == 4
    result = tournaments.start_tournament(
        db, "111", rng=FakeRng([0.0] * 10), now=NOW)
    assert result["status"] == "ok"
    assert result["prize"] == 100 + tournaments.TOURNAMENT_SPONSOR
    assert result["bracket"]
    champ_gold = civ(fake_client, result["champion_id"])[
        "resources"]["gold"]
    assert champ_gold >= 5000
    assert tournaments.get_record(
        db, result["champion_id"])["tournament_titles"] == 1
    state = tournaments.tournament_state(db)
    assert state["status"] == "finished"
    assert state["last_champion"] == result["champion_name"]


def test_tournament_leave_refunds(db, fake_client):
    make_civ(fake_client, 111, "Playerland")
    tournaments.join_tournament(db, "111")
    left = tournaments.leave_tournament(db, "111")
    assert left["refund"] == tournaments.TOURNAMENT_ENTRY
    assert civ(fake_client, 111)["resources"]["gold"] == 5000


def test_bracket_pairing_bye():
    pairs, byes = tournaments.bracket_rounds([1, 2, 3, 4, 5])
    assert byes == [1]
    assert pairs == [(2, 5), (3, 4)]


# ---------------- congress ----------------

def _bots(fake_client, n=10):
    for i in range(n):
        make_civ(fake_client, f"bot:b{i}", f"Botland {i}",
                 is_bot=True, bot_tier="medium")


def test_congress_sanctions_pass_and_fund(db, fake_client):
    make_civ(fake_client, 111, "Proposerland",
             territories=[f"P{i}" for i in range(40)])
    make_civ(fake_client, 222, "Targetland", gold=10000)
    # War enemies among bots vote yes on sanctions.
    _bots(fake_client, 8)
    for i in range(8):
        fake_client.seed("wars", f"w{i}", {
            "attacker_id": f"bot:b{i}", "defender_id": "222",
            "result": "ongoing"})
    result = congress.propose(db, "111", "sanctions", "222",
                              now=NOW)
    assert result["status"] == "ok"
    assert result["outcome"]["passed"]
    # 5% of 10,000 = 500 fine into fund, happiness -10.
    assert civ(fake_client, 222)["resources"]["gold"] == 9500
    assert civ(fake_client, 222)["population"]["happiness"] == 70
    assert congress.fund_gold(db) == 500
    assert civ(fake_client, 111)["resources"]["gold"] == 4900


def test_congress_aid_spends_fund(db, fake_client):
    make_civ(fake_client, 111, "Proposerland")
    make_civ(fake_client, 222, "Needyland", gold=100)
    empty = congress.propose(db, "111", "aid", "222", now=NOW)
    assert empty["reason"] == "empty_fund"
    fake_client.seed("congress", "fund", {"gold": 800})
    result = congress.propose(db, "111", "aid", "222", now=NOW)
    assert result["status"] == "ok"
    # Bots lean yes on aid; force decision via player votes if open.
    if not result["outcome"]:
        for uid in (333, 444, 555):
            make_civ(fake_client, uid, f"Voter {uid}",
                     territories=[f"P{i}" for i in range(40)])
            out = congress.vote(db, str(uid), "yes", now=NOW)
            if out["outcome"]:
                break
    assert civ(fake_client, 222)["resources"]["gold"] == 900
    assert congress.fund_gold(db) == 0


def test_congress_embargo_and_vote_weight(db, fake_client):
    big = {"owned_territories": [f"P{i}" for i in range(100)]}
    assert congress.vote_weight(big) == 5
    assert congress.vote_weight({**big, "is_bot": True}) == 1
    make_civ(fake_client, 111, "Proposerland",
             territories=[f"P{i}" for i in range(40)])
    make_civ(fake_client, 222, "Targetland")
    _bots(fake_client, 8)
    for i in range(8):
        fake_client.seed("wars", f"w{i}", {
            "attacker_id": f"bot:b{i}", "defender_id": "222",
            "result": "ongoing"})
    result = congress.propose(db, "111", "embargo", "222", now=NOW)
    assert result["outcome"]["passed"]
    proposer = civ(fake_client, 111)
    targets = [e["target_id"] for e in proposer["embargoes"]]
    assert "222" in targets


def test_congress_one_at_a_time_and_expiry(db, fake_client):
    make_civ(fake_client, 111, "Proposerland")
    make_civ(fake_client, 222, "Targetland")
    make_civ(fake_client, 333, "Otherland")
    first = congress.propose(db, "111", "condemn", "222", now=NOW)
    assert first["status"] == "ok"
    if not first["outcome"]:
        second = congress.propose(db, "333", "condemn", "222",
                                  now=NOW)
        assert second["reason"] == "already_open"
        outcome = congress.settle_expired(
            db, now=NOW + timedelta(hours=25))
        assert outcome is not None
    lines = congress.status_text(db, now=NOW)
    assert any("World Congress" in line for line in lines)


# ---------------- cog smoke ----------------

def test_round4_cog_commands(db, fake_client):
    make_civ(fake_client, 111, "Playerland", soldiers=5000, tech=5)
    make_civ(fake_client, "bot:weak", "Weakland", soldiers=10,
             is_bot=True, bot_tier="easy")
    for i in range(4):
        make_civ(fake_client, f"bot:fill{i}", f"Filland {i}",
                 soldiers=50, is_bot=True, bot_tier="easy")
    bot = FakeBot(db)
    cog = Round4Cog(bot, rng=FakeRng([0.0] * 20))

    async def scenario():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.duel.callback(cog, ctx, query="Weakland 100")
        assert "wins" in ctx.sent[-1]["content"]
        await cog.duel.callback(cog, ctx, query="record")
        assert "1W" in ctx.sent[-1]["content"]
        await cog.tournament.callback(cog, ctx, action="join")
        assert "entered" in ctx.sent[-1]["content"]
        await cog.tournament.callback(cog, ctx, action="fill")
        await cog.tournament.callback(cog, ctx, action="start")
        assert ctx.sent[-1].get("embed") is not None
        await cog.congress.callback(cog, ctx, query=None)
        assert "World Congress" in ctx.sent[-1]["embed"].title
        assert ctx.sent[-1].get("view") is not None
        await cog.congress.callback(
            cog, ctx, query="propose condemn Weakland")
        assert "World Congress" in ctx.sent[-1]["content"]

    asyncio.run(scenario())
