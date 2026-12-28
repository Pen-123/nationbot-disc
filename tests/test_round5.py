"""Round 5: focus tree, decision missions, war bonds/loans."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot import bonds, focus_tree as ft
from bot.commands.round5 import Round5Cog
from test_integration_local import FakeBot, FakeCtx, FakeUser
from test_round4 import civ, make_civ

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)


def later(**kw):
    return NOW + timedelta(**kw)


# ---------------- focus tree ----------------
def test_focus_start_settle_reward(db, fake_client):
    make_civ(fake_client, 111, "Focusland", soldiers=100)
    result = ft.start_focus(db, "111", "levy", now=NOW)
    assert result["status"] == "ok" and result["minutes"] == 10
    # Not done yet: settle is a no-op, no double reward.
    assert ft.settle_focus(db, "111", now=later(minutes=5))[
        "status"] == "none"
    done = ft.settle_focus(db, "111", now=later(minutes=11))
    assert done["status"] == "ok" and done["completed"] == "levy"
    assert civ(fake_client, 111)["military"]["soldiers"] == 250
    assert ft.settle_focus(db, "111", now=later(hours=2))[
        "status"] == "none"
    assert civ(fake_client, 111)["military"]["soldiers"] == 250


def test_focus_prereq_exclusive_and_capstone(db, fake_client):
    make_civ(fake_client, 111, "Treeland")
    locked = ft.start_focus(db, "111", "drill", now=NOW)
    assert locked["reason"] == "locked"
    assert "levy" in locked["available"]
    # Walk military branch, choosing army over naval.
    t = NOW
    for fid in ("levy", "drill", "army_reform"):
        assert ft.start_focus(db, "111", fid, now=t)["status"] == "ok"
        t += timedelta(hours=2)
        assert ft.settle_focus(db, "111", now=t)["status"] == "ok"
    blocked = ft.start_focus(db, "111", "naval_doctrine", now=t)
    assert blocked["reason"] == "blocked"
    assert ft.focus_status(civ(fake_client, 111),
                           "total_war") == "available"
    # Empire needs statecraft AND (total_war or golden_age).
    assert ft.focus_status(civ(fake_client, 111),
                           "empire") == "locked"


def test_focus_switch_settles_finished_first(db, fake_client):
    make_civ(fake_client, 111, "Switchland", gold=1000)
    ft.start_focus(db, "111", "markets", now=NOW)
    # 11 min later markets is done; starting census claims it.
    result = ft.start_focus(db, "111", "census",
                            now=later(minutes=11))
    assert result["status"] == "ok"
    assert result["settled"] == "markets"
    assert civ(fake_client, 111)["resources"]["gold"] == 1600
    # Switching mid-focus loses progress, reported.
    result = ft.start_focus(db, "111", "levy",
                            now=later(minutes=12))
    assert result["previous"] == "census"
    cancelled = ft.cancel_focus(db, "111", now=later(minutes=13))
    assert cancelled["cancelled"] == "levy"
    assert ft.cancel_focus(db, "111", now=later(minutes=14))[
        "reason"] == "none"


def test_focus_fuzzy_and_unknown(db, fake_client):
    make_civ(fake_client, 111, "Fuzzyland")
    assert ft.resolve_focus("naval") == "naval_doctrine"
    assert ft.resolve_focus("Golden Age") == "golden_age"
    assert ft.resolve_focus("banana") is None
    assert ft.start_focus(db, "111", "banana", now=NOW)[
        "reason"] == "unknown"
    assert ft.start_focus(db, "999", "levy", now=NOW)[
        "reason"] == "no_civ"


def test_focus_tree_lines_and_status_line(db, fake_client):
    make_civ(fake_client, 111, "Lineland")
    ft.start_focus(db, "111", "levy", now=NOW)
    mine = civ(fake_client, 111)
    assert "Raise the Levy" in ft.focus_line(mine, NOW)
    assert "claim" in ft.focus_line(mine, later(hours=1))
    branches = ft.tree_lines(mine, NOW)
    assert set(branches) == set(ft.BRANCHES)
    assert all(len(v) == 5 for v in branches.values())
    for lines in branches.values():
        for line in lines:
            assert len(line) < 200


# ---------------- decisions ----------------
def test_decision_take_claim_cooldown(db, fake_client):
    make_civ(fake_client, 111, "Missionland", gold=5000,
             soldiers=100)
    taken = ft.take_decision(db, "111", "recruit", now=NOW)
    assert taken["status"] == "ok" and taken["target"] == 300
    assert civ(fake_client, 111)["resources"]["gold"] == 4950
    # One at a time.
    assert ft.take_decision(db, "111", "expand", now=NOW)[
        "reason"] == "already_active"
    early = ft.claim_decision(db, "111", now=later(hours=1))
    assert early["reason"] == "not_met" and early["current"] == 100
    mine = civ(fake_client, 111)
    mine["military"]["soldiers"] = 350
    fake_client.seed("civilizations", "111", mine)
    claimed = ft.claim_decision(db, "111", now=later(hours=2))
    assert claimed["status"] == "ok"
    assert civ(fake_client, 111)["resources"]["gold"] == 5550
    # Same mission cools down 24h; another is fine.
    assert ft.take_decision(db, "111", "recruit",
                            now=later(hours=3))["reason"] == "cooldown"
    assert ft.take_decision(db, "111", "expand",
                            now=later(hours=3))["status"] == "ok"


def test_decision_expire_dips_happiness(db, fake_client):
    make_civ(fake_client, 111, "Lapseland", gold=5000, happiness=80)
    ft.take_decision(db, "111", "tech_up", now=NOW)
    expired = ft.claim_decision(db, "111", now=later(hours=25))
    assert expired["reason"] == "expired"
    assert civ(fake_client, 111)["population"]["happiness"] == 77
    assert ft.claim_decision(db, "111", now=later(hours=26))[
        "reason"] == "none"


def test_decision_targets_and_abandon(db, fake_client):
    make_civ(fake_client, 111, "Targetland", gold=1000,
             happiness=90)
    # war_chest: below floor -> target 5000.
    taken = ft.take_decision(db, "111", "war_chest", now=NOW)
    assert taken["target"] == 5000
    assert ft.abandon_decision(db, "111", now=NOW)["status"] == "ok"
    # happy_people at 90: +10 capped at 95.
    taken = ft.take_decision(db, "111", "happy_people", now=NOW)
    assert taken["target"] == 95
    assert "Content the People" in ft.decisions_line(
        civ(fake_client, 111))


# ---------------- bonds ----------------
def test_bond_issue_repay_full(db, fake_client):
    make_civ(fake_client, 111, "Bondland", gold=1000,
             territories=["Italy", "France"])
    issued = bonds.issue_bond(db, "111", 1000, now=NOW)
    assert issued["status"] == "ok"
    assert issued["due_amount"] == 1250
    assert civ(fake_client, 111)["resources"]["gold"] == 2000
    repaid = bonds.repay_bond(db, "111", now=later(days=1))
    assert repaid["status"] == "ok" and repaid["paid"] == 1250
    assert repaid["cleared"] == 1 and repaid["owed"] == 0
    assert civ(fake_client, 111)["resources"]["gold"] == 750
    assert bonds.repay_bond(db, "111", now=NOW)["reason"] == "none"


def test_bond_credit_limit_and_max(db, fake_client):
    make_civ(fake_client, 111, "Smalland", gold=0,
             territories=["Italy"])  # limit 2500
    assert bonds.credit_limit(civ(fake_client, 111)) == 2500
    over = bonds.issue_bond(db, "111", 3000, now=NOW)
    assert over["reason"] == "over_limit" and over["room"] == 2500
    assert bonds.issue_bond(db, "111", 100, now=NOW)[
        "reason"] == "range"
    assert bonds.issue_bond(db, "111", 1000, now=NOW)[
        "status"] == "ok"
    assert bonds.issue_bond(db, "111", 1000, now=NOW)[
        "status"] == "ok"
    assert bonds.issue_bond(db, "111", 500, now=NOW)[
        "reason"] == "too_many"


def test_bond_default_blocks_and_grows(db, fake_client):
    make_civ(fake_client, 111, "Defaultland", gold=5000,
             happiness=80, territories=["Italy", "France", "Spain"])
    bonds.issue_bond(db, "111", 1000, now=NOW)
    # 8 days later: overdue, owed grew 10% (1250 -> 1375).
    mine = civ(fake_client, 111)
    assert bonds.owed(mine["bonds"][0], later(days=8)) == 1375
    settled = bonds.settle_defaults(db, "111", now=later(days=8))
    assert settled["status"] == "ok" and settled["defaulted"] == 1
    assert civ(fake_client, 111)["population"]["happiness"] == 65
    # No double-default dip.
    assert bonds.settle_defaults(db, "111", now=later(days=9))[
        "status"] == "none"
    assert civ(fake_client, 111)["population"]["happiness"] == 65
    blocked = bonds.issue_bond(db, "111", 500, now=later(days=9))
    assert blocked["reason"] == "in_default"
    assert "DEFAULTED" in bonds.bonds_line(
        civ(fake_client, 111), later(days=9))
    # Repay clears the default; borrowing works again.
    repaid = bonds.repay_bond(db, "111", now=later(days=9))
    assert repaid["cleared"] == 1
    assert bonds.issue_bond(db, "111", 500, now=later(days=9))[
        "status"] == "ok"


def test_bond_partial_repay(db, fake_client):
    make_civ(fake_client, 111, "Partland", gold=1000,
             territories=["Italy", "France"])
    bonds.issue_bond(db, "111", 1000, now=NOW)  # gold 2000, owe 1250
    repaid = bonds.repay_bond(db, "111", 250, now=later(days=1))
    assert repaid["paid"] == 250 and repaid["owed"] == 1000
    assert repaid["cleared"] == 0
    too_much = bonds.repay_bond(db, "111", 99999, now=later(days=1))
    assert too_much["reason"] == "insufficient"


# ---------------- cog smoke ----------------
def test_round5_cog_commands(db, fake_client):
    make_civ(fake_client, 111, "Cogland", gold=5000,
             territories=["Italy", "France"])
    bot = FakeBot(db)
    cog = Round5Cog(bot)

    async def run():
        ctx = FakeCtx(FakeUser(111, "Tester"))
        await cog.focus.callback(cog, ctx, query=None)
        assert ctx.sent and ctx.sent[-1].get("embed") is not None
        await cog.focus.callback(cog, ctx, query="levy")
        assert "started" in ctx.sent[-1]["content"]
        await cog.decisions.callback(cog, ctx, query=None)
        assert ctx.sent[-1].get("embed") is not None
        await cog.decisions.callback(cog, ctx, query="expand")
        assert "taken" in ctx.sent[-1]["content"]
        await cog.bonds.callback(cog, ctx, query="issue 1000")
        assert "War bonds issued" in ctx.sent[-1]["content"]
        await cog.bonds.callback(cog, ctx, query=None)
        assert ctx.sent[-1].get("embed") is not None
        await cog.bonds.callback(cog, ctx, query="repay")
        assert "Repaid" in ctx.sent[-1]["content"]

    asyncio.run(run())
