"""Attack timeout fix: cooldowns in seconds + Attack-again button.

Aahil (2026-12-27): "one thing which rlly annoys me is the timeout
between attacks fr" — 2min/attack x 134 Soviet provinces x min 4 won
battles each was hours of waiting. Now anti-spam seconds only; balance
is fatigue/morale/casualties/costs/counters, unchanged.
"""
import random
from datetime import datetime, timedelta, timezone

from bot import bot_countries as bc, config
from bot.battle_tactics import fatigue_mult
from bot.utils import utcnow
from test_integration_local import (FakeBot, FakeCtx, FakeInteraction,
                                    FakeUser, justify_ready, make_civ, run)
from test_port import _military, _texts


# ------------------------------------------------------------ units

def test_attack_family_cooldowns_are_seconds():
    assert config.COOLDOWNS_SECONDS == {
        "attack": 5, "navalattack": 5, "airattack": 5,
        "siege": 10, "stealthbattle": 15}
    for cmd, secs in config.COOLDOWNS_SECONDS.items():
        assert config.cooldown_seconds(cmd) == secs
        # No stale minutes entry shadowing the seconds value.
        assert cmd not in config.COOLDOWNS
    # Everything else keeps the legacy minutes table.
    assert config.cooldown_seconds("tax") == 5 * 60
    assert config.cooldown_seconds("train") == 2 * 60
    assert config.cooldown_seconds("nonexistent") == 0


def test_fatigue_still_punishes_spam():
    # First 2 attacks/hour free, then -3% each, floored at -15%
    # (softened so fatigue alone cannot flip a stronger army).
    assert fatigue_mult(0) == 1.0
    assert fatigue_mult(2) == 1.0
    assert fatigue_mult(3) == 0.97
    assert fatigue_mult(7) == 0.85
    assert fatigue_mult(100) == 0.85


def test_old_long_cooldown_capped_at_new_duration(db):
    cog = _military(FakeBot(db))
    # Timer started under the old 2-minute attack cooldown.
    cog.cooldowns["111_attack"] = utcnow() + timedelta(seconds=120)
    assert cog._get_cooldown_remaining("111", "attack") == 5
    cog.cooldowns["111_siege"] = utcnow() + timedelta(minutes=5)
    assert cog._get_cooldown_remaining("111", "siege") == 10
    # Non-attack cooldowns are not capped.
    cog.cooldowns["111_train"] = utcnow() + timedelta(minutes=2)
    assert cog._get_cooldown_remaining("111", "train") >= 119


def test_warhelp_shows_seconds_not_minutes():
    from bot.commands.basic import HELP_CATEGORIES
    military = HELP_CATEGORIES["military"]["commands"]
    assert "5s cooldown" in military["attack"]
    assert "10s cooldown" in military["siege"]
    assert "15s cooldown" in military["stealthbattle"]
    assert "5min" not in military["siege"]
    assert "3min" not in military["stealthbattle"]


# ------------------------------------------------------------ flows

def _setup_war(db, fake_client):
    """Player in Iceland with a port, at war with Kingdom of Egypt."""
    bc.seed_bots(db, rng=random.Random(1))
    make_civ(fake_client, 111, "Concrete", gold=50000,
             soldiers=5000, territories=("Iceland",), has_port=True)
    fake_client.seed("territories", "Iceland", {"owner_id": "111"})
    bot = FakeBot(db)
    cog = _military(bot)
    alice = FakeUser(111, "alice")
    justify_ready(fake_client, 111, bc.bot_id("Kingdom of Egypt"))
    ctx = FakeCtx(alice)
    run(cog.declare_war.callback(cog, ctx, target="Kingdom of Egypt"))
    assert "declared war" in _texts(ctx).lower(), _texts(ctx)
    return cog, alice


def _again_view(ctx):
    views = [m["view"] for m in ctx.sent if m.get("view") is not None]
    return views[-1] if views else None


def test_second_attack_blocked_seconds_then_allowed(db, fake_client):
    cog, alice = _setup_war(db, fake_client)

    async def scenario():
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        assert "Victory" in _texts(ctx) or "Defeat" in _texts(ctx), \
            _texts(ctx)
        # Fatigue history recorded the launched attack.
        civ = fake_client.data["civilizations"]["111"]
        assert len(civ.get("attack_history") or []) == 1

        # Immediate re-attack: blocked, seconds (not minutes) shown.
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        text = _texts(ctx)
        assert "Please wait" in text and "s before attacking" in text
        assert "m " not in text.split("Please wait")[1].split("before")[0]

        # 6 seconds later: allowed again.
        cog.cooldowns["111_attack"] = utcnow() - timedelta(seconds=1)
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        assert "Please wait" not in _texts(ctx), _texts(ctx)
        civ = fake_client.data["civilizations"]["111"]
        assert len(civ.get("attack_history") or []) == 2

    run(scenario())


def test_attack_again_button_repeats_battle(db, fake_client):
    cog, alice = _setup_war(db, fake_client)

    async def scenario():
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        view = _again_view(ctx)
        assert view is not None, "no Attack-again button on result"
        assert view.target_name == "Kingdom of Egypt"
        assert view.level == 5 and view.tactic == "naval"
        btn = view.attack_button
        assert "Attack again" in btn.label

        # Another user can't use it (author-only).
        assert await view.interaction_check(
            FakeInteraction(FakeUser(999, "mallory"))) is False

        # Click after the 5s cooldown: same battle runs again.
        cog.cooldowns["111_attack"] = utcnow() - timedelta(seconds=1)
        interaction = FakeInteraction(alice)
        await btn.callback(interaction)
        followup_text = " ".join(
            (m.get("content") or "") +
            ((m["embed"].title or "") if m.get("embed") else "")
            for m in interaction.followup.sent)
        assert "Victory" in followup_text or \
            "Defeat" in followup_text, followup_text
        # Fresh button on the new result.
        new_views = [m["view"] for m in interaction.followup.sent
                     if m.get("view") is not None]
        assert new_views and new_views[-1] is not view

        # Same button can't be reused.
        interaction2 = FakeInteraction(alice)
        await btn.callback(interaction2)
        assert interaction2.response.messages
        assert "Already used" in \
            interaction2.response.messages[0]["content"]

    run(scenario())


def test_attack_again_respects_cooldown_and_ceasefire(db, fake_client):
    cog, alice = _setup_war(db, fake_client)
    egypt = bc.find_bot_by_name(db, "Kingdom of Egypt")

    async def scenario():
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        view = _again_view(ctx)
        assert view is not None

        # Clicking inside the 5s window: cooldown refusal, no battle.
        interaction = FakeInteraction(alice)
        await view.attack_button.callback(interaction)
        texts = " ".join(m.get("content") or ""
                         for m in interaction.followup.sent)
        assert "Please wait" in texts and "s before" in texts

        # Ceasefire signed: button re-checks guards and refuses.
        fake_client.seed("ceasefires", "cf1", {
            "civ_a": "111", "civ_b": str(egypt["user_id"]),
            "expires_at": (datetime.now(timezone.utc)
                           + timedelta(hours=5)).isoformat()})
        cog.cooldowns["111_attack"] = utcnow() - timedelta(seconds=1)
        gold_before = fake_client.data["civilizations"]["111"][
            "resources"]["gold"]
        ctx = FakeCtx(alice)
        await cog.attack_civilization.callback(
            cog, ctx, target="Kingdom of Egypt", level="5", tactic="naval")
        assert "ceasefire" in _texts(ctx).lower()
        assert fake_client.data["civilizations"]["111"][
            "resources"]["gold"] == gold_before

    run(scenario())
