"""Round 2: transactional spend, achievements, views, hybrid, async AST."""
import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace

import discord
import pytest
from discord.ext import commands

ROOT = Path(__file__).resolve().parent.parent


def seed_civ(fake_client, uid, gold=0, **extra):
    data = {
        "name": f"Civ{uid}",
        "resources": {"gold": gold, "food": 0, "wood": 0, "stone": 0},
        "population": {"citizens": 100, "happiness": 50, "hunger": 0,
                       "employed": 50},
        "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
        "territory": {"land_size": 1000},
        "owned_territories": [],
        "hyper_items": [],
        "bonuses": {},
    }
    data.update(extra)
    fake_client.seed("civilizations", uid, data)
    return data


# ---------- transactional spend / mutate ----------

def test_spend_transactional_success_and_insufficient(db, fake_client):
    seed_civ(fake_client, "1", gold=1000)
    ok, resources = db.spend_resources_transactional("1", {"gold": 400})
    assert ok and resources["gold"] == 600
    # Insufficient: no partial write.
    ok, reason = db.spend_resources_transactional("1", {"gold": 700})
    assert (ok, reason) == (False, "insufficient")
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 600
    # Double-spend race simulation: second identical spend now fails.
    ok, _ = db.spend_resources_transactional("1", {"gold": 600})
    assert ok
    ok, reason = db.spend_resources_transactional("1", {"gold": 600})
    assert (ok, reason) == (False, "insufficient")
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 0


def test_spend_with_guard_and_extra_updates(db, fake_client):
    seed_civ(fake_client, "1", gold=5000)
    guard = lambda civ: "farm_bonus" not in (civ.get("bonuses") or {})
    extra = lambda civ: {"bonuses": {**(civ.get("bonuses") or {}),
                                     "farm_bonus": 0.25}}
    ok, _ = db.spend_resources_transactional(
        "1", {"gold": 500}, extra_updates=extra, guard=guard)
    assert ok
    civ = fake_client.data["civilizations"]["1"]
    assert civ["resources"]["gold"] == 4500
    assert civ["bonuses"]["farm_bonus"] == 0.25
    # Guard blocks re-buy; balance untouched.
    ok, reason = db.spend_resources_transactional(
        "1", {"gold": 500}, extra_updates=extra, guard=guard)
    assert (ok, reason) == (False, "guard")
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == 4500


def test_mutate_civilization_abort_and_missing(db, fake_client):
    seed_civ(fake_client, "1", gold=10)
    ok, before, updates = db.mutate_civilization("1", lambda civ: None)
    assert ok is False and updates is None and before["name"] == "Civ1"
    ok, before, _ = db.mutate_civilization("nope", lambda civ: {"x": 1})
    assert (ok, before) == (False, None)


def test_adjust_resources_clamp(db, fake_client):
    seed_civ(fake_client, "1", gold=10)
    ok, resources = db.adjust_resources_transactional(
        "1", {"gold": -50}, require_nonnegative=False, clamp_zero=True)
    assert ok and resources["gold"] == 0


# ---------- achievements ----------

def test_achievement_evaluate_and_titles():
    from bot.achievements import civ_stats, evaluate, title_for
    civ = {
        "resources": {"gold": 12000, "food": 0, "wood": 0, "stone": 0},
        "population": {"citizens": 1500, "happiness": 95},
        "military": {"soldiers": 600, "spies": 2, "tech_level": 1},
        "territory": {"land_size": 1000},
        "owned_territories": ["France"],
        "hyper_items": [], "bonuses": {},
    }
    stats = civ_stats(civ, {"total_claimed": 3, "streak": 2})
    newly, rows = evaluate(stats, unlocked_ids=["rich"])
    ids = {a["id"] for a in newly}
    assert "rich" not in ids  # already unlocked
    assert {"first_steps", "growing_nation", "beloved_ruler",
            "standing_army"} <= ids
    assert len(rows) >= 15
    assert title_for(0) is None
    assert title_for(1) == "🌱 Founder"
    assert title_for(15) == "👑 Emperor"


def test_unlock_achievements_idempotent(db, fake_client):
    from bot.achievements import BY_ID
    seed_civ(fake_client, "1", gold=100)
    candidates = [BY_ID["rich"], BY_ID["tycoon"]]
    newly = db.unlock_achievements("1", candidates)
    assert {a["id"] for a in newly} == {"rich", "tycoon"}
    expected = 100 + BY_ID["rich"]["reward_gold"] + BY_ID["tycoon"]["reward_gold"]
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == expected
    # Second call grants nothing again.
    assert db.unlock_achievements("1", candidates) == []
    assert fake_client.data["civilizations"]["1"]["resources"]["gold"] == expected
    assert set(db.get_achievements("1")) == {"rich", "tycoon"}


# ---------- views ----------

def test_proposal_and_paginator_and_profile_views():
    from bot.views import PaginatorView, ProfileView, ProposalView

    async def _accept(interaction):
        return "ok"

    view = ProposalView(42, on_accept=_accept, on_decline=_accept)
    assert view.author_id == 42
    labels = {c.label for c in view.children}
    assert labels == {"Accept", "Decline"}

    pages = [discord.Embed(title=f"p{i}") for i in range(3)]
    pager = PaginatorView(42, pages)
    assert pager.index == 0
    assert pager.prev_button.disabled is True
    assert pager.next_button.disabled is False

    profile = ProfileView(42, {"map": _accept})
    labels = {c.label for c in profile.children}
    assert labels == {"Map", "Quests", "Achievements", "Leaderboard",
                      "Wonders", "Market", "Auction", "Card"}


def test_store_view_construction(db):
    from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
    from bot.civilization import CivilizationManager
    from bot.commands.store import StoreCommands, StoreView

    manager = CivilizationManager(db)
    bot = SimpleNamespace(db=db, civ_manager=manager,
                          adb=AsyncDatabase(db), aciv=AsyncFacade(manager),
                          user_locks=UserLockRegistry())
    cog = StoreCommands(bot)
    view = StoreView(cog, 42)
    assert view.buy_button.disabled is True
    assert len(view.item_select.options) == len(cog.store_items)


def test_user_lock_registry_serializes():
    from bot.async_db import UserLockRegistry

    async def scenario():
        registry = UserLockRegistry()
        order = []

        async def worker(name, delay):
            async with registry.lock("u1"):
                order.append(f"{name}-in")
                await asyncio.sleep(delay)
                order.append(f"{name}-out")

        await asyncio.gather(worker("a", 0.05), worker("b", 0))
        return order

    assert asyncio.run(scenario()) == ["a-in", "a-out", "b-in", "b-out"]


# ---------- hybrid registration ----------

def test_hybrid_commands_registered():
    from bot.commands.achievements import AchievementsCog
    from bot.commands.basic import BasicCommands
    from bot.commands.map_cog import MapCog
    from bot.commands.quests import QuestsCog
    from bot.commands.unions import UnionCommands

    def hybrid_names(cog_cls):
        return {c.name for c in cog_cls.__cog_commands__
                if isinstance(c, commands.HybridCommand)}

    assert {"warhelp", "overview", "leaderboard"} <= hybrid_names(BasicCommands)
    assert "map" in hybrid_names(MapCog)
    assert {"quests", "questclaim"} <= hybrid_names(QuestsCog)
    assert "achievements" in hybrid_names(AchievementsCog)
    assert "status" in hybrid_names(UnionCommands)


# ---------- async migration AST check ----------

MIGRATED = [
    "bot/commands/diplomacy.py", "bot/commands/military.py",
    "bot/commands/economy.py", "bot/commands/hyperitems.py",
    "bot/commands/territory.py", "bot/commands/unions.py",
    "bot/commands/basic.py", "bot/commands/store.py",
    "bot/commands/industrial.py",
]


def test_no_sync_db_calls_inside_async_functions():
    """Migrated cogs: no self.db/self.civ_manager calls in async defs
    (direct Firestore client access included). Sync helpers that run
    in threads are fine and not flagged."""
    offenders = []
    for rel in MIGRATED:
        tree = ast.parse((ROOT / rel).read_text())
        stack = []

        class Visitor(ast.NodeVisitor):
            def visit_FunctionDef(self, node):
                stack.append("sync")
                self.generic_visit(node)
                stack.pop()

            def visit_AsyncFunctionDef(self, node):
                stack.append("async")
                self.generic_visit(node)
                stack.pop()

            def visit_Lambda(self, node):
                stack.append("sync")
                self.generic_visit(node)
                stack.pop()

            def visit_Call(self, node):
                if stack and stack[-1] == "async":
                    func = ast.unparse(node.func)
                    # _invalidate_civ/_civ_cache/invalidate_bulk_cache
                    # and .breaker.* (quota circuit breaker) are
                    # in-memory only (no Firestore I/O).
                    if func.startswith(("self.db.", "self.civ_manager.",
                                        "self.bot.db.",
                                        "self.bot.civ_manager.")) and \
                            "_invalidate_civ" not in func and \
                            "invalidate_bulk_cache" not in func and \
                            "_civ_cache" not in func and \
                            ".breaker." not in func:
                        offenders.append(f"{rel}:{node.lineno} {func}")
                self.generic_visit(node)

        Visitor().visit(tree)
    assert offenders == []
