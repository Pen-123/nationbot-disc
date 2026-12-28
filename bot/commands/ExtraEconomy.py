"""
ExtraEconomy cog (gold-in-civ currency, cooldowns, extragamble, .extrawork)

Notes:
- .balance and .profile have been removed as requested.
- Commands replaced/renamed: extrawork, extrastore, extrainventory, extracards, extragamble, etc.
- Currency is stored on the civilization (civ['resources']['gold']) via bot.civ_manager or Database.
- Cooldowns are applied only after successful execution.
"""
from __future__ import annotations

import os
import json
import random
import time
import asyncio
import logging
import difflib
import functools
from collections import Counter
from threading import Lock
from typing import Dict, Any, Optional, List

from discord import app_commands
from discord.ext import commands

from bot import config

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

try:
    from bot.database import Database  # type: ignore
except Exception:
    Database = None  # type: ignore


class EconomyManager:
    def __init__(self, storage_dir: str = ".", db: Optional[Any] = None, bot: Optional[commands.Bot] = None):
        self.db = db
        self.bot = bot
        self.storage_dir = storage_dir
        self.lock = Lock()

        os.makedirs(storage_dir, exist_ok=True)
        self.DATA_FALLBACK = os.path.join(storage_dir, "civ_gold_fallback.json")
        if not os.path.exists(self.DATA_FALLBACK):
            with open(self.DATA_FALLBACK, "w") as f:
                json.dump({}, f)
        self._load_fallback()

        # Shop config from config
        self.shop_items = {
            "ak": {"price": config.EXTRACONOMY["extrastore_prices"]["ak"], "stock": config.EXTRACONOMY["extrastore_stock"]["ak"]},
            "ammo": {"price": config.EXTRACONOMY["extrastore_prices"]["ammo"], "stock": config.EXTRACONOMY["extrastore_stock"]["ammo"]},
            "glock17": {"price": config.EXTRACONOMY["extrastore_prices"]["glock17"], "stock": config.EXTRACONOMY["extrastore_stock"]["glock17"]},
            "crypto_miner": {"price": config.EXTRACONOMY["extrastore_prices"]["crypto_miner"], "stock": config.EXTRACONOMY["extrastore_stock"]["crypto_miner"]}
        }

    def _load_fallback(self):
        try:
            with open(self.DATA_FALLBACK, "r") as f:
                self.fallback_gold = json.load(f) or {}
        except Exception:
            logger.exception("Failed to load fallback gold file")
            self.fallback_gold = {}

    def _save_fallback(self):
        try:
            with open(self.DATA_FALLBACK, "w") as f:
                json.dump(self.fallback_gold, f, indent=2)
        except Exception:
            logger.exception("Failed to save fallback gold file")

    # civ lookup / persist helpers
    def _get_civ_via_bot(self, user_id: str) -> Optional[Dict[str, Any]]:
        try:
            if self.bot and hasattr(self.bot, "civ_manager") and self.bot.civ_manager:
                return self.bot.civ_manager.get_civilization(str(user_id))
        except Exception:
            logger.exception("Error calling bot.civ_manager.get_civilization")
        return None

    def _get_civ_via_db(self, user_id: str) -> Optional[Dict[str, Any]]:
        try:
            if self.db and hasattr(self.db, "get_civilization"):
                return self.db.get_civilization(str(user_id))
        except Exception:
            logger.exception("Error calling Database.get_civilization")
        return None

    def _update_civ_via_db(self, user_id: str, civ: Dict[str, Any]) -> bool:
        try:
            if self.db and hasattr(self.db, "update_civilization"):
                return self.db.update_civilization(str(user_id), civ)
        except Exception:
            logger.exception("Error calling Database.update_civilization")
        return False

    def _get_civ(self, user_id: str) -> Optional[Dict[str, Any]]:
        civ = self._get_civ_via_bot(user_id)
        if civ:
            return civ
        civ = self._get_civ_via_db(user_id)
        if civ:
            return civ
        return None

    def _persist_civ(self, user_id: str, civ: Dict[str, Any]) -> bool:
        # CivilizationManager has no update_civilization; Database does.
        return self._update_civ_via_db(user_id, civ)

    def _persist_fields(self, user_id: str, fields: Dict[str, Any]) -> bool:
        """Write only the given civ fields (never a whole stale civ dict,
        which clobbers concurrent updates to unrelated fields)."""
        try:
            if self.db and hasattr(self.db, "update_civilization"):
                return bool(self.db.update_civilization(str(user_id), fields))
        except Exception:
            logger.exception("Error persisting civ fields")
        return False

    # gold operations
    # Gold moves go through Database.adjust_resources_transactional when
    # available: the old read-whole-civ -> mutate -> write-whole-civ path
    # both lost concurrent writes (clobbering unrelated fields with a
    # stale copy) and could double-spend under double-invoke.
    def _has_civ_doc(self, user_id: str) -> bool:
        return self._get_civ(user_id) is not None

    def _union_members(self, user_id: str):
        civ = self._get_civ(user_id) or {}
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])]
        return members if len(members) >= 2 else []

    def _civ_manager(self):
        return getattr(self.bot, "civ_manager", None) if self.bot else None

    def get_gold(self, user_id: str) -> int:
        try:
            civ = self._get_civ(user_id)
            if civ:
                resources = civ.get("resources", {})
                return int(resources.get("gold", 0))
        except Exception:
            logger.exception("get_gold via civ failed")
        return int(self.fallback_gold.get(str(user_id), 0))

    def set_gold(self, user_id: str, amount: int) -> bool:
        user_id = str(user_id)
        try:
            # Union gold is shared/mirrored: writing one doc directly
            # desyncs the mirror. Route through the union-aware manager.
            cm = self._civ_manager()
            if cm is not None and self._union_members(user_id):
                delta = int(amount) - self.get_gold(user_id)
                return bool(cm.update_resources(user_id, {"gold": delta}))
            if self.db is not None and hasattr(self.db, "mutate_civilization"):
                def _set(civ):
                    resources = dict(civ.get("resources") or {})
                    resources["gold"] = int(amount)
                    return {"resources": resources}
                ok, before, _ = self.db.mutate_civilization(user_id, _set)
                if ok:
                    return True
                if before is not None:
                    return False
            elif self._has_civ_doc(user_id):
                civ = self._get_civ(user_id)
                resources = dict(civ.get("resources", {}))
                resources["gold"] = int(amount)
                if self._persist_fields(user_id, {"resources": resources}):
                    return True
            self.fallback_gold[user_id] = int(amount)
            self._save_fallback()
            return True
        except Exception:
            logger.exception("set_gold failed")
            return False

    def add_gold(self, user_id: str, amount: int) -> bool:
        user_id = str(user_id)
        try:
            cm = self._civ_manager()
            if cm is not None and self._union_members(user_id):
                return bool(cm.update_resources(
                    user_id, {"gold": int(amount)}))
            if self.db is not None and hasattr(
                    self.db, "adjust_resources_transactional"):
                ok, result = self.db.adjust_resources_transactional(
                    user_id, {"gold": int(amount)},
                    require_nonnegative=False)
                if ok:
                    return True
                if result != "no_civilization":
                    return False
            elif self._has_civ_doc(user_id):
                civ = self._get_civ(user_id)
                resources = dict(civ.get("resources", {}))
                resources["gold"] = int(resources.get("gold", 0)) + int(amount)
                return self._persist_fields(
                    user_id, {"resources": resources})
            curr = int(self.fallback_gold.get(user_id, 0))
            self.fallback_gold[user_id] = curr + int(amount)
            self._save_fallback()
            return True
        except Exception:
            logger.exception("add_gold failed")
            return False

    def try_withdraw_gold(self, user_id: str, amount: int) -> bool:
        user_id = str(user_id)
        try:
            cm = self._civ_manager()
            if cm is not None and self._union_members(user_id):
                return bool(cm.spend_resources(
                    user_id, {"gold": int(amount)}))
            if self.db is not None and hasattr(
                    self.db, "adjust_resources_transactional"):
                ok, result = self.db.adjust_resources_transactional(
                    user_id, {"gold": -int(amount)},
                    require_nonnegative=True)
                if ok:
                    return True
                if result != "no_civilization":
                    return False  # insufficient funds (race-safe check)
            elif self._has_civ_doc(user_id):
                civ = self._get_civ(user_id)
                resources = dict(civ.get("resources", {}))
                curr = int(resources.get("gold", 0))
                if curr < int(amount):
                    return False
                resources["gold"] = curr - int(amount)
                return self._persist_fields(
                    user_id, {"resources": resources})
            curr = int(self.fallback_gold.get(user_id, 0))
            if curr >= int(amount):
                self.fallback_gold[user_id] = curr - int(amount)
                self._save_fallback()
                return True
            return False
        except Exception:
            logger.exception("try_withdraw_gold failed")
            return False

    # inventory/products wrappers (DB-backed)
    def get_inventory(self, user_id: str) -> List[str]:
        try:
            if self.db and hasattr(self.db, "get_inventory"):
                return list(self.db.get_inventory(str(user_id)) or [])
        except Exception:
            logger.debug("db.get_inventory not used")
        return []

    def update_inventory(self, user_id: str, items: List[str]) -> None:
        try:
            if self.db and hasattr(self.db, "update_inventory"):
                return self.db.update_inventory(str(user_id), items)
        except Exception:
            logger.debug("db.update_inventory not used")

    def get_products(self, user_id: str) -> Dict[str, Any]:
        try:
            if self.db and hasattr(self.db, "get_products"):
                return dict(self.db.get_products(str(user_id)) or {})
        except Exception:
            logger.debug("db.get_products not used")
        return {}

    def update_products(self, user_id: str, products: Dict[str, Any]) -> None:
        try:
            if self.db and hasattr(self.db, "update_products"):
                return self.db.update_products(str(user_id), products)
        except Exception:
            logger.debug("db.update_products not used")


def _locked(func):
    """Per-user lock for mutating ExtraEconomy commands: gambling and
    purchases check-then-charge, so a double-invoke could otherwise
    bet the same gold twice or claim a loss that never landed."""
    @functools.wraps(func)
    async def wrapper(self, ctx, *args, **kwargs):
        locks = getattr(getattr(self, "bot", None), "user_locks", None)
        if locks is None:
            return await func(self, ctx, *args, **kwargs)
        async with locks.lock(str(ctx.author.id)):
            return await func(self, ctx, *args, **kwargs)
    return wrapper


class EconomyCog(commands.Cog):
    def __init__(self, bot: commands.Bot, db: Optional[Any] = None, storage_dir: str = "."):
        self.bot = bot
        self.manager = EconomyManager(storage_dir=storage_dir, db=db, bot=bot)
        self.cooldowns: Dict[str, Dict[str, float]] = {}
        self.coding_tasks: Dict[str, tuple] = {}
        self.product_last_pay: Dict[str, Dict[str, float]] = {}
        self._tasks: List[asyncio.Task] = []

    async def cog_load(self):
        # Crypto + product merged into one hourly loop sharing ONE
        # extra_economy stream (was two hourly full streams = 48N
        # reads/day; merged = 24N, same payout timing/amounts).
        # Coding loop is in-memory only (0 reads when idle).
        self._tasks.append(asyncio.create_task(self._extra_income_loop()))
        self._tasks.append(asyncio.create_task(self._coding_loop()))
        logger.info("EconomyCog: background tasks started")

    async def cog_unload(self):
        for t in self._tasks:
            try:
                t.cancel()
            except Exception:
                logger.exception("Failed to cancel task")
        self._tasks.clear()
        logger.info("EconomyCog: background tasks cancelled")

    # cooldown helpers (using config)
    def _get_cd_seconds(self, cmd_name: str) -> int:
        return config.COOLDOWNS.get(cmd_name, 0) * 60  # convert minutes to seconds

    def _get_last(self, cmd_name: str, user_id: str) -> float:
        return self.cooldowns.get(cmd_name, {}).get(user_id, 0.0)

    def _set_last(self, cmd_name: str, user_id: str, ts: Optional[float] = None):
        ts = ts or time.time()
        self.cooldowns.setdefault(cmd_name, {})[user_id] = ts

    def _is_on_cooldown(self, cmd_name: str, user_id: str) -> Optional[int]:
        last = self._get_last(cmd_name, user_id)
        if last == 0.0:
            return None
        cd = self._get_cd_seconds(cmd_name)
        if cd == 0:
            return None
        elapsed = time.time() - last
        if elapsed >= cd:
            return None
        return int(cd - elapsed)

    # civ checks
    def _user_has_civ_via_bot(self, user_id: str) -> bool:
        try:
            if hasattr(self.bot, "civ_manager") and self.bot.civ_manager:
                civ = self.bot.civ_manager.get_civilization(str(user_id))
                return civ is not None
        except Exception:
            logger.exception("Error checking civ via bot.civ_manager")
        return False

    def _user_has_civ_via_db(self, user_id: str) -> bool:
        try:
            if self.manager.db and hasattr(self.manager.db, "get_civilization"):
                civ = self.manager.db.get_civilization(str(user_id))
                return civ is not None
        except Exception:
            logger.exception("Error checking civ via Database.get_civilization")
        return False

    def user_has_civ(self, user_id: str) -> bool:
        if self._user_has_civ_via_bot(user_id):
            return True
        if self._user_has_civ_via_db(user_id):
            return True
        return False

    async def require_civ(self, ctx) -> bool:
        uid = str(ctx.author.id)
        if not self.user_has_civ(uid):
            await ctx.send("❌ You don't have a civilization yet! Start one with `.start <name>` (e.g. `.start Testland`).")
            return False
        return True

    def _bal(self, uid, before=None):
        """Gold balance, optionally as before -> after."""
        now = self.manager.get_gold(uid)
        if before is None:
            return f"🪙 Gold: {now:,}"
        return f"🪙 Gold: {before:,} → {now:,}"

    @staticmethod
    def _closest(value, options):
        close = difflib.get_close_matches(
            str(value).lower(), list(options), n=1, cutoff=0.4)
        return f" Did you mean `{close[0]}`?" if close else ""

    async def _guard_target(self, ctx, target, verb):
        """Self / bot / no-civ / union-partner guards for rob & arrest.
        Returns True if the target may be acted on."""
        uid = str(ctx.author.id)
        if str(target.id) == uid:
            await ctx.send(f"❌ You can't {verb} yourself.")
            return False
        if getattr(target, "bot", False):
            await ctx.send(f"❌ You can't {verb} a bot.")
            return False
        if not self.user_has_civ(str(target.id)):
            await ctx.send(
                f"❌ {target.mention} doesn't have a civilization yet, "
                f"so there's nothing to {verb}.")
            return False
        if str(target.id) in self.manager._union_members(uid):
            await ctx.send(
                f"❌ {target.mention} is your union partner — your gold "
                f"is shared, so you can't {verb} them.")
            return False
        return True

    async def _resolve_civ_target(self, ctx, target, verb):
        from bot import bot_reactions as _br
        db = self.manager.db or getattr(self.bot, 'db', None)
        resolved = await asyncio.to_thread(
            _br.resolve_target_arg, db, target)
        if resolved is None:
            await ctx.send(
                "❌ No civilization by that name — check `.bots` / "
                "`.leaderboard`.")
            return None
        return resolved

    async def _bot_react(self, ctx, target, kind):
        from bot import bot_countries as _bc
        from bot import bot_reactions as _br
        civ = getattr(target, 'civ', None)
        if not civ or not _bc.is_bot(civ):
            return
        db = self.manager.db or getattr(self.bot, 'db', None)
        await asyncio.to_thread(
            _br.record_farm, db, str(target.id),
            str(ctx.author.id), kind)
        warning = await asyncio.to_thread(
            _br.provoke, db, str(target.id), civ,
            str(ctx.author.id), kind)
        if warning:
            await ctx.send(warning)

    def _seize(self, target_id, max_amount):
        """Take up to max_amount, partial if the target has less.
        (Previously a target with 150 gold lost nothing to a 200-gold
        arrest because the fixed withdraw simply failed.)"""
        for _ in range(2):
            balance = self.manager.get_gold(target_id)
            take = min(max_amount, balance)
            if take <= 0:
                return 0
            if self.manager.try_withdraw_gold(target_id, take):
                return take
        return 0

    # background loops (simplified)
    async def _extra_income_loop(self):
        try:
            while True:
                await asyncio.sleep(config.EXTRACONOMY["crypto_miner_interval"])
                db = self.manager.db
                if db is not None and getattr(db, "breaker", None) is not None \
                        and db.breaker.is_open():
                    continue  # quota: skip hour
                inv_map, prod_map = {}, {}
                try:
                    if db is not None and hasattr(db, "get_all_extra_economy"):
                        inv_map, prod_map = await asyncio.to_thread(
                            db.get_all_extra_economy)
                except Exception as e:
                    if db is not None and getattr(db, "breaker", None) is not None:
                        db.breaker.note_error(e, "extra economy loop")
                    inv_map, prod_map = {}, {}
                try:
                    for suid, items in list(inv_map.items()):
                        if not isinstance(items, list):
                            continue
                        miner_count = sum(1 for i in items if i == "crypto_miner")
                        if miner_count > 0:
                            await asyncio.to_thread(self.manager.add_gold, suid, config.EXTRACONOMY["crypto_miner_income"] * miner_count)
                except Exception:
                    logger.exception("crypto miner loop error")
                await self._product_income_tick(prod_map)
        except asyncio.CancelledError:
            return

    # Back-compat alias (old loop name).
    _crypto_miner_loop = _extra_income_loop

    async def _product_income_tick(self, prod_map):
        if True:
            if True:
                now = time.time()
                try:
                    for suid, prods in list(prod_map.items()):
                        if not isinstance(prods, dict):
                            continue
                        if "messenger" in prods:
                            state = prods["messenger"]
                            last = self.product_last_pay.get(suid, {}).get("messenger", 0)
                            if state == "viral":
                                interval = config.EXTRACONOMY["product_messenger_viral_interval"]
                                if now - last >= interval:
                                    payout = random.randint(config.EXTRACONOMY["product_messenger_viral_payout_min"],
                                                            config.EXTRACONOMY["product_messenger_viral_payout_max"])
                                    await asyncio.to_thread(self.manager.add_gold, suid, payout)
                                    self.product_last_pay.setdefault(suid, {})["messenger"] = now
                            else:
                                interval = config.EXTRACONOMY["product_messenger_base_interval"]
                                if now - last >= interval:
                                    await asyncio.to_thread(self.manager.add_gold, suid, config.EXTRACONOMY["product_messenger_base_payout"])
                                    self.product_last_pay.setdefault(suid, {})["messenger"] = now
                except Exception:
                    logger.exception("product income loop error")

    async def _coding_loop(self):
        try:
            while True:
                await asyncio.sleep(30)
                try:
                    await self._coding_tick()
                except Exception:
                    logger.exception("coding loop error")
        except asyncio.CancelledError:
            return

    async def _coding_tick(self):
        if True:
                now = time.time()
                finished = []
                for suid, task in list(self.coding_tasks.items()):
                    proj, finish_ts = task
                    if now >= finish_ts:
                        finished.append((suid, proj))
                for suid, proj in finished:
                    if proj == "website":
                        payout = random.randint(config.EXTRACONOMY["coding_projects"]["website"]["reward_min"],
                                                config.EXTRACONOMY["coding_projects"]["website"]["reward_max"])
                        await asyncio.to_thread(self.manager.add_gold, suid, payout)
                    elif proj == "virus":
                        risk = config.EXTRACONOMY["coding_projects"]["virus"]["risk"]
                        if random.random() < risk:
                            logger.debug(f"Virus coder {suid} got caught.")
                        else:
                            payout = random.randint(config.EXTRACONOMY["coding_projects"]["virus"]["reward_min"],
                                                    config.EXTRACONOMY["coding_projects"]["virus"]["reward_max"])
                            await asyncio.to_thread(self.manager.add_gold, suid, payout)
                    elif proj == "messenger":
                        prods = await asyncio.to_thread(self.manager.get_products, suid)
                        if random.random() < config.EXTRACONOMY["coding_projects"]["messenger"]["viral_chance"]:
                            prods["messenger"] = "viral"
                        else:
                            prods["messenger"] = "flop"
                        await asyncio.to_thread(self.manager.update_products, suid, prods)
                    self.coding_tasks.pop(suid, None)

    # UI helpers
    def build_store_display(self) -> str:
        lines = ["🛒 Current Store Stock:"]
        for name, data in self.manager.shop_items.items():
            extra = " ⛏️ miner pays hourly" if name == "crypto_miner" else ""
            stock = f"{data['stock']} in stock" if data['stock'] > 0 else "OUT OF STOCK"
            lines.append(f"- `{name}` {config.EXTRACONOMY['extrastore_item_names'][name]} ({data['price']:,} gold) — {stock}{extra}")
        lines.append("\nBuy with `.extrastore buy <item>` (e.g. `.extrastore buy ak`). Stock is limited and restocks on bot restart.")
        return "\n".join(lines)

    def build_darkweb_display(self) -> str:
        lines = ["🌑 Dark Web Market (50% scam risk):"]
        for item, price in config.EXTRACONOMY["darkweb_items"].items():
            lines.append(f"- `{item}` ({price:,} gold)")
        lines.append("\nBuy with `.darkweb <item>` (e.g. `.darkweb silencer`). 50% chance you get scammed and lose the gold.")
        return "\n".join(lines)

    # ---------------- Commands ----------------
    @commands.hybrid_command()
    async def extrainventory(self, ctx):
        try:
            uid = str(ctx.author.id)
            if not await self.require_civ(ctx):
                return
            inv = self.manager.get_inventory(uid)
            if inv:
                grouped = ", ".join(
                    f"{item} ×{count}" if count > 1 else item
                    for item, count in Counter(inv).most_common())
                text = f"🎒 Inventory: {grouped}"
            else:
                text = ("🎒 Inventory: empty. Buy gear with "
                        "`.extrastore buy <item>` or risk `.darkweb <item>`.")
            await ctx.send(f"{text}\n{self._bal(uid)}")
        except Exception:
            logger.exception("extrainventory command failed")
            await ctx.send("❌ Failed to fetch inventory. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(action="Store action", item="Item key")
    @app_commands.choices(
        action=[app_commands.Choice(name="buy", value="buy")],
        item=[
            app_commands.Choice(name="ak", value="ak"),
            app_commands.Choice(name="ammo", value="ammo"),
            app_commands.Choice(name="glock17", value="glock17"),
            app_commands.Choice(name="crypto_miner", value="crypto_miner"),
        ]
    )
    @_locked
    async def extrastore(self, ctx, action: Optional[str] = None, item: Optional[str] = None):
        cmd = "extrastore"
        uid = str(ctx.author.id)
        try:
            if action is None:
                await ctx.send(self.build_store_display())
                return
            action = action.lower()
            if action != "buy":
                await ctx.send(f"❌ Unknown action `{action}`. Use `.extrastore` to view stock or `.extrastore buy <item>` (e.g. `.extrastore buy ak`). Nothing was charged.")
                return
            if item is None:
                await ctx.send("🛒 Usage: `.extrastore buy <item>` (e.g. `.extrastore buy ak`). Items: " + ", ".join(self.manager.shop_items) + ".")
                return
            if not await self.require_civ(ctx):
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            key = item.lower()
            prices = {k: v["price"] for k, v in self.manager.shop_items.items()}
            if key not in prices:
                await ctx.send(f"❌ Item `{item}` not found.{self._closest(item, prices)} Valid: " + ", ".join(prices) + ". Nothing was charged.")
                return
            # Stock was displayed but never enforced/decremented, so
            # e.g. crypto miners (200 gold/hr each) were unlimited.
            if self.manager.shop_items[key]["stock"] <= 0:
                await ctx.send(f"❌ {config.EXTRACONOMY['extrastore_item_names'][key]} is out of stock. Nothing was charged.")
                return
            price = prices[key]
            before = self.manager.get_gold(uid)
            if not self.manager.try_withdraw_gold(uid, price):
                await ctx.send(f"❌ Not enough gold: {config.EXTRACONOMY['extrastore_item_names'][key]} costs {price:,} gold, you have {before:,}. Nothing was charged.")
                return
            inv = self.manager.get_inventory(uid) or []
            inv.append(key)
            if self.manager.update_inventory(uid, inv) is False:
                self.manager.add_gold(uid, price)
                await ctx.send("❌ Purchase failed and your gold was refunded. Try again.")
                return
            self.manager.shop_items[key]["stock"] -= 1
            self._set_last(cmd, uid)
            await ctx.send(f"✅ Purchased {config.EXTRACONOMY['extrastore_item_names'][key]} for {price:,} gold ({self.manager.shop_items[key]['stock']} left in stock).\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("extrastore command failed")
            await ctx.send("❌ Purchase failed. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(item="Dark web item key")
    @app_commands.choices(item=[
        app_commands.Choice(name="forged_documents", value="forged_documents"),
        app_commands.Choice(name="stolen_data", value="stolen_data"),
        app_commands.Choice(name="silencer", value="silencer"),
        app_commands.Choice(name="explosives", value="explosives"),
        app_commands.Choice(name="crypto_miner", value="crypto_miner"),
    ])
    @_locked
    async def darkweb(self, ctx, item: Optional[str] = None):
        cmd = "darkweb"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if item is None:
                await ctx.send(self.build_darkweb_display())
                return
            item = item.lower()
            prices = config.EXTRACONOMY["darkweb_items"]
            if item not in prices:
                await ctx.send(f"❌ Item `{item}` not available.{self._closest(item, prices)} Valid: " + ", ".join(prices) + ". Nothing was charged.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            price = prices[item]
            before = self.manager.get_gold(uid)
            if not self.manager.try_withdraw_gold(uid, price):
                await ctx.send(f"❌ Not enough gold: `{item}` costs {price:,} gold, you have {before:,}. Nothing was charged.")
                return
            if random.random() < config.EXTRACONOMY["darkweb_scam_chance"]:
                inv = self.manager.get_inventory(uid) or []
                inv.append(item)
                if self.manager.update_inventory(uid, inv) is False:
                    self.manager.add_gold(uid, price)
                    await ctx.send("❌ Purchase failed and your gold was refunded. Try again.")
                    return
                self._set_last(cmd, uid)
                await ctx.send(f"✅ Dark web purchase succeeded: acquired {item} for {price:,} gold.\n{self._bal(uid, before)}")
            else:
                self._set_last(cmd, uid)
                await ctx.send(f"💀 Scammed! Lost {price:,} gold and got nothing.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("darkweb command error")
            await ctx.send("❌ Darkweb purchase failed. No cooldown applied.")

    @commands.hybrid_command()
    @_locked
    async def slots(self, ctx, amount: Optional[int] = None):
        cmd = "slots"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if amount is None:
                await ctx.send("🎰 **Slots** — triple 7s pay 10x, any other triple pays 2x (profit; stake is only taken on a loss).\nUsage: `.slots <amount>` (e.g. `.slots 100`) · Max bet: your gold balance.")
                return
            if amount <= 0:
                await ctx.send(f"❌ Bet must be positive (you tried {amount:,}). Nothing was charged.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            if amount > before:
                await ctx.send(f"❌ Bet exceeds your balance: you have {before:,} gold, max bet is {before:,}. Nothing was charged.")
                return
            symbols = ["🍒", "🍋", "🔔", "💎", "7️⃣"]
            result = [random.choice(symbols) for _ in range(3)]
            if result == ["7️⃣", "7️⃣", "7️⃣"]:
                win = amount * config.EXTRACONOMY["slots_jackpot_multiplier"]
                self.manager.add_gold(uid, win)
                self._set_last(cmd, uid)
                await ctx.send(f"{' '.join(result)}\n🎉 JACKPOT! You won {win:,} gold!\n{self._bal(uid, before)}")
            elif result.count(result[0]) == 3:
                win = amount * config.EXTRACONOMY["slots_triple_multiplier"]
                self.manager.add_gold(uid, win)
                self._set_last(cmd, uid)
                await ctx.send(f"{' '.join(result)}\nNice triple! You won {win:,} gold!\n{self._bal(uid, before)}")
            else:
                if not self.manager.try_withdraw_gold(uid, amount):
                    await ctx.send(f"{' '.join(result)}\nNo win — but the {amount:,} gold stake could not be taken (balance changed), so nothing was charged.")
                    return
                self._set_last(cmd, uid)
                await ctx.send(f"{' '.join(result)}\nNo win. You lost {amount:,} gold.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("slots command error")
            await ctx.send("❌ Slots failed. No cooldown applied.")

    @commands.hybrid_command()
    @_locked
    async def blackjack(self, ctx, amount: Optional[int] = None):
        cmd = "blackjack"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if amount is None:
                await ctx.send("🃏 **Blackjack** — single draw vs the dealer (no hit/stand); win pays 1x profit, stake only taken on a loss.\nUsage: `.blackjack <amount>` (e.g. `.blackjack 100`) · Max bet: your gold balance.")
                return
            if amount <= 0:
                await ctx.send(f"❌ Bet must be positive (you tried {amount:,}). Nothing was charged.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            if amount > before:
                await ctx.send(f"❌ Bet exceeds your balance: you have {before:,} gold, max bet is {before:,}. Nothing was charged.")
                return
            player = [random.randint(2, 11), random.randint(2, 11)]
            dealer = [random.randint(2, 11), random.randint(2, 11)]
            p, d = sum(player), sum(dealer)
            if p > d:
                self.manager.add_gold(uid, amount)
                self._set_last(cmd, uid)
                await ctx.send(f"🃏 You win! {player} ({p}) vs {dealer} ({d}) — +{amount:,} gold.\n{self._bal(uid, before)}")
            elif p < d:
                if not self.manager.try_withdraw_gold(uid, amount):
                    await ctx.send(f"🃏 Dealer wins {player} ({p}) vs {dealer} ({d}) — but the stake could not be taken (balance changed), so nothing was charged.")
                    return
                self._set_last(cmd, uid)
                await ctx.send(f"🃏 Dealer wins. {player} ({p}) vs {dealer} ({d}) — you lost {amount:,} gold.\n{self._bal(uid, before)}")
            else:
                # Resolved hand: cooldown applies, else ties are free re-rolls.
                self._set_last(cmd, uid)
                await ctx.send(f"🃏 Tie! {player} ({p}) vs {dealer} ({d}) — no gold changed.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("blackjack command failed")
            await ctx.send("❌ Blackjack failed. No cooldown applied.")

    @commands.hybrid_command()
    @_locked
    async def extracards(self, ctx, amount: Optional[int] = None):
        cmd = "extracards"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if amount is None:
                await ctx.send("🂡 **Extra Cards** — higher card wins 1x profit, stake only taken on a loss.\nUsage: `.extracards <amount>` (e.g. `.extracards 100`) · Max bet: your gold balance.")
                return
            if amount <= 0:
                await ctx.send(f"❌ Bet must be positive (you tried {amount:,}). Nothing was charged.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            if amount > before:
                await ctx.send(f"❌ Bet exceeds your balance: you have {before:,} gold, max bet is {before:,}. Nothing was charged.")
                return
            you = random.randint(2, 14)
            botc = random.randint(2, 14)
            rank = {11: "J", 12: "Q", 13: "K", 14: "A"}
            y_label = rank.get(you, str(you))
            b_label = rank.get(botc, str(botc))
            if you > botc:
                self.manager.add_gold(uid, amount)
                self._set_last(cmd, uid)
                await ctx.send(f"🂡 You drew {y_label}, bot drew {b_label}. You win +{amount:,} gold!\n{self._bal(uid, before)}")
            elif you < botc:
                if not self.manager.try_withdraw_gold(uid, amount):
                    await ctx.send(f"🂱 You drew {y_label}, bot drew {b_label} — but the stake could not be taken (balance changed), so nothing was charged.")
                    return
                self._set_last(cmd, uid)
                await ctx.send(f"🂱 You drew {y_label}, bot drew {b_label}. You lost {amount:,} gold.\n{self._bal(uid, before)}")
            else:
                self._set_last(cmd, uid)
                await ctx.send(f"🂠 Both drew {y_label}. Tie — no gold changed.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("extracards command failed")
            await ctx.send("❌ Cards failed. No cooldown applied.")

    @commands.hybrid_command()
    @_locked
    async def extragamble(self, ctx, amount: Optional[int] = None):
        cmd = "extragamble"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if amount is None:
                await ctx.send("🎲 **Extra Gamble** — 45% lose stake, 10% jackpot (2x profit), 45% win (1x profit).\nUsage: `.extragamble <amount>` (e.g. `.extragamble 100`) · Max bet: your gold balance.")
                return
            if amount <= 0:
                await ctx.send(f"❌ Bet must be positive (you tried {amount:,}). Nothing was charged.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            if amount > before:
                await ctx.send(f"❌ Bet exceeds your balance: you have {before:,} gold, max bet is {before:,}. Nothing was charged.")
                return
            r = random.random()
            if r < config.EXTRACONOMY["extragamble_win_chance"]:
                # loss
                if not self.manager.try_withdraw_gold(uid, amount):
                    await ctx.send("💸 You lost — but the stake could not be taken (balance changed), so nothing was charged.")
                    return
                self._set_last(cmd, uid)
                await ctx.send(f"💸 You lost {amount:,} gold.\n{self._bal(uid, before)}")
            elif r < config.EXTRACONOMY["extragamble_win_chance"] + config.EXTRACONOMY["extragamble_jackpot_chance"]:
                # jackpot (2x)
                self.manager.add_gold(uid, amount * 2)
                self._set_last(cmd, uid)
                await ctx.send(f"🎊 JACKPOT! You won {amount * 2:,} gold (2x profit).\n{self._bal(uid, before)}")
            else:
                # win (1x)
                self.manager.add_gold(uid, amount)
                self._set_last(cmd, uid)
                await ctx.send(f"🎉 You won {amount:,} gold (1x profit).\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("extragamble failed")
            await ctx.send("❌ Gambling failed. No cooldown applied.")

    @commands.hybrid_command(name='jobs')
    async def jobs(self, ctx):
        try:
            roles = config.EXTRACONOMY["job_application_roles"]
            salary_map = config.EXTRACONOMY["extrawork_salary_multipliers"]
            text = ["📋 **Jobs** — apply with `.job <category>` (random role, may be rejected), earn with `.extrawork`:"]
            for cat, rs in roles.items():
                paid = ", ".join(
                    f"{r} ({salary_map[r]:,} gold)" if r in salary_map else r
                    for r in rs if r != "Rejected")
                text.append(f"- **{cat}**: {paid}")
            uid = str(ctx.author.id)
            if self.user_has_civ(uid):
                civ = self.manager._get_civ(uid) or {}
                current = civ.get("job", "Unemployed")
                text.append(f"\nYour job: **{current}**" + (
                    f" ({salary_map[current]:,} gold per `.extrawork`)"
                    if current in salary_map else
                    " — apply with `.job <category>`"))
            await ctx.send("\n".join(text))
        except Exception:
            logger.exception("jobs failed")
            await ctx.send("❌ Failed to fetch jobs. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(job_type="Job category")
    @app_commands.choices(job_type=[
        app_commands.Choice(name="bank", value="bank"),
        app_commands.Choice(name="police", value="police"),
        app_commands.Choice(name="security", value="security"),
        app_commands.Choice(name="government", value="government"),
        app_commands.Choice(name="military", value="military"),
    ])
    @_locked
    async def job(self, ctx, job_type: Optional[str] = None):
        cmd = "job"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if job_type is None:
                await ctx.send("📋 Usage: `.job <category>` (e.g. `.job police`). Categories: " + ", ".join(config.EXTRACONOMY["job_application_roles"]) + ". Outcome is random — you may be rejected. See `.jobs`.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            jt = job_type.lower()
            mapping = config.EXTRACONOMY["job_application_roles"]
            if jt not in mapping:
                await ctx.send(f"❌ Invalid job category `{job_type}`.{self._closest(job_type, mapping)} Valid: " + ", ".join(mapping) + ". Nothing changed.")
                return
            civ = self.manager._get_civ(uid) or {}
            old_job = civ.get("job", "Unemployed")
            outcome = random.choice(mapping[jt])
            if not self.manager._persist_fields(uid, {"job": outcome}):
                await ctx.send("❌ Application failed to save — your job is unchanged. Try again.")
                return
            self._set_last(cmd, uid)
            salary_map = config.EXTRACONOMY["extrawork_salary_multipliers"]
            if outcome == "Rejected":
                await ctx.send(f"😢 Application for {jt.title()} was rejected.\n💼 Job: {old_job} → Rejected (apply again with `.job <category>`; `.extrawork` needs an accepted job)")
            else:
                await ctx.send(f"🎉 You are now a {outcome} in {jt.title()}!\n💼 Job: {old_job} → {outcome} ({salary_map.get(outcome, config.EXTRACONOMY['extrawork_base_salary']):,} gold per `.extrawork`)")
        except Exception:
            logger.exception("job failed")
            await ctx.send("❌ Job application failed. No cooldown applied.")

    @commands.hybrid_command()
    @_locked
    async def extrawork(self, ctx):
        cmd = "extrawork"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            civ = self.manager._get_civ(uid)
            job_name = "Unemployed"
            if civ is not None:
                job_name = civ.get("job", job_name)
            salary_map = config.EXTRACONOMY["extrawork_salary_multipliers"]
            if job_name not in salary_map:
                await ctx.send(f"❌ You need an accepted job to work (current: {job_name}). Apply with `.job <category>` — see `.jobs`. Nothing changed.")
                return
            salary = salary_map[job_name]
            before = self.manager.get_gold(uid)
            if not self.manager.add_gold(uid, salary):
                await ctx.send("❌ Work failed to pay out. Try again — no cooldown applied.")
                return
            self._set_last(cmd, uid)
            await ctx.send(f"💼 You earned {salary:,} gold as a {job_name}.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("extrawork failed")
            await ctx.send("❌ Work failed. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(target="Target user")
    @_locked
    async def arrest(self, ctx, *, target: str = None):
        cmd = "arrest"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if target is None:
                await ctx.send("🚓 **Arrest** — police only; seize up to 200 gold from a player.\nUsage: `.arrest @user` (e.g. `.arrest @rival`)")
                return
            target = await self._resolve_civ_target(
                ctx, target, "arrest")
            if target is None:
                return
            if not await self._guard_target(ctx, target, "arrest"):
                return
            target_id = str(target.id)
            civ = self.manager._get_civ(uid)
            job = civ.get("job", "") if civ else ""
            if job.lower() not in ["recruit", "officer", "captain", "police"]:
                await ctx.send(f"🚫 Only police (Recruit/Officer/Captain) can arrest — your job is {job or 'Unemployed'}. Apply with `.job police`. Nothing changed.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            target_before = self.manager.get_gold(target_id)
            if random.random() < config.EXTRACONOMY["arrest_success_chance"]:
                from bot import bot_reactions as _br
                _factor = _br.farm_factor(
                    getattr(target, 'civ', None), uid, "arrest")
                seized = self._seize(
                    target_id, max(1, int(
                        config.EXTRACONOMY["arrest_seize_amount"]
                        * _factor)))
                self._set_last(cmd, uid)
                if seized > 0:
                    if not self.manager.add_gold(uid, seized):
                        self.manager.add_gold(target_id, seized)
                        await ctx.send("❌ Arrest payout failed and the seized gold was returned. Try again.")
                        return
                    await ctx.send(f"🚓 Arrested {target.mention} and seized {seized:,} gold!\n{self._bal(uid, before)}\n{target.mention} 🪙 Gold: {target_before:,} → {self.manager.get_gold(target_id):,}")
                else:
                    await ctx.send(f"🚓 Arrested {target.mention} but they had no gold to seize.\n{self._bal(uid, before)}")
            else:
                # Resolved attempt: cooldown applies (no free re-rolls).
                self._set_last(cmd, uid)
                await ctx.send(f"❌ Arrest failed — {target.mention} got away. No gold changed.")
            await self._bot_react(ctx, target, "arrest")
        except Exception:
            logger.exception("arrest failed")
            await ctx.send("❌ Arrest failed due to an error. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(target="Target user")
    @_locked
    async def rob(self, ctx, *, target: str = None):
        cmd = "rob"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if target is None:
                await ctx.send("💸 **Rob** — steal 100-300 gold from a player (50% success; legit job holders can't rob).\nUsage: `.rob @user` (e.g. `.rob @rival`)")
                return
            target = await self._resolve_civ_target(
                ctx, target, "rob")
            if target is None:
                return
            if not await self._guard_target(ctx, target, "rob"):
                return
            target_id = str(target.id)
            civ = self.manager._get_civ(uid)
            job = civ.get("job", "") if civ else ""
            if job.lower() in ["teller", "manager", "executive", "recruit", "officer", "captain",
                               "guard", "supervisor", "chief", "clerk", "minister", "president",
                               "prime minister", "private", "sergeant", "commander"]:
                await ctx.send(f"🚫 Only criminals can rob others — you hold a legit job ({job}). Nothing changed.")
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            before = self.manager.get_gold(uid)
            target_before = self.manager.get_gold(target_id)
            if random.random() < config.EXTRACONOMY["rob_success_chance"]:
                wanted = random.randint(config.EXTRACONOMY["rob_stolen_min"], config.EXTRACONOMY["rob_stolen_max"])
                from bot import bot_reactions as _br
                wanted = max(1, int(wanted * _br.farm_factor(
                    getattr(target, 'civ', None), uid, "rob")))
                stolen = self._seize(target_id, wanted)
                self._set_last(cmd, uid)
                if stolen > 0:
                    if not self.manager.add_gold(uid, stolen):
                        self.manager.add_gold(target_id, stolen)
                        await ctx.send("❌ Robbery payout failed and the gold was returned. Try again.")
                        return
                    await ctx.send(f"💸 Robbed {target.mention} for {stolen:,} gold!\n{self._bal(uid, before)}\n{target.mention} 🪙 Gold: {target_before:,} → {self.manager.get_gold(target_id):,}")
                else:
                    await ctx.send(f"💸 {target.mention} has no gold to steal.\n{self._bal(uid, before)}")
            else:
                # Resolved attempt: cooldown applies (no free re-rolls
                # until the 50% roll succeeds).
                self._set_last(cmd, uid)
                await ctx.send(f"❌ Robbery failed — {target.mention} fought you off. No gold changed.")
            await self._bot_react(ctx, target, "rob")
        except Exception:
            logger.exception("rob failed")
            await ctx.send("❌ Rob failed due to an error. No cooldown applied.")

    @commands.hybrid_command()
    @app_commands.describe(project="Coding project")
    @app_commands.choices(project=[
        app_commands.Choice(name="virus", value="virus"),
        app_commands.Choice(name="website", value="website"),
        app_commands.Choice(name="messenger", value="messenger"),
    ])
    @_locked
    async def code(self, ctx, project: Optional[str] = None):
        cmd = "code"
        uid = str(ctx.author.id)
        try:
            if not await self.require_civ(ctx):
                return
            if project is None:
                projects = config.EXTRACONOMY["coding_projects"]
                lines = ["💻 Coding Projects:"]
                for name, data in projects.items():
                    if name == "messenger":
                        lines.append(f"`.code {name}` — {data['cost']:,} gold, finishes in ~{data['duration_seconds']//60} min, creates a product")
                    else:
                        lines.append(f"`.code {name}` — {data['cost']:,} gold, finishes in ~{data['duration_seconds']//60} min, rewards gold")
                await ctx.send("\n".join(lines))
                return
            rem = self._is_on_cooldown(cmd, uid)
            if rem:
                await ctx.send(f"⏳ `.{cmd}` is on cooldown — try again in {rem // 60}m {rem % 60}s. (Nothing was charged.)")
                return
            p = project.lower()
            projects = config.EXTRACONOMY["coding_projects"]
            if p not in projects:
                await ctx.send(f"❌ Unknown project `{project}`.{self._closest(project, projects)} Valid: " + ", ".join(projects) + " (details: `.code`). Nothing was charged.")
                return
            # One project at a time: starting another used to charge
            # again and silently overwrite (lose) the first project.
            existing = self.coding_tasks.get(str(uid))
            if existing and existing[1] > time.time():
                remaining = int(existing[1] - time.time())
                await ctx.send(f"❌ You're already coding **{existing[0]}** (~{remaining // 60}m {remaining % 60}s left). Wait for it to finish — nothing was charged.")
                return
            data = projects[p]
            cost = data["cost"]
            duration = data["duration_seconds"]
            before = self.manager.get_gold(uid)
            if not self.manager.try_withdraw_gold(uid, cost):
                await ctx.send(f"❌ Not enough gold: `{p}` costs {cost:,} gold, you have {before:,}. Nothing was charged.")
                return
            self.coding_tasks[str(uid)] = (p, time.time() + duration)
            self._set_last(cmd, uid)
            await ctx.send(f"🛠️ Started coding {p} for {cost:,} gold. It will finish in approx {duration//60} minutes.\n{self._bal(uid, before)}")
        except Exception:
            logger.exception("code failed")
            await ctx.send("❌ Code command failed. No cooldown applied.")


async def setup(bot: commands.Bot, db: Optional[Any] = None, storage_dir: str = "."):
    cog = EconomyCog(bot, db=db, storage_dir=storage_dir)
    await bot.add_cog(cog)
    logger.info("EconomyCog registered (ExtraEconomy).")


__all__ = ["EconomyManager", "EconomyCog", "setup"]
