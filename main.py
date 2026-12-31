import asyncio
import contextlib
import difflib
import logging
import os
import threading
import time

import discord
from discord import app_commands
from dotenv import load_dotenv
from discord.ext import commands

from web.dashboard import (BOT_STATE, app as flask_app,
                           clear_bot_snapshot, note_username,
                           publish_bot_snapshot,
                           register_bot_runtime)
from bot.database import Database
from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager
from bot.commands.basic import BasicCommands
from bot.commands.economy import EconomyCommands
from bot.commands.ExtraEconomy import setup as setup_extra_economy
from bot.commands.military import MilitaryCommands
from bot.commands.diplomacy import DiplomacyCommands
from bot.commands.store import StoreCommands
from bot.commands.hyperitems import HyperItemCommands
from bot.commands.admin import AdminCommands
from bot.commands.industrial import IndustrialCog
from bot.commands.territory import TerritoryCog
from bot.commands.map_cog import MapCog
from bot.commands.countryballs import CountryballCog
from bot.commands.unions import UnionCommands
from bot.commands.quests import QuestsCog
from bot.commands.achievements import AchievementsCog
from bot.commands.wonders import WondersCog
from bot.commands.espionage import EspionageCog
from bot.commands.events_cog import EventsCog
from bot.commands.seasons import SeasonsCog
from bot.commands.tutorial import TutorialCog, DailyCog
from bot.commands.living_economy import LivingEconomyCog
from bot.commands.loans import LoansCog
from bot.commands.bank import BankCog
from bot.commands.advisor_agent import AdvisorAgentCog
from bot.commands.loop_round1 import LoopRound1Cog
from bot.commands.loop_round2 import LoopRound2Cog
from bot.commands.loop_round3 import LoopRound3Cog
from bot.commands.dropship import DropshipCog
from bot.commands.ai_agents_cog import AIAgentsCog
from bot.commands.roadmap_round import RoadmapRoundCog
from bot.commands.war_depth import WarDepthCog
from bot.commands.tech import TechCog
from bot.commands.prestige import PrestigeCog
from bot.commands.engine import EngineCog
from bot.commands.bots import BotsCog
from bot.commands.war_goals import WarGoalsCog
from bot.commands.round4 import Round4Cog
from bot.commands.round5 import Round5Cog
from bot.commands.round6 import Round6Cog
from bot.engine import EngineRouter
from bot.events import EventManager
from bot.identity import UsernameRefresher, author_names
from bot.welcome import send_guild_welcome
from bot.utils import (conversational_non_command,
                       describe_app_command_error,
                       describe_command_error)
from bot.slash_commands import (MAX_SLASH_COMMANDS, describe_sync_error,
                                organize_app_commands,
                                prune_app_commands,
                                sync_app_commands)
from bot import config

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('warbot.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)
_PROCESS_STARTED = time.monotonic()


def _elapsed(started):
    return time.monotonic() - started


def get_db_path() -> str:
    return os.getenv("DATABASE_PATH", "warbot.db")


class WarBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.members = True
        intents.guilds = True

        super().__init__(
            command_prefix=commands.when_mentioned_or('.'),
            intents=intents,
            case_insensitive=True
        )

        self.db = Database(db_path=get_db_path())
        # Async facades: Firestore client is blocking, so async code must
        # go through these (worker threads) instead of bot.db directly.
        self.adb = AsyncDatabase(self.db)
        self.civ_manager = CivilizationManager(self.db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()
        self.event_manager = EventManager(self.db)
        self.events_task = None
        self.happiness_task = None
        self._last_victory_check = {}
        import time as _time
        self._started_at = _time.time()
        self._last_cmd_perf = None  # {name, ms, trips} for .dbping
        self._startup_ready_logged = False
        # Backfills discord_username on civ docs (throttled 1/day/user,
        # quota-breaker aware) so the dashboard can show @username.
        self.username_refresher = UsernameRefresher(self.db)
        # Per-server Rust/Python engine toggle (/rust, /py; admins).
        self.engine_router = EngineRouter(self)

        @self.before_invoke
        async def _perf_before(ctx):
            import time as _time
            ctx._perf_started = _time.monotonic()
            client = getattr(self.db, "client", None)
            ctx._perf_trips = (client.stats().get("trips", 0)
                               if client is not None
                               and hasattr(client, "stats") else 0)

    async def add_cog(self, cog, **kwargs):
        # Organize after EVERY cog: hybrid commands register
        # top-level first, and there are now >100 hybrids total —
        # loading all cogs before grouping would trip discord.py's
        # 100-global-slash-command limit (CommandLimitReached)
        # even though the grouped tree is only 7 top-level.
        await super().add_cog(cog, **kwargs)
        organize_app_commands(self.tree)

    async def _auto_sync_commands(self):
        # Budget guard runs even when auto-sync is off, so the tree
        # an admin later syncs with .sync is already within Discord's
        # 100 global slash-command limit (cap 95). Prefix commands
        # are never pruned.
        _groups, _moved = organize_app_commands(self.tree)
        _kept, _pruned = prune_app_commands(self.tree)
        _subcommands = sum(
            len(getattr(cmd, "commands", ()) or ())
            for cmd in self.tree.get_commands())
        logger.info(
            "Slash commands: %d top-level group commands, %d "
            "subcommands (safe cap %d, Discord limit 100)%s",
            len(_kept), _subcommands, MAX_SLASH_COMMANDS,
            f"; pruned slash-only: {', '.join(_pruned)}"
            if _pruned else "")
        do_sync = os.getenv("AUTO_SYNC_COMMANDS", "false").lower() in {"1", "true", "yes", "on"}
        if not do_sync:
            logger.warning(
                "AUTO_SYNC_COMMANDS disabled; slash commands (e.g. "
                "/ping, /tactics) will NOT appear/update until an "
                "admin runs .sync or AUTO_SYNC_COMMANDS=true is set. "
                "Prefix commands (.ping, .tactics) work regardless.")
            return

        test_guild_id = os.getenv("TEST_GUILD_ID")
        if test_guild_id:
            try:
                guild_obj = discord.Object(id=int(test_guild_id))
                self.tree.copy_global_to(guild=guild_obj)
                synced_guild = await sync_app_commands(self.tree, guild=guild_obj)
                logger.info(f"Auto-synced {len(synced_guild)} commands to test guild {test_guild_id}")
            except Exception as e:
                logger.error("Failed guild auto-sync for "
                             "TEST_GUILD_ID=%s: %s", test_guild_id,
                             describe_sync_error(e), exc_info=True)

        try:
            synced_global = await sync_app_commands(self.tree)
            logger.info(f"Auto-synced {len(synced_global)} global app commands")
        except Exception as e:
            logger.error("Failed global auto-sync: %s",
                         describe_sync_error(e), exc_info=True)

    # =================================================================
    # HAPPINESS EFFECTS LOOP
    # =================================================================
    async def _happiness_effects_loop(self):
        """Every 5 minutes, apply negative/positive happiness consequences to every civ.

        Without this, negative happiness does nothing over time. This is what
        turns '.tax' into an actual risk.
        """
        await self.wait_until_ready()
        logger.info("Happiness effects loop started")
        while not self.is_closed():
            try:
                await asyncio.sleep(300)  # 5 minutes (tick unchanged)
                if self.db.breaker.is_open():
                    continue  # quota: skip tick, no queries at all
                # Stale snapshot up to 15 min: bulk query at most
                # 96x/day instead of 288x, and pass the bulk civ dict
                # for non-union civs so apply_happiness_effects does
                # not re-read every civ doc (was 288x2N reads/day).
                # Union civs must re-read (merged aggregate). Effect
                # probabilities per 5-min tick are unchanged; inputs
                # may be up to 15 min old.
                civs = await self.adb.get_all_civilizations(max_stale_age=900)
                # Living economy / roadmap ticks (bounded, lazy-due
                # checks inside; failures never kill the loop).
                try:
                    from bot import living_economy as _le
                    from bot import living_world as _lw
                    from bot import timelapse as _tl
                    await asyncio.to_thread(_tl.take_snapshot_if_due, self.db)
                    _ev = await asyncio.to_thread(_lw.maybe_world_event, self.db)
                    if _ev and _ev.get("announcement"):
                        logger.info("World event: %s", _ev["announcement"])
                    await asyncio.to_thread(_le.bot_market_tick, self.db)
                except Exception:
                    logger.exception("living economy tick error")
                for civ in civs:
                    if civ.get("is_bot"):
                        continue  # bots: no happiness/civil wars
                    uid = civ.get('user_id')
                    if not uid:
                        continue
                    members = ((civ.get('union') or {}).get('members')) or []
                    try:
                        if len(members) >= 2:
                            await self.aciv.apply_happiness_effects(uid)
                        else:
                            await self.aciv.apply_happiness_effects(uid, civ=civ)
                    except Exception as e:
                        if self.db.breaker.note_error(e, "happiness loop"):
                            break
                        logger.error(f"Happiness effect error for {uid}: {e}")
            except asyncio.CancelledError:
                logger.info("Happiness effects loop cancelled")
                break
            except Exception as e:
                logger.error(f"Happiness loop error: {e}", exc_info=True)
                # Don't die — wait a bit and continue
                await asyncio.sleep(60)

    # =================================================================
    # SETUP HOOK
    # =================================================================
    async def setup_hook(self):
        _setup_started = time.monotonic()
        # Geo data is committed to the repo (province_areas.json +
        # data/map_polygons.json). It is generated offline/locally with
        # tools/generate_geojson.py — never on this host, never at startup.
        for geo_file in ("province_areas.json", os.path.join("data", "map_polygons.json")):
            if not os.path.exists(geo_file):
                logger.warning(
                    "%s missing — map/area data will be degraded. "
                    "Regenerate locally with tools/generate_geojson.py and commit it.",
                    geo_file,
                )

        # --- Load all cogs (one failing cog must not kill
        # every later cog + auto-sync) ---
        _cog_classes = [BasicCommands, MilitaryCommands, DiplomacyCommands, StoreCommands, HyperItemCommands, AdminCommands, IndustrialCog, TerritoryCog, MapCog, CountryballCog, UnionCommands, QuestsCog, AchievementsCog, WondersCog, EspionageCog, EventsCog, SeasonsCog, TutorialCog, DailyCog, LivingEconomyCog, RoadmapRoundCog, WarDepthCog, TechCog, PrestigeCog, EngineCog, BotsCog, WarGoalsCog, Round4Cog, Round5Cog, Round6Cog, LoansCog, BankCog, AdvisorAgentCog, LoopRound1Cog, LoopRound2Cog, LoopRound3Cog, DropshipCog, AIAgentsCog]
        _failed_cogs = []
        for _cls in _cog_classes:
            try:
                await self.add_cog(_cls(self))
            except Exception as e:
                _failed_cogs.append(_cls.__name__)
                logger.error("Failed to load %s cog: %s",
                             _cls.__name__, e, exc_info=True)
            if _cls.__name__ == "BasicCommands":
                try:
                    await self.add_cog(EconomyCommands(self))
                    logger.info("Legacy EconomyCommands cog loaded successfully")
                except Exception as e:
                    _failed_cogs.append("EconomyCommands")
                    logger.error(f"Failed to load legacy EconomyCommands cog: {e}", exc_info=True)
                try:
                    await setup_extra_economy(self, db=self.db, storage_dir="./data")
                    logger.info("ExtraEconomy cog loaded successfully")
                except Exception as e:
                    _failed_cogs.append("ExtraEconomy")
                    logger.error(f"Failed to load ExtraEconomy cog: {e}", exc_info=True)
        if _failed_cogs:
            logger.error("Cogs FAILED to load: %s",
                         ", ".join(_failed_cogs))
        register_bot_runtime(self, asyncio.get_running_loop())
        try:
            _prefix = [c for c in self.commands]
            _aliases = sum(len(c.aliases) for c in _prefix)
            logger.info(
                "Startup: cogs loaded in %.1fs — cogs=%d "
                "prefix_commands=%d aliases=%d slash_groups=%d",
                _elapsed(_setup_started), len(self.cogs),
                len(_prefix), _aliases,
                len(self.tree.get_commands()))
            if not os.getenv("ADMIN_ALLOWED_IDS"):
                logger.warning(
                    "ADMIN_ALLOWED_IDS is NOT set — admin commands "
                    "fall back to the hardcoded admin ID list in "
                    "bot/commands/admin.py. Set ADMIN_ALLOWED_IDS in the "
                    "environment to your Discord user ID(s) "
                    "(comma-separated) to control who is admin.")
            await self._auto_sync_commands()
        except Exception as e:
            logger.error(f"Error loading cogs: {e}", exc_info=True)

        # --- DB diagnostic: proves which backend/host this deploy is
        # actually using and what one round trip costs from here.
        # A minute-per-command on a strong host is latency x trips;
        # this line (and .dbping) shows the latency half.
        _db_started = time.monotonic()
        try:
            info = await asyncio.to_thread(self.db.db_ping)
            logger.info(
                "DB startup: backend=%s host=%s first_trip=%sms "
                "ok=%s (%.1fs)",
                info.get("backend"), info.get("host"),
                info.get("ping_ms"), info.get("ok"),
                _elapsed(_db_started))
            if info.get("backend") == "firestore":
                logger.warning(
                    "DATABASE_BACKEND is not set to turso — this "
                    "deploy is on Firestore. If you meant Turso, set "
                    "DATABASE_BACKEND=turso + TURSO_DATABASE_URL + "
                    "TURSO_AUTH_TOKEN in the host env and restart.")
        except Exception:
            logger.exception("DB startup ping failed")

        # --- One-time migrations (idempotent): old listings market
        # + auctions removed -> escrow returned; .invest removed ->
        # principal refunded. Safe to run every boot.
        try:
            def _migrate():
                from bot import bot_countries as _bc
                _bc.normalize_bot_names(self.db)
                from bot import investments as _inv
                from bot import living_economy as _le
                from bot import auction as _auc
                _le.refund_active_listings(self.db)
                for _a in _auc.list_active(self.db, settle=False):
                    _auc.cancel_auction(self.db, _a.get("seller_id"), _a.get("id"))
                _inv.refund_all(self.db, self.civ_manager)
            await asyncio.to_thread(_migrate)
        except Exception:
            logger.exception("market/invest migration error")

        # --- Start background tasks ---
        if self.events_task is None or self.events_task.done():
            self.events_task = asyncio.create_task(self.event_manager.start_random_events(self))

        if self.happiness_task is None or self.happiness_task.done():
            self.happiness_task = asyncio.create_task(self._happiness_effects_loop())

    async def on_ready(self):
        BOT_STATE["connected"] = True
        # Website attacking commands run on this loop through the
        # real cogs (shared locks/cooldowns with Discord).
        register_bot_runtime(self, asyncio.get_running_loop())
        self._publish_dashboard_snapshot()
        if not self._startup_ready_logged:
            self._startup_ready_logged = True
            logger.info(
                "WarBot is online as %s (startup total %.1fs)",
                self.user, _elapsed(_PROCESS_STARTED))
        else:
            logger.info('WarBot reconnected as %s', self.user)

    # ---- Dashboard live snapshot (guilds + usernames, zero DB) ----
    def _guild_snapshot(self):
        guilds = []
        for guild in self.guilds:
            icon = getattr(guild, "icon", None)
            guilds.append({
                "name": guild.name,
                "member_count": guild.member_count,
                "icon_url": str(icon.url) if icon else None,
            })
        guilds.sort(key=lambda g: (-(g["member_count"] or 0),
                                   g["name"].casefold()))
        return guilds

    def _publish_dashboard_snapshot(self):
        """Publish guild list + username map from the gateway cache
        (members intent is on, so guild.members is populated). Covers
        existing civ owners on the website before they next run a
        command; stored discord_username fills in durably over time."""
        try:
            usernames = {}
            for guild in self.guilds:
                for member in guild.members:
                    if member.bot:
                        continue
                    username, display = author_names(member)
                    if username:
                        usernames[str(member.id)] = {
                            "username": username,
                            "display_name": display,
                        }
            publish_bot_snapshot(guilds=self._guild_snapshot(),
                                 usernames=usernames)
        except Exception:
            logger.exception("Dashboard snapshot publish failed")

    async def on_guild_join(self, guild):
        self._publish_dashboard_snapshot()
        # One hello when added to a server (join event only —
        # never on reconnect/ready).  Permission failures are
        # handled inside; this must never crash the handler.
        try:
            await send_guild_welcome(guild)
        except Exception:
            logger.exception("Guild welcome failed for %s",
                             getattr(guild, "name", "?"))

    async def on_guild_remove(self, guild):
        self._publish_dashboard_snapshot()

    async def on_member_join(self, member):
        publish_bot_snapshot(guilds=self._guild_snapshot())
        username, display = author_names(member)
        if username and not member.bot:
            note_username(member.id, username, display)

    async def on_member_remove(self, member):
        publish_bot_snapshot(guilds=self._guild_snapshot())

    async def on_member_update(self, before, after):
        username, display = author_names(after)
        if username and not after.bot:
            note_username(after.id, username, display)

    async def on_user_update(self, before, after):
        username, display = author_names(after)
        if username and not after.bot:
            note_username(after.id, username, display)

    # ---- Username backfill on command completion ----
    def _note_author_identity(self, author):
        """Live snapshot update (free) + throttled durable backfill
        in a worker thread. Fire-and-forget; never breaks commands."""
        try:
            if author is None or getattr(author, "bot", False):
                return
            username, display = author_names(author)
            if username:
                note_username(author.id, username, display)
            asyncio.create_task(asyncio.to_thread(
                self.username_refresher.maybe_refresh, author))
        except Exception:
            logger.debug("Author identity note failed", exc_info=True)

    async def on_command(self, ctx):
        # Instant feedback: typing indicator the moment a prefix
        # command is recognised, instead of silence while DB/AI
        # work runs. Fire-and-forget so it never delays the command;
        # slash invocations already show Discord's own pending UI.
        if getattr(ctx, "interaction", None) is None:
            async def _typing():
                try:
                    await ctx.channel.trigger_typing()
                except Exception:
                    pass
            asyncio.create_task(_typing())

    async def on_command_completion(self, ctx):
        self._note_author_identity(getattr(ctx, "author", None))
        # Perf visibility in Render logs: wall time + DB round trips.
        try:
            import time as _time
            started = getattr(ctx, "_perf_started", None)
            if started is not None and ctx.command is not None:
                stats = {}
                client = getattr(self.db, "client", None)
                if client is not None and hasattr(client, "stats"):
                    stats = client.stats()
                trips = stats.get("trips", 0) - getattr(
                    ctx, "_perf_trips", stats.get("trips", 0))
                ms = int((_time.monotonic() - started) * 1000)
                self._last_cmd_perf = {
                    "name": ctx.command.qualified_name,
                    "ms": ms, "trips": trips}
                logger.info(
                    "cmd .%s took %dms db_trips=%d",
                    ctx.command.qualified_name, ms, trips)
        except Exception:
            logger.debug("cmd timing log failed", exc_info=True)

    async def on_app_command_completion(self, interaction, command):
        self._note_author_identity(getattr(interaction, "user", None))

    async def on_message(self, message: discord.Message):
        if message.author == self.user:
            return
        # Rust mode (experimental, per-guild /rust toggle): supported
        # prefix commands route to the Rust binary before Python.
        # Routing first also lets Rust-mode guilds keep playing those
        # commands during a Firestore quota outage (shared SQLite DB),
        # since the guild setting is cached. Unsupported commands and
        # Python-mode guilds fall through untouched.
        try:
            if await self.engine_router.maybe_route(message):
                return
        except Exception:
            logger.exception("engine routing failed; falling back to Python")
        # Quota gate: while the breaker is open, DB commands would only
        # 429 — reply friendly instead of running them. No-DB commands
        # (warhelp/help/updates) still work.
        content = message.content.lstrip()
        if content.startswith('.') and self.db.breaker.is_open():
            invoked = content[1:].split()[0].lower() if content[1:].split() else ""
            cmd = self.get_command(invoked)
            if cmd is not None and cmd.name not in ("warhelp", "help", "updates"):
                from bot.quota import QUOTA_MESSAGE
                try:
                    await message.channel.send(QUOTA_MESSAGE)
                except Exception:
                    pass
                return
        # Mention chat ("@NationBot check out my nation") is for the
        # advisor listener, not the command parser — when_mentioned
        # would otherwise parse "check" as a command and post
        # CommandNotFound suggestions next to the advisor's reply.
        # Mention + a real command still runs as a command.
        names = []
        for cmd in self.commands:
            names.append(cmd.name)
            names.extend(getattr(cmd, "aliases", []) or [])
        if conversational_non_command(
                message.content,
                getattr(self.user, "id", None), names):
            return
        await self.process_commands(message)

        # ---- VICTORY CHECK AFTER COMMANDS, THROTTLED ----
        # Victory checks hit Firestore (alliances query + civ reads).
        # Throttle to one check per user per 60s (quota survival;
        # victory announcement may lag up to a minute).
        if not message.author.bot and message.content.lstrip().startswith('.'):
            try:
                import time
                user_id = str(message.author.id)
                now = time.monotonic()
                if now - self._last_victory_check.get(user_id, 0.0) >= 180.0:
                    self._last_victory_check[user_id] = now
                    await self.check_victory(user_id, message)
            except Exception as e:
                logger.error(f"Victory check failed: {e}")

    def _get_command_suggestions(self, attempted: str, limit: int = 5):
        if not attempted:
            return []
        attempted = attempted.lower().strip()
        all_names = set()
        for cmd in self.commands:
            all_names.add(cmd.name.lower())
            for alias in getattr(cmd, "aliases", []):
                all_names.add(alias.lower())
        return difflib.get_close_matches(attempted, sorted(all_names), n=limit, cutoff=0.45)

    # =================================================================
    # ERROR HANDLERS (safe against dead interactions)
    # =================================================================
    @staticmethod
    def _command_usage(ctx):
        """'.pay <amount> [note]' from the command's usage/signature."""
        cmd = getattr(ctx, "command", None)
        if cmd is None:
            return None
        try:
            detail = getattr(cmd, "usage", None) or getattr(cmd, "signature", "")
            return f".{cmd.qualified_name} {detail}".strip()
        except Exception:
            return None

    @staticmethod
    def _app_command_usage(interaction):
        """'/pay <amount> [note]' from the slash command's parameters."""
        cmd = getattr(interaction, "command", None)
        if cmd is None:
            return None
        try:
            parts = [f"/{cmd.qualified_name}"]
            for param in getattr(cmd, "parameters", []) or []:
                parts.append(f"<{param.name}>" if param.required
                             else f"[{param.name}]")
            return " ".join(parts)
        except Exception:
            return None

    async def on_command_error(self, ctx, error):
        if hasattr(ctx.command, "on_error"):
            return

        async def _safe_send(content=None, **kwargs):
            """Send via ctx.send, swallowing errors from expired/responded interactions."""
            try:
                await ctx.send(content, **kwargs)
            except (discord.NotFound, discord.HTTPException, discord.InteractionResponded):
                logger.warning("Could not deliver error message (interaction dead/responded)")
            except Exception:
                logger.exception("Unexpected error sending error message")

        attempted = (ctx.invoked_with or "").strip()
        # Defense in depth: never answer conversational mention
        # chat with command-not-found (advisor already replied).
        if isinstance(error, commands.CommandNotFound) and (
                "<@" in (getattr(ctx, "prefix", None) or "")):
            return
        suggestions = []
        if isinstance(error, commands.CommandNotFound):
            suggestions = self._get_command_suggestions(attempted)
        # Friendly message from the pure helper; tracebacks are logged
        # here only, and exception text is never sent to the user.
        message, unexpected = describe_command_error(
            error, usage=self._command_usage(ctx),
            suggestions=suggestions, invoked_with=attempted)
        if unexpected:
            logger.error(f"Unhandled command error in '{attempted}': {error}",
                         exc_info=error)
        await _safe_send(message)

    async def on_app_command_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        message, unexpected = describe_app_command_error(
            error, usage=self._app_command_usage(interaction))
        if unexpected:
            logger.error(f"Unhandled app command error: {error}", exc_info=error)

        try:
            if interaction.response.is_done():
                await interaction.followup.send(message, ephemeral=True)
            else:
                await interaction.response.send_message(message, ephemeral=True)
        except (discord.NotFound, discord.HTTPException, discord.InteractionResponded):
            logger.warning("Could not deliver slash command error (interaction dead/responded)")
        except Exception:
            logger.exception("Failed to deliver app command error message")

    # =================================================================
    # VICTORY CHECKING
    # =================================================================
    async def check_victory(self, user_id: str, ctx_or_message=None):
        """Check if a player has achieved any victory condition."""
        civ = await self.aciv.get_civilization(user_id)
        if not civ:
            return

        if not civ.get("fake_victory_cleaned_at"):
            # One-time phantom-victory cleanup: flag + Victorious
            # achievement + 5,000 gold (pre-fix conquest bug).
            # Idempotent; legit winners untouched. Runs even if the
            # flag already self-healed but the payout remained.
            report = await self.adb.cleanup_fake_victory(user_id)
            if report.get("cleaned"):
                self.civ_manager._invalidate_civ(user_id)
                msg = ("🧹 Removed fake Victory achievement and "
                       f"{report.get('gold_deducted', 0):,} gold "
                       "(bug fix).")
                channel = getattr(ctx_or_message, "channel", None)
                if channel is not None:
                    try:
                        await channel.send(f"<@{user_id}> {msg}")
                    except Exception:
                        pass
                try:
                    user = await self.fetch_user(int(user_id))
                    await user.send(msg)
                except Exception:
                    pass
                return
        if civ.get("victory_achieved", False):
            return

        result = await self.adb.check_victory(user_id)
        if not result:
            return

        await self.adb.update_civilization(user_id, {"victory_achieved": True})

        victory_type = next(iter(result.keys()))
        victory_names = {
            "domination": "⚔️ Domination",
            "economic": "💰 Economic",
            "diplomatic": "🤝 Diplomatic",
            "industrial": "🏭 Industrial",
            "conquest": "🌍 Conquest",
            "united_nations": "🕊️ United Nations"
        }

        embed = discord.Embed(
            title="🏆 VICTORY!",
            description=f"**{civ['name']}** has achieved **{victory_names.get(victory_type, victory_type)}** Victory!",
            color=discord.Color.gold()
        )

        details = {
            "domination": f"Controlled {civ['territory']['land_size']:,} km² of territory",
            "economic": f"Wealth of {civ['resources']['gold']:,} gold",
            "diplomatic": "Formed a powerful alliance network",
            "industrial": "Completed multiple megaprojects and policies",
            "conquest": "Owned all provinces in the world",
            "united_nations": "Formed a global alliance"
        }
        embed.add_field(name="Victory Details", value=details.get(victory_type, "Unknown"), inline=False)
        embed.add_field(name="🎉 Congratulations!", value=f"<@{user_id}> has won the game!", inline=False)

        for channel_id in config.VICTORY.get("announcement_channels", []):
            channel = self.get_channel(channel_id)
            if channel:
                try:
                    await channel.send(embed=embed)
                except Exception as e:
                    logger.error(f"Failed to announce victory to channel {channel_id}: {e}")

        try:
            user = await self.fetch_user(int(user_id))
            await user.send(f"🏆 **YOU WON!** You achieved **{victory_names.get(victory_type, victory_type)}** Victory!")
        except Exception:
            pass


def start_flask_server():
    """Start the Flask web dashboard in a separate thread"""
    try:
        from bot.tunnel import dashboard_port
        port = dashboard_port()  # PORT, else Pterodactyl SERVER_PORT
        logger.info(f"Starting Flask dashboard on port {port}")
        flask_app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)
    except Exception as e:
        logger.error(f"Failed to start Flask server: {e}", exc_info=True)


async def run_discord_bot():
    """Start and supervise Discord bot connection."""
    token = os.getenv('DISCORD_BOT_TOKEN')
    if not token:
        clear_bot_snapshot()
        logger.warning("DISCORD_BOT_TOKEN is not set. Dashboard will run without the Discord bot.")
        return

    reconnect_delay = 10
    while True:
        bot = None
        try:
            bot = WarBot()
            await bot.start(token)
            logger.warning("Discord bot stopped unexpectedly; restarting shortly.")
        except discord.LoginFailure:
            logger.error("Invalid DISCORD_BOT_TOKEN. Fix the token and redeploy.")
            return
        except discord.PrivilegedIntentsRequired:
            logger.error("Privileged intents are disabled in the Discord Developer Portal for this bot.")
            return
        except Exception as e:
            logger.error(f"Discord bot crashed: {e}", exc_info=True)
        finally:
            clear_bot_snapshot()
            # --- Cancel events task ---
            if bot is not None and bot.events_task and not bot.events_task.done():
                bot.events_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await bot.events_task
            # --- Cancel happiness effects task ---
            if bot is not None and bot.happiness_task and not bot.happiness_task.done():
                bot.happiness_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await bot.happiness_task
            with contextlib.suppress(Exception):
                # Flush write-behind dirty docs before shutdown so a
                # graceful stop loses nothing.
                if bot is not None:
                    await asyncio.to_thread(bot.db.flush_db)
            with contextlib.suppress(Exception):
                if bot is not None:
                    await bot.close()
        await asyncio.sleep(reconnect_delay)


async def main():
    """Main function to start the bot"""
    load_dotenv()

    _main_started = time.monotonic()
    flask_thread = threading.Thread(target=start_flask_server, daemon=False)
    flask_thread.start()

    # Public dashboard link: DASHBOARD_URL/WEBSITE_URL env wins,
    # then Render's RENDER_EXTERNAL_URL (tunnel auto-disabled
    # there); otherwise a Cloudflare quick tunnel
    # (NATIONBOT_TUNNEL=0 off). Best-effort — failure hides the
    # .map link, bot unaffected.
    from bot.tunnel import (dashboard_port, public_dashboard_url,
                            start_tunnel_async, tunnel_mode)
    start_tunnel_async(dashboard_port())
    logger.info(
        "Startup: dashboard thread launched in %.1fs "
        "(link mode=%s url=%s)",
        _elapsed(_main_started), tunnel_mode(),
        public_dashboard_url() or "pending tunnel")

    await run_discord_bot()

    if flask_thread.is_alive():
        await asyncio.to_thread(flask_thread.join)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot shutdown requested")
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
