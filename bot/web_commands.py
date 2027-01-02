"""Authenticated /app command centre: every playable command.

Whitelist = HELP_CATEGORIES (the same catalogue .warhelp renders,
asserted against the real bot assembly by tests) minus an explicit
exclusion table (admin/destructive/attachment/DM-confirm flows).
Execution invokes the real Discord command callbacks with a
capturing ctx (bot/web_attack.WebCtx) — guards, costs, internal
cooldowns and per-user locks inside the callbacks re-run exactly
as in Discord.  discord.py decorator cooldowns (bypassed by direct
callback calls) are re-enforced here.  No eval, no arbitrary
attribute access: the command name must be in the catalogue and
arguments are converted per the callback's declared parameters.
"""
import asyncio
import importlib
import inspect
import logging
import re
import shlex
import threading
import time
import typing

from bot.web_attack import WebCtx, _Author, _capture, _message_text

logger = logging.getLogger(__name__)

# Commands deliberately NOT runnable from the web, with the reason
# shown in the palette.  Everything else in HELP_CATEGORIES runs.
EXCLUDED = {
    # Admin / host control (never via a public tunnel).
    "sync": "admin only — run .sync in Discord",
    "exportdb": "admin only — database export stays in Discord",
    "alliancecheck": "admin only",
    "revokefakevictory": "admin only",
    "dbping": "admin diagnostics — run in Discord",
    "fullreset": "admin only — wipes ALL game data",
    "era": "admin only — reseeds bot countries",
    "rust": "server-admin engine toggle — Discord only",
    "py": "server-admin engine toggle — Discord only",
    # Destructive / typed-or-button confirm in Discord.
    "reset": "deletes your civilization — confirm in Discord",
    "sacrifice": "destroys BOTH civilizations — confirm in Discord",
    "prestige": "resets your civilization — confirm in Discord",
    "svc": "closes your saved AI chat — Discord only",
    "sv": "saved AI chat lives in Discord",
    # Needs an attachment / DM / gateway state the web ctx lacks.
    "flag": "needs an image attachment or URL flow in Discord",
    "flageditor": "interactive flag editor — Discord buttons",
    "link": "login codes are issued in Discord (.link there)",
    "ping": "measures the Discord gateway — run in Discord",
    "help": "the command palette below replaces it",
    # Typed/button-confirm flows that hang waiting in Discord.
    "burn": "typed-confirm in Discord",
    "revolution": "typed-confirm in Discord",
    "industrial_start": "typed-confirm in Discord",
    "move": "confirm-button relocation — Discord only",
    "peacedraft": "multi-step typed draft — Discord only",
    "nuke": "confirm-button hyperitem — Discord only",
    "obliterate": "confirm-button hyperitem — Discord only",
    "propaganda": "confirm-button hyperitem — Discord only",
    "superspy": "confirm-button hyperitem — Discord only",
    "backstab": "confirm-button hyperitem — Discord only",
    "bomb": "confirm-button hyperitem — Discord only",
    "fakeflag": "confirm-button hyperitem — Discord only",
    "warhelp": "the command palette below replaces it",
    "autoattack": "repeat loop reports to a Discord channel — run .autoattack in Discord",
}

# Help category -> app category label.
CATEGORY_LABELS = {
    "basic": "🏛️ Basic & Nation",
    "progression": "🔬 Research & Progression",
    "economy": "💰 Economy",
    "empire": "🏢 Companies & Empire",
    "jobs": "🎲 Jobs & Gambling",
    "military": "⚔️ Military & War",
    "diplomacy": "🤝 Diplomacy & Pacts",
    "unions": "🏛️ Politics, Trade & Finance",
    "store": "🛒 Market, Companies & Dropship",
    "hyperitems": "💎 HyperItems",
    "territory": "🗺️ Territory",
    "industrial": "🏭 Industrial",
    "admin": "🛡️ Admin (Discord only)",
}

COG_IMPORTS = [
    ("bot.commands.basic", "BasicCommands"),
    ("bot.commands.economy", "EconomyCommands"),
    ("bot.commands.military", "MilitaryCommands"),
    ("bot.commands.diplomacy", "DiplomacyCommands"),
    ("bot.commands.store", "StoreCommands"),
    ("bot.commands.hyperitems", "HyperItemCommands"),
    ("bot.commands.admin", "AdminCommands"),
    ("bot.commands.industrial", "IndustrialCog"),
    ("bot.commands.territory", "TerritoryCog"),
    ("bot.commands.map_cog", "MapCog"),
    ("bot.commands.countryballs", "CountryballCog"),
    ("bot.commands.unions", "UnionCommands"),
    ("bot.commands.quests", "QuestsCog"),
    ("bot.commands.achievements", "AchievementsCog"),
    ("bot.commands.wonders", "WondersCog"),
    ("bot.commands.espionage", "EspionageCog"),
    ("bot.commands.events_cog", "EventsCog"),
    ("bot.commands.seasons", "SeasonsCog"),
    ("bot.commands.tutorial", "TutorialCog"),
    ("bot.commands.tutorial", "DailyCog"),
    ("bot.commands.living_economy", "LivingEconomyCog"),
    ("bot.commands.roadmap_round", "RoadmapRoundCog"),
    ("bot.commands.war_depth", "WarDepthCog"),
    ("bot.commands.tech", "TechCog"),
    ("bot.commands.prestige", "PrestigeCog"),
    ("bot.commands.ExtraEconomy", "EconomyCog"),
    ("bot.commands.engine", "EngineCog"),
    ("bot.commands.bots", "BotsCog"),
    ("bot.commands.war_goals", "WarGoalsCog"),
    ("bot.commands.round4", "Round4Cog"),
    ("bot.commands.round5", "Round5Cog"),
    ("bot.commands.round6", "Round6Cog"),
    ("bot.commands.loans", "LoansCog"),
    ("bot.commands.bank", "BankCog"),
    ("bot.commands.advisor_agent", "AdvisorAgentCog"),
    ("bot.commands.loop_round1", "LoopRound1Cog"),
    ("bot.commands.loop_round2", "LoopRound2Cog"),
    ("bot.commands.loop_round3", "LoopRound3Cog"),
    ("bot.commands.dropship", "DropshipCog"),
    ("bot.commands.ai_agents_cog", "AIAgentsCog"),
]

_MAX_ARGS = 500
_RUN_TIMEOUT = 30


class WebCommandError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.message = message
        self.status = status


def catalogue():
    """[{name, category, usage, runnable, excluded_reason}] for
    every help-catalogued command (group subcommands included)."""
    from bot.commands.basic import HELP_CATEGORIES
    out = []
    for key, cat in HELP_CATEGORIES.items():
        for name, usage in cat["commands"].items():
            reason = EXCLUDED.get(name)
            if key == "admin" and name not in (
                    "bots", "aiagents", "scout"):
                reason = reason or "admin only — Discord only"
            out.append({
                "name": name,
                "category": CATEGORY_LABELS.get(key, cat["name"]),
                "usage": usage,
                "runnable": reason is None,
                "excluded_reason": reason,
            })
    return out


def coverage():
    cat = catalogue()
    return {"total": len(cat),
            "runnable": sum(1 for c in cat if c["runnable"]),
            "excluded": sum(1 for c in cat if not c["runnable"])}


# ------------------------------------------------------------- ctx/bot
class _FakeMember:
    """Member-shaped target resolved from a civ doc / user id."""

    def __init__(self, user_id, name=None, is_bot=False):
        self.id = int(user_id) if str(user_id).isdigit() \
            else str(user_id)
        self.name = name or f"user{user_id}"
        self.display_name = self.name
        self.mention = f"<@{user_id}>" if str(user_id).isdigit() \
            else self.name
        self.bot = is_bot
        self.roles = []
        self.display_avatar = None
        self.guild_permissions = None

    async def send(self, content=None, **kwargs):
        return None

    def __str__(self):
        return self.name


class _Typing:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class CommandCtx(WebCtx):
    """WebCtx + the ctx surface commands actually touch."""

    def __init__(self, author, bot, command_name):
        super().__init__(author)
        self.bot = bot
        self.prefix = "."
        self.invoked_with = command_name.split()[0]
        self.command = None
        self.channel.id = 0
        self.channel.mention = "#web-app"
        self.message.author = author
        self.message.channel = self.channel
        self.message.content = "." + command_name
        self.message.attachments = []
        self.message.id = 0

    def typing(self):
        return _Typing()

    async def reply(self, content=None, **kwargs):
        return await self.send(content, **kwargs)

    async def defer(self, **kwargs):
        return None


class _CommandShimBot:
    """All cogs over one DB for a standalone dashboard process.
    In the bot process the live bot is used instead (shared locks,
    cooldown tables and gateway cache)."""

    def __init__(self, db, civ_manager=None):
        from bot.async_db import (AsyncDatabase, AsyncFacade,
                                  UserLockRegistry)
        from bot.civilization import CivilizationManager
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = civ_manager or CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()
        self._cogs = {}
        self.commands = []
        self.guilds = []
        self.latency = 0.0
        self.user = _FakeMember(0, "NationBot", is_bot=True)
        self.command_prefix = "."

    def add_cog(self, cog):
        self._cogs[type(cog).__name__] = cog
        self.commands.extend(cog.walk_commands())
        return cog

    def get_cog(self, name):
        return self._cogs.get(name)

    @property
    def cogs(self):
        return dict(self._cogs)

    def remove_command(self, name):
        removed = None
        kept = []
        for cmd in self.commands:
            if cmd.name == name and removed is None:
                removed = cmd
            else:
                kept.append(cmd)
        self.commands = kept
        return removed

    def get_command(self, name):
        return next((c for c in self.commands
                     if c.qualified_name == name), None)

    def get_user(self, uid):
        return _FakeMember(uid)

    def get_channel(self, _cid):
        return None

    def get_guild(self, _gid):
        return None

    async def wait_for(self, *args, **kwargs):
        # Interactive follow-ups cannot happen on the web; raising
        # TimeoutError is the same path as a Discord user who
        # never replies.
        raise asyncio.TimeoutError()

    async def fetch_channel(self, _cid):
        return None


_SHIM_LOCK = threading.Lock()
_SHIMS = {}


def _shim_for(db, civ_manager):
    key = id(db)
    with _SHIM_LOCK:
        bot = _SHIMS.get(key)
        if bot is not None:
            return bot
        bot = _CommandShimBot(db, civ_manager)
        for module, cls_name in COG_IMPORTS:
            try:
                cls = getattr(importlib.import_module(module),
                              cls_name)
                if cls_name == "EconomyCog":
                    cog = cls(bot, db=db, storage_dir="./data")
                else:
                    cog = cls(bot)
                bot.add_cog(cog)
            except Exception:
                logger.exception("web command shim: %s failed",
                                 cls_name)
        _SHIMS.clear()
        _SHIMS[key] = bot
        return bot


def _find_command(bot, name):
    """(cog, command) by qualified name or alias, else (None,None)."""
    wanted = name.lower()
    pairs = []
    cogs = getattr(bot, "cogs", None)
    if isinstance(cogs, dict) and cogs:
        for cog in cogs.values():
            pairs.extend((cog, cmd)
                         for cmd in cog.walk_commands())
    if not pairs and hasattr(bot, "walk_commands"):
        try:
            pairs = [(cmd.cog, cmd)
                     for cmd in bot.walk_commands()]
        except Exception:
            pairs = []
    if not pairs:
        pairs = [(cmd.cog, cmd) for cmd in
                 (getattr(bot, "commands", []) or [])]
    for cog, cmd in pairs:
        if cmd.qualified_name.lower() == wanted:
            return cog, cmd
    for cog, cmd in pairs:
        parent = getattr(cmd, "parent", None)
        prefix = (parent.qualified_name + " ") if parent else ""
        if any((prefix + a).lower() == wanted
               for a in (cmd.aliases or [])):
            return cog, cmd
    return None, None


# ---------------------------------------------------------- arguments
def _resolve_member(db, token):
    """Nation name / user id / <@id> -> _FakeMember or None."""
    token = token.strip()
    m = re.fullmatch(r"<@!?(\d+)>", token)
    uid = m.group(1) if m else (token if token.isdigit() else None)
    if uid:
        civ = db.get_civilization(uid) if db else None
        return _FakeMember(uid, (civ or {}).get("name"))
    if db:
        try:
            from bot import bot_countries as bc
            target_id, civ = bc.resolve_target(db, token)
        except Exception:
            target_id, civ = None, None
        if civ:
            return _FakeMember(target_id, civ.get("name"),
                               is_bot=bool(civ.get("is_bot")))
    return None


def _convert(db, param, token):
    ann = param.annotation
    args = typing.get_args(ann)
    if typing.get_origin(ann) is typing.Literal:
        if token not in args:
            raise WebCommandError(
                f"{param.name} must be one of "
                f"{', '.join(map(str, args))}")
        return token
    if args and type(None) in args:
        inner = [a for a in args if a is not type(None)]
        if len(inner) == 1:
            return _convert(db, inspect.Parameter(
                param.name, param.kind, annotation=inner[0]),
                token)
    name = getattr(ann, "__name__", "")
    if name in ("Member", "User") or param.name in (
            "target", "member", "user", "user1", "user2",
            "player", "opponent"):
        member = _resolve_member(db, token)
        if member is not None:
            return member
        if name in ("Member", "User"):
            raise WebCommandError(
                f"could not find nation/user '{token}'")
        return token
    if ann is int or name == "int":
        try:
            return int(token.replace(",", ""))
        except ValueError:
            raise WebCommandError(f"{param.name} must be a number")
    if ann is float or name == "float":
        try:
            return float(token)
        except ValueError:
            raise WebCommandError(f"{param.name} must be a number")
    if ann is bool or name == "bool":
        low = token.lower()
        if low in ("true", "yes", "on", "1"):
            return True
        if low in ("false", "no", "off", "0"):
            return False
        raise WebCommandError(f"{param.name} must be yes/no")
    return token


def _parse_args(db, cmd, raw):
    """Tokenise + convert per declared params.  Greedy/kwonly and
    a leading free-text param (nation names with spaces) consume
    the remainder; trailing numeric params reserve their tokens."""
    raw = (raw or "").strip()
    if len(raw) > _MAX_ARGS:
        raise WebCommandError("arguments too long")
    try:
        tokens = shlex.split(raw)
    except ValueError:
        tokens = raw.split()
    params = [p for p in cmd.clean_params.values()]
    kwargs = {}
    i = 0
    for idx, param in enumerate(params):
        rest = params[idx + 1:]
        if i >= len(tokens):
            if param.default is inspect.Parameter.empty:
                raise WebCommandError(
                    f"missing argument: {param.name} "
                    f"(usage: .{cmd.qualified_name} "
                    f"{cmd.signature})")
            break
        greedy = param.kind is inspect.Parameter.KEYWORD_ONLY \
            or idx == len(params) - 1
        if greedy:
            token = " ".join(tokens[i:])
            i = len(tokens)
        elif param.annotation in (str, typing.Optional[str]) \
                and rest and all(
                    getattr(p.annotation, "__name__", "") in
                    ("int", "float")
                    or p.annotation in (int, float)
                    for p in rest):
            # ".attack Other Empire 5": free text first, numbers last.
            keep = len(rest)
            token = " ".join(tokens[i:len(tokens) - keep]) \
                if len(tokens) - i > keep else tokens[i]
            i += len(token.split())
        else:
            token = tokens[i]
            i += 1
        kwargs[param.name] = _convert(db, param, token)
    if i < len(tokens) and params:
        # Extra words: append to a trailing text param if any.
        last = params[-1]
        if isinstance(kwargs.get(last.name), str):
            kwargs[last.name] += " " + " ".join(tokens[i:])
    return kwargs


# ------------------------------------------------------------- runner
_COOLDOWN_LOCK = threading.Lock()
_COOLDOWNS = {}          # (user_id, command) -> monotonic expiry


def _decorator_cooldown_left(user_id, cmd):
    cd = getattr(cmd, "cooldown", None)
    per = getattr(cd, "per", 0) or 0
    if not per:
        return 0
    key = (str(user_id), cmd.qualified_name)
    with _COOLDOWN_LOCK:
        left = _COOLDOWNS.get(key, 0) - time.monotonic()
    return max(0, int(left + 0.999)) if left > 0 else 0


def _stamp_cooldown(user_id, cmd):
    cd = getattr(cmd, "cooldown", None)
    per = getattr(cd, "per", 0) or 0
    if per:
        with _COOLDOWN_LOCK:
            _COOLDOWNS[(str(user_id), cmd.qualified_name)] = \
                time.monotonic() + per


def run(db, civ_manager, user, name, raw_args,
        bot=None, loop=None):
    """Run one whitelisted command for the logged-in web user."""
    name = " ".join(str(name or "").strip().lower().split())
    entry = next((c for c in catalogue() if c["name"] == name),
                 None)
    if entry is None:
        raise WebCommandError(f"unknown command '{name}'", 404)
    if not entry["runnable"]:
        raise WebCommandError(
            f".{name} is not runnable from the app: "
            f"{entry['excluded_reason']}", 403)
    # Admin-category read-only exceptions take no admin arguments.
    args_text = (raw_args or "").strip()
    if name in ("bots", "aiagents") and args_text:
        raise WebCommandError(
            f".{name} arguments are admin-only in Discord; "
            "run it bare here")
    if name == "regions" and args_text:
        raise WebCommandError(
            ".regions <subregion> confirms with buttons in "
            "Discord; run it bare here to view")
    if name == "buildport" and args_text.lower() != "confirm":
        raise WebCommandError(
            ".buildport needs the confirm form here: "
            "args = confirm (5,000 gold, one-time)")
    if name == "season" and args_text.split()[:1] and \
            args_text.split()[0].lower() in ("start", "end"):
        raise WebCommandError(
            ".season start/end are admin-only in Discord")
    live = bot is not None
    runner_bot = bot if live else _shim_for(db, civ_manager)
    cog, cmd = _find_command(runner_bot, name)
    if cmd is None and live:
        # Live bot missing a cog: fall back to the shim over the
        # same DB rather than 404ing a catalogued command.
        runner_bot = _shim_for(db, civ_manager)
        cog, cmd = _find_command(runner_bot, name)
        live = False
    if cmd is None:
        raise WebCommandError(
            f".{name} is not loaded on this host right now", 503)
    kwargs = _parse_args(db, cmd, raw_args)
    user_id = str(user["user_id"])
    left = _decorator_cooldown_left(user_id, cmd)
    if left:
        return {"command": name, "ok": False, "blocked": True,
                "text": f"⏳ .{name} is on cooldown — try again "
                        f"in {left}s.",
                "messages": [], "cooldown_seconds": left}
    author = _Author(user_id, user.get("username"),
                     user.get("display_name"))
    ctx = CommandCtx(author, runner_bot, name)
    ctx.command = cmd

    async def _go():
        return await asyncio.wait_for(
            cmd.callback(cog, ctx, **kwargs),
            timeout=_RUN_TIMEOUT)

    from bot.web_attack import run_coroutine
    timed_out = False
    error = None
    try:
        run_coroutine(_go(), bot=runner_bot if live else None,
                      loop=loop if live else None,
                      timeout=_RUN_TIMEOUT + 10)
        _stamp_cooldown(user_id, cmd)
    except (asyncio.TimeoutError, TimeoutError):
        timed_out = True
    except WebCommandError:
        raise
    except Exception as exc:  # callback guard / wiring failure
        logger.exception("web command .%s failed", name)
        error = f"{type(exc).__name__}: {exc}"[:300]
    text = _message_text(ctx.messages)
    notes = []
    if any("view" in str(m) for m in ctx.messages):
        notes.append("Buttons/menus from Discord are shown as "
                     "text here — use the text arguments form.")
    if timed_out:
        notes.append("⏳ That command waited for a Discord "
                     "follow-up (button/reply) and timed out; "
                     "check .status before retrying.")
    if error and not text:
        text = f"❌ .{name} failed: {error}"
    if not text and not error and not timed_out:
        text = f"✅ .{name} ran (no output)."
    try:
        db.log_event(user_id, "web_command",
                     f"Website .{name}",
                     f".{name} {(raw_args or '')[:120]}".strip(),
                     {"source": "web_app", "command": name,
                      "timed_out": timed_out,
                      "error": error})
    except Exception:
        logger.exception("web command audit log failed")
    return {"command": name, "category": entry["category"],
            "ok": not error and not timed_out,
            "blocked": False, "text": text,
            "messages": ctx.messages, "notes": notes,
            "timed_out": timed_out, "error": error}
