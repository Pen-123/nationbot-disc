"""Per-server Rust/Python engine toggle (experimental).

The Python bot stays the Discord gateway process. Server admins flip a
guild between engines with /rust (toggle) and /py (back to Python);
the choice persists in the `guild_settings` collection. In Rust mode,
supported *prefix* commands are routed to the Rust prototype binary
(`nationbot-rs --exec <cmd> ...`, branch `rust`) as a subprocess with a
one-JSON-object protocol; everything else runs Python as normal.

Future flip: when Rust is good enough to be the normal option, set
DEFAULT_ENGINE=rust — guilds with no stored preference get Rust, and
/py opts a guild back to Python. No code change needed.

Fallback rules (never double-execute a mutating command):
- Binary/DB not configured, spawn failure, or Rust JSON with
  fallback_safe=true (infra error before any write): run Python,
  with a throttled (1/hour/guild) notice.
- Rust JSON ok or game error (cooldown, no civ, ...): Rust decided;
  Python does NOT also run.
- Timeout / malformed output after spawn: unknown whether the Rust
  transaction applied, so no fallback — error message instead.

The Rust binary reads the SQLite/Turso `documents` schema only
(including the Turso remote store, branch `rust`). On the Firestore
backend with no SQLite path or Turso remote configured, routing is
detected as unavailable and commands fall back to Python (the toggle
itself still stores fine, so a guild can pre-enable Rust mode).
"""
import asyncio
import json
import logging
import os
import re
import time

import discord

logger = logging.getLogger(__name__)

SUPPORTED_COMMANDS = ("status", "gather", "leaderboard", "lb", "map",
                      "attack", "start", "daily", "census", "tax",
                      "overview", "conquer")
ENGINES = ("python", "rust")
CACHE_TTL_SECS = 60.0
NOTICE_THROTTLE_SECS = 3600.0
EXEC_TIMEOUT_SECS = 10.0

_COMMAND_RE = re.compile(r"^\.([A-Za-z]+)\b(.*)$", re.DOTALL)
_MENTION_RE = re.compile(r"<@!?(\d+)>")
_RAW_ID_RE = re.compile(r"\b(\d{5,})\b")


def default_engine(env=None):
    """DEFAULT_ENGINE env (python|rust); anything else -> python."""
    env = os.environ if env is None else env
    value = (env.get("DEFAULT_ENGINE") or "python").strip().lower()
    return value if value in ENGINES else "python"


def parse_routed_command(content):
    """(command, target_id|None, args) for a supported prefix command,
    else None. `args` is the list[str] sent via --args-json: the whole
    remainder as one string for start/conquer (multiword civ/territory
    names), the first token for daily (e.g. "claim"), else []."""
    if not content:
        return None
    match = _COMMAND_RE.match(content.lstrip())
    if not match:
        return None
    command = match.group(1).lower()
    if command not in SUPPORTED_COMMANDS:
        return None
    rest = match.group(2) or ""
    target_id = None
    args = []
    if command == "attack":
        mention = _MENTION_RE.search(rest) or _RAW_ID_RE.search(rest)
        if mention:
            target_id = mention.group(1)
    elif command in ("start", "conquer"):
        if rest.strip():
            args = [rest.strip()]
    elif command == "daily":
        tokens = rest.strip().split()
        if tokens:
            args = [tokens[0]]
    return command, target_id, args


def rust_availability(env=None):
    """(available: bool, reason: str) — can Rust exec actually run?

    Needs RUST_BOT_BINARY pointing at an executable file AND a database
    the binary can read: SQLITE_DATABASE_PATH (shared SQLite file), or
    DATABASE_BACKEND=sqlite with DATABASE_PATH, or the Turso remote
    store (the Rust binary implements it, branch `rust`), which needs
    BOTH TURSO_DATABASE_URL and TURSO_AUTH_TOKEN — either one alone is
    unavailable. Plain Firestore with no SQLite path/Turso remote is
    unavailable: Rust cannot read Firestore.
    """
    env = os.environ if env is None else env
    binary = (env.get("RUST_BOT_BINARY") or "").strip()
    if not binary:
        return False, "RUST_BOT_BINARY is not set on the host"
    if not (os.path.isfile(binary) and os.access(binary, os.X_OK)):
        return False, "Rust binary not found/executable at RUST_BOT_BINARY"
    if (env.get("SQLITE_DATABASE_PATH") or "").strip():
        return True, "shared SQLite database configured"
    backend = (env.get("DATABASE_BACKEND") or "firestore").strip().lower()
    if backend == "sqlite" and (env.get("DATABASE_PATH") or "").strip():
        return True, "SQLite backend configured"
    turso_url = (env.get("TURSO_DATABASE_URL") or "").strip()
    turso_token = (env.get("TURSO_AUTH_TOKEN") or "").strip()
    if turso_url and turso_token:
        return True, "Turso remote configured"
    if turso_url:
        return False, ("TURSO_DATABASE_URL is set but TURSO_AUTH_TOKEN is "
                       "missing — Turso remote needs both")
    if turso_token:
        return False, ("TURSO_AUTH_TOKEN is set but TURSO_DATABASE_URL is "
                       "missing — Turso remote needs both")
    return False, ("no shared SQLite/Turso database configured for Rust "
                   "(it cannot read Firestore)")


class EngineRouter:
    """Guild engine lookup (cached) + Rust subprocess routing."""

    def __init__(self, bot, *, clock=time.monotonic, runner=None,
                 timeout=EXEC_TIMEOUT_SECS):
        self.bot = bot
        self._clock = clock
        self._runner = runner  # injectable for tests: async (argv, env) -> (rc, stdout)
        self._timeout = timeout
        self._cache = {}        # guild_id str -> (engine, expires_at)
        self._last_notice = {}  # guild_id str -> monotonic ts

    # ---- engine preference ----
    def _cached(self, guild_id):
        entry = self._cache.get(str(guild_id))
        if entry and entry[1] > self._clock():
            return entry[0]
        return None

    def cache_engine(self, guild_id, engine):
        self._cache[str(guild_id)] = (engine, self._clock() + CACHE_TTL_SECS)

    async def get_engine(self, guild_id):
        cached = self._cached(guild_id)
        if cached is not None:
            return cached
        # Quota breaker open: don't burn a read; unknown -> default
        # (the caller's quota gate handles the user-facing reply).
        breaker = getattr(getattr(self.bot, "db", None), "breaker", None)
        if breaker is not None and breaker.is_open():
            return default_engine()
        try:
            stored = await self.bot.adb.get_guild_engine(guild_id)
        except Exception:
            logger.debug("guild engine lookup failed", exc_info=True)
            return default_engine()
        engine = stored if stored in ENGINES else default_engine()
        self.cache_engine(guild_id, engine)
        return engine

    async def set_engine(self, guild_id, engine, updated_by):
        await self.bot.adb.set_guild_engine(guild_id, engine, updated_by)
        self.cache_engine(guild_id, engine)

    # ---- routing ----
    async def _notice(self, message, text):
        guild_id = str(message.guild.id)
        now = self._clock()
        if now - self._last_notice.get(guild_id, -NOTICE_THROTTLE_SECS) \
                < NOTICE_THROTTLE_SECS:
            return
        self._last_notice[guild_id] = now
        try:
            await message.channel.send(text)
        except Exception:
            logger.debug("rust fallback notice failed", exc_info=True)

    async def _run_binary(self, argv, env):
        if self._runner is not None:
            return await self._runner(argv, env)
        proc = await asyncio.create_subprocess_exec(
            *argv, env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        try:
            stdout, _stderr = await asyncio.wait_for(
                proc.communicate(), timeout=self._timeout)
        except asyncio.TimeoutError:
            proc.kill()
            raise
        return proc.returncode, stdout.decode("utf-8", "replace")

    @staticmethod
    def _embed_from_json(payload):
        embed = discord.Embed(
            title=str(payload.get("title") or "🦀 Rust mode")[:256],
            description=str(payload.get("description") or "")[:4096],
            color=0xDEA584 if payload.get("ok") else 0xE74C3C)
        for field in (payload.get("fields") or [])[:25]:
            if isinstance(field, dict) and field.get("name"):
                embed.add_field(
                    name=str(field["name"])[:256],
                    value=str(field.get("value") or "—")[:1024],
                    inline=bool(field.get("inline")))
        embed.set_footer(text="🦀 Rust mode (experimental) · admins: /py to switch back")
        return embed

    async def maybe_route(self, message):
        """True if Rust handled the message (suppress Python command),
        False to fall through to normal Python processing."""
        if getattr(message, "guild", None) is None:
            return False
        if getattr(message.author, "bot", False):
            return False
        parsed = parse_routed_command(getattr(message, "content", ""))
        if parsed is None:
            return False
        command, target_id, args = parsed
        if await self.get_engine(message.guild.id) != "rust":
            return False

        available, reason = rust_availability()
        if not available:
            await self._notice(
                message,
                f"🦀 Rust mode is on for this server, but the Rust engine "
                f"isn't available yet ({reason}) — ran Python instead. "
                f"Admins can switch back with `/py`.")
            return False

        env = dict(os.environ)
        if not env.get("SQLITE_DATABASE_PATH") \
                and (env.get("DATABASE_BACKEND") or "").lower() == "sqlite":
            env["SQLITE_DATABASE_PATH"] = env.get("DATABASE_PATH", "")
        argv = [env["RUST_BOT_BINARY"].strip(), "--exec", command,
                "--user-id", str(message.author.id),
                "--guild-id", str(message.guild.id),
                "--args-json", json.dumps(args)]
        # Identity for .start civ creation parity with Python.
        username = getattr(message.author, "name", None)
        if username:
            argv += ["--username", str(username)]
        display_name = getattr(message.author, "display_name", None)
        if display_name:
            argv += ["--display-name", str(display_name)]
        if target_id:
            argv += ["--target-id", target_id]

        try:
            _rc, stdout = await self._run_binary(argv, env)
        except (OSError, asyncio.TimeoutError) as exc:
            if isinstance(exc, asyncio.TimeoutError):
                # Unknown whether the transaction applied: no fallback.
                logger.warning("rust exec timeout for .%s guild %s",
                               command, message.guild.id)
                await message.channel.send(
                    "🦀 Rust engine timed out — the command may or may not "
                    "have applied, so Python did **not** re-run it. "
                    "Check with `.status`; admins can `/py` if this persists.")
                return True
            logger.warning("rust exec spawn failed: %s", exc)
            await self._notice(
                message,
                "🦀 Rust engine couldn't start — ran Python instead. "
                "Admins can switch back with `/py`.")
            return False

        try:
            payload = json.loads(stdout.strip().splitlines()[-1])
            if not isinstance(payload, dict) or "ok" not in payload:
                raise ValueError("bad payload")
        except Exception:
            logger.warning("rust exec malformed output for .%s: %r",
                           command, stdout[:200])
            await message.channel.send(
                "🦀 Rust engine returned something unreadable — Python did "
                "**not** re-run the command (it may have applied). "
                "Admins can `/py` if this persists.")
            return True

        if payload.get("fallback_safe"):
            await self._notice(
                message,
                "🦀 Rust engine isn't ready for this database yet — "
                "ran Python instead. Admins can switch back with `/py`.")
            return False

        await message.channel.send(embed=self._embed_from_json(payload))
        return True
