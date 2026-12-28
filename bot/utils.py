import difflib
import functools
import logging
import asyncio
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Callable, Any, Optional
import discord
from discord import app_commands
from discord.ext import commands

logger = logging.getLogger(__name__)

from bot.quota import QUOTA_MESSAGE, is_quota_error

# ---------- UTC time helpers ----------
# Stored timestamps in Firestore are ISO strings. Historically most were
# naive UTC; newer systems wrote aware
# "+00:00" strings. Canonical stored format stays NAIVE UTC ISO: every
# existing parser (old code included, e.g. during a rollback or mixed
# deploy) can read it, whereas an aware string crashes old naive
# comparisons. All parsers here accept BOTH forms (and "Z"), treating
# naive values as UTC.

def utcnow() -> datetime:
    """Timezone-aware current UTC time."""
    return datetime.now(timezone.utc)


def utcnow_naive() -> datetime:
    """Naive UTC now, for comparing against legacy naive values."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_iso_utc(value) -> Optional[datetime]:
    """Parse a stored ISO timestamp (naive=UTC, aware, or 'Z') or pass
    through a datetime; always returns aware UTC, or None if unparsable."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_utc(dt: Optional[datetime] = None) -> str:
    """Canonical stored format: naive UTC ISO string (see note above)."""
    aware = parse_iso_utc(dt) if dt is not None else utcnow()
    return aware.replace(tzinfo=None).isoformat()


def format_number(number: int) -> str:
    """Compact display (5.0K, 1.2M) for large stockpiles/power.

    Policy: compact format_number for big display amounts; exact
    ``f"{amount:,}"`` where precision matters to a decision — prices,
    bids, costs the user is about to pay, and reward amounts claimed.
    """
    if number < 1000:
        return str(number)
    elif number < 1000000:
        return f"{number/1000:.1f}K"
    elif number < 1000000000:
        return f"{number/1000000:.1f}M"
    else:
        return f"{number/1000000000:.1f}B"


def create_embed(title: str, description: str, color: discord.Color = None) -> discord.Embed:
    """Create a standardized embed for bot responses"""
    if color is None:
        color = discord.Color.blue()
        
    embed = discord.Embed(
        title=title,
        description=description,
        color=color,
        timestamp=utcnow()
    )
    
    return embed


async def run_in_executor(func: Callable, *args, **kwargs) -> Any:
    """Run a blocking function in a threadpool and return the result."""
    return await asyncio.to_thread(func, *args, **kwargs)


def check_cooldown_decorator(minutes: int = 5):
    """Decorator to add cooldown functionality to both prefix commands (Context)
    and slash/app commands (discord.Interaction).

    The decorator will call blocking DB functions in a thread to avoid blocking the event loop,
    and will send ephemeral replies for interactions where appropriate.
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        async def wrapper(self, ctx_or_interaction, *args, **kwargs):
            # Determine whether this was called from an Interaction or a Context
            is_interaction = isinstance(ctx_or_interaction, discord.Interaction)

            # Extract user id in a safe way
            if is_interaction:
                user_id = str(ctx_or_interaction.user.id)
            else:
                user_id = str(getattr(ctx_or_interaction, "author").id)

            command_name = func.__name__

            # Use executor for DB calls to avoid blocking
            try:
                last_used = await run_in_executor(self.db.get_command_cooldown, user_id, command_name)
            except Exception as e:
                logger.exception("Failed to fetch cooldown from DB")
                last_used = None

            if last_used:
                cooldown_expiry = last_used + timedelta(minutes=minutes)
                time_left = parse_iso_utc(cooldown_expiry) - utcnow()
                if time_left.total_seconds() > 0:
                    # Format time remaining
                    time_str = format_time_duration(time_left)
                    embed = create_embed(
                        "⏰ Command on Cooldown",
                        f"You must wait **{time_str}** before using this command again.",
                        discord.Color.orange()
                    )
                    try:
                        if is_interaction:
                            # Try to respond ephemeral if possible
                            try:
                                if not ctx_or_interaction.response.is_done():
                                    await ctx_or_interaction.response.send_message(embed=embed, ephemeral=True)
                                else:
                                    await ctx_or_interaction.followup.send(embed=embed, ephemeral=True)
                            except Exception:
                                # Fallback to sending via channel if interaction cannot be replied to
                                try:
                                    channel = await run_in_executor(self.bot.fetch_channel, ctx_or_interaction.channel_id)
                                    if channel:
                                        await channel.send(embed=embed)
                                except Exception:
                                    logger.exception("Failed to deliver cooldown message for interaction")
                        else:
                            await ctx_or_interaction.send(embed=embed)
                    except Exception:
                        logger.exception("Failed to send cooldown message")
                    return

            # Execute the command
            try:
                result = await func(self, ctx_or_interaction, *args, **kwargs)

                # Set cooldown only if command succeeded
                try:
                    await run_in_executor(self.db.set_command_cooldown, user_id, command_name, utcnow())
                except Exception:
                    logger.exception("Failed to set cooldown in DB")

                return result

            except Exception as e:
                logger.exception(f"Error in command {command_name}: {e}")

                # Don't set cooldown if command failed; send a friendly message
                embed = create_embed(
                    "❌ Command Error",
                    "An error occurred while executing this command. Please try again or contact an admin.",
                    discord.Color.red()
                )
                try:
                    if is_interaction:
                        try:
                            if not ctx_or_interaction.response.is_done():
                                await ctx_or_interaction.response.send_message(embed=embed, ephemeral=True)
                            else:
                                await ctx_or_interaction.followup.send(embed=embed, ephemeral=True)
                        except Exception:
                            # last resort: DM the user (best-effort)
                            try:
                                await ctx_or_interaction.user.send(embed=embed)
                            except Exception:
                                logger.exception("Failed to deliver error message to interaction user")
                    else:
                        await ctx_or_interaction.send(embed=embed)
                except Exception:
                    logger.exception("Failed to send command error message")

        return wrapper
    return decorator


def format_time_duration(delta: timedelta) -> str:
    """Format a timedelta into a readable string"""
    total_seconds = int(delta.total_seconds())
    
    if total_seconds < 60:
        return f"{total_seconds} seconds"
    elif total_seconds < 3600:
        minutes = total_seconds // 60
        seconds = total_seconds % 60
        if seconds > 0:
            return f"{minutes} minutes, {seconds} seconds"
        return f"{minutes} minutes"
    else:
        hours = total_seconds // 3600
        minutes = (total_seconds % 3600) // 60
        if minutes > 0:
            return f"{hours} hours, {minutes} minutes"
        return f"{hours} hours"


def get_ascii_art(art_type: str) -> str:
    """Get ASCII art for various occasions"""
    art_collection = {
        "civilization_start": """
    ╔══════════════════════════════════════╗
    ║        🏛️  CIVILIZATION BORN  🏛️        ║
    ║                                      ║
    ║    From humble beginnings arise      ║
    ║       great civilizations...        ║
    ║                                      ║
    ║         ⚡ ⭐ DESTINY AWAITS ⭐ ⚡        ║
    ╚══════════════════════════════════════╝
        """,
        
        "war_declaration": """
    ⚔️ ═══════════════════════════════════ ⚔️
       🔥 THE DRUMS OF WAR THUNDER 🔥
        
         Armies march to battle!
         Steel clashes with steel!
         Only one shall prevail!
         
    ⚔️ ═══════════════════════════════════ ⚔️
        """,
        
        "victory": """
    🏆 ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ 🏆
       
         ⭐ GLORIOUS VICTORY! ⭐
           The battle is won!
         
         "History is written by
          the victorious!"
       
    🏆 ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ 🏆
        """,
        
        "nuclear_blast": """
    ☢️ ████████████████████████████████ ☢️
      
       💥 NUCLEAR DEVASTATION 💥
      
         The atom is split!
         Cities turn to ash!
         The world trembles!
      
    ☢️ ████████████████████████████████ ☢️
        """,
        
        "black_market": """
    🕴️ ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 🕴️
      
        💀 BLACK MARKET DEALINGS 💀
         
          "Psst... Looking for
           something special?"
      
          💰 Gold for Power 💰
      
    🕴️ ░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░ 🕴️
        """,
        
        "alliance": """
    🤝 ╭─────────────────────────────────╮ 🤝
      │                                 │
      │    ⚖️ DIPLOMATIC ALLIANCE ⚖️     │
      │                                 │
      │     "United we stand,           │
      │      divided we fall"           │
      │                                 │
    🤝 ╰─────────────────────────────────╯ 🤝
        """,
        
        "technology": """
    🔬 ┌───────────────────────────────┐ 🔬
      │                               │
      │    ⚡ TECHNOLOGICAL LEAP ⚡     │
      │                               │
      │      Knowledge is power!      │
      │     Progress never stops!     │
      │                               │
    🔬 └───────────────────────────────┘ 🔬
        """
    }
    
    return art_collection.get(art_type, "")


def calculate_percentage_change(old_value: int, new_value: int) -> str:
    """Calculate and format percentage change between two values"""
    if old_value == 0:
        return "+∞%" if new_value > 0 else "0%"
        
    change = ((new_value - old_value) / old_value) * 100
    
    if change > 0:
        return f"+{change:.1f}%"
    else:
        return f"{change:.1f}%"


def get_civilization_rank(power_score: int) -> tuple[str, str]:
    """Get civilization rank and title based on power score"""
    if power_score < 500:
        return "Hamlet", "🏘️"
    elif power_score < 1500:
        return "Village", "🏡"
    elif power_score < 3000:
        return "Town", "🏘️"
    elif power_score < 6000:
        return "City", "🏙️"
    elif power_score < 12000:
        return "City-State", "🏛️"
    elif power_score < 25000:
        return "Kingdom", "👑"
    elif power_score < 50000:
        return "Empire", "⚜️"
    elif power_score < 100000:
        return "Superpower", "🌟"
    else:
        return "Galactic Empire", "🌌"


def get_happiness_status(happiness: int) -> tuple[str, str]:
    """Get happiness status description and emoji"""
    if happiness >= 90:
        return "Ecstatic", "🤩"
    elif happiness >= 80:
        return "Very Happy", "😄"
    elif happiness >= 70:
        return "Happy", "😊"
    elif happiness >= 60:
        return "Content", "😐"
    elif happiness >= 50:
        return "Neutral", "😑"
    elif happiness >= 40:
        return "Unhappy", "😞"
    elif happiness >= 30:
        return "Very Unhappy", "😢"
    elif happiness >= 20:
        return "Miserable", "😭"
    else:
        return "Revolt Risk", "😡"


def get_hunger_status(hunger: int) -> tuple[str, str]:
    """Get hunger status description and emoji"""
    if hunger <= 10:
        return "Well Fed", "😋"
    elif hunger <= 25:
        return "Satisfied", "🙂"
    elif hunger <= 50:
        return "Hungry", "😕"
    elif hunger <= 75:
        return "Very Hungry", "😰"
    else:
        return "Starving", "💀"


def get_military_strength_description(soldiers: int, spies: int, tech_level: int) -> str:
    """Get description of military strength"""
    total_strength = soldiers + (spies * 2) + (tech_level * 50)
    
    if total_strength < 100:
        return "Defenseless"
    elif total_strength < 300:
        return "Weak"
    elif total_strength < 600:
        return "Modest"
    elif total_strength < 1200:
        return "Strong"
    elif total_strength < 2500:
        return "Formidable"
    elif total_strength < 5000:
        return "Mighty"
    else:
        return "Legendary"


def validate_user_mention(mention: str) -> Optional[str]:
    """Extract user ID from mention string"""
    if mention.startswith('<@') and mention.endswith('>'):
        user_id = mention[2:-1]
        if user_id.startswith('!'):
            user_id = user_id[1:]
        return user_id
    return None


def get_resource_efficiency_bonus(ideology: str, action_type: str) -> float:
    """Get resource efficiency bonus based on ideology and action type"""
    ideology_bonuses = {
        "fascism": {
            "military": 1.15,
            "resource_extraction": 1.05
        },
        "democracy": {
            "trade": 1.20,
            "happiness": 1.15,
            "taxation": 1.10
        },
        "communism": {
            "production": 1.15,
            "citizen_efficiency": 1.10
        },
        "theocracy": {
            "happiness": 1.10,
            "propaganda": 1.15
        },
        "anarchy": {
            "chaos_resistance": 1.25,
            "unpredictability": 2.0
        }
    }
    
    return ideology_bonuses.get(ideology, {}).get(action_type, 1.0)


def format_civilization_summary(civ_data: dict) -> str:
    """Format a civilization summary for display"""
    resources = civ_data.get('resources', {})
    population = civ_data.get('population', {})
    military = civ_data.get('military', {})

    gold = resources.get('gold', 0)
    citizens = population.get('citizens', 0)
    happiness = population.get('happiness', 50)
    soldiers = military.get('soldiers', 0)
    tech_level = military.get('tech_level', 0)

    power_score = (
        sum(resources.values()) + 
        citizens * 2 + 
        soldiers * 5 + 
        tech_level * 100
    )
    
    rank, rank_emoji = get_civilization_rank(power_score)
    happiness_status, happiness_emoji = get_happiness_status(happiness)

    return (
        f"{rank_emoji} **{civ_data.get('name','Unknown')}** ({rank})\n"
        f"💰 {format_number(gold)} Gold | 👤 {format_number(citizens)} Citizens | {happiness_emoji} {happiness_status}\n"
        f"⚔️ Soldiers: {format_number(soldiers)} | 🔬 Tech Level: {tech_level} | Power: {format_number(power_score)}"
    )


def create_progress_bar(current: int, maximum: int, length: int = 10) -> str:
    """Create a visual progress bar"""
    if maximum <= 0:
        return "▓" * length
        
    filled = int((current / maximum) * length)
    filled = max(0, min(length, filled))
    
    bar = "▓" * filled + "░" * (length - filled)
    return f"[{bar}] {current}/{maximum}"


def get_random_flavor_text(category: str) -> str:
    """Get random flavor text for various situations"""
    flavor_texts = {
        "victory": [
            "Victory belongs to the bold!",
            "Another triumph for the history books!",
            "The sweet taste of victory!",
            "Glory to the victorious!",
            "Conquest achieved!"
        ],
        "defeat": [
            "Even the mighty can fall...",
            "A temporary setback!",
            "Defeat is but a lesson in disguise.",
            "The wheel of fortune turns...",
            "Rise again, stronger than before!"
        ],
        "trade": [
            "Commerce is the lifeblood of civilization!",
            "A deal beneficial to all!",
            "Trade winds blow favorably!",
            "Prosperity through cooperation!",
            "The market is pleased!"
        ],
        "diplomacy": [
            "The pen truly is mightier than the sword.",
            "Diplomacy opens new possibilities!",
            "Words can move mountains!",
            "Peace through understanding!",
            "A new chapter in international relations!"
        ]
    }
    
    import random
    return random.choice(flavor_texts.get(category, ["Fortune favors the prepared!"]))


class CooldownManager:
    """Advanced cooldown management for complex scenarios"""
    
    def __init__(self, db):
        self.db = db
        
    def set_dynamic_cooldown(self, user_id: str, command: str, base_minutes: int, modifiers: dict = None):
        """Set cooldown with dynamic modifiers"""
        final_minutes = base_minutes
        
        if modifiers:
            # Apply ideology modifiers
            if modifiers.get('ideology') == 'fascism' and 'military' in command:
                final_minutes = int(final_minutes * 0.8)  # 20% faster military actions
            elif modifiers.get('ideology') == 'democracy' and 'trade' in command:
                final_minutes = int(final_minutes * 0.9)  # 10% faster trade
                
            # Apply tech level modifiers
            tech_level = modifiers.get('tech_level', 1)
            if tech_level >= 5:
                final_minutes = int(final_minutes * 0.9)  # Advanced tech reduces cooldowns
                
        # Database records use-times, not durations; stash the duration
        # so get_cooldown_with_context can compute the expiry.
        self._durations = getattr(self, "_durations", {})
        self._durations[(str(user_id), command)] = final_minutes
        self.db.set_command_cooldown(user_id, command, utcnow())
        
    def get_cooldown_with_context(self, user_id: str, command: str) -> dict:
        """Get cooldown information with additional context"""
        last_used = self.db.get_command_cooldown(user_id, command)
        if not last_used:
            return {"on_cooldown": False}
        minutes = getattr(self, "_durations", {}).get(
            (str(user_id), command), 0)
        expiry = parse_iso_utc(last_used) + timedelta(minutes=minutes)

        time_left = expiry - utcnow()
        
        if time_left.total_seconds() <= 0:
            return {"on_cooldown": False}
            
        return {
            "on_cooldown": True,
            "time_left": time_left,
            "formatted_time": format_time_duration(time_left),
            "expires_at": expiry
        }


# ----- NEW: Diminishing returns on territory size -----
def get_territory_modifier(land_size: int) -> float:
    """
    Diminishing returns on land size for resource generation.
    Now scales much faster and caps at 5.0 (was 2.0).
    """
    if land_size <= 0:
        return 1.0
    # Use log10 with a higher coefficient: 0.8 * log10(land_size / 1000 + 1)
    factor = 0.8 * math.log10(land_size / 1000 + 1)
    return min(1.0 + factor, 3.0)   # cap at 2.5x

# ---------- DAILY LIMIT (DISABLED) ----------
# You said you don't want daily command limits, so this decorator is a no-op.
# It exists only so imports in economy.py/military.py don't break.

def daily_limit_decorator(command_name: str = None):
    """No-op decorator. Kept for import compatibility — does NOT enforce any limit."""
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        async def wrapper(self, *args, **kwargs):
            return await func(self, *args, **kwargs)
        return wrapper
    return decorator


# ---------- friendly command-error messages (Phase 4 polish) ----------
# Pure formatting helpers used by main.py's on_command_error /
# on_app_command_error. They live here (not main.py) so tests can import
# them without main.py's side effects (log file, dashboard, cog imports).
# Each returns (message, unexpected): when unexpected is True the caller
# should log the traceback; the message itself never contains exception
# text, so internals (DB errors, tokens in URLs, ...) can't leak to users.


class NoCivilizationError(Exception):
    """Raise when a command needs a civilization the player doesn't have.

    NOTE: no command raises this yet — existing cogs still send their own
    "You need to start a civilization first!" messages inline. The global
    error handlers already understand it (including when discord.py wraps
    it in CommandInvokeError), so cogs can migrate to `raise
    NoCivilizationError()` / `raise NoCivilizationError(target=True)`
    whenever convenient.
    """

    def __init__(self, target: bool = False):
        self.target = target
        super().__init__("target has no civilization" if target
                         else "user has no civilization")


def humanize_cooldown(retry_after: float) -> str:
    """65.2 -> '1m 6s', 0.4 -> '1s', 3661 -> '1h 1m' (always rounds up)."""
    total = max(1, math.ceil(retry_after or 0))
    if total < 60:
        return f"{total}s"
    if total < 3600:
        minutes, seconds = divmod(total, 60)
        return f"{minutes}m {seconds}s" if seconds else f"{minutes}m"
    hours, minutes = divmod(total // 60, 60)
    return f"{hours}h {minutes}m" if minutes else f"{hours}h"


def _clean_echo(value, limit: int = 40) -> str:
    """User input echoed back in an error: one line, no backticks, capped."""
    text = str(value or "").replace("`", "'").splitlines()[0].strip() \
        if str(value or "").strip() else ""
    return text[:limit] + ("…" if len(text) > limit else "")


def _usage_suffix(usage) -> str:
    return f"\nUsage: `{usage}`" if usage else \
        "\nUse `.warhelp` to browse commands and usage."


def _permission_names(error) -> str:
    names = getattr(error, "missing_permissions", None) or []
    pretty = [str(n).replace("_", " ") for n in names]
    return ", ".join(pretty) if pretty else "the required permissions"


def _no_civ_message(error: NoCivilizationError) -> str:
    if error.target:
        return "❌ That player doesn't have a civilization yet."
    return ("❌ You don't have a civilization yet!\n"
            "Start one with `.start <name>`.")


_NOT_FOUND_KINDS = (
    (commands.MemberNotFound, "member"),
    (commands.UserNotFound, "user"),
    (commands.ChannelNotFound, "channel"),
    (commands.RoleNotFound, "role"),
    (commands.EmojiNotFound, "emoji"),
    (commands.MessageNotFound, "message"),
    (commands.ThreadNotFound, "thread"),
    (commands.GuildNotFound, "server"),
    (commands.ScheduledEventNotFound, "scheduled event"),
)


def _max_concurrency_message(error) -> str:
    per = getattr(getattr(error, "per", None), "name", "default")
    scope = {"user": "per person", "member": "per person",
             "guild": "in this server", "channel": "in this channel",
             "category": "in this category", "role": "per role",
             }.get(per, "at once")
    number = getattr(error, "number", 1)
    if number and number > 1:
        return (f"⏳ That command is busy — it can only run "
                f"**{number} times {scope}** at once. "
                "Wait for the current run to finish, then try again.")
    return (f"⏳ That command is already running {scope}. "
            "Wait for it to finish, then try again.")


def _describe_discord_error(error):
    """Friendly (message, unexpected) for raw discord.py errors a
    command body can raise (they arrive wrapped in
    CommandInvokeError), or None if not one of those. Discord's
    own error text is never echoed."""
    if isinstance(error, commands.MaxConcurrencyReached):
        return _max_concurrency_message(error), False
    if isinstance(error, discord.Forbidden):
        return ("❌ Discord won't let me do that here — I'm missing "
                "access to that channel/user, or my DMs to them are "
                "blocked. A server admin may need to check my roles "
                "and channel permissions."), False
    if isinstance(error, discord.NotFound):
        return ("❌ That message, channel or user disappeared "
                "before I could finish. Try the command again."), False
    if isinstance(error, discord.HTTPException):
        status = getattr(error, "status", None)
        if status == 429:
            return ("⏳ Discord is rate-limiting me right now. "
                    "Give it a few seconds and try again."), False
        if isinstance(status, int) and status >= 500:
            return ("❌ Discord is having trouble on its end "
                    f"({status}). Try again in a moment."), False
        return ("❌ Discord rejected that request. "
                "Try again in a moment."), True
    if isinstance(error, (asyncio.TimeoutError, TimeoutError)):
        return ("⏳ That took too long and timed out. "
                "Try again — if it keeps happening, the game "
                "database may be slow right now."), False
    return None


def conversational_non_command(content, bot_id, command_names):
    """True when a message is chat for the advisor, not a command.

    The command prefix is when_mentioned_or('.'), so without this
    "@NationBot check out my nation" parses "check" as a command
    and posts CommandNotFound suggestions ON TOP of the advisor's
    conversational reply. Rules:
    - Mention + first word is a real command/alias -> command.
    - Mention + anything else (or nothing) -> conversation.
    - ".word ..." where word is unknown and followed by 2+ more
      words -> a sentence, not a typo, unless word is a very close
      match to a real command (".atack british empire" still gets
      suggestions). Single ".typo" always gets suggestions.
    """
    text = (content or "").strip()
    if not text:
        return False
    names = {str(n).lower() for n in (command_names or ())}
    if bot_id:
        match = re.match(rf"^<@!?{re.escape(str(bot_id))}>\s*(.*)$",
                         text, re.DOTALL)
        if match:
            rest = match.group(1).strip()
            if not rest:
                return True
            first = rest.split()[0].strip(".,!?").lstrip(".").lower()
            return first not in names
    if text.startswith(".") and not text.startswith(".."):
        parts = text[1:].split()
        if len(parts) >= 3:
            attempted = parts[0].strip(".,!?").lower()
            if attempted in names:
                return False
            best = max(
                (difflib.SequenceMatcher(None, attempted, name).ratio()
                 for name in names), default=0.0)
            return best < 0.85
    return False


def describe_command_error(error, *, usage=None, suggestions=(),
                           invoked_with=None):
    """(message, unexpected) for a prefix/hybrid command error."""
    # discord.py wraps anything raised inside a command body.
    if isinstance(error, commands.HybridCommandError):
        error = error.original
    if isinstance(error, commands.CommandInvokeError):
        original = error.original
        if is_quota_error(original):
            return QUOTA_MESSAGE, False
        if isinstance(original, NoCivilizationError):
            return _no_civ_message(original), False
        described = _describe_discord_error(original)
        if described is not None:
            return described
        if isinstance(original, commands.CommandError):
            return describe_command_error(
                original, usage=usage, suggestions=suggestions,
                invoked_with=invoked_with)
        return ("❌ Something went wrong while running that command. "
                "Please try again.", True)
    if is_quota_error(error):
        return QUOTA_MESSAGE, False
    if isinstance(error, NoCivilizationError):
        return _no_civ_message(error), False
    described = _describe_discord_error(error)
    if described is not None:
        return described
    if isinstance(error, commands.CommandNotFound):
        attempted = _clean_echo(invoked_with)
        lines = [f"❌ Command `.{attempted}` not found."] if attempted \
            else ["❌ That command was not found."]
        if suggestions:
            lines.append("Did you mean:")
            lines += [f"• `/{name}` or `.{name}`" for name in suggestions]
        lines.append("Use `.warhelp` to browse commands.")
        return "\n".join(lines), False
    if isinstance(error, commands.MissingRequiredArgument):
        param = getattr(getattr(error, "param", None), "name", "argument")
        return (f"❌ Missing required argument: `{param}`."
                + _usage_suffix(usage)), False
    if isinstance(error, commands.TooManyArguments):
        return ("❌ Too many arguments for that command."
                + _usage_suffix(usage)), False
    for exc_type, kind in _NOT_FOUND_KINDS:
        if isinstance(error, exc_type):
            arg = _clean_echo(getattr(error, "argument", ""))
            shown = f" `{arg}`" if arg else ""
            return (f"❌ Couldn't find that {kind}{shown}. "
                    "Check the name/mention and try again."
                    + _usage_suffix(usage)), False
    if isinstance(error, commands.RangeError):
        lo, hi = error.minimum, error.maximum
        bounds = (f" between {lo} and {hi}" if lo is not None and hi is not None
                  else f" of at least {lo}" if lo is not None
                  else f" of at most {hi}" if hi is not None else "")
        return (f"❌ That value is out of range — it must be{bounds}."
                + _usage_suffix(usage)), False
    if isinstance(error, commands.BadLiteralArgument):
        choices = ", ".join(f"`{_clean_echo(c)}`" for c in error.literals)
        return (f"❌ Invalid choice. Pick one of: {choices}."
                + _usage_suffix(usage)), False
    if isinstance(error, commands.ConversionError):
        # error.original is the converter's exception — never echo it.
        return ("❌ I couldn't understand one of those values."
                + _usage_suffix(usage)), False
    if isinstance(error, commands.UserInputError):
        # BadArgument and friends: discord.py's own text can embed the
        # raw input/converter detail, so keep ours generic + usage.
        return ("❌ I couldn't understand one of those values. "
                "Check the argument types (numbers, mentions, names)."
                + _usage_suffix(usage)), False
    if isinstance(error, commands.BotMissingPermissions):
        return (f"❌ I need these permissions to do that: "
                f"**{_permission_names(error)}**. "
                "Ask a server admin to grant them."), False
    if isinstance(error, commands.MissingPermissions):
        return (f"❌ You need these permissions to use that command: "
                f"**{_permission_names(error)}**."), False
    if isinstance(error, (commands.BotMissingRole,
                          commands.BotMissingAnyRole)):
        return "❌ I'm missing a role I need to do that.", False
    if isinstance(error, (commands.MissingRole, commands.MissingAnyRole)):
        return "❌ You're missing a role required for that command.", False
    if isinstance(error, commands.NoPrivateMessage):
        return "❌ That command can only be used in a server, not DMs.", False
    if isinstance(error, commands.PrivateMessageOnly):
        return "❌ That command can only be used in DMs.", False
    if isinstance(error, commands.DisabledCommand):
        return "❌ That command is currently disabled.", False
    if isinstance(error, commands.CommandOnCooldown):
        return (f"⏳ This command is on cooldown. "
                f"Try again in **{humanize_cooldown(error.retry_after)}**."), False
    if isinstance(error, commands.CheckFailure):
        return "❌ You don't have permission to use that command.", False
    return ("❌ Something went wrong while running that command. "
            "Please try again.", True)


def describe_app_command_error(error, *, usage=None):
    """(message, unexpected) for a slash-command error."""
    if isinstance(error, app_commands.CommandInvokeError):
        original = error.original
        if is_quota_error(original):
            return QUOTA_MESSAGE, False
        if isinstance(original, NoCivilizationError):
            return _no_civ_message(original), False
        described = _describe_discord_error(original)
        if described is not None:
            return described
        if isinstance(original, app_commands.AppCommandError):
            return describe_app_command_error(original, usage=usage)
        return ("❌ That command failed while executing. "
                "Please try again.", True)
    if is_quota_error(error):
        return QUOTA_MESSAGE, False
    if isinstance(error, NoCivilizationError):
        return _no_civ_message(error), False
    described = _describe_discord_error(error)
    if described is not None:
        return described
    if isinstance(error, app_commands.CommandOnCooldown):
        return (f"⏳ This command is on cooldown. "
                f"Try again in **{humanize_cooldown(error.retry_after)}**."), False
    if isinstance(error, app_commands.BotMissingPermissions):
        return (f"❌ I need these permissions to do that: "
                f"**{_permission_names(error)}**. "
                "Ask a server admin to grant them."), False
    if isinstance(error, app_commands.MissingPermissions):
        return (f"❌ You need these permissions to use that command: "
                f"**{_permission_names(error)}**."), False
    if isinstance(error, (app_commands.MissingRole,
                          app_commands.MissingAnyRole)):
        return "❌ You're missing a role required for that command.", False
    if isinstance(error, app_commands.TransformerError):
        suffix = f"\nUsage: `{usage}`" if usage else ""
        return ("❌ I couldn't understand one of those values. "
                "Check the options and try again." + suffix), False
    if isinstance(error, app_commands.CheckFailure):
        return "❌ You don't have permission to use that command.", False
    return ("❌ Something went wrong while running that slash command. "
            "Please try again.", True)
