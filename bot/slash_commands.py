"""Discord slash-command budget guard.

Discord allows at most 100 global chat-input (slash) commands per
application (top-level; group subcommands are nested and do not each
consume a slot).  Exceeding it makes ``tree.sync()`` fail, which can
leave newly added slash commands (e.g. /ping, /tactics) invisible.

Audit at time of writing: 56 top-level app commands from 201 prefix
commands, so the limit is NOT currently exceeded in code.  This module
is a guardrail so it never silently becomes exceeded: before any sync
we prune the app-command tree to ``MAX_SLASH_COMMANDS`` (95, a safe
margin under 100), keeping ``SLASH_PRIORITY`` commands first.

Pruning only removes the *slash* registration.  Every command remains
available via the '.' prefix, because prefix commands live on the bot,
not on the app-command tree.
"""
import logging

logger = logging.getLogger(__name__)

# Discord hard limit is 100 global chat-input commands; stay under it.
DISCORD_SLASH_LIMIT = 100
MAX_SLASH_COMMANDS = 95

# Kept first when pruning is ever needed, in this order.  Core /
# onboarding / diagnostics first, then the main game loops.  Anything
# not listed is kept after these (alphabetically) until the cap.
SLASH_PRIORITY = (
    # Diagnostics / help / admin sync must always survive.
    "ping", "tactics", "formations", "campaign", "warfilm", "warhelp", "sync",
    # Core identity / overview / map.
    "status", "overview", "map", "leaderboard", "tutorial",
    "daily", "color", "flag",
    # Military / war.
    "wars", "warpreview", "lastbattle", "warname",
    # Diplomacy essentials.
    "ally", "allies", "acceptally", "rejectally", "break",
    "leavealliance", "pact", "trade",
    "accepttrade", "rejecttrade", "send", "mail", "inbox",
    "ceasefire", "acceptpeace", "rejectpeace", "peaceinfo",
    "coalition",
    # Economy / store / market.
    "store", "inventory", "market", "auction", "blackmarket",
    "marketinfo",
    # Progression.
    "quests", "questclaim", "achievements", "prestige",
    "techtree", "wonders", "season", "seasonclaim", "event",
    # Espionage.
    "spy", "spyname",
)
_SLASH_PRIORITY_SET = frozenset(SLASH_PRIORITY)


def prune_app_commands(tree, max_commands=MAX_SLASH_COMMANDS):
    """Trim ``tree`` to at most ``max_commands`` top-level commands.

    Returns ``(kept_names, pruned_names)``.  Priority commands are
    kept first (in SLASH_PRIORITY order), then the rest
    alphabetically.  Only slash registrations are removed; prefix
    commands are unaffected.
    """
    commands = list(tree.get_commands())
    if len(commands) <= max_commands:
        return [c.name for c in commands], []

    def rank(cmd):
        if cmd.name in _SLASH_PRIORITY_SET:
            return (0, SLASH_PRIORITY.index(cmd.name))
        return (1, cmd.name)

    ordered = sorted(commands, key=rank)
    keep = ordered[:max_commands]
    pruned = ordered[max_commands:]
    for cmd in pruned:
        tree.remove_command(cmd.name)
    pruned_names = [c.name for c in pruned]
    logger.warning(
        "Slash-command budget: %d top-level app commands exceeds "
        "safe cap %d (Discord limit %d); pruned %d slash "
        "registrations (prefix '.' versions still work): %s",
        len(commands), max_commands, DISCORD_SLASH_LIMIT,
        len(pruned_names), ", ".join(pruned_names))
    return [c.name for c in keep], pruned_names


def describe_sync_error(exc):
    """Human-readable sync failure, calling out the 100-command limit.

    Discord error 30032 = "Maximum number of application commands
    reached".  Returns a string suitable for logs and .sync replies.
    """
    code = getattr(exc, "code", None)
    text = str(exc)
    if code == 30032 or "30032" in text or (
            "maximum" in text.lower() and "command" in text.lower()):
        return (
            "Discord slash-command limit reached (100 global "
            "chat-input commands, error 30032). The app-command "
            "tree must be pruned to <=95 before syncing; prefix "
            "'.' commands are unaffected. Original error: "
            f"{exc}")
    return f"Slash command sync failed: {exc}"
