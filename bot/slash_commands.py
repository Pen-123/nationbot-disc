"""Slash-command groups + budget guard.

Policy (Aahil, 2026-12-28): '.' prefix commands are the primary /
canonical interface — every command works with '.'.  Slash is
secondary and grouped: instead of ~70 individual top-level hybrid
slash commands (Discord caps global app commands at 100, and 25
subcommands per group), the hybrid app-command registrations are
re-homed under a handful of group commands (/war, /economy,
/diplomacy, ...) by organize_app_commands() before any sync.
Same callbacks, params, choices and autocomplete — only the slash
path changes (e.g. /move -> /economy move).  Prefix commands live
on the bot, not the app-command tree, and are never touched.

2026-12-28: 34 more dot commands promoted to hybrid
(declare/attack/peace/recruit/start/expand/...), 70 -> 104 under
7 groups; then the REST promoted too — union/industry/casino/
hyper/military/commerce groups added, 104 -> 217 hybrid
subcommands under 13 groups (+ /customize flageditor, since
/nation is at the 25 cap), every player-facing (and admin,
with its in-callback guards) command now has a slash form.  The
only prefix-only command left is BasicCommands' fallback .status,
shadowed by UnionCommands' hybrid status/profile hub.  Any future
hybrid not in COMMAND_GROUPS lands in /info so the top-level
count can never creep back up.
"""
import logging

from discord import app_commands

# group name -> (description, [hybrid command names])
SLASH_GROUPS = {
    "war": ("War: battles, tactics, peace terms", [
        "wars", "forcepeace", "lastbattle", "warpreview",
        "warname", "warhelp", "formations", "campaign",
        "warfilm", "tactics", "buildport",
        # promoted 2026-12-28 (dot forms unchanged)
        "declare", "attack", "peace", "siege", "stealthbattle",
        "navalattack", "airattack", "navalblockade", "stance",
        "navy", "airforce",
        # rest-in-slash round 2026-12-28
        "accept_peace", "force", "civilwar"]),
    "diplomacy": ("Allies, pacts, trade, peace offers", [
        "ally", "acceptally", "rejectally", "allies", "break",
        "leavealliance", "pact", "send", "trade", "accepttrade",
        "rejecttrade", "mail", "inbox", "simplepeace",
        "ceasefire", "peacedraft", "acceptpeace", "rejectpeace",
        "peaceinfo", "myoffers", "ceasefires", "breakceasefire",
        "coalition", "acceptcall", "rejectcall"]),
    "economy": ("Gold, store, market, auctions, moving", [
        "store", "blackmarket", "inventory", "marketinfo",
        "market", "daily", "move",
        "printgold", "inflation", "forge",
        "recruit", "tax", "work", "gather", "farm", "mine",
        "harvest", "lottery", "jobs",
        "industrial_banking",
        # Round 5: war bonds/loans 2026-12-28
        "bonds",
        # Round 6: trade companies 2026-12-28
        "company", "loan", "loans", "bank"]),
    "nation": ("Your nation, map and identity", [
        "status", "overview", "map", "color", "flag", "bots",
        "scout", "start", "rename", "territories", "expand",
        "states", "regions", "victory", "census",
        "reset", "ideology", "revolution", "cheerup",
        "festival", "cheer", "advertise", "immigration",
        "industrial_nationalize", "policy"]),
    # /nation is at Discord's 25-subcommand cap, so identity
    # customization that arrives later lives here instead of
    # crowding /progress or /info with off-topic entries.
    "customize": ("Design your nation's flag", [
        "flageditor", "buildings"]),
    "progress": ("Quests, tech, seasons, espionage", [
        "achievements", "quests", "questclaim", "prestige",
        "techtree", "wonders", "season", "seasonclaim", "event",
        "tutorial", "spy", "spyname", "counterintel",
        "packs", "openpacks",
        "synergies", "evolve", "activate", "deactivate",
        "cards", "buycard", "card",
        # Round 5: focus tree + decisions 2026-12-28
        "focus", "decisions",
        # Round 6: dynasties & heirs 2026-12-28 (/nation is full)
        "dynasty"]),
    "info": ("Help, updates, leaderboard, ping", [
        "ping", "updates", "leaderboard", "policieshelp",
        "indushelp", "sv", "svc", "cities",
        "timelapse", "worldevents", "advisor",
        # loop rounds 1-2: /war + /progress are at the 25 cap
        "research", "refugees", "crisis", "spectate", "livewar",
        # loop round 3
        "language", "corp", "link", "aiagents", "dashboard",
        "notifications", "tos", "pp"]),
    "admin": ("Bot-admin only", [
        "sync", "exportdb", "rust", "py",
        "alliancecheck", "revokefakevictory", "dbping",
        "fullreset", "era"]),
    "union": ("Unions: unite, annex, leave", [
        "unite", "acceptunite", "declineunite", "leave",
        "annex", "acceptannex", "declineannex"]),
    "industry": ("Industrial era: factories, railways, policy", [
        "industrial_start", "industrial_status",
        "industrial_build", "industrial_tech",
        "industrial_workers", "industrial_cleanup",
        "industrial_railway", "industrial_transport",
        "industrial_army", "industrial_policy",
        "industrial_import", "industrial_export",
        "industrial_steam", "industrial_mine",
        "industrial_hospital", "industrial_school",
        "industrial_law", "industrial_trade",
        "industrial_aid", "industrial_suppress",
        "industrial_bribe", "industrial_automate",
        "industrial_upgrade", "industrial_relief",
        "industrial_expand"]),
    "settlement": ("Justify, annex, puppets, duels, congress", [
        "justify", "annexland", "puppet", "independence",
        # alliance wars ride .pact; rivalries/rematches 2026-12-28
        "rivalry", "rematch",
        # Round 4: duels/tournaments/world congress 2026-12-28
        "duel", "tournament", "congress",
        # Round 6: playable rebels 2026-12-28 (/war is full)
        "rebels", "return", "appraise", "frontcompany"]),
    "casino": ("Gambling and street crime", [
        "slots", "blackjack", "extracards", "extragamble",
        "arrest", "rob"]),
    "hyper": ("Hyper items: nukes, shields, superweapons", [
        "laststand", "sacrifice", "mirror", "nuke",
        "obliterate", "shield", "luckystrike", "propaganda",
        "hiremercs", "boosttech", "mintgold", "superharvest",
        "superspy", "megainvent", "backstab", "bomb", "clone",
        "fakeflag", "glitch_protocol"]),
    "military": ("Train, build ships/planes, borders", [
        "train", "find", "addborder", "removeborder",
        "rectract", "retrieve", "borderinfo", "buildship",
        "buildplane", "tech", "trainboost",
        "rapidexpansion", "reclaim",
        # loop round 2: moving fleets/squadrons
        "fleet", "squadron", "autoattack"]),
    "commerce": ("Extra economy: jobs, coding, trading", [
        "extrainventory", "extrastore", "darkweb", "job",
        "extrawork", "code", "drill", "labor", "raidcaravan",
        "globaltrade", "investmentbank", "buytech", "drive",
        "sell", "buysoldiers", "burn", "corporation",
        "megaproject",
        # trade routes + embargoes (2026-12-28)
        "traderoute", "acceptroute", "rejectroute",
        "traderoutes", "embargo",
        "appraiser", "dropship"]),
}
COMMAND_GROUPS = {cmd: group
                  for group, (_desc, cmds) in SLASH_GROUPS.items()
                  for cmd in cmds}
FALLBACK_GROUP = "info"

# Discord rejects the WHOLE sync (400 / 50035) if any command,
# group or parameter description is outside 1-100 chars -- one
# 101-char description (customize buildings, 2026-12-31) took
# down auto-sync for every slash command.
MAX_DESCRIPTION_LENGTH = 100


def sanitize_description(text, fallback="NationBot command"):
    """Clamp a slash description into Discord's 1-100 window."""
    cleaned = " ".join(str(text or "").split())
    if not cleaned:
        cleaned = " ".join(str(fallback or "Command").split()) \
            or "Command"
    if len(cleaned) <= MAX_DESCRIPTION_LENGTH:
        return cleaned
    cut = cleaned[:MAX_DESCRIPTION_LENGTH - 1].rsplit(" ", 1)[0]
    return (cut or cleaned[:MAX_DESCRIPTION_LENGTH - 1]) + "…"


def sanitize_app_command(cmd):
    """Recursively clamp command/group/param/choice descriptions.

    Returns names of commands whose description was changed.
    Mutates in place; safe to run on every organize pass.
    """
    changed = []
    desc = sanitize_description(
        getattr(cmd, "description", None),
        fallback=getattr(cmd, "name", "Command"))
    if desc != getattr(cmd, "description", None):
        try:
            cmd.description = desc
            changed.append(cmd.name)
        except Exception:
            logger.warning("Could not clamp description of /%s",
                           getattr(cmd, "name", "?"))
    for param in getattr(cmd, "parameters", None) or []:
        pdesc = sanitize_description(
            getattr(param, "description", None),
            fallback=getattr(param, "name", "option"))
        if pdesc != getattr(param, "description", None):
            try:
                param.description = pdesc
            except Exception:
                logger.warning(
                    "Could not clamp parameter %s of /%s",
                    getattr(param, "name", "?"), cmd.name)
        for choice in getattr(param, "choices", None) or []:
            if len(choice.name) > MAX_DESCRIPTION_LENGTH:
                try:
                    choice.name = sanitize_description(choice.name)
                except Exception:
                    pass
    for sub in getattr(cmd, "commands", None) or []:
        changed.extend(sanitize_app_command(sub))
    return changed


def organize_app_commands(tree):
    """Re-home top-level hybrid app commands under group commands.

    Idempotent: already-grouped trees are left alone.  Returns
    (group_names, moved_names).  Only slash registrations move;
    '.' prefix commands are unaffected.
    """
    top = list(tree.get_commands())
    # Guard every pass, grouped or not: one >100-char description
    # rejects the entire Discord sync.
    for cmd in top:
        clamped = sanitize_app_command(cmd)
        if clamped:
            logger.warning(
                "Clamped over-long slash description(s) to %d "
                "chars: %s", MAX_DESCRIPTION_LENGTH,
                ", ".join(clamped))
    if top and all(c.name in SLASH_GROUPS for c in top):
        return [c.name for c in top], []
    groups = {}
    moved = []
    for cmd in top:
        if cmd.name in SLASH_GROUPS:
            groups[cmd.name] = cmd
            continue
        group_name = COMMAND_GROUPS.get(cmd.name)
        if group_name is None:
            logger.warning(
                "Slash command /%s not in COMMAND_GROUPS; "
                "filing under /%s (add it to bot/slash_commands.py)",
                cmd.name, FALLBACK_GROUP)
            group_name = FALLBACK_GROUP
        if group_name not in groups:
            desc = sanitize_description(
                SLASH_GROUPS[group_name][0], fallback=group_name)
            groups[group_name] = app_commands.Group(
                name=group_name, description=desc)
        tree.remove_command(cmd.name)
        groups[group_name].add_command(cmd)
        moved.append(cmd.name)
    for name, group in groups.items():
        if tree.get_command(name) is None:
            tree.add_command(group)
    if moved:
        # DEBUG only: organize runs after every cog at startup
        # (to stay under Discord's 100-command cap), and an INFO
        # line per cog buried the real startup logs. main.py
        # logs one summary once all cogs are loaded.
        logger.debug(
            "Slash groups: %d top-level group commands, %d "
            "subcommands re-homed (dot commands unchanged)",
            len(groups), len(moved))
    return sorted(groups), moved


logger = logging.getLogger(__name__)

# Discord hard limit is 100 global chat-input commands; stay under it.
DISCORD_SLASH_LIMIT = 100
MAX_SLASH_COMMANDS = 95

# Kept first when pruning is ever needed, in this order.  Core /
# onboarding / diagnostics first, then the main game loops.  Anything
# not listed is kept after these (alphabetically) until the cap.
SLASH_PRIORITY = tuple(SLASH_GROUPS)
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


# Discord auto-creates a PRIMARY_ENTRY_POINT command (type 4,
# usually "launch", handler=2 DISCORD_LAUNCH_ACTIVITY) when
# Activities are enabled. It is global-only, discord.py has no
# type for it, and it never appears in our tree -- so a plain
# tree.sync() bulk-overwrite omits it and Discord rejects the
# WHOLE sync: 400 / 50240 "You cannot remove this app's Entry
# Point command in a bulk update operation."
ENTRY_POINT_COMMAND_TYPE = 4
_ENTRY_POINT_FIELDS = (
    "id", "name", "name_localizations", "description",
    "description_localizations", "default_member_permissions",
    "default_permission", "dm_permission", "integration_types",
    "contexts", "nsfw", "handler")


def entry_point_payload(existing_commands):
    """Payload preserving Discord's Entry Point command, or None.

    ``existing_commands`` is the raw list from Get Global
    Application Commands. Only writable fields are carried over
    (application_id/guild_id/version/options dropped); id, type
    and handler are kept so Discord updates it in place instead
    of treating the bulk overwrite as a removal.
    """
    for cmd in existing_commands or []:
        if not isinstance(cmd, dict):
            continue
        if cmd.get("type") != ENTRY_POINT_COMMAND_TYPE:
            continue
        payload = {field: cmd[field] for field in _ENTRY_POINT_FIELDS
                   if field in cmd}
        payload["type"] = ENTRY_POINT_COMMAND_TYPE
        payload.setdefault("name", "launch")
        payload.setdefault("description", "Launch the activity")
        payload.setdefault("handler", 2)
        return payload
    return None


async def sync_app_commands(tree, guild=None):
    """tree.sync() that cannot drop the Activity Entry Point.

    Guild syncs are unaffected (Entry Point is global-only) and
    go straight through tree.sync. Global syncs first fetch the
    existing global commands; if a type-4 Entry Point exists,
    the bulk overwrite is sent raw with that command re-included
    untouched. Without one, plain tree.sync() as before.
    Returns the synced command list (raw dicts on the raw path;
    callers only use len()).
    """
    if guild is not None:
        return await tree.sync(guild=guild)
    client = getattr(tree, "client", None)
    application_id = getattr(client, "application_id", None)
    http = getattr(tree, "_http", None) or getattr(client, "http", None)
    if application_id is None or http is None:
        return await tree.sync()
    try:
        existing = await http.get_global_commands(application_id)
    except Exception:
        # Fetch failed: a plain sync either works (no Entry
        # Point) or is rejected 50240 without deleting anything.
        logger.warning(
            "Could not fetch existing global commands before "
            "sync; falling back to plain tree.sync()",
            exc_info=True)
        return await tree.sync()
    entry = entry_point_payload(existing)
    if entry is None:
        return await tree.sync()
    commands = tree.get_commands()
    translator = getattr(tree, "translator", None)
    if translator:
        payload = [await cmd.get_translated_payload(tree, translator)
                   for cmd in commands]
    else:
        payload = [cmd.to_dict(tree) for cmd in commands]
    payload.append(entry)
    logger.info(
        "Preserving Entry Point command /%s (type 4) in global "
        "bulk sync", entry["name"])
    return await http.bulk_upsert_global_commands(
        application_id, payload=payload)


def describe_sync_error(exc):
    """Human-readable sync failure, calling out the 100-command limit.

    Discord error 30032 = "Maximum number of application commands
    reached".  Returns a string suitable for logs and .sync replies.
    """
    code = getattr(exc, "code", None)
    text = str(exc)
    if code == 50240 or "50240" in text:
        return (
            "Discord rejected the bulk sync because it would "
            "remove the Activity Entry Point command (error "
            "50240). sync_app_commands() preserves it; if this "
            "still appears the running code predates that fix -- "
            "redeploy/restart, then .sync again. Prefix '.' "
            f"commands are unaffected. Original error: {exc}")
    if code == 30032 or "30032" in text or (
            "maximum" in text.lower() and "command" in text.lower()):
        return (
            "Discord slash-command limit reached (100 global "
            "chat-input commands, error 30032). The app-command "
            "tree must be pruned to <=95 before syncing; prefix "
            "'.' commands are unaffected. Original error: "
            f"{exc}")
    return f"Slash command sync failed: {exc}"
