"""Guild-join welcome message (Aahil, 2026-12-28).

When NationBot is added to a server it says hello once, in the
best channel it can post in: the guild's system channel if
sendable, else a general/welcome-ish text channel, else the
first sendable text channel.  Missing permissions never crash
the join handler — candidates are tried in order and failures
are logged, not raised.  Fires only on the guild-join event,
never on reconnect/ready, so no spam.
"""
import logging

import discord

logger = logging.getLogger(__name__)

_PREFERRED_NAMES = ("general", "welcome", "chat", "lobby", "main",
                    "announcements", "bot-commands", "commands")


def welcome_embed(guild_name=None):
    title = "👋 Hey! Welcome to NationBot"
    if guild_name:
        title += f", {guild_name}!"
    embed = discord.Embed(
        title=title,
        description=(
            "Build your own nation on a **real world map**, grow "
            "your economy and army, ally (or betray) your friends, "
            "and conquer **historic empires** — the British Empire, "
            "Soviet Union, Ottoman Empire and more are already on "
            "the map, waiting."),
        color=discord.Color.green())
    embed.add_field(
        name="🚀 Get started",
        value=(
            "1. **`.start`** — found your nation and claim land\n"
            "2. **`.tutorial`** — learn the ropes in a minute\n"
            "3. **`.warhelp`** — every command, by category\n"
            "4. **`.updates`** — changelog + roadmap"),
        inline=False)
    embed.add_field(
        name="⌨️ Two ways to play",
        value=(
            "Dot commands are the main way (`.attack`, `.map`, "
            "`.move`). Every command also works as grouped slash: "
            "`/war`, `/economy`, `/diplomacy`, `/nation`, "
            "`/union`, `/industry`, `/hyper` and more."),
        inline=False)
    try:
        from bot.tunnel import stable_dashboard_url
        base = stable_dashboard_url()
    except Exception:
        base = None
    if base:
        embed.add_field(
            name="🌐 Play on the web too",
            value=(f"Interactive map + dashboard: {base}/app\n"
                   "Log in with `.link` — same nation, bigger map."),
            inline=False)
    embed.set_footer(text="Good luck, leader. The map won't conquer "
                          "itself. 🗺️")
    return embed


def _can_send(channel, me):
    try:
        perms = channel.permissions_for(me)
    except Exception:
        return False
    return bool(getattr(perms, "send_messages", False)
                and getattr(perms, "view_channel", True))


def _can_embed(channel, me):
    try:
        return bool(channel.permissions_for(me).embed_links)
    except Exception:
        return False


def candidate_channels(guild):
    """Sendable text channels, best first (system channel wins)."""
    me = getattr(guild, "me", None)
    ordered = []
    system = getattr(guild, "system_channel", None)
    if system is not None and _can_send(system, me):
        ordered.append(system)

    def rank(channel):
        name = (getattr(channel, "name", "") or "").lower()
        for i, pref in enumerate(_PREFERRED_NAMES):
            if pref in name:
                return (i, getattr(channel, "position", 0))
        return (len(_PREFERRED_NAMES),
                getattr(channel, "position", 0))

    rest = [c for c in (getattr(guild, "text_channels", None) or [])
            if c not in ordered and _can_send(c, me)]
    ordered.extend(sorted(rest, key=rank))
    return ordered


async def send_guild_welcome(guild):
    """Post the welcome embed; returns the channel used or None."""
    embed = welcome_embed(getattr(guild, "name", None))
    me = getattr(guild, "me", None)
    for channel in candidate_channels(guild):
        try:
            if _can_embed(channel, me):
                await channel.send(embed=embed)
            else:
                await channel.send(
                    "👋 Hey! Welcome to **NationBot** — build a "
                    "nation, conquer historic empires on a real "
                    "world map. Start with `.start`, learn with "
                    "`.tutorial`, commands in `.warhelp`, news in "
                    "`.updates`.")
            logger.info("Guild welcome sent in #%s (%s)",
                        getattr(channel, "name", "?"),
                        getattr(guild, "name", "?"))
            return channel
        except Exception:
            logger.warning(
                "Guild welcome failed in #%s (%s); trying next",
                getattr(channel, "name", "?"),
                getattr(guild, "name", "?"), exc_info=True)
            continue
    logger.info("No sendable channel for guild welcome in %s",
                getattr(guild, "name", "?"))
    return None
