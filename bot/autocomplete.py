"""Shared slash-command autocomplete (QoL round, 2026-12-28).

Dot commands stay primary; slash users typing a nation/province
name used to get zero help and had to know the exact spelling.
These helpers feed ``@app_commands.autocomplete`` on the commands
where a wrong name is the #1 failure (justify/declare/attack/
traderoute/embargo/annexland/puppet/card/expand).

Rules: at most 25 choices (Discord cap), choice name/value both
<=100 chars, never raise (autocomplete errors are silent in the
client, so a failure just means "no suggestions"), and read only
bulk-cached collections so a keystroke never becomes a DB scan.
"""
import asyncio

from discord import app_commands

MAX_CHOICES = 25


def _rank(current, names):
    """Names matching `current`, best first: exact prefix, then
    word-prefix, then substring; alphabetical inside each tier."""
    needle = (current or "").strip().lower()
    if not needle:
        return sorted(names, key=str.lower)
    tiers = ([], [], [])
    for name in names:
        low = name.lower()
        if low.startswith(needle):
            tiers[0].append(name)
        elif any(word.startswith(needle)
                 for word in low.replace("-", " ").split()):
            tiers[1].append(name)
        elif needle in low:
            tiers[2].append(name)
    out = []
    for tier in tiers:
        out.extend(sorted(tier, key=str.lower))
    return out


def nation_choices(civs, current, exclude_id=None):
    """Pure: [{civ dict}] + typed text -> [Choice]. Bots are
    labelled with tier + province count so slash users can tell
    a HARD empire from a player at a glance; value is the exact
    nation name the dot command would accept."""
    by_name = {}
    for civ in civs or []:
        if not isinstance(civ, dict):
            continue
        name = civ.get("name")
        if not name or not isinstance(name, str):
            continue
        if exclude_id is not None and \
                str(civ.get("user_id")) == str(exclude_id):
            continue
        # Union members share one name; suggest it once.
        by_name.setdefault(name, civ)
    choices = []
    for name in _rank(current, list(by_name))[:MAX_CHOICES]:
        civ = by_name[name]
        provinces = len(civ.get("owned_territories") or [])
        if civ.get("is_bot"):
            tier = str(civ.get("bot_tier") or "").upper()
            label = f"{name} 🤖 {tier} · {provinces} provinces"
        else:
            label = f"{name} · {provinces} provinces"
        choices.append(app_commands.Choice(
            name=label[:100], value=name[:100]))
    return choices


def province_choices(current, provinces=None):
    """Pure: province-name suggestions for .expand-style args."""
    if provinces is None:
        from bot.regions import ALL_PROVINCES
        provinces = ALL_PROVINCES
    return [app_commands.Choice(name=name[:100], value=name[:100])
            for name in _rank(current, list(provinces))[:MAX_CHOICES]]


async def nation_autocomplete(bot, interaction, current,
                              exclude_self=True):
    """Cog-ready wrapper: bulk-cached civs, exclude the typist
    (unless the command makes sense on yourself, e.g. .card)."""
    try:
        civs = await asyncio.to_thread(
            bot.db.get_all_civilizations)
    except Exception:
        return []
    return nation_choices(
        civs, current,
        exclude_id=(getattr(interaction.user, "id", None)
                    if exclude_self else None))


async def province_autocomplete(interaction, current):
    try:
        return province_choices(current)
    except Exception:
        return []
