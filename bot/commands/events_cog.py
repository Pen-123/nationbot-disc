"""Interactive choice events cog: .event

Core logic (definitions, cooldown, idempotent resolution, view) lives
in bot/events.py so EventManager's random loop can offer the same
events; this cog is just the player-facing command. Coordinator:
register EventsCog in main.py alongside QuestsCog/AchievementsCog.
"""
import asyncio
import logging

from discord.ext import commands

from bot.utils import parse_iso_utc, utcnow
from bot.events import (
    CHOICE_EVENT_TIMEOUT_SECONDS,
    ChoiceEventView,
    choice_event_embed,
    resolution_text,
    resolve_choice_event,
    start_choice_event,
)

logger = logging.getLogger(__name__)


def _cooldown_text(seconds):
    hours, rem = divmod(max(0, int(seconds)), 3600)
    minutes = rem // 60
    if hours:
        return f"{hours}h {minutes}m"
    return f"{max(1, minutes)}m"


class EventsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def _resolve(self, user_id, instance_id, choice_id):
        resolution = await asyncio.to_thread(
            resolve_choice_event, self.db, user_id, instance_id, choice_id)
        civ_manager = getattr(self.bot, "civ_manager", None)
        if civ_manager is not None:
            civ_manager._invalidate_civ(user_id)
        return resolution

    @commands.hybrid_command(
        name="event",
        description="Face an interactive event and choose your response")
    async def event(self, ctx):
        user_id = str(ctx.author.id)
        result = await asyncio.to_thread(start_choice_event, self.db, user_id)

        prefix = ""
        expired = result.get("expired_resolution") or {}
        if expired.get("status") == "resolved":
            prefix = resolution_text({**expired, "timed_out": True}) + "\n\n"
            civ_manager = getattr(self.bot, "civ_manager", None)
            if civ_manager is not None:
                civ_manager._invalidate_civ(user_id)

        status = result.get("status")
        if status == "no_civilization":
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        if status == "cooldown":
            ready_ts = int(utcnow().timestamp()
                           + result['cooldown_remaining_seconds'])
            await ctx.send(
                prefix + "📰 Nothing is happening right now. Next event "
                f"in about **{_cooldown_text(result['cooldown_remaining_seconds'])}** "
                f"(<t:{ready_ts}:R>).")
            return

        # offered or resumed: present buttons with the time left.
        if status == "resumed":
            prefix += ("📰 Your pending event is still waiting — "
                       "only you can choose, and the default outcome "
                       "applies if time runs out.\n\n")
        event, instance_id = result["event"], result["instance_id"]
        timeout = CHOICE_EVENT_TIMEOUT_SECONDS
        expires_at = result.get("expires_at")
        if expires_at:
            try:
                parsed_expiry = parse_iso_utc(expires_at)
                if parsed_expiry is None:
                    raise ValueError("unparsable expires_at")
                remaining = (parsed_expiry - utcnow()).total_seconds()
                timeout = max(10, min(CHOICE_EVENT_TIMEOUT_SECONDS,
                                      int(remaining)))
            except ValueError:
                pass

        async def _on_resolve(choice_id):
            return await self._resolve(user_id, instance_id, choice_id)

        view = ChoiceEventView(ctx.author.id, event, _on_resolve,
                               timeout=timeout)
        msg = await ctx.send(content=prefix or None,
                             embed=choice_event_embed(event, timeout),
                             view=view)
        view.message = msg


async def setup(bot):
    await bot.add_cog(EventsCog(bot))
