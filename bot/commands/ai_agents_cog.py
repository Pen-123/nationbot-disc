"""AI agents cog: .aiagents menu + the council tick
(default every 2 minutes, AI_AGENTS_INTERVAL_MINUTES).

Agents act 13:00-01:00 GST and sleep 01:00-13:00 GST (see
bot/ai_agents.py). Announcements go to AI_AGENTS_CHANNEL_ID when
set, else the last channel a command ran in (BotsCog pattern);
with no channel they stay in pending_announcements, shown by
.aiagents. Alliance-war declarations carry call-to-arms buttons
(join / aid / neutral) for called human pact members.
"""
import asyncio
import logging
import os
from datetime import datetime, timezone

import discord
from discord.ext import commands

from bot import ai_agents
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


def _agent_line(agent):
    emoji = ai_agents.PERSONA_EMOJI.get(agent.get("persona"), "🤖")
    return (f"{emoji} **{agent.get('nation_name')}** — "
            f"{agent.get('persona')} · power "
            f"{agent.get('power', 0):,} · "
            f"{agent.get('provinces', 0)} provinces\n"
            f"🎯 Goal: {agent.get('goal') or 'forming…'} "
            f"({agent.get('goal_progress', 0)}%) · "
            f"last: {agent.get('last_action_kind') or '—'}")


def overview_embed(status):
    schedule = status["schedule"]
    state = "🟢 ACTIVE" if schedule["active"] else "🌙 SLEEPING"
    embed = discord.Embed(
        title="🤖 AI Council — Top-3 Bot Empires",
        description=(
            f"{state} · now {schedule['dubai_time']} · window "
            f"{schedule['window']}\n"
            f"Next tick: {str(status.get('next_tick_at'))[:16]} UTC"
            f" · every {ai_agents.interval_minutes()} min · "
            "one action per agent\n"
            "Pick an agent below to see its thinking, optimal "
            "plan, goal progress and action log."),
        color=discord.Color.blurple())
    if not status["enabled"]:
        embed.description += "\n⚠️ Disabled (AI_AGENTS_ENABLED=0)."
    if not status["agents"]:
        embed.add_field(
            name="No agents yet",
            value="No living bot countries to promote — they seed "
                  "on startup (`.bots`).", inline=False)
    for agent in status["agents"]:
        embed.add_field(name=agent.get("nation_name") or "Agent",
                        value=_agent_line(agent), inline=False)
    pending = status.get("pending_announcements") or []
    if pending:
        lines = [str(p.get("text"))[:180] for p in pending[-3:]]
        embed.add_field(name="📣 Latest announcements",
                        value="\n".join(lines)[:1000], inline=False)
    embed.set_footer(
        text="Deterministic reasoning from game state; optional "
             "LLM only rephrases the summary (AI_AGENTS_LLM=1).")
    return embed


def agent_embed(agent, log_entries):
    emoji = ai_agents.PERSONA_EMOJI.get(agent.get("persona"), "🤖")
    threat = agent.get("threat") or {}
    embed = discord.Embed(
        title=f"{emoji} {agent.get('nation_name')} — "
              f"{agent.get('persona')} agent",
        description=(agent.get("rationale")
                     or "Thinking forms on the first active tick."),
        color=discord.Color.blurple())
    embed.add_field(
        name="🎯 Goal",
        value=(f"**{agent.get('goal') or '—'}** "
               f"({agent.get('goal_progress', 0)}%) — "
               f"{agent.get('goal_text') or ''}\n"
               f"Power {agent.get('power', 0):,} · "
               f"{agent.get('provinces', 0)} provinces · "
               f"{agent.get('soldiers', 0):,} soldiers · "
               f"{agent.get('gold', 0):,} gold · agent since "
               f"{str(agent.get('since'))[:10]} · "
               f"{agent.get('actions_count', 0)} actions"),
        inline=False)
    embed.add_field(
        name="⚠️ Threat assessment",
        value=(f"Strongest rival: "
               f"**{threat.get('strongest_rival') or 'none'}** "
               f"({threat.get('rival_power', 0):,} power, "
               f"{threat.get('power_ratio', 0)}x, gap "
               f"{threat.get('power_gap', 0):+,})\n"
               f"War risk: {threat.get('war_risk') or '—'} · "
               f"wars: {threat.get('wars', 0)}"),
        inline=False)
    plan = agent.get("plan_steps") or []
    if plan:
        lines = [
            f"{i}. **{step.get('action')}** — score "
            f"{step.get('score')} (payoff {step.get('payoff')}, "
            f"risk {step.get('risk')}): {step.get('why')}"
            for i, step in enumerate(plan[:3], 1)]
        embed.add_field(name="🧭 Optimal plan (ranked)",
                        value="\n".join(lines)[:1000], inline=False)
    embed.add_field(
        name="✅ Chosen action",
        value=(f"**{agent.get('chosen_action') or '—'}** — "
               f"{agent.get('chosen_why') or ''}\n"
               f"{agent.get('last_action') or ''}"),
        inline=False)
    embed.add_field(
        name="🔮 Next intended moves",
        value=", ".join(agent.get("next_moves") or []) or "—",
        inline=False)
    mine = [e for e in log_entries or []
            if str(e.get("nation_id"))
            == str(agent.get("nation_id"))][-5:]
    if mine:
        lines = [f"• {str(e.get('at'))[11:16]} "
                 f"**{e.get('kind')}**: "
                 f"{str(e.get('text'))[:140]}" for e in mine]
        embed.add_field(name="📜 Action log",
                        value="\n".join(lines)[:1000], inline=False)
    return embed


class AIAgentsView(AuthorOnlyView):
    """Author-only agent picker + refresh/overview buttons."""

    def __init__(self, cog, author_id, status):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.status = status
        options = [
            discord.SelectOption(
                label=str(a.get("nation_name"))[:100],
                value=str(a.get("nation_id")),
                description=(f"{a.get('persona')} · power "
                             f"{a.get('power', 0):,} · goal "
                             f"{a.get('goal') or '—'}")[:100])
            for a in status["agents"][:3]]
        if options:
            select = discord.ui.Select(
                placeholder="Inspect an agent's thinking…",
                options=options)
            select.callback = self._on_select
            self.add_item(select)

    async def _fresh(self):
        # Refresh means refresh: bypass the short status cache.
        return await asyncio.to_thread(
            ai_agents.get_status, self.cog.db, force=True)

    async def _on_select(self, interaction):
        # Inspecting an agent needs no new DB trips: the status
        # loaded at menu open already carries thinking + log.
        # Only Refresh refetches.
        nation_id = interaction.data["values"][0]
        status = self.status
        agent = next((a for a in status["agents"]
                      if str(a.get("nation_id")) == nation_id),
                     None)
        if agent is None:
            await interaction.response.edit_message(
                embed=overview_embed(status), view=self)
            return
        await interaction.response.edit_message(
            embed=agent_embed(agent, status.get("log")),
            view=self)

    @discord.ui.button(label="Overview",
                       style=discord.ButtonStyle.secondary)
    async def overview_button(self, interaction, button):
        await interaction.response.edit_message(
            embed=overview_embed(self.status), view=self)

    @discord.ui.button(label="Refresh",
                       style=discord.ButtonStyle.primary)
    async def refresh_button(self, interaction, button):
        status = await self._fresh()
        self.status = status
        await interaction.response.edit_message(
            embed=overview_embed(status), view=self)


class CallToArmsView(discord.ui.View):
    """Join / Aid / Neutral for called human pact members.
    Only called members may decide (ally_calls enforces it and
    makes decisions final/idempotent)."""

    def __init__(self, cog, war_id):
        super().__init__(timeout=86400)
        self.cog = cog
        self.war_id = str(war_id)

    async def _decide(self, interaction, choice):
        from bot import ally_calls
        result = await asyncio.to_thread(
            ally_calls.resolve_call_to_arms, self.cog.db,
            self.war_id, str(interaction.user.id), choice)
        if result.get("status") == "ok":
            text = result.get("text") or "Decision recorded."
        else:
            text = ("❌ " + {
                "not_member": "You weren't called to this war.",
                "leader": "Leaders are already principals.",
                "already_decided": "You already decided — "
                                   "decisions are final.",
                "expired": "The call expired (24h).",
                "war_over": "That war is over.",
                "insufficient_gold": "Not enough gold to send "
                                     "meaningful aid.",
                "same_union": "Union partners share one treasury.",
            }.get(result.get("reason"),
                  "That choice isn't available right now."))
        await interaction.response.send_message(text,
                                                ephemeral=True)

    @discord.ui.button(label="⚔️ Join war",
                       style=discord.ButtonStyle.danger)
    async def join_button(self, interaction, button):
        await self._decide(interaction, "join")

    @discord.ui.button(label="💰 Send aid",
                       style=discord.ButtonStyle.success)
    async def aid_button(self, interaction, button):
        await self._decide(interaction, "aid")

    @discord.ui.button(label="🕊️ Stay neutral",
                       style=discord.ButtonStyle.secondary)
    async def neutral_button(self, interaction, button):
        await self._decide(interaction, "neutral")


class AIAgentsCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._task = None
        self._last_channel = None

    async def cog_load(self):
        self._task = asyncio.create_task(self._loop())

    async def cog_unload(self):
        if self._task:
            self._task.cancel()

    @commands.Cog.listener()
    async def on_command_completion(self, ctx):
        if getattr(ctx, "channel", None) is not None:
            self._last_channel = ctx.channel

    def _announcement_channel(self):
        channel_id = os.getenv("AI_AGENTS_CHANNEL_ID", "").strip()
        if channel_id.isdigit():
            channel = self.bot.get_channel(int(channel_id))
            if channel is not None:
                return channel
        return self._last_channel

    async def _loop(self):
        try:
            await self.bot.wait_until_ready()
        except Exception:
            pass
        while not self.bot.is_closed():
            # Align to the interval boundary; first tick is never
            # immediate spam on startup.
            step = ai_agents.interval_minutes() * 60
            now = datetime.now(timezone.utc).timestamp()
            await asyncio.sleep(step - (now % step))
            try:
                result = await asyncio.to_thread(
                    ai_agents.tick, self.db)
                channel = self._announcement_channel()
                if channel is None:
                    continue  # pending_announcements + .aiagents
                for announcement in result.get(
                        "announcements") or []:
                    call = announcement.get("call_to_arms") or {}
                    from bot import notifications as _notif
                    _text = await asyncio.to_thread(
                        _notif.apply, self.db,
                        announcement["text"][:1900],
                        getattr(getattr(channel, "guild", None),
                                "id", None))
                    if not _text:
                        continue
                    announcement = {**announcement, "text": _text}
                    try:
                        if call.get("war_id") \
                                and call.get("targets"):
                            await channel.send(
                                announcement["text"][:1900],
                                view=CallToArmsView(
                                    self, call["war_id"]))
                        else:
                            await channel.send(
                                announcement["text"][:1900])
                    except Exception:
                        logger.exception(
                            "ai agent announcement failed")
                        break
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("ai agents tick failed")

    @commands.hybrid_command(name="aiagents")
    async def aiagents(self, ctx):
        """AI council: top-3 bot agents, personas, thinking,
        optimal plans, goals, next tick (active 13:00-01:00 GST)."""
        status = await asyncio.to_thread(
            ai_agents.get_status, self.db)
        embed = overview_embed(status)
        if status["agents"]:
            view = AIAgentsView(self, ctx.author.id, status)
            view.message = await ctx.send(embed=embed, view=view)
        else:
            await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(AIAgentsCog(bot))
