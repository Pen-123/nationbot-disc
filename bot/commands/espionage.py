"""Espionage cog: .spy / .spyname with Scout/Sabotage/Steal buttons.

Usage:
  .spy @user              -> button menu (Scout / Sabotage / Steal)
  .spy @user steal        -> run that operation directly
  /spy target:@user operation:Steal
  .spyname <civ name>           -> button menu, target by civ name
  .spyname <civ name> sabotage  -> direct operation by civ name

Logic, balance and the atomic transaction live in bot/espionage.py.
Coordinator: register with ``await bot.add_cog(EspionageCog(bot))``
(or load this module's ``setup``).
"""
import asyncio
import logging
import random
from datetime import datetime, timezone
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import espionage
from bot.espionage import OPS, normalize_op
from bot.utils import create_embed, format_number
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

ERROR_TEXT = {
    "self_target": "🕵️ You can't spy on your own civilization.",
    "same_union": "🕵️ They're in your union — spy on someone else.",
    "no_attacker_civ": "❌ You need a civilization first! Use `.start <name>`",
    "no_target_civ": "❌ That target doesn't have a civilization!",
    "nothing_to_steal": "💰 Their treasury is too empty to be worth stealing from (daily caps may also be hit). No gold charged.",
    "nothing_to_sabotage": "🧨 They have no wood/stone stockpiles worth sabotaging (daily caps may also be hit). No gold charged.",
    "daily_cap": "🕵️ Daily espionage cap reached for that target — they've had enough for today. No gold charged.",
    "bad_op": "🕵️ Pick an operation: `scout`, `sabotage`, `steal`, `stealtech` or `propaganda`.",
    "nothing_to_stealtech": "🔬 They're not ahead of you in tech — no blueprints worth copying. No gold charged. Pick a more advanced nation (`.spy <nation> scout` shows tech).",
    "nothing_to_propagandise": "📣 Their happiness is already rock-bottom. No gold charged.",
}


def _fmt_range(bounds):
    low, high = bounds
    return f"{format_number(low)}–{format_number(high)}"


class SpyView(AuthorOnlyView):
    """One-shot Scout/Sabotage/Steal menu for a chosen target."""

    def __init__(self, cog, author_id, target_id, target_name, channel):
        super().__init__(author_id, timeout=120)
        self.cog = cog
        self.target_id = str(target_id)
        self.target_name = target_name
        self.channel = channel
        self.decided = False

    async def _run(self, interaction, op):
        if self.decided:
            await interaction.response.send_message(
                "Already sent your spies.", ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        embed = await self.cog.run_operation(
            str(interaction.user.id), self.target_id, op,
            channel=self.channel)
        await interaction.edit_original_response(
            content=None, embed=embed, view=self)
        self.stop()

    @discord.ui.button(label=f"Scout ({OPS['scout']['cost_gold']}g)",
                       style=discord.ButtonStyle.primary, emoji="🔭")
    async def scout_button(self, interaction, button):
        await self._run(interaction, "scout")

    @discord.ui.button(label=f"Sabotage ({OPS['sabotage']['cost_gold']}g)",
                       style=discord.ButtonStyle.danger, emoji="🧨")
    async def sabotage_button(self, interaction, button):
        await self._run(interaction, "sabotage")

    @discord.ui.button(label=f"Steal ({OPS['steal']['cost_gold']}g)",
                       style=discord.ButtonStyle.success, emoji="💰")
    async def steal_button(self, interaction, button):
        await self._run(interaction, "steal")

    @discord.ui.button(label=f"Steal Tech ({OPS['stealtech']['cost_gold']}g)",
                       style=discord.ButtonStyle.primary, emoji="🔬",
                       row=1)
    async def stealtech_button(self, interaction, button):
        await self._run(interaction, "stealtech")

    @discord.ui.button(
        label=f"Propaganda ({OPS['propaganda']['cost_gold']}g)",
        style=discord.ButtonStyle.secondary, emoji="📣", row=1)
    async def propaganda_button(self, interaction, button):
        await self._run(interaction, "propaganda")


class EspionageCog(commands.Cog):
    def __init__(self, bot, rng=None, now_fn=None):
        self.bot = bot
        self.db = bot.db
        self.rng = rng or random.Random()
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))

    # ---------- helpers ----------
    def _usage_embed(self):
        embed = create_embed(
            "🕵️ Espionage",
            "`.spy @user` for the button menu, `.spy @user steal` to run "
            "one directly, or `.spyname <civ name> [scout|sabotage|steal]`.\n"
            "Success depends on your spies, tech and power vs theirs. "
            "Failing means you're **caught**: the target is told who did "
            "it, and you lose a spy plus a fine.",
            discord.Color.purple())
        for op, spec in OPS.items():
            embed.add_field(
                name=f"{spec['emoji']} {spec['label']} — "
                     f"{spec['cost_gold']:,} gold, {spec['min_spies']}+ spies",
                value=f"{spec['blurb']}\nCooldown vs same target: "
                      f"{spec['cooldown_minutes']}m. Daily caps apply.",
                inline=False)
        embed.set_footer(text="Train spies with .train spies <amount>. "
                              "Defend with .counterintel (200g/24h, "
                              "−15% enemy success). "
                              "(.stealthbattle/.superspy are separate.)")
        return embed

    def _result_embed(self, result):
        op, spec = result["op"], OPS[result["op"]]
        target_name = result.get("target_name") or "Unknown"
        chance_pct = round(result["chance"] * 100)
        if result["status"] == "caught":
            penalty = result["penalty"]
            return create_embed(
                f"🚨 Caught! {spec['label']} failed",
                f"Your spies were caught in **{target_name}** "
                f"({chance_pct}% success chance).\n"
                f"Penalty: −{format_number(penalty['gold'])} gold fine, "
                f"−{penalty['spies']} spy. Op cost "
                f"{format_number(result['cost'])} gold also paid.\n"
                f"**{target_name}** has been told it was you. "
                f"Cooldown vs them: {result['cooldown_minutes']}m."
                + (f"\n{result['bot_warning']}"
                   if result.get("bot_warning") else ""),
                discord.Color.red())
        lines = [f"{spec['emoji']} **{spec['label']}** against "
                 f"**{target_name}** succeeded undetected "
                 f"({chance_pct}% chance, "
                 f"−{format_number(result['cost'])} gold)."]
        if op == "steal":
            lines.append(f"💰 Stole **{format_number(result['stolen'])} "
                         f"gold**.")
        elif op == "sabotage":
            dmg = result["damage"]
            lines.append(f"🧨 Destroyed **{format_number(dmg['wood'])} "
                         f"wood** and **{format_number(dmg['stone'])} "
                         f"stone** of stockpiles.")
        elif op == "stealtech":
            lines.append("🔬 Blueprints copied — **+1 general tech "
                         "level** (check `.techtree`).")
        elif op == "propaganda":
            lines.append("📣 Rumours spread — their happiness "
                         "**−8**, yours **+3**.")
        embed = create_embed(f"{spec['emoji']} {spec['label']} success",
                             "\n".join(lines), discord.Color.purple())
        if op == "scout" and result.get("report"):
            report = result["report"]
            res = report["resources"]
            embed.add_field(
                name="⚔️ Military (approx.)",
                value=(f"Soldiers {_fmt_range(report['soldiers'])} · "
                       f"Spies {_fmt_range(report['spies'])} · "
                       f"Tech {report['tech_level'][0]}–"
                       f"{report['tech_level'][1]}\n"
                       f"Power {_fmt_range(report['power'])} · "
                       f"Citizens {_fmt_range(report['citizens'])} · "
                       f"Land {_fmt_range(report['land_size'])}"),
                inline=False)
            embed.add_field(
                name="📦 Resources (approx.)",
                value=" · ".join(
                    f"{icon} {_fmt_range(res[r])}"
                    for r, icon in (("gold", "🪙"), ("food", "🌾"),
                                    ("wood", "🪵"), ("stone", "🪨"))),
                inline=False)
        embed.set_footer(text=f"Cooldown vs {target_name}: "
                              f"{result['cooldown_minutes']}m")
        return embed

    def _error_text(self, result):
        reason = result.get("reason")
        if reason == "cooldown":
            secs = result.get("cooldown_remaining", 0)
            ready_ts = int(self.now_fn().timestamp() + secs)
            return (f"⏳ Your spies need to lie low — "
                    f"{secs // 60}m {secs % 60}s (<t:{ready_ts}:R>) "
                    f"before you can spy on "
                    f"**{result.get('target_name') or 'them'}** again. "
                    f"No gold charged.")
        if reason == "not_enough_spies":
            return (f"🕵️ You need at least {result['min_spies']} spies "
                    f"for that (you have {result['spies']}). "
                    f"Train more with `.train spies <amount>`.")
        if reason == "insufficient_gold":
            return (f"💰 That operation costs {result['cost']:,} gold — "
                    f"you only have {format_number(result['gold'])}.")
        return ERROR_TEXT.get(reason, "❌ Espionage failed to launch.")

    async def _notify_target(self, result, attacker_id, target_id, channel):
        """Caught: name the attacker (channel mention + DM attempt).
        Damaging success: anonymous heads-up. Scout success: silent."""
        op = result["op"]
        attacker_name = result.get("attacker_name") or "Unknown"
        target_name = result.get("target_name") or "Unknown"
        if result["status"] == "caught":
            text = (f"<@{target_id}> 🚨 Your counter-spies caught "
                    f"**{attacker_name}** (<@{attacker_id}>) running a "
                    f"**{OPS[op]['label'].lower()}** operation against "
                    f"**{target_name}**!")
        elif result["status"] == "ok" and op in (
                "sabotage", "steal", "stealtech", "propaganda"):
            what = {
                "steal": "gold was stolen from your treasury",
                "sabotage": "wood/stone stockpiles were sabotaged",
                "stealtech": "tech blueprints were copied",
                "propaganda": "propaganda leaflets hit your cities "
                              "(happiness −8)",
            }[op]
            text = (f"<@{target_id}> 🕵️ Espionage against "
                    f"**{target_name}**: {what} — culprit unknown.")
        else:
            return
        if channel is not None:
            try:
                await channel.send(text)
            except Exception:
                logger.exception("Espionage channel notify failed")
        if result["status"] == "caught":
            # DM-safe: closed DMs / unknown user must never break the op.
            try:
                user = self.bot.get_user(int(target_id)) \
                    if hasattr(self.bot, "get_user") else None
                if user is None and hasattr(self.bot, "fetch_user"):
                    user = await self.bot.fetch_user(int(target_id))
                if user is not None:
                    await user.send(text)
            except Exception:
                logger.info("Espionage DM to %s not delivered", target_id)

    async def run_operation(self, attacker_id, target_id, op, channel=None):
        """Execute + notify; returns the embed to show the attacker."""
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(attacker_id):
                result = await self._execute(attacker_id, target_id, op)
        else:
            result = await self._execute(attacker_id, target_id, op)
        if result["status"] == "error":
            return create_embed("🕵️ Espionage",
                                self._error_text(result),
                                discord.Color.orange())
        await self._notify_target(result, attacker_id, target_id, channel)
        return self._result_embed(result)

    async def _execute(self, attacker_id, target_id, op):
        result = await asyncio.to_thread(
            espionage.execute_operation, self.db, attacker_id, target_id,
            op, self.now_fn(), self.rng)
        # Drop cached civ copies for everyone the transaction touched.
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        if callable(invalidate):
            for uid in result.get("touched_user_ids") or []:
                invalidate(uid)
        return result

    async def _resolve_civ_name(self, name):
        """Civ-name lookup (exact/prefix/substring) ->
        (user_id, civ, error)."""
        from bot import bot_countries as _bc
        civ = await asyncio.to_thread(
            _bc.find_bot_by_name, self.db, name)
        if civ is None:
            hint = await asyncio.to_thread(
                _bc.did_you_mean, self.db, name)
            return None, None, (f"❌ No civilization named **{name}**."
                                + hint)
        return str(civ["user_id"]), civ, None

    async def _menu_or_run(self, ctx, target_id, target_name, operation):
        # Upfront guards so the button menu never opens for an
        # operation that can only fail (core re-checks at execution;
        # no gold is charged on any of these).
        attacker_id = str(ctx.author.id)
        if attacker_id == str(target_id):
            await ctx.send(ERROR_TEXT["self_target"])
            return
        attacker_civ = await self.bot.aciv.get_civilization(attacker_id)
        if not attacker_civ:
            await ctx.send(ERROR_TEXT["no_attacker_civ"])
            return
        target_civ = await self.bot.aciv.get_civilization(
            str(target_id))
        if not target_civ:
            await ctx.send(ERROR_TEXT["no_target_civ"])
            return
        atk_members = {str(m) for m in
                       ((attacker_civ.get("union") or {})
                        .get("members") or [])}
        tgt_members = {str(m) for m in
                       ((target_civ.get("union") or {})
                        .get("members") or [])}
        if len(atk_members) >= 2 and atk_members & tgt_members:
            await ctx.send(ERROR_TEXT["same_union"])
            return
        if operation:
            embed = await self.run_operation(
                str(ctx.author.id), target_id, operation,
                channel=getattr(ctx, "channel", None))
            await ctx.send(embed=embed)
            return
        view = SpyView(self, ctx.author.id, target_id, target_name,
                       getattr(ctx, "channel", None))
        embed = create_embed(
            "🕵️ Espionage",
            f"Send your spies into **{target_name}**. Pick an operation:\n"
            + "\n".join(f"{s['emoji']} **{s['label']}** "
                        f"({s['cost_gold']}g, {s['min_spies']}+ spies) — "
                        f"{s['blurb']}" for s in OPS.values())
            + "\nGetting caught names you to the target and costs a spy "
              "+ fine. Buttons expire in 2 minutes; nothing is "
              "charged until you pick an operation.",
            discord.Color.purple())
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg

    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction,
                                         current)

    # ---------- commands ----------
    @commands.hybrid_command(
        name="spy",
        description="Spy on another civilization: scout, sabotage or steal")
    @app_commands.describe(
        target="Civilization leader to spy on",
        operation="Operation to run (omit for the button menu)")
    @app_commands.choices(operation=[
        app_commands.Choice(name="Scout", value="scout"),
        app_commands.Choice(name="Sabotage", value="sabotage"),
        app_commands.Choice(name="Steal", value="steal"),
        app_commands.Choice(name="Steal Tech", value="stealtech"),
        app_commands.Choice(name="Propaganda", value="propaganda"),
    ])
    async def spy(self, ctx, target=None,
                  operation: Optional[str] = None,
                  *, rest: Optional[str] = None):
        if target is None:
            await ctx.send(embed=self._usage_embed())
            return
        if isinstance(target, str):
            # Nation name (incl. bot countries): .spy Kingdom of
            # Prussia steal — prefix form splits into
            # target/operation/rest; recombine everything, then a
            # trailing operation word is peeled below. (Resolving
            # "kingdom of" alone used to pick Republic of Genoa.)
            name = " ".join(x for x in (target, operation, rest)
                            if x)
            operation = None
            target_id, civ, error = await self._resolve_civ_name(name)
            if target_id is None and operation is None:
                head, _, tail = name.rpartition(" ")
                if head and normalize_op(tail):
                    target_id, civ, error = \
                        await self._resolve_civ_name(head)
                    operation = normalize_op(tail)
            if target_id is None:
                await ctx.send(error)
                return
            await self._menu_or_run(ctx, target_id,
                                    civ.get("name", "Unknown"),
                                    normalize_op(operation))
            return
        if getattr(target, "bot", False):
            await ctx.send("🕵️ That Discord bot has no civilization — "
                           "spy on a nation by name, e.g. "
                           "`.spy Kingdom of Prussia steal`.")
            return
        if operation and normalize_op(operation) is None:
            await ctx.send(ERROR_TEXT["bad_op"]
                           + " Example: `.spy @player steal`.")
            return
        target_civ = await self.bot.aciv.get_civilization(str(target.id))
        if not target_civ:
            await ctx.send(ERROR_TEXT["no_target_civ"])
            return
        await self._menu_or_run(ctx, str(target.id),
                                target_civ.get("name", "Unknown"),
                                normalize_op(operation))

    @commands.hybrid_command(
        name="spyname",
        description="Spy on a civilization by name: scout, sabotage or steal")
    @app_commands.describe(
        query="Civilization name, optionally ending with scout/sabotage/steal")
    @app_commands.autocomplete(query=_nation_autocomplete)
    async def spyname(self, ctx, *, query: Optional[str] = None):
        if not query or not query.strip():
            await ctx.send(embed=self._usage_embed())
            return
        query = query.strip()
        # Prefer a civ literally named the whole query; otherwise a
        # trailing operation word selects the direct form.
        target_id, civ, error = await self._resolve_civ_name(query)
        operation = None
        if target_id is None:
            head, _, tail = query.rpartition(" ")
            if head and normalize_op(tail):
                target_id, civ, error = await self._resolve_civ_name(head)
                operation = normalize_op(tail)
        if target_id is None:
            await ctx.send(error)
            return
        await self._menu_or_run(ctx, target_id,
                                civ.get("name", "Unknown"), operation)


    @commands.hybrid_command(
        name="counterintel",
        description="Buy a 24h counter-intel shield (200 gold, "
                    "-15% enemy spy success)")
    async def counterintel(self, ctx):
        """🛡️ .counterintel — 24h shield vs enemy spies (200 gold)."""
        uid = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send(ERROR_TEXT["no_attacker_civ"])
            return
        if espionage.counterintel_active(civ, self.now_fn()):
            await ctx.send(
                "🛡️ Counter-intel shield already up until "
                f"`{civ.get('counter_intel_until')}` UTC — enemy "
                "spy success −15%. Run `.counterintel` again after "
                "it lapses to renew (200 gold).")
            return
        result = await asyncio.to_thread(
            espionage.buy_counterintel, self.db, uid, self.now_fn())
        if not result["ok"]:
            await ctx.send(
                f"💰 Counter-intel costs "
                f"**{espionage.COUNTERINTEL_COST} gold** — you "
                "can't afford it yet. Next: `.tax` / `.gather`, "
                "then `.counterintel`.")
            return
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        if callable(invalidate):
            invalidate(uid)
        await ctx.send(
            f"🛡️ **Counter-intel online** for "
            f"**{civ.get('name', 'your nation')}** — 24h shield, "
            "enemy spy success **−15%** "
            f"(−{espionage.COUNTERINTEL_COST} gold). "
            "Renew with `.counterintel` when it lapses.")


async def setup(bot):
    await bot.add_cog(EspionageCog(bot))
