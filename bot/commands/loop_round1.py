"""Roadmap loop round 1 cog: .research / .refugees / .crisis.

Dot commands (primary per house rules; keeps slash groups under
the cap) with buttons. Logic lives in bot/tech_branches.py,
bot/refugees.py, bot/era_crises.py.
"""
import asyncio
import logging
import random
from datetime import datetime, timezone

import discord
from discord.ext import commands

from bot import era_crises, refugees, tech_branches
from bot.utils import create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


def _era(db):
    try:
        from bot.bot_countries import get_config
        return get_config(db)["era"]
    except Exception:
        return "modern"


def _mins_left(iso):
    dt = tech_branches._parse(iso)
    if not dt:
        return "?"
    left = (dt - datetime.now(timezone.utc)).total_seconds()
    if left <= 0:
        return "done"
    return f"{int(left // 60)}m {int(left % 60)}s"


class LoopRound1Cog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # ---------------------------------------------------------- tech
    def _tech_embed(self, civ, branch=None):
        st = tech_branches.state_of(civ)
        fx = tech_branches.effects(civ)
        rate = tech_branches.rp_rate_per_hour(civ)
        gold = (civ.get("resources") or {}).get("gold") or 0
        researching = st.get("researching")
        desc = (f"🧪 **{st['rp']:.0f} RP** banked "
                f"(+{rate:.1f}/h, cap {tech_branches.RP_CAP:.0f}) · "
                f"🪙 {gold:,} gold\n"
                f"Bonuses: ⚔️+{fx['attack']}% attack · "
                f"🛡️+{fx['defence']}% defence · "
                f"💰+{fx['income']}% tax · 🚢+{fx['navy']}% naval · "
                f"✈️+{fx['air']}% air · 🏭+{fx['work']}% work")
        if researching:
            tech = tech_branches.TECHS[researching["id"]]
            desc += (f"\n🔬 Researching **{tech['name']}** — "
                     f"{_mins_left(researching['done_at'])} left")
        embed = create_embed(
            f"🌳 Tech Branches — {civ.get('name', 'Unknown')}",
            desc, discord.Color.teal())
        branches = [branch] if branch in tech_branches.BRANCHES \
            else list(tech_branches.BRANCHES)
        icons = {"owned": "✅", "researching": "🔬",
                 "available": "▶️", "locked": "🔒",
                 "excluded": "🚫"}
        for branch_id in branches:
            meta = tech_branches.BRANCHES[branch_id]
            lines = []
            for tech in tech_branches.TECHS.values():
                if tech["branch"] != branch_id:
                    continue
                status = tech_branches.tech_status(civ, tech["id"])
                line = (f"{icons[status]} T{tech['tier']} "
                        f"**{tech['name']}** — "
                        f"{tech_branches.effect_text(tech)}")
                if status == "available":
                    line += (f" · {tech['rp_cost']} RP + "
                             f"{tech['gold_cost']:,}g · "
                             f"{tech['minutes']}m")
                elif status == "locked":
                    missing = [tech_branches.TECHS[p]["name"]
                               for p in tech["prereqs"]
                               if tech_branches.tech_status(civ, p)
                               != "owned"]
                    line += f" · needs {', '.join(missing)}"
                elif status == "excluded":
                    line += " · doctrine locked out"
                if tech["exclusive"] and status == "available":
                    line += " · ⚠️ exclusive doctrine"
                lines.append(line)
            embed.add_field(
                name=f"{meta['emoji']} {meta['name']}",
                value="\n".join(lines)[:1024], inline=False)
        embed.set_footer(
            text="Pick an available tech below · .research <branch> "
                 "filters · flat levels: .techtree")
        return embed

    @commands.hybrid_command(name="research",
                      aliases=["techbranches", "branches"])
    async def research_cmd(self, ctx, arg: str = None):
        """Tech branch tree: RP, prerequisites, exclusive doctrines."""
        uid = str(ctx.author.id)
        civ, completed = await asyncio.to_thread(
            tech_branches.settle_and_persist, self.db, uid)
        if not civ:
            await ctx.send("❌ Start a civilization first: "
                           "`.start <name>`")
            return
        if arg and arg.lower() in tech_branches.TECHS:
            ok_text = await self._start(uid, arg.lower())
            await ctx.send(ok_text)
            return
        branch = arg.lower() if arg and arg.lower() in \
            tech_branches.BRANCHES else None
        note = ""
        if completed:
            tech = tech_branches.TECHS[completed]
            note = (f"🎉 Research complete: **{tech['name']}** "
                    f"({tech_branches.effect_text(tech)})\n")
        view = TechBranchView(self, ctx.author.id, civ)
        msg = await ctx.send(
            content=note or None,
            embed=self._tech_embed(civ, branch), view=view)
        view.message = msg

    async def _start(self, uid, tech_id):
        result = await asyncio.to_thread(
            tech_branches.start_research, self.db, uid, tech_id)
        tech = tech_branches.TECHS[tech_id]
        if result.get("status") == "ok":
            return (f"🔬 Researching **{tech['name']}** "
                    f"({tech_branches.effect_text(tech)}) — done in "
                    f"{tech['minutes']}m. Paid {tech['rp_cost']} RP "
                    f"+ {tech['gold_cost']:,} gold.")
        reasons = {
            "busy": "❌ Already researching something — one at a "
                    "time (cancel in `.research`).",
            "insufficient_rp": f"❌ Not enough RP: need "
                               f"{tech['rp_cost']}, you have "
                               f"{result.get('rp', 0):.0f}. RP grows "
                               f"with population + tech level.",
            "insufficient_gold": f"❌ Not enough gold: need "
                                 f"{tech['gold_cost']:,}.",
            "owned": f"✅ **{tech['name']}** is already researched.",
            "excluded": "🚫 That doctrine is locked out — you "
                        "picked its exclusive rival.",
            "locked": "🔒 Prerequisites not met yet — see "
                      "`.research`.",
            "researching": "🔬 Already researching that.",
        }
        return reasons.get(result.get("reason"),
                           "❌ Research failed, try again.")

    # ------------------------------------------------------ refugees
    @commands.hybrid_command(name="refugees")
    async def refugees_cmd(self, ctx):
        """Refugee flows: accept/reject arrivals, return them home."""
        uid = str(ctx.author.id)
        civ = await asyncio.to_thread(self.db.get_civilization, uid)
        if not civ:
            await ctx.send("❌ Start a civilization first: "
                           "`.start <name>`")
            return
        events = await asyncio.to_thread(
            refugees.settle_hosted, self.db, uid)
        # Lazy trigger: war / unrest / disaster in YOUR nation
        # pushes a flow to a neighbour.
        reason = await asyncio.to_thread(
            refugees.spawn_reason, self.db, civ)
        if reason:
            spawned = await asyncio.to_thread(
                refugees.spawn_flow, self.db, uid, reason, random)
            if spawned.get("status") == "ok":
                events.append(
                    f"🚶 {spawned['count']:,} of your citizens fled "
                    f"({reason}) toward **{spawned['host_name']}**.")
        civ = await asyncio.to_thread(self.db.get_civilization, uid)
        embed, view = self._refugee_embed(civ, ctx.author.id)
        msg = await ctx.send(
            content="\n".join(events) or None,
            embed=embed, view=view)
        view.message = msg

    def _refugee_embed(self, civ, author_id):
        st = refugees.state_of(civ)
        bonus = refugees.workforce_bonus(civ)
        embed = create_embed(
            f"🏠 Refugees — {civ.get('name', 'Unknown')}",
            f"Hosting **{refugees.hosted_total(civ):,}** refugees "
            f"(workforce bonus **+{bonus * 100:.1f}%** tax/work, "
            f"cap +15%). War, unrest (happiness <35) and crises "
            f"push flows to neighbours.",
            discord.Color.orange())
        if st["pending"]:
            for flow in st["pending"]:
                embed.add_field(
                    name=f"🚶 {flow['count']:,} from "
                         f"{flow['origin_name']} ({flow['reason']})",
                    value="Accept: they join your citizens, "
                          "short-term happiness strain, then a "
                          "workforce bonus. Reject: −10 relations "
                          "with the origin, flow moves on.",
                    inline=False)
        else:
            embed.add_field(name="Arrivals",
                            value="No refugee flows waiting.",
                            inline=False)
        if st["hosted"]:
            lines = [f"• {h['count']:,} from {h['origin_name']}"
                     f"{' (settled)' if h.get('settled') else ''}"
                     for h in st["hosted"]]
            embed.add_field(name="Hosted", value="\n".join(lines),
                            inline=False)
        embed.set_footer(
            text="Buttons act on the oldest arrival · Return sends "
                 "hosted refugees home once their nation is at peace")
        return embed, RefugeeView(self, author_id, civ)

    # -------------------------------------------------------- crisis
    @commands.hybrid_command(name="crisis")
    async def crisis_cmd(self, ctx):
        """Era crisis: plague/famine/revolt/crash with choices."""
        uid = str(ctx.author.id)
        civ = await asyncio.to_thread(self.db.get_civilization, uid)
        if not civ:
            await ctx.send("❌ Start a civilization first: "
                           "`.start <name>`")
            return
        era = await asyncio.to_thread(_era, self.db)
        result = await asyncio.to_thread(
            era_crises.roll_crisis, self.db, uid, era, random)
        if result.get("status") == "quiet":
            await ctx.send(
                f"🌤️ No crisis in **{civ.get('name')}** right now "
                f"({era} era). Check again later — crises strike "
                f"every few days.")
            return
        if result.get("status") == "resolved":
            crisis = result["crisis"]
            await ctx.send(
                f"{crisis['emoji']} **{crisis['title']}** went "
                f"unanswered too long and resolved itself the hard "
                f"way. See `.crisis` when the next one hits.")
            return
        crisis = result.get("crisis")
        if not crisis:
            await ctx.send("❌ Crisis check failed, try again.")
            return
        civ = await asyncio.to_thread(self.db.get_civilization, uid)
        embed = self._crisis_embed(civ, crisis)
        view = CrisisView(self, ctx.author.id, crisis)
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg

    def _crisis_embed(self, civ, crisis):
        resources = civ.get("resources") or {}
        embed = create_embed(
            f"{crisis['emoji']} {crisis['title']} "
            f"({crisis['era']} era)",
            crisis["text"] + f"\n\n🪙 {resources.get('gold') or 0:,} "
            f"gold · 🌾 {resources.get('food') or 0:,} food · "
            f"decide within 24h or it resolves itself (badly).",
            discord.Color.red())
        for i, choice in enumerate(crisis["choices"]):
            bits = []
            if choice.get("gold"):
                bits.append(f"−{choice['gold']:,} gold")
            if choice.get("food"):
                bits.append(f"−{choice['food']:,} food")
            if choice.get("happiness"):
                bits.append(f"{choice['happiness']:+d} happiness")
            if choice.get("citizens_pct"):
                bits.append(f"{choice['citizens_pct']}% citizens")
            if choice.get("income_pct"):
                bits.append(f"{choice['income_pct']:+d}% income "
                            f"{choice.get('income_days', 2)}d")
            if choice.get("shock"):
                resource, mult = choice["shock"]
                bits.append(f"{resource} price ×{mult}")
            if choice.get("refugees"):
                bits.append("refugees flee")
            embed.add_field(name=f"{i + 1}. {choice['label']}",
                            value=", ".join(bits) or "no cost",
                            inline=False)
        return embed

    async def _choose_crisis(self, uid, index):
        result = await asyncio.to_thread(
            era_crises.choose, self.db, uid, index)
        if result.get("status") != "ok":
            reasons = {
                "insufficient_gold": "❌ Not enough gold for that "
                                     "choice.",
                "insufficient_food": "❌ Not enough food for that "
                                     "choice.",
                "no_crisis": "🌤️ No active crisis — already "
                             "resolved.",
            }
            return reasons.get(result.get("reason"),
                               "❌ That choice failed, try again.")
        crisis, choice, summary = (result["crisis"],
                                   result["choice"],
                                   result["summary"])
        lines = [f"{crisis['emoji']} **{crisis['title']}** — "
                 f"you chose: **{choice['label']}**"]
        if summary["gold_cost"]:
            lines.append(f"🪙 −{summary['gold_cost']:,} gold")
        if summary["food_cost"]:
            lines.append(f"🌾 −{summary['food_cost']:,} food")
        if summary["citizens_lost"]:
            lines.append(f"👥 −{summary['citizens_lost']:,} citizens")
        if summary["happiness"]:
            lines.append(f"😊 {summary['happiness']:+d} happiness")
        if summary["income_pct"]:
            lines.append(f"📈 {summary['income_pct']:+d}% income "
                         f"for {summary['income_days']}d")
        if result.get("shock"):
            shock = result["shock"]
            lines.append(f"🛒 Market shock queued: "
                         f"{shock['resource']} ×{shock['multiplier']}")
        if summary["refugees"]:
            spawned = await asyncio.to_thread(
                refugees.spawn_flow, self.db, uid, "disaster",
                random)
            if spawned.get("status") == "ok":
                lines.append(
                    f"🚶 {spawned['count']:,} citizens fled toward "
                    f"**{spawned['host_name']}**.")
        return "\n".join(lines)


class TechBranchView(AuthorOnlyView):
    def __init__(self, cog, author_id, civ):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.selected = None
        available = tech_branches.available_techs(civ)
        st = tech_branches.state_of(civ)
        options = []
        for tech in available[:25]:
            meta = tech_branches.BRANCHES[tech["branch"]]
            options.append(discord.SelectOption(
                label=f"{meta['name']} T{tech['tier']}: "
                      f"{tech['name']}"[:100],
                value=tech["id"], emoji=meta["emoji"],
                description=(f"{tech['rp_cost']} RP + "
                             f"{tech['gold_cost']:,}g · "
                             f"{tech['minutes']}m · "
                             f"{tech_branches.effect_text(tech)}"
                             )[:100]))
        if options:
            self.tech_select.options = options
        else:
            self.tech_select.options = [discord.SelectOption(
                label="Nothing available right now", value="none")]
            self.tech_select.disabled = True
        self.research_button.disabled = True
        if not st.get("researching"):
            self.cancel_button.disabled = True

    @discord.ui.select(placeholder="Choose a tech to research…",
                       min_values=1, max_values=1)
    async def tech_select(self, interaction, select):
        self.selected = select.values[0]
        self.research_button.disabled = self.selected == "none"
        if self.selected != "none":
            tech = tech_branches.TECHS[self.selected]
            self.research_button.label = (
                f"Research {tech['name']} ({tech['rp_cost']} RP)")
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Research", emoji="🔬",
                       style=discord.ButtonStyle.success)
    async def research_button(self, interaction, button):
        if not await self.begin(interaction):
            return
        try:
            self.disable_all()
            await interaction.response.defer()
            text = await self.cog._start(
                str(interaction.user.id), self.selected)
            await interaction.edit_original_response(
                content=text, embed=None, view=self)
            self.stop()
        finally:
            self.end()

    @discord.ui.button(label="Cancel research (50% RP back)",
                       emoji="↩️", style=discord.ButtonStyle.secondary)
    async def cancel_button(self, interaction, button):
        if not await self.begin(interaction):
            return
        try:
            self.disable_all()
            await interaction.response.defer()
            result = await asyncio.to_thread(
                tech_branches.cancel_research, self.cog.db,
                str(interaction.user.id))
            if result.get("status") == "ok":
                text = (f"↩️ Cancelled **{result['tech']['name']}** "
                        f"— {result['refund']} RP refunded "
                        f"(gold spent).")
            else:
                text = "Nothing researching right now."
            await interaction.edit_original_response(
                content=text, embed=None, view=self)
            self.stop()
        finally:
            self.end()


class RefugeeView(AuthorOnlyView):
    def __init__(self, cog, author_id, civ):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        st = refugees.state_of(civ)
        self.flow = st["pending"][0] if st["pending"] else None
        self.hosted = st["hosted"]
        if not self.flow:
            self.accept_button.disabled = True
            self.reject_button.disabled = True
        if not self.hosted:
            self.return_button.disabled = True

    async def _decide(self, interaction, accept):
        if not await self.begin(interaction):
            return
        try:
            self.disable_all()
            await interaction.response.defer()
            result = await asyncio.to_thread(
                refugees.decide, self.cog.db,
                str(interaction.user.id), self.flow["id"], accept,
                rng=random)
            if result.get("status") != "ok":
                text = ("That flow is gone — run `.refugees` "
                        "again.")
            elif accept:
                text = (f"🏠 Took in **{result['count']:,}** "
                        f"refugees from "
                        f"**{result['origin_name']}** "
                        f"(−{result['strain']} happiness now; "
                        f"workforce bonus grows as they settle).")
            else:
                text = (f"🚫 Turned away **{result['count']:,}** "
                        f"refugees from "
                        f"**{result['origin_name']}** "
                        f"(−10 relations).")
                if result.get("chained_to"):
                    text += (f" They head for "
                             f"**{result['chained_to']}** instead.")
            await interaction.edit_original_response(
                content=text, embed=None, view=self)
            self.stop()
        finally:
            self.end()

    @discord.ui.button(label="Accept refugees", emoji="🏠",
                       style=discord.ButtonStyle.success)
    async def accept_button(self, interaction, button):
        await self._decide(interaction, True)

    @discord.ui.button(label="Reject", emoji="🚫",
                       style=discord.ButtonStyle.danger)
    async def reject_button(self, interaction, button):
        await self._decide(interaction, False)

    @discord.ui.button(label="Return hosted home", emoji="↩️",
                       style=discord.ButtonStyle.secondary)
    async def return_button(self, interaction, button):
        if not await self.begin(interaction):
            return
        try:
            self.disable_all()
            await interaction.response.defer()
            uid = str(interaction.user.id)
            lines = []
            for entry in self.hosted:
                result = await asyncio.to_thread(
                    refugees.return_home, self.cog.db, uid,
                    entry["origin_id"])
                if result.get("status") == "ok":
                    lines.append(
                        f"↩️ {result['count']:,} refugees returned "
                        f"to **{result['origin_name']}** "
                        f"(+5 relations).")
                elif result.get("reason") == "origin_at_war":
                    lines.append(
                        f"⚔️ **{entry['origin_name']}** is still "
                        f"at war — its refugees stay with you.")
            await interaction.edit_original_response(
                content="\n".join(lines) or "Nobody to return.",
                embed=None, view=self)
            self.stop()
        finally:
            self.end()


class CrisisView(AuthorOnlyView):
    def __init__(self, cog, author_id, crisis):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        for i, choice in enumerate(crisis["choices"]):
            button = discord.ui.Button(
                label=f"{i + 1}. {choice['label']}"[:80],
                style=(discord.ButtonStyle.danger
                       if i == len(crisis["choices"]) - 1
                       else discord.ButtonStyle.primary))
            button.callback = self._make_callback(i)
            self.add_item(button)

    def _make_callback(self, index):
        async def callback(interaction):
            if not await self.begin(interaction):
                return
            try:
                self.disable_all()
                await interaction.response.defer()
                text = await self.cog._choose_crisis(
                    str(interaction.user.id), index)
                await interaction.edit_original_response(
                    content=text, embed=None, view=self)
                self.stop()
            finally:
                self.end()
        return callback


async def setup(bot):
    await bot.add_cog(LoopRound1Cog(bot))
