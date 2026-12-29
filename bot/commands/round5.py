"""Round 5 cog: .focus / .decisions / .bonds.

Dot-first, HOI4-simple: .focus is the real timed focus tree,
.decisions the timed decision missions, .bonds war bonds/loans.
Logic in bot/focus_tree.py and bot/bonds.py.
"""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import bonds as _bonds
from bot import focus_tree as _ft
from bot.utils import create_embed
from bot.views import AuthorOnlyView


class ClaimView(AuthorOnlyView):
    """One claim button (focus ready / decision met)."""

    def __init__(self, cog, author_id, kind):
        super().__init__(author_id, timeout=3600)
        self.cog, self.kind = cog, kind

    @discord.ui.button(label="🎁 Claim reward",
                       style=discord.ButtonStyle.success)
    async def claim_button(self, interaction, button):
        await interaction.response.defer()
        uid = str(interaction.user.id)
        if self.kind == "focus":
            result = await asyncio.to_thread(
                _ft.settle_focus, self.cog.db, uid)
            text = self.cog._focus_settled_text(result) or \
                "🎯 Nothing ready yet — `.focus` for the tree."
        else:
            result = await asyncio.to_thread(
                _ft.claim_decision, self.cog.db, uid)
            text = self.cog._decision_claim_text(result)
        self.disable_all()
        await interaction.edit_original_response(
            content=text, view=self)
        self.stop()


class FocusView(AuthorOnlyView):
    """Pick an available focus + Start, or Cancel/Refresh."""
    def __init__(self, cog, author_id, civ):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.available = _ft.available_focuses(civ) if civ else []
        self.selected = self.available[0] if self.available else None
        self._build()

    def _build(self):
        self.clear_items()
        if self.available:
            sel = discord.ui.Select(
                placeholder="🎯 Pick a focus…", row=0,
                options=[discord.SelectOption(
                    label=f"{_ft.FOCUSES[i]['name']} ({i})"[:100],
                    value=i, default=i == self.selected)
                    for i in self.available[:25]])
            sel.callback = self._pick
            self.add_item(sel)
        for label, style, cb, dis in (
                ("▶️ Start focus", discord.ButtonStyle.success,
                 self._start, not self.available),
                ("✖ Cancel current", discord.ButtonStyle.danger,
                 self._cancel, False),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh, False)):
            b = discord.ui.Button(label=label, style=style, row=1,
                                  disabled=dis)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        embed, settled, civ = await self.cog._focus_embed(self.uid)
        if embed is None:
            await interaction.edit_original_response(
                content="❌ You need a civilization first!",
                embed=None, view=None)
            return
        self.available = _ft.available_focuses(civ)
        if self.selected not in self.available:
            self.selected = (self.available[0]
                             if self.available else None)
        self._build()
        await interaction.edit_original_response(
            content=self.cog._focus_settled_text(settled),
            embed=embed, view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

    async def _pick(self, interaction):
        self.selected = interaction.data["values"][0]
        self._build()
        await interaction.response.edit_message(view=self)

    async def _guarded(self, interaction, fn):
        if not await self.begin(interaction):
            return
        try:
            await interaction.response.defer()
            await fn(interaction)
        finally:
            self.end()

    async def _refresh(self, interaction):
        await self._guarded(interaction, self._show)

    async def _start(self, interaction):
        async def go(i):
            result = await asyncio.to_thread(
                _ft.start_focus, self.cog.db, self.uid,
                self.selected)
            if result.get("status") == "ok":
                note = (f"🎯 {result['name']} started — done in "
                        f"{result['minutes']} min.")
            else:
                note = "🎯 Can't start that focus right now."
            await self._show(i, note)
        await self._guarded(interaction, go)

    async def _cancel(self, interaction):
        async def go(i):
            result = await asyncio.to_thread(
                _ft.cancel_focus, self.cog.db, self.uid)
            note = ("🎯 Focus cancelled (progress lost)."
                    if result.get("status") == "ok"
                    else "🎯 No focus running.")
            await self._show(i, note)
        await self._guarded(interaction, go)


class Round5Cog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    def _focus_settled_text(self, result):
        if result.get("status") == "ok":
            return (f"🎯 **Focus complete: {result['name']}!** "
                    f"Reward: {_ft.reward_text(result['reward'])}. "
                    "Pick the next: `.focus`")
        return None

    def _decision_claim_text(self, result):
        if result.get("status") == "ok":
            return (f"📋 **Decision complete: {result['name']}!** "
                    f"Reward: {_ft.reward_text(result['reward'])}. "
                    "Next mission: `.decisions`")
        if result.get("reason") == "not_met":
            return (f"📋 Not yet — {result['current']:,}/"
                    f"{result['target']:,}. `.decisions` for "
                    "progress.")
        if result.get("reason") == "expired":
            return ("📋 That mission expired (happiness "
                    f"{_ft.DECISION_FAIL_HAPPINESS}). Take a new "
                    "one: `.decisions`")
        return "📋 No active decision mission. `.decisions` to take one."

    async def _focus_embed(self, uid):
        settled = await asyncio.to_thread(
            _ft.settle_focus, self.db, uid)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            return None, settled, None
        embed = create_embed(
            "🎯 National Focus Tree",
            "One focus at a time — it finishes on its own, "
            "claim by checking `.focus`. Switching loses "
            "progress. ❌ = blocked by its exclusive rival.",
            discord.Color.blurple())
        for branch, lines in _ft.tree_lines(civ).items():
            embed.add_field(name=branch, value="\n".join(lines),
                            inline=False)
        embed.set_footer(
            text=".focus <id> start · .focus cancel · "
                 ".decisions for timed missions")
        return embed, settled, civ

    # ---------------------------------------------------------- focus
    @commands.hybrid_command(
        name="focus",
        description="National focus tree: start a timed focus, "
                    "claim finished ones")
    @app_commands.describe(
        query="focus id to start (blank = tree) · cancel")
    async def focus(self, ctx, *, query: Optional[str] = None):
        """🎯 .focus — tree. .focus <id> — start. .focus cancel"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        if text.lower() == "cancel":
            result = await asyncio.to_thread(
                _ft.cancel_focus, self.db, uid)
            settled = self._focus_settled_text(
                {"status": "ok",
                 "name": _ft.FOCUSES[result["settled"]]["name"],
                 "reward": _ft.FOCUSES[result["settled"]]["reward"]}
                if result.get("settled") else {})
            if result.get("status") == "ok":
                name = _ft.FOCUSES[result["cancelled"]]["name"]
                await ctx.send(
                    (settled + "\n" if settled else "")
                    + f"🎯 Cancelled **{name}** (progress lost). "
                      "Pick another: `.focus`")
            else:
                await ctx.send(
                    (settled + "\n" if settled else "")
                    + "🎯 No focus running. Start one: `.focus` "
                      "then `.focus levy` (or markets/census).")
            return
        if text:
            result = await asyncio.to_thread(
                _ft.start_focus, self.db, uid, text)
            settled = None
            if result.get("settled"):
                spec = _ft.FOCUSES[result["settled"]]
                settled = (f"🎯 **Focus complete: {spec['name']}!** "
                           f"Reward: "
                           f"{_ft.reward_text(spec['reward'])}.")
            if result.get("status") == "ok":
                prev = ""
                if result.get("previous"):
                    prev = (f" (switched from "
                            f"{_ft.FOCUSES[result['previous']]['name']}"
                            " — its progress is lost)")
                await ctx.send(
                    (settled + "\n" if settled else "")
                    + f"🎯 **{result['name']}** started — done in "
                      f"**{result['minutes']} min**, reward "
                      f"{_ft.reward_text(result['reward'])}.{prev} "
                      "Check back with `.focus`.")
                return
            reason = result.get("reason")
            if reason == "no_civ":
                await ctx.send("❌ You need a civilization first! "
                               "Use `.start <name>`")
                return
            if reason == "unknown":
                embed, _s, civ = await self._focus_embed(uid)
                if embed is None:
                    await ctx.send("❌ You need a civilization "
                                   "first! Use `.start <name>`")
                    return
                await ctx.send(
                    f"❌ No focus called **{text}**. Available "
                    "now: " + ", ".join(
                        f"`.focus {a}`"
                        for a in _ft.available_focuses(civ))
                    + " — full tree below:", embed=embed)
                return
            fid = result.get("focus")
            spec = _ft.FOCUSES.get(fid, {})
            avail = ", ".join(f"`.focus {a}`" for a in
                              (result.get("available") or []))
            msg = {
                "done": f"✅ **{spec.get('name')}** already done.",
                "current": f"🔄 **{spec.get('name')}** already "
                           "running — `.focus` for time left.",
                "blocked": f"❌ **{spec.get('name')}** is blocked "
                           "by its exclusive rival "
                           f"**{_ft.FOCUSES[spec['excludes']]['name']}**"
                           " (already taken).",
                "locked": f"🔒 **{spec.get('name')}** is locked — "
                          "finish its prerequisites first "
                          "(`.focus` shows them).",
            }.get(reason, "🎯 Can't start that focus.")
            await ctx.send((settled + "\n" if settled else "")
                           + msg
                           + (f" Available: {avail}" if avail
                              else ""))
            return
        embed, settled, civ = await self._focus_embed(uid)
        if embed is None:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        note = self._focus_settled_text(settled)
        view = FocusView(self, ctx.author.id, civ)
        view.message = await ctx.send(note, embed=embed, view=view)

    @focus.autocomplete("query")
    async def focus_autocomplete(self, interaction, current):
        try:
            civ = await self.bot.aciv.get_civilization(
                str(interaction.user.id)) or {}
            ids = _ft.available_focuses(civ) + ["cancel"]
            needle = (current or "").lower()
            return [app_commands.Choice(
                name=f"{_ft.FOCUSES[i]['name']} ({i})"
                if i in _ft.FOCUSES else "Cancel current focus",
                value=i)[:100]
                for i in ids if needle in i][:25]
        except Exception:
            return []

    # ------------------------------------------------------ decisions
    @commands.hybrid_command(
        name="decisions",
        description="Decision missions: take a timed mission, "
                    "claim the reward")
    @app_commands.describe(
        query="decision id to take · claim · abandon "
              "(blank = list)")
    async def decisions(self, ctx, *, query: Optional[str] = None):
        """📋 .decisions — list. .decisions <id> — take (50g, 24h).
        .decisions claim / abandon"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        action = text.lower()
        if action == "claim":
            result = await asyncio.to_thread(
                _ft.claim_decision, self.db, uid)
            await ctx.send(self._decision_claim_text(result))
            return
        if action == "abandon":
            result = await asyncio.to_thread(
                _ft.abandon_decision, self.db, uid)
            if result.get("status") == "ok":
                name = _ft.DECISIONS[result["abandoned"]]["name"]
                await ctx.send(f"📋 Abandoned **{name}** (50 gold "
                               "spent). Take another: `.decisions`")
            else:
                await ctx.send("📋 No active mission to abandon. "
                               "`.decisions` to take one.")
            return
        if text:
            result = await asyncio.to_thread(
                _ft.take_decision, self.db, uid, text)
            expired_note = ""
            if result.get("expired"):
                expired_note = (
                    "📋 Previous mission expired (happiness "
                    f"{_ft.DECISION_FAIL_HAPPINESS}).\n")
            if result.get("status") == "ok":
                spec = _ft.DECISIONS[result["decision"]]
                await ctx.send(
                    expired_note
                    + f"📋 **{spec['emoji']} {result['name']}** "
                      f"taken ({_ft.DECISION_COST} gold, "
                      f"{_ft.DECISION_HOURS}h): {spec['blurb']} — "
                      f"now {result['baseline']:,}, target "
                      f"**{result['target']:,}**. Reward "
                      f"{_ft.reward_text(result['reward'])} — "
                      "claim with `.decisions claim`.")
                return
            reason = result.get("reason")
            if reason == "no_civ":
                await ctx.send("❌ You need a civilization first! "
                               "Use `.start <name>`")
            elif reason == "unknown":
                await ctx.send(
                    expired_note
                    + f"❌ No decision called **{text}**. Options: "
                    + ", ".join(f"`.decisions {d}`"
                                for d in _ft.DECISIONS))
            elif reason == "already_active":
                active = _ft.DECISIONS.get(result.get("active"), {})
                await ctx.send(
                    expired_note
                    + f"📋 Already on **{active.get('name')}** — "
                      "`.decisions` for progress, "
                      "`.decisions claim` when done, "
                      "`.decisions abandon` to drop it.")
            elif reason == "cooldown":
                await ctx.send(
                    expired_note
                    + "📋 That mission is on cooldown until "
                      f"{result.get('ready_at')} UTC — pick "
                      "another from `.decisions`.")
            elif reason == "insufficient":
                await ctx.send(
                    expired_note
                    + f"💰 Taking a decision costs "
                      f"{_ft.DECISION_COST} gold (you have "
                      f"{result.get('gold', 0):,}). Next: `.tax`.")
            else:
                await ctx.send(expired_note
                               + "📋 Couldn't take that decision — "
                                 "`.decisions` for the list.")
            return
        # List view (expires a lapsed mission first via abandon
        # probe: claim path reports expiry; here just render).
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        progress = _ft.decision_progress(civ)
        lines = []
        for did, spec in _ft.DECISIONS.items():
            marker = "🔄" if progress and progress[0] == did \
                else "⬜"
            lines.append(
                f"{marker} {spec['emoji']} **{spec['name']}** "
                f"`{did}` — {spec['blurb']} · reward "
                f"{_ft.reward_text(spec['reward'])}")
        embed = create_embed(
            "📋 Decisions",
            f"Take one mission ({_ft.DECISION_COST} gold, "
            f"{_ft.DECISION_HOURS}h to finish, reward on claim, "
            f"happiness {_ft.DECISION_FAIL_HAPPINESS} if it "
            "lapses):\n" + "\n".join(lines),
            discord.Color.orange())
        view = None
        if progress:
            did, current, target, met = progress
            spec = _ft.DECISIONS[did]
            embed.add_field(
                name=f"🔄 Active: {spec['name']}",
                value=(f"Progress **{current:,}/{target:,}** — "
                       + ("**done! `.decisions claim`**" if met
                          else "keep going, then "
                               "`.decisions claim`")),
                inline=False)
            if met:
                view = ClaimView(self, ctx.author.id, "decision")
        else:
            embed.set_footer(text=".decisions <id> to take one")
        msg = await ctx.send(embed=embed, view=view)
        if view is not None:
            view.message = msg

    @decisions.autocomplete("query")
    async def decisions_autocomplete(self, interaction, current):
        needle = (current or "").lower()
        options = list(_ft.DECISIONS) + ["claim", "abandon"]
        return [app_commands.Choice(
            name=(_ft.DECISIONS[o]["name"] + f" ({o})"
                  if o in _ft.DECISIONS else o.title()),
            value=o)
            for o in options if needle in o][:25]

    # ---------------------------------------------------------- bonds
    @commands.hybrid_command(
        name="bonds", aliases=["loan", "loans"],
        description="War bonds & loans: borrow gold, repay with "
                    "interest, default hurts")
    @app_commands.describe(
        query="issue <amount> · repay [amount] (blank = status)")
    async def bonds(self, ctx, *, query: Optional[str] = None):
        """💸 .bonds — status. .bonds issue 1000 · .bonds repay"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action = head.lower()
        if action in ("issue", "borrow", "take"):
            amount = rest.strip().replace(",", "")
            if not amount.isdigit():
                await ctx.send(
                    f"💸 Usage: `.bonds issue <amount>` "
                    f"({_bonds.MIN_ISSUE:,}–{_bonds.MAX_ISSUE:,}). "
                    f"You get the gold now, owe +"
                    f"{_bonds.INTEREST_PCT}% in "
                    f"{_bonds.TERM_DAYS} days.")
                return
            result = await asyncio.to_thread(
                _bonds.issue_bond, self.db, uid, int(amount))
            note = ("💸 A bond **defaulted** (happiness "
                    f"{_bonds.DEFAULT_HAPPINESS}).\n"
                    if result.get("defaulted_now") else "")
            if result.get("status") == "ok":
                await ctx.send(
                    note
                    + f"💸 **War bonds issued: "
                      f"+{result['principal']:,} gold** "
                      f"(balance {result['gold']:,}). You owe "
                      f"**{result['due_amount']:,}** by "
                      f"{result['due_at'][:10]} UTC — repay with "
                      "`.bonds repay`. Spend it well, general.")
                return
            reason = result.get("reason")
            msgs = {
                "no_civ": "❌ You need a civilization first! "
                          "Use `.start <name>`",
                "range": f"💸 Bonds are {_bonds.MIN_ISSUE:,}–"
                         f"{_bonds.MAX_ISSUE:,} gold. Next: "
                         "`.bonds issue 1000`.",
                "in_default": f"💸 You're in **default** — owe "
                              f"{result.get('owed', 0):,} gold. "
                              "No new bonds until repaid: "
                              "`.bonds repay`.",
                "too_many": f"💸 Max {_bonds.MAX_BONDS} bonds at "
                            "once. Repay one first: "
                            "`.bonds repay`.",
                "over_limit": f"💸 Over your credit limit "
                              f"({result.get('limit', 0):,} = "
                              "2,000 + 500/province; room left "
                              f"{result.get('room', 0):,}). Expand "
                              "or repay: `.bonds repay`.",
            }
            await ctx.send(note + msgs.get(
                reason, "💸 Couldn't issue — `.bonds` for status."))
            return
        if action in ("repay", "pay"):
            amount = rest.strip().replace(",", "")
            result = await asyncio.to_thread(
                _bonds.repay_bond, self.db, uid,
                int(amount) if amount.isdigit() else None)
            note = ("💸 A bond **defaulted** (happiness "
                    f"{_bonds.DEFAULT_HAPPINESS}).\n"
                    if result.get("defaulted_now") else "")
            if result.get("status") == "ok":
                cleared = (f" **{result['cleared']} bond(s) "
                           "cleared!**" if result["cleared"]
                           else "")
                await ctx.send(
                    note
                    + f"💸 Repaid **{result['paid']:,} gold**."
                      f"{cleared} Still owed: "
                      f"**{result['owed']:,}** (balance "
                      f"{result['gold']:,}).")
                return
            reason = result.get("reason")
            msgs = {
                "no_civ": "❌ You need a civilization first! "
                          "Use `.start <name>`",
                "none": "💸 No bonds to repay. Borrow: "
                        "`.bonds issue 1000`.",
                "no_gold": f"💸 You have {result.get('gold', 0):,} "
                           f"gold and owe "
                           f"{result.get('owed', 0):,}. Earn first: "
                           "`.tax`, then `.bonds repay`.",
                "insufficient": f"💸 You only have "
                                f"{result.get('gold', 0):,} gold "
                                f"(owe {result.get('owed', 0):,}). "
                                "Repay part: `.bonds repay "
                                f"{max(1, result.get('gold', 0))}`.",
            }
            await ctx.send(note + msgs.get(
                reason, "💸 Repay failed — `.bonds` for status."))
            return
        settled = await asyncio.to_thread(
            _bonds.settle_defaults, self.db, uid)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        bonds = _bonds.bonds_of(civ)
        lines = [
            f"Borrow gold now, owe +{_bonds.INTEREST_PCT}% in "
            f"{_bonds.TERM_DAYS} days. Credit limit "
            f"**{_bonds.credit_limit(civ):,}** (2,000 + "
            f"500/province), max {_bonds.MAX_BONDS} bonds. "
            f"Default: happiness {_bonds.DEFAULT_HAPPINESS}, "
            f"owed grows +{_bonds.OVERDUE_WEEK_PCT}%/week, no "
            "new bonds until repaid. Land is never seized."]
        if settled.get("status") == "ok":
            lines.append("💥 **A bond just defaulted!**")
        if bonds:
            for bond in bonds:
                flag = " 💥 DEFAULTED" if bond.get("defaulted") \
                    else ""
                lines.append(
                    f"• Borrowed {int(bond['principal']):,} → owe "
                    f"**{_bonds.owed(bond):,}** by "
                    f"{str(bond.get('due_at'))[:10]} UTC{flag}")
            lines.append(f"Total owed: "
                         f"**{_bonds.total_owed(civ):,} gold** — "
                         "`.bonds repay [amount]`")
        else:
            lines.append("No bonds outstanding — "
                         "`.bonds issue 1000` to borrow.")
        if civ.get("bonds_defaulted"):
            lines.append(f"Credit record: "
                         f"{civ['bonds_defaulted']} default(s).")
        embed = create_embed("💸 War Bonds & Loans",
                             "\n".join(lines),
                             discord.Color.gold())
        await ctx.send(embed=embed)


async def setup(bot):
    await bot.add_cog(Round5Cog(bot))
