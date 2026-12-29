"""Round 6 cog: .rebels / .dynasty / .company.

Dot-first, HOI4-simple: playable rebels (join a civil war on the
rebel side), dynasties & heirs (rulers age, succession, marriage
alliances), trade companies (charter far provinces for gold/day).
Logic in bot/rebels.py, bot/dynasty.py, bot/companies.py.
"""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import companies as _companies
from bot import dynasty as _dynasty
from bot import rebels as _rebels
from bot.autocomplete import nation_choices
from bot.utils import create_embed
from bot.views import AuthorOnlyView


def _resolve_nation(db, query, exclude_id=None):
    """Fuzzy nation-name -> civ dict (exact/prefix/substring)."""
    needle = (query or "").strip().lower()
    if not needle:
        return None
    civs = [c for c in (db.get_all_civilizations() or [])
            if c.get("name")
            and str(c.get("user_id")) != str(exclude_id)]
    for tier in (lambda n: n == needle,
                 lambda n: n.startswith(needle),
                 lambda n: needle in n):
        for civ in civs:
            if tier(str(civ["name"]).lower()):
                return civ
    return None


def _return_message(result):
    if result.get("status") != "ok":
        return ("🏴 You're not with any rebels — you're already "
                "home. `.rebels` lists civil wars to join.")
    if result.get("crumbled"):
        return (f"🏠 You return from the rebellion vs "
                f"**{result.get('gov_name')}**, but "
                f"**{result['home_name']}** crumbled while you "
                "were away (0 provinces). No land was duplicated "
                "or lost by leaving — run `.start` / `.expand` "
                "for the starter rescue and rebuild.")
    return (f"🏠 **Welcome home to {result['home_name']}!** "
            f"{len(result['home_provinces'])} provinces, "
            f"{result['home_gold']:,} gold — exactly your nation, "
            f"preserved by your regent. The rebels"
            + (" fight on without you" if result.get(
                "rebels_continue") else " are done")
            + f" ({result.get('wins', 0)} wins, "
              f"{result.get('funded', 0):,} gold funded). "
              "`.status` to rule again.")


class RebelsView(AuthorOnlyView):
    """Join/incite picker + Attack/Fund/Leave/Refresh buttons."""
    def __init__(self, cog, author_id, wars, hotspots):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        self.wars, self.hotspots = wars, hotspots
        self.selected = None
        self._build()

    def _build(self):
        self.clear_items()
        options = []
        for w in self.wars[:12]:
            options.append(discord.SelectOption(
                label=f"🏴 Join rebels vs {w['name']}"[:100],
                value=f"join:{w['gov_id']}"))
        for h in self.hotspots[:12]:
            options.append(discord.SelectOption(
                label=f"🔥 Incite {h['name']} ({h['unrest']}%)"[:100],
                value=f"incite:{h['name']}"))
        if options:
            sel = discord.ui.Select(
                placeholder="🏴 Join a rebellion / incite one…",
                row=0, options=options[:25])
            sel.callback = self._pick
            self.add_item(sel)
        for label, style, cb in (
                ("✅ Go", discord.ButtonStyle.success, self._go),
                ("⚔️ Attack", discord.ButtonStyle.danger,
                 self._attack),
                ("💰 Fund 500", discord.ButtonStyle.primary,
                 self._fund),
                ("🏠 Leave / return",
                 discord.ButtonStyle.secondary, self._leave),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = discord.ui.Button(label=label, style=style, row=1)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        embed, wars, hotspots = await self.cog._rebels_embed(
            self.uid)
        self.wars, self.hotspots = wars, hotspots
        self._build()
        await interaction.edit_original_response(
            embed=embed, view=self)
        if note:
            await interaction.followup.send(
                str(note)[:1900], ephemeral=True)

    async def _pick(self, interaction):
        self.selected = interaction.data["values"][0]
        await interaction.response.defer()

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

    async def _go(self, interaction):
        async def go(i):
            if not self.selected:
                await self._show(
                    i, "🏴 Pick a rebellion/hotspot above first.")
                return
            kind, _, target = self.selected.partition(":")
            if kind == "join":
                result = await asyncio.to_thread(
                    _rebels.join_rebels, self.cog.db, self.uid,
                    target)
                note = ("🏴 You ride with the rebels! "
                        "⚔️ Attack below, 🏠 Leave anytime."
                        if result.get("status") == "ok"
                        else "🏴 Couldn't join that rebellion.")
            else:
                civ = await asyncio.to_thread(
                    _resolve_nation, self.cog.db, target, self.uid)
                if not civ:
                    note = "🏴 That nation vanished."
                else:
                    result = await asyncio.to_thread(
                        _rebels.incite_rebels, self.cog.db,
                        self.uid, str(civ.get("user_id")))
                    note = (f"🏴🔥 Rebellion sparked in {target}!"
                            if result.get("spawned") else
                            f"🏴 Unrest stirred in {target} "
                            f"({result.get('unrest')}%)."
                            if result.get("status") == "ok" else
                            "🏴 Incite failed (gold? too small?).")
            await self._show(i, note)
        await self._guarded(interaction, go)

    async def _attack(self, interaction):
        async def go(i):
            result = await asyncio.to_thread(
                _rebels.attack_rebels, self.cog.db, self.uid, None)
            if result.get("status") == "ok":
                note = (f"🏴⚔️ {result.get('province')} — "
                        f"{result.get('rebel_count')} rebel vs "
                        f"{result.get('loyalist_count')} loyalist "
                        "provinces.")
            else:
                note = ("🏴 Attack failed — join a rebellion "
                        "first, or regrouping/train more.")
            await self._show(i, note)
        await self._guarded(interaction, go)

    async def _fund(self, interaction):
        async def go(i):
            result = await asyncio.to_thread(
                _rebels.fund_rebels, self.cog.db, self.uid, 500)
            note = (f"🏴💰 Sent 500 gold — rebel strength "
                    f"{result.get('strength'):,}."
                    if result.get("status") == "ok" else
                    "🏴 Fund failed — join first / need 500 gold.")
            await self._show(i, note)
        await self._guarded(interaction, go)

    async def _leave(self, interaction):
        async def go(i):
            result = await asyncio.to_thread(
                _rebels.leave_rebels, self.cog.db, self.uid)
            await self._show(i, _return_message(result))
        await self._guarded(interaction, go)


class Round6Cog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # --------------------------------------------------------- rebels
    @commands.hybrid_command(
        name="rebels",
        description="Playable rebels: join a civil war on the "
                    "rebel side, attack, fund, or settle")
    @app_commands.describe(
        query="join <nation> · incite <nation> · attack · fund "
              "<gold> · leave/return · amnesty (blank = list)")
    async def rebels(self, ctx, *, query: Optional[str] = None):
        """🏴 .rebels — list. .rebels join <nation> · attack ·
        fund <gold> · leave · amnesty (government)"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()

        if action == "join":
            if not rest:
                await ctx.send("🏴 Usage: `.rebels join <nation>` "
                               "— `.rebels` lists civil wars you "
                               "can join.")
                return
            war = await asyncio.to_thread(
                _rebels.resolve_gov, self.db, rest)
            if not war:
                await ctx.send(
                    f"🏴 No active civil war in **{rest}** to join. "
                    "`.rebels` lists the wars raging now.")
                return
            result = await asyncio.to_thread(
                _rebels.join_rebels, self.db, uid, war["gov_id"])
            if result.get("status") == "ok":
                await ctx.send(
                    f"🏴 **You ride with the {war['rebel_name']}!** "
                    f"Rebels hold {len(result['rebel'])} provinces "
                    f"(strength {result['strength']:,}). Lead them: "
                    "`.rebels attack`, bankroll them: "
                    "`.rebels fund 500`. Rebel victory at "
                    f"{_rebels.VICTORY_SHARE:.0%} of the split pays "
                    f"{_rebels.REWARD_BASE} + "
                    f"{_rebels.REWARD_PER_WIN}/win. 🏠 Your "
                    f"original country **{result.get('home_name')}** "
                    f"({len(result.get('home_provinces') or [])} "
                    "provinces) is preserved under a regent — go "
                    "back anytime with `.return` or "
                    "`.rebels leave`. Rebels carry on without you.")
                return
            msgs = {
                "no_civ": "❌ You need a civilization first! "
                          "Use `.start <name>`",
                "own_war": "🏴 That's YOUR civil war — you're the "
                           "government. Fight with `.reclaim` or "
                           "settle with `.rebels amnesty`.",
                "already": "🏴 You're already riding with those "
                           "rebels — `.rebels attack`.",
                "already_elsewhere":
                    f"🏴 You're already a rebel volunteer vs "
                    f"**{result.get('gov_name')}** — "
                    "`.rebels leave` first.",
                "no_war": "🏴 That civil war just ended. "
                          "`.rebels` for live ones.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                "🏴 Couldn't join — `.rebels` for the list."))
            return

        if action == "incite":
            if not rest:
                await ctx.send(
                    f"🏴 Usage: `.rebels incite <nation>` "
                    f"({_rebels.INCITE_COST} gold, +"
                    f"{_rebels.INCITE_UNREST} unrest — sparks a "
                    "rebellion you can join). `.rebels` lists "
                    "unrest hotspots.")
                return
            target = await asyncio.to_thread(
                _resolve_nation, self.db, rest, uid)
            if not target:
                await ctx.send(f"🏴 No nation matching **{rest}** "
                               "— `.rebels` lists hotspots.")
                return
            result = await asyncio.to_thread(
                _rebels.incite_rebels, self.db, uid,
                str(target.get("user_id")))
            if result.get("status") == "ok" and result.get("spawned"):
                await ctx.send(
                    f"🏴🔥 **REBELLION in {result['name']}!** Your "
                    f"{result['cost']} gold lit the fuse — rebels "
                    f"seized {len(result['rebel'])} provinces. "
                    f"Join them: `.rebels join {result['name']}`")
            elif result.get("status") == "ok":
                await ctx.send(
                    f"🏴🕯️ Unrest stirred in **{result['name']}** "
                    f"(now {result['unrest']}%). At "
                    f"{_rebels.SPAWN_UNREST}% rebellion is "
                    f"certain — incite again or wait for the tick.")
            elif result.get("reason") == "already":
                await ctx.send(
                    f"🏴 **{result.get('name')}** already has a "
                    f"rebellion — `.rebels join "
                    f"{result.get('name')}`")
            elif result.get("reason") == "insufficient":
                await ctx.send(
                    f"💰 Inciting costs {result['cost']} gold "
                    f"(you have {result['gold']:,}). `.tax` first.")
            elif result.get("reason") == "too_small":
                await ctx.send("🏴 Too small to rebel (needs 3+ "
                               "provinces). Pick a hotspot: "
                               "`.rebels`")
            else:
                await ctx.send("🏴 Incite failed — `.rebels` for "
                               "hotspots.")
            return

        if action == "attack":
            result = await asyncio.to_thread(
                _rebels.attack_rebels, self.db, uid, rest or None)
            if result.get("status") == "ok":
                if result.get("war_over"):
                    await ctx.send(
                        f"🏴⚔️ **{result['province']} falls — "
                        f"REBEL VICTORY in {result['gov_name']}!** "
                        f"The rebel provinces break away free; the "
                        f"government keeps its loyalist land. You "
                        f"lost {result['losses']:,} soldiers and "
                        f"collect **{result['payout']:,} gold** "
                        "for your service. 🫡")
                elif result.get("victory"):
                    await ctx.send(
                        f"🏴⚔️ **Rebels take {result['province']}!** "
                        f"Now {result['rebel_count']} rebel vs "
                        f"{result['loyalist_count']} loyalist "
                        f"provinces ({result['share']:.0%} — "
                        f"victory at {_rebels.VICTORY_SHARE:.0%}). "
                        f"Rebel strength {result['strength']:,}; "
                        f"you lost {result['losses']:,} soldiers, "
                        f"they lost {result['gov_losses']:,}. "
                        "Again: `.rebels attack`")
                else:
                    await ctx.send(
                        f"💥 The loyalists held **{result['province']}**"
                        f" against the rebels. You lost "
                        f"{result['losses']:,} soldiers; rebel "
                        f"strength {result['strength']:,}. Train "
                        "more (`.train`) or `.rebels fund 500`, "
                        "then `.rebels attack` again.")
                return
            msgs = {
                "not_volunteer":
                    "🏴 You're not riding with any rebels — "
                    "`.rebels` lists civil wars, "
                    "`.rebels join <nation>` signs you up.",
                "war_over":
                    "🏴 That civil war is over — your volunteer "
                    "record is cleared. `.rebels` for new wars.",
                "cooldown":
                    f"🏴 Rebels regrouping — attack again in "
                    f"{result.get('wait')}s.",
                "not_enough_soldiers":
                    f"🏴 You need at least {result.get('min')} "
                    f"soldiers to lead rebels (you have "
                    f"{result.get('soldiers') or 0:,}). Next: `.train`.",
                "bad_province":
                    "🏴 Not a loyalist province you can take "
                    "(capital is off-limits). Targets: "
                    + ", ".join(result.get("targets") or []),
                "last_province":
                    "🏴 Only the loyalist heartland remains — "
                    "rebels can't take their last province. "
                    "Hold what you have; victory needs "
                    f"{_rebels.VICTORY_SHARE:.0%} of the split.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                "🏴 Attack failed — `.rebels` for status."))
            return

        if action == "fund":
            amount = rest.replace(",", "")
            if not amount.isdigit():
                await ctx.send(
                    f"🏴 Usage: `.rebels fund <gold>` "
                    f"({_rebels.FUND_MIN:,}–{_rebels.FUND_MAX:,}; "
                    "every 10 gold = +1 rebel strength).")
                return
            result = await asyncio.to_thread(
                _rebels.fund_rebels, self.db, uid, int(amount))
            if result.get("status") == "ok":
                await ctx.send(
                    f"🏴💰 Sent **{result['amount']:,} gold** to "
                    f"the rebels: strength +{result['gain']} → "
                    f"**{result['strength']:,}** (balance "
                    f"{result['gold']:,}). Now `.rebels attack`.")
                return
            msgs = {
                "not_volunteer":
                    "🏴 Join a rebellion first: `.rebels join "
                    "<nation>` (`.rebels` lists them).",
                "war_over": "🏴 That civil war is over — record "
                            "cleared. `.rebels` for new wars.",
                "insufficient":
                    f"💰 You have {result.get('gold', 0):,} gold. "
                    "Earn first: `.tax`, then `.rebels fund 500`.",
                "range": f"🏴 Fund {_rebels.FUND_MIN:,}–"
                         f"{_rebels.FUND_MAX:,} gold at a time.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                "🏴 Funding failed — `.rebels` for status."))
            return

        if action in ("leave", "return", "home"):
            result = await asyncio.to_thread(
                _rebels.leave_rebels, self.db, uid)
            await ctx.send(_return_message(result))
            return

        if action == "amnesty":
            result = await asyncio.to_thread(
                _rebels.amnesty, self.db, uid)
            if result.get("status") == "ok":
                await ctx.send(
                    f"🕊️ **Amnesty declared!** Paid "
                    f"{result['cost']:,} gold "
                    f"({_rebels.AMNESTY_PER_PROVINCE}/rebel "
                    "province); the rebels lay down arms, every "
                    "province stays yours, happiness +5 "
                    f"(balance {result['gold']:,}).")
                return
            if result.get("reason") == "insufficient":
                await ctx.send(
                    f"🕊️ Amnesty costs **{result['cost']:,} gold** "
                    f"(you have {result['gold']:,}). Earn with "
                    "`.tax`, fight with `.reclaim`, or borrow: "
                    "`.bonds issue 1000`.")
            else:
                await ctx.send(
                    "🕊️ Your nation isn't in a civil war — "
                    "nothing to settle. `.civilwar` for status.")
            return

        embed, wars, hotspots = await self._rebels_embed(uid)
        view = RebelsView(self, ctx.author.id, wars, hotspots)
        view.message = await ctx.send(embed=embed, view=view)

    async def _rebels_embed(self, uid):
        wars = await asyncio.to_thread(
            _rebels.active_civil_wars, self.db)
        civ = await self.bot.aciv.get_civilization(uid)
        lines = []
        mine = _rebels.rebels_line(civ) if civ else None
        if mine:
            lines.append(mine)
        if wars:
            for war in wars[:10]:
                lines.append(
                    f"🏴 **{war['name']}** — {war['rebel_name']} "
                    f"hold {len(war['rebel'])}/"
                    f"{len(war['rebel']) + len(war['loyalist'])} "
                    f"provinces ({war['share']:.0%}), strength "
                    f"{war['strength']:,}"
                    + (f", {war['volunteers']} volunteer(s)"
                       if war["volunteers"] else "")
                    + f" → `.rebels join {war['name']}`")
        else:
            lines.append(
                "No civil wars raging right now — spark one "
                "below, or wait: puppets and big empires breed "
                "rebels every tick.")
        hotspots = await asyncio.to_thread(
            _rebels.unrest_hotspots, self.db)
        if hotspots:
            lines.append("\n🌡️ **Unrest hotspots** (rebellion "
                         f"certain at {_rebels.SPAWN_UNREST}%):")
            for h in hotspots:
                lines.append(
                    f"• **{h['name']}** {h['unrest']}% unrest, "
                    f"{h['provinces']} provinces"
                    + (" (puppet)" if h["puppet"] else "")
                    + f" → `.rebels incite {h['name']}` "
                      f"({_rebels.INCITE_COST}g)")
        embed = create_embed(
            "🏴 Playable Rebels",
            "\n".join(lines)
            + "\n\nVolunteers risk soldiers/gold, never their own "
              "land. Rebel victory at "
            f"{_rebels.VICTORY_SHARE:.0%} of the split pays "
            f"{_rebels.REWARD_BASE} + {_rebels.REWARD_PER_WIN} "
            "per win. Governments: `.reclaim` to fight, "
            "`.rebels amnesty` to settle.",
            discord.Color.dark_red())
        return embed, wars, hotspots


    @commands.hybrid_command(
        name="return",
        description="Leave the rebels and return to your "
                    "original country")
    async def return_home(self, ctx):
        """🏠 .return — back to your original country (rebels
        continue without you). Same as .rebels leave."""
        result = await asyncio.to_thread(
            _rebels.leave_rebels, self.db, str(ctx.author.id))
        await ctx.send(_return_message(result))

    @rebels.autocomplete("query")
    async def rebels_autocomplete(self, interaction, current):
        try:
            needle = (current or "").lower()
            options = ["attack", "fund 500", "leave", "return",
                       "amnesty",
                       "incite "]
            wars = await asyncio.to_thread(
                _rebels.active_civil_wars, self.db)
            options += [f"join {w['name']}" for w in wars]
            return [app_commands.Choice(name=o[:100], value=o[:100])
                    for o in options if needle in o.lower()][:25]
        except Exception:
            return []

    # -------------------------------------------------------- dynasty
    @commands.hybrid_command(
        name="dynasty",
        description="Dynasty & heirs: your ruler ages, succession "
                    "crises, marriage alliances")
    @app_commands.describe(
        query="marry <nation> · accept · decline · abdicate "
              "(blank = your house)")
    async def dynasty(self, ctx, *, query: Optional[str] = None):
        """👑 .dynasty — your house. .dynasty marry <nation> ·
        accept/decline · abdicate"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()

        if action == "marry":
            if not rest:
                await ctx.send("💍 Usage: `.dynasty marry <nation>` "
                               "— a marriage alliance between "
                               "your houses.")
                return
            target = await asyncio.to_thread(
                _resolve_nation, self.db, rest, uid)
            if not target:
                await ctx.send(f"💍 No nation called **{rest}**. "
                               "Check `.leaderboard` for names.")
                return
            result = await asyncio.to_thread(
                _dynasty.propose_marriage, self.db, uid,
                str(target.get("user_id")))
            if result.get("status") == "ok":
                if result.get("accepted") is True:
                    await ctx.send(
                        f"💍 **Marriage alliance with "
                        f"{result['target_name']}!** Dowry "
                        f"{result['dowry']:,} gold paid, both "
                        f"houses +{_dynasty.MARRY_HAPPINESS} "
                        "happiness. Long live the union! 👑")
                elif result.get("accepted") is False:
                    await ctx.send(
                        f"💍 **{result['target_name']}** politely "
                        "declines the match. No dowry paid — try "
                        "another house: `.dynasty marry <nation>`.")
                else:
                    await ctx.send(
                        f"💍 Proposal sent to "
                        f"**{result['target_name']}** — they answer "
                        "with `.dynasty accept` or "
                        "`.dynasty decline`.")
                return
            msgs = {
                "no_civ": "❌ You need a civilization first! "
                          "Use `.start <name>`",
                "cooldown":
                    f"💍 Your house just married — next match in "
                    f"{result.get('wait_days')} day(s).",
                "insufficient":
                    f"💍 A bot empire expects a "
                    f"{result.get('dowry') or 0:,} gold dowry (you "
                    f"have {result.get('gold', 0):,}). Next: "
                    "`.tax`.",
                "proposal_pending":
                    f"💍 **{result.get('target_name')}** already "
                    "has a proposal waiting. Try another house.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                "💍 Marriage failed — `.dynasty` for your house."))
            return

        if action in ("accept", "decline"):
            result = await asyncio.to_thread(
                _dynasty.decide_marriage, self.db, uid,
                action == "accept")
            if result.get("status") == "ok":
                await ctx.send(
                    f"💍 **Marriage alliance with "
                    f"{result['from_name']}!** Both houses "
                    f"+{_dynasty.MARRY_HAPPINESS} happiness. 👑"
                    if result.get("accepted") else
                    f"💍 You decline **{result['from_name']}**'s "
                    "proposal. The court gossips for a week.")
            else:
                await ctx.send("💍 No marriage proposal waiting — "
                               "`.dynasty` shows your house.")
            return

        if action == "abdicate":
            result = await asyncio.to_thread(
                _dynasty.abdicate, self.db, uid)
            if result.get("status") == "ok":
                event = result["event"]
                await ctx.send(
                    f"👑 **Abdication!** {event['old_name']} steps "
                    f"aside; **{event['new_name']}** (age "
                    f"{event['new_age']}, {event['trait']}) takes "
                    "the throne. Happiness −5 for the shake-up.")
            elif result.get("reason") == "no_heir":
                await ctx.send("👑 No heir to abdicate to — that "
                               "way lies a succession crisis. "
                               "`.dynasty` for your house.")
            elif result.get("reason") == "just_succeeded":
                await ctx.send("👑 Your ruler just died and the "
                               "heir succeeded — `.dynasty` to "
                               "meet them before abdicating!")
            else:
                await ctx.send("👑 Abdication failed — `.dynasty` "
                               "for your house.")
            return

        settled = await asyncio.to_thread(
            _dynasty.settle_dynasty, self.db, uid)
        if settled.get("status") != "ok":
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        civ = await self.bot.aciv.get_civilization(uid) or {}
        dynasty = settled["dynasty"]
        ruler, heir = dynasty["ruler"], dynasty.get("heir")
        lines = []
        if settled.get("founded"):
            lines.append(f"🏰 **House {dynasty['house']} founded!**")
        event = settled.get("event")
        if event:
            crisis = {"regency": " ⚠️ A child ruler — regency "
                                 "crisis (happiness −10)!",
                      "no_heir": " ⚠️ No heir — succession crisis "
                                 "(happiness −15)!"}.get(
                          event.get("crisis"), "")
            lines.append(
                f"⚰️ **{event['old_name']} has died** at "
                f"{event['old_age']}. **{event['new_name']}** "
                f"(age {event['new_age']}) succeeds — generation "
                f"{event['generation']}.{crisis}")
        blurb, _effect = _dynasty.TRAITS.get(
            ruler.get("trait"), ("", {}))
        lines.append(
            f"👑 **{_dynasty.ruler_label(civ, dynasty)}** — "
            f"{ruler.get('trait')}: {blurb}")
        if heir:
            lines.append(
                f"🧒 Heir: **{heir.get('name')}** (age "
                f"{_dynasty.age_of(heir)}, {heir.get('trait')})")
        else:
            lines.append("⚠️ **No heir** — when the ruler dies, "
                         "a succession crisis hits (−15 happiness).")
        if dynasty.get("past"):
            lines.append("📜 Past rulers: " + ", ".join(
                f"{p['name']} (d. {p['age']})"
                if p.get("reason") == "died"
                else f"{p['name']} (abdicated)"
                for p in dynasty["past"]))
        if dynasty.get("marriages"):
            lines.append("💍 Married into: " + ", ".join(
                str(m.get("with_name"))
                for m in dynasty["marriages"][-3:]))
        proposal = dynasty.get("proposal") or {}
        if proposal.get("from_id"):
            lines.append(
                f"💍 **Proposal waiting** from "
                f"{proposal.get('from_name')} (House "
                f"{proposal.get('from_house')}) — "
                "`.dynasty accept` / `.dynasty decline`")
        embed = create_embed(
            f"👑 House {dynasty['house']}",
            "\n".join(lines)
            + "\n\nRulers age 1 year per real day. "
              "`.dynasty marry <nation>` for a marriage alliance, "
              "`.dynasty abdicate` to hand over early.",
            discord.Color.purple())
        await ctx.send(embed=embed)

    @dynasty.autocomplete("query")
    async def dynasty_autocomplete(self, interaction, current):
        try:
            needle = (current or "").lower()
            if needle.startswith("marry"):
                civs = await asyncio.to_thread(
                    self.db.get_all_civilizations)
                typed = (current or "")[5:].strip()
                return [app_commands.Choice(
                    name=f"Marry {c.name}"[:100],
                    value=f"marry {c.value}"[:100])
                    for c in nation_choices(
                        civs, typed,
                        exclude_id=str(interaction.user.id))]
            options = ["marry ", "accept", "decline", "abdicate"]
            return [app_commands.Choice(name=o.strip().title(),
                                        value=o)
                    for o in options if needle in o][:25]
        except Exception:
            return []

    # -------------------------------------------------------- company
    @commands.hybrid_command(
        name="company", aliases=["companies"],
        description="Trade companies: charter far provinces for "
                    "gold/day at a control cost")
    @app_commands.describe(
        query="charter <province> · claim · upgrade <province> · "
              "revoke <province> (blank = list)")
    async def company(self, ctx, *, query: Optional[str] = None):
        """🏢 .company — list. .company charter <province> ·
        claim · upgrade/revoke <province>"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()

        if action == "charter":
            if not rest:
                await ctx.send(
                    "🏢 Usage: `.company charter <province>` — "
                    "one of YOUR provinces (not the capital).")
                return
            result = await asyncio.to_thread(
                _companies.charter, self.db, uid, rest)
            if result.get("status") == "ok":
                company = result["company"]
                await ctx.send(
                    f"🏢 **{company['name']} chartered** in "
                    f"{company['province']} for "
                    f"{result['cost']:,} gold — pays "
                    f"**{result['income']:,} gold/day** "
                    f"(happiness {_companies.CHARTER_HAPPINESS}: "
                    "locals resent the boardroom). Collect with "
                    "`.company claim`.")
                return
            msgs = {
                "no_civ": "❌ You need a civilization first! "
                          "Use `.start <name>`",
                "too_many":
                    f"🏢 Max {_companies.MAX_COMPANIES} companies. "
                    "Upgrade one (`.company upgrade <province>`) "
                    "or revoke one first.",
                "not_yours":
                    f"🏢 **{rest}** isn't your province. Yours: "
                    + ", ".join(result.get("owned") or [])
                    + " — charter one of those.",
                "capital":
                    "🏢 Not the capital — you rule that directly. "
                    "Pick a far province.",
                "already":
                    "🏢 That province already has a company — "
                    "`.company upgrade` it instead.",
                "insufficient":
                    f"🏢 Charter costs {result.get('cost') or 0:,} gold "
                    f"(you have {result.get('gold', 0):,}). "
                    "Next: `.tax`.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                "🏢 Charter failed — `.company` for the list."))
            return

        if action == "claim":
            result = await asyncio.to_thread(
                _companies.claim, self.db, uid)
            if result.get("status") == "ok":
                await ctx.send(
                    f"🏢💰 Companies paid out **{result['amount']:,}"
                    f" gold** (balance {result['gold']:,}).")
            elif result.get("reason") == "none":
                await ctx.send(
                    "🏢 No companies yet — `.company charter "
                    "<province>` starts one.")
            else:
                await ctx.send(
                    f"🏢 Nothing banked yet — your companies earn "
                    f"{result.get('income', 0):,} gold/day, "
                    "collected with `.company claim` (up to "
                    f"{_companies.CLAIM_CAP_DAYS} days banked).")
            return

        if action in ("upgrade", "revoke"):
            fn = (_companies.upgrade if action == "upgrade"
                  else _companies.revoke)
            result = await asyncio.to_thread(fn, self.db, uid, rest)
            if result.get("status") == "ok":
                company = result["company"]
                if action == "upgrade":
                    banked = (f" Banked {result['banked']:,} gold "
                              "collected first."
                              if result.get("banked") else "")
                    await ctx.send(
                        f"🏢 **{company['name']}** upgraded to "
                        f"level {company['level']} for "
                        f"{result['cost']:,} gold — now "
                        f"**{result['income']:,} gold/day**."
                        + banked)
                else:
                    await ctx.send(
                        f"🏢 **{company['name']}** dissolved: "
                        f"{result['refund']:,} gold refund"
                        + (f" + {result['banked']:,} banked"
                           if result.get("banked") else "")
                        + f", happiness +{_companies.REVOKE_HAPPINESS}"
                          " — the province breathes again.")
                return
            msgs = {
                "none": "🏢 No companies yet — `.company charter "
                        "<province>` starts one.",
                "unknown":
                    "🏢 Which company? Yours: "
                    + ", ".join(result.get("provinces") or [])
                    + f" — `.company {action} <province>`.",
                "max_level":
                    f"🏢 Already level {_companies.MAX_LEVEL} "
                    "(max) — charter another province instead.",
                "insufficient":
                    f"🏢 Upgrade costs {result.get('cost') or 0:,} gold "
                    f"(you have {result.get('gold', 0):,}). "
                    "Next: `.company claim` or `.tax`.",
            }
            await ctx.send(msgs.get(
                result.get("reason"),
                f"🏢 {action.title()} failed — `.company` "
                "for the list."))
            return

        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        companies = _companies.companies_of(civ)
        owned = set(civ.get("owned_territories") or [])
        lines = []
        for company in companies:
            dormant = company.get("province") not in owned
            lines.append(
                f"🏢 **{company.get('name')}** "
                f"({company.get('province')}, level "
                f"{company.get('level')}) — "
                + ("💤 dormant (province lost)"
                   if dormant else
                   f"{_companies.income_per_day(company):,} "
                   f"gold/day, {_companies.accrued(civ, company):,}"
                   " banked"))
        if not companies:
            lines.append(
                "No companies yet. Charter one in a far province: "
                "`.company charter <province>` "
                f"({_companies.CHARTER_BASE:,} gold, "
                f"{_companies.INCOME_PER_LEVEL_DAY} gold/day, "
                f"happiness {_companies.CHARTER_HAPPINESS}).")
        else:
            lines.append(
                f"Total **{_companies.total_income_per_day(civ):,} "
                f"gold/day**, {_companies.total_accrued(civ):,} "
                "banked — `.company claim` collects (max "
                f"{_companies.CLAIM_CAP_DAYS} days banked).")
        embed = create_embed(
            "🏢 Trade Companies", "\n".join(lines),
            discord.Color.teal())
        embed.set_footer(
            text=f"Max {_companies.MAX_COMPANIES} · charter "
                 f"{_companies.charter_cost(civ):,} gold next · "
                 "upgrade/revoke <province>")
        await ctx.send(embed=embed)

    @company.autocomplete("query")
    async def company_autocomplete(self, interaction, current):
        try:
            needle = (current or "").lower()
            options = ["claim", "charter ", "upgrade ", "revoke "]
            return [app_commands.Choice(name=o.strip().title(),
                                        value=o)
                    for o in options if needle in o][:25]
        except Exception:
            return []


async def setup(bot):
    await bot.add_cog(Round6Cog(bot))
