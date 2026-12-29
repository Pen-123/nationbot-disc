"""Round 4 cog: .duel / .tournament / .congress.

Dot-first, HOI4-simple presentation. Logic in bot/tournaments.py
and bot/congress.py. Espionage depth lives in the espionage cog
(.spy stealtech/propaganda, .counterintel).
"""
import asyncio
import logging
import random
import re
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import congress as _congress
from bot import tournaments as _tour
from bot.utils import create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)


class DuelAcceptView(AuthorOnlyView):
    """Accept/Decline buttons for the challenged player."""

    def __init__(self, cog, target_id, challenger_id):
        super().__init__(target_id, timeout=3600)
        self.cog, self.challenger_id = cog, str(challenger_id)

    async def _respond(self, interaction, accept):
        await interaction.response.defer()
        result = await asyncio.to_thread(
            _tour.respond_challenge, self.cog.db,
            str(interaction.user.id), self.challenger_id, accept,
            self.cog.rng)
        self.disable_all()
        await interaction.edit_original_response(
            content=self.cog._duel_result_text(result), view=self)
        self.stop()

    @discord.ui.button(label="🥊 Accept duel",
                       style=discord.ButtonStyle.danger)
    async def accept_button(self, interaction, button):
        await self._respond(interaction, True)

    @discord.ui.button(label="✖ Decline (refund)",
                       style=discord.ButtonStyle.secondary)
    async def decline_button(self, interaction, button):
        await self._respond(interaction, False)


class CongressView(AuthorOnlyView):
    """Vote yes/no + refresh on the congress status embed."""
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.uid = str(author_id)
        for label, style, cb in (
                ("✅ Vote YES", discord.ButtonStyle.success,
                 self._yes),
                ("❌ Vote NO", discord.ButtonStyle.danger,
                 self._no),
                ("🔄 Refresh", discord.ButtonStyle.secondary,
                 self._refresh)):
            b = discord.ui.Button(label=label, style=style, row=0)
            b.callback = cb
            self.add_item(b)

    async def _show(self, interaction, note=None):
        lines = await asyncio.to_thread(
            _congress.status_text, self.cog.db)
        embed = create_embed("🏛️ World Congress",
                             "\n".join(lines))
        await interaction.edit_original_response(
            embed=embed, view=self)
        if note:
            await interaction.followup.send(note, ephemeral=True)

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

    def _vote_cb(self, choice):
        async def go(i):
            result = await asyncio.to_thread(
                _congress.vote, self.cog.db, self.uid, choice)
            if result.get("status") == "ok":
                note = (f"🗳️ Vote cast: {result['choice']} — "
                        f"Yes {result['yes']} vs No {result['no']}.")
                outcome = result.get("outcome")
                if outcome:
                    note += (" ✅ PASSED." if outcome["passed"]
                             else " ❌ FAILED.")
            else:
                note = "🏛️ No resolution open to vote on."
            await self._show(i, note)
        return go

    async def _yes(self, interaction):
        await self._guarded(interaction, self._vote_cb("yes"))

    async def _no(self, interaction):
        await self._guarded(interaction, self._vote_cb("no"))


class Round4Cog(commands.Cog):
    def __init__(self, bot, rng=None):
        self.bot = bot
        self.db = bot.db
        self.rng = rng or random.Random()

    async def _resolve(self, raw):
        from bot import bot_countries as bc
        if raw is None:
            return None, None
        tid, civ = await asyncio.to_thread(
            bc.resolve_target, self.db, raw)
        if tid and civ is None:
            civ = await self.bot.aciv.get_civilization(tid)
        return tid, civ

    async def _no_nation(self, ctx, target, retry):
        from bot import bot_countries as bc
        hint = ""
        if isinstance(target, str) and target.strip():
            hint = await asyncio.to_thread(
                bc.did_you_mean, self.db, target)
        await ctx.send(
            f"❌ No nation called **{target}**.{hint} "
            f"Next: `{retry}` with an exact name from `.bots` "
            "/ `.leaderboard` (slash form autocompletes).")

    def _duel_result_text(self, result):
        if result.get("status") == "ok":
            return (
                f"🥊 **Duel: {result['a_name']}** "
                f"(strength {result['strength_a']:,}, "
                f"{round(100 * result['chance_a'])}%) vs "
                f"**{result['b_name']}** "
                f"(strength {result['strength_b']:,})\n"
                f"🏆 **{result['winner_name']} wins** the "
                f"**{result['wager']:,} gold** wager from "
                f"{result['loser_name']}! No land lost — "
                "exhibition battle. Record: `.duel record` · "
                "rematch: `.duel <nation> <wager>`")
        if result.get("status") == "declined":
            return (f"✖ Duel declined — "
                    f"**{result.get('challenger_name')}**'s "
                    f"{result['wager']:,} gold wager refunded.")
        reason = result.get("reason")
        if reason == "insufficient":
            return (f"💰 **{result.get('who')}** can't cover the "
                    f"{result['wager']:,} gold wager (has "
                    f"{result.get('gold', 0):,}). Lower it: "
                    "`.duel <nation> 50`. Nothing charged.")
        if reason == "no_challenge":
            return ("❌ No pending duel challenge from them. "
                    "Challenge someone: `.duel <nation> [wager]`.")
        if reason == "expired":
            return ("⏳ That challenge expired — wager refunded "
                    "to the challenger.")
        if reason == "already_pending":
            return ("🥊 Challenge already pending vs them "
                    f"({result.get('wager')} gold escrowed) — "
                    "they accept with `.duel accept <your nation>`.")
        return "❌ Duel couldn't start. Next: `.duel` for help."

    # ---------------------------------------------------------- duel
    @commands.hybrid_command(
        name="duel",
        description="Wagered exhibition duel vs a nation, "
                    "accept/decline challenges, or your record")
    @app_commands.describe(
        query="<nation> [wager] · accept/decline <nation> · record")
    async def duel(self, ctx, *, query: Optional[str] = None):
        """🥊 .duel <nation> [wager] — bot = instant, player =
        challenge. .duel accept/decline <nation> · .duel record"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        if not text:
            pending = await asyncio.to_thread(
                _tour.pending_for, self.db, uid)
            lines = [
                "🥊 **Duels** — wagered exhibition battles "
                "(army strength + tech, upsets happen, **no land "
                "ever lost**).",
                "• `.duel <nation> [wager]` — vs bots instant, "
                "vs players a challenge (wager escrowed, "
                f"{_tour.DUEL_MIN_WAGER}–{_tour.DUEL_MAX_WAGER} "
                "gold, default 100)",
                "• `.duel accept <nation>` / `.duel decline "
                "<nation>` · `.duel record [nation]`",
                "• Bracket instead? `.tournament join`",
            ]
            for challenge in pending:
                lines.append(
                    f"⚔️ Pending: **{challenge['challenger_name']}** "
                    f"wagered {challenge['wager']} gold — "
                    f"`.duel accept {challenge['challenger_name']}`")
            await ctx.send("\n".join(lines))
            return
        head, _, rest = text.partition(" ")
        action = head.lower()
        if action == "record":
            tid, civ = (uid, await self.bot.aciv
                        .get_civilization(uid)) if not rest.strip() \
                else await self._resolve(rest.strip())
            if not civ:
                await self._no_nation(ctx, rest, ".duel record")
                return
            record = await asyncio.to_thread(
                _tour.get_record, self.db, tid)
            await ctx.send(_tour.record_line(
                record, civ.get("name", "Unknown"))
                + f" · strength **{int(_tour.strength(civ)):,}**")
            return
        if action in ("accept", "decline"):
            if not rest.strip():
                pending = await asyncio.to_thread(
                    _tour.pending_for, self.db, uid)
                if len(pending) != 1:
                    await ctx.send(
                        "🥊 Which challenger? `.duel "
                        f"{action} <nation>`"
                        + (" — pending: " + ", ".join(
                            p["challenger_name"] for p in pending)
                           if pending else " (none pending)"))
                    return
                challenger_id = pending[0]["challenger_id"]
            else:
                challenger_id, civ = await self._resolve(
                    rest.strip())
                if not challenger_id:
                    await self._no_nation(
                        ctx, rest, f".duel {action} <nation>")
                    return
            result = await asyncio.to_thread(
                _tour.respond_challenge, self.db, uid,
                challenger_id, action == "accept", self.rng)
            await ctx.send(self._duel_result_text(result))
            return
        # Challenge form: trailing number = wager.
        wager = _tour.DUEL_DEFAULT_WAGER
        match = re.search(r"\s(\d{1,6})\s*$", text)
        name = text
        if match:
            wager = int(match.group(1))
            name = text[:match.start()].strip()
        tid, civ = await self._resolve(name)
        if not tid or not civ:
            await self._no_nation(ctx, name, ".duel <nation> [wager]")
            return
        if str(tid) == uid:
            await ctx.send("🥊 Can't duel yourself. Next: "
                           "`.duel record` or pick a rival from "
                           "`.rivalry`.")
            return
        mine = await self.bot.aciv.get_civilization(uid)
        if not mine:
            await ctx.send("❌ You need a civilization first! "
                           "Use `.start <name>`")
            return
        chance = round(100 * _tour.win_chance(mine, civ))
        if civ.get("is_bot"):
            result = await asyncio.to_thread(
                _tour.instant_duel, self.db, uid, tid, wager,
                self.rng)
            await ctx.send(self._duel_result_text(result))
            return
        result = await asyncio.to_thread(
            _tour.create_challenge, self.db, uid, tid, wager)
        if result.get("status") != "ok":
            await ctx.send(self._duel_result_text(result))
            return
        view = DuelAcceptView(self, tid, uid) \
            if str(tid).isdigit() else None
        msg = await ctx.send(
            f"<@{tid}> 🥊 **{mine.get('name')}** challenges "
            f"**{civ.get('name')}** to a duel — "
            f"**{result['wager']:,} gold** wager escrowed "
            f"(challenger win chance ~{chance}%). "
            f"Accept: `.duel accept {mine.get('name')}` · "
            f"Decline: `.duel decline {mine.get('name')}` "
            "(expires in 24h, then refunded).",
            view=view)
        if view is not None:
            view.message = msg

    # ---------------------------------------------------- tournament
    @commands.hybrid_command(
        name="tournament",
        description="Single-elimination tournament: join, fill "
                    "with bots, start the bracket")
    @app_commands.describe(
        action="join / leave / fill / start / status")
    @app_commands.choices(action=[
        app_commands.Choice(name="Status", value="status"),
        app_commands.Choice(name="Join (100 gold)", value="join"),
        app_commands.Choice(name="Leave (refund)", value="leave"),
        app_commands.Choice(name="Fill with bots", value="fill"),
        app_commands.Choice(name="Start bracket", value="start"),
    ])
    async def tournament(self, ctx,
                         action: Optional[str] = None):
        """🏆 .tournament join|leave|fill|start — 4–8 nations,
        entry 100, sponsor +500, champion takes the pool."""
        uid = str(ctx.author.id)
        action = (action or "status").strip().lower()
        if action == "join":
            result = await asyncio.to_thread(
                _tour.join_tournament, self.db, uid)
            if result.get("status") == "ok":
                await ctx.send(
                    f"🏆 **{result['name']}** entered the "
                    f"tournament ({result['entrants']}/"
                    f"{_tour.TOURNAMENT_MAX}, "
                    f"{_tour.TOURNAMENT_ENTRY} gold entry). "
                    f"Need {_tour.TOURNAMENT_MIN}+ to start — "
                    "`.tournament fill` pads with bot empires, "
                    "`.tournament start` runs the bracket.")
            elif result.get("reason") == "already_in":
                await ctx.send("🏆 You're already entered. Next: "
                               "`.tournament` for the bracket, "
                               "`.tournament start` when ready.")
            elif result.get("reason") == "full":
                await ctx.send("🏆 Bracket full (8). Next: "
                               "`.tournament start`.")
            elif result.get("reason") == "insufficient":
                await ctx.send(
                    f"💰 Entry is {_tour.TOURNAMENT_ENTRY} gold "
                    f"(you have {result.get('gold', 0):,}). "
                    "Next: `.tax`, then `.tournament join`.")
            else:
                await ctx.send("❌ You need a civilization first! "
                               "Use `.start <name>`")
            return
        if action == "leave":
            result = await asyncio.to_thread(
                _tour.leave_tournament, self.db, uid)
            await ctx.send(
                f"🏆 Left the tournament — "
                f"{result.get('refund', 0)} gold refunded."
                if result.get("status") == "ok" else
                "🏆 You're not entered. Next: `.tournament join`.")
            return
        if action == "fill":
            result = await asyncio.to_thread(
                _tour.fill_with_bots, self.db)
            if result.get("status") == "ok":
                await ctx.send(
                    "🤖 Bot empires entered: **"
                    + ", ".join(result["added"])
                    + f"** ({result['entrants']}/"
                    f"{_tour.TOURNAMENT_MAX}). Next: "
                    "`.tournament start`.")
            else:
                await ctx.send("🏆 No bot empires available to "
                               "fill (bracket full?). Next: "
                               "`.tournament`.")
            return
        if action == "start":
            result = await asyncio.to_thread(
                _tour.start_tournament, self.db, uid, self.rng)
            if result.get("status") == "ok":
                embed = create_embed(
                    f"🏆 Tournament — {result['champion_name']} "
                    "champion!",
                    "\n".join(result["bracket"])
                    + f"\n\n👑 **{result['champion_name']}** takes "
                    f"**{result['prize']:,} gold** "
                    f"(title #{result['titles']}). "
                    "Next bracket: `.tournament join`.",
                    discord.Color.gold())
                await ctx.send(embed=embed)
            elif result.get("reason") == "not_enough":
                await ctx.send(
                    f"🏆 Need {_tour.TOURNAMENT_MIN} entrants "
                    f"(have {result.get('entrants', 0)}). Next: "
                    "`.tournament fill` to pad with bot empires.")
            elif result.get("reason") == "not_entered":
                await ctx.send("🏆 Only entrants can start it. "
                               "Next: `.tournament join`.")
            else:
                await ctx.send("🏆 Bracket changed under us — "
                               "`.tournament` to see the state.")
            return
        state = await asyncio.to_thread(
            _tour.tournament_state, self.db)
        lines = ["🏆 **Tournament** — single elimination, entry "
                 f"{_tour.TOURNAMENT_ENTRY} gold, sponsor "
                 f"+{_tour.TOURNAMENT_SPONSOR}, champion takes "
                 "the pool + title. No land lost."]
        if state["entrants"]:
            lines.append("Entrants: " + ", ".join(
                f"{e['name']}{' 🤖' if e.get('is_bot') else ''}"
                for e in state["entrants"])
                + f"\nPrize pool: **{state['prize']:,} gold** · "
                f"`.tournament start` at "
                f"{_tour.TOURNAMENT_MIN}+ entrants")
        else:
            lines.append("No bracket open — `.tournament join` "
                         "opens one.")
        if state["last_champion"]:
            lines.append(f"👑 Last champion: "
                         f"**{state['last_champion']}**")
            lines += state["last_bracket"][:7]
        await ctx.send("\n".join(lines))

    # ------------------------------------------------------ congress
    @commands.hybrid_command(
        name="congress",
        description="World Congress: propose/vote on sanctions, "
                    "embargo, aid, condemnation")
    @app_commands.describe(
        query="propose <sanctions|embargo|aid|condemn> <nation> "
              "· vote yes/no · (blank = status)")
    async def congress(self, ctx, *, query: Optional[str] = None):
        """🏛️ .congress · .congress propose sanctions <nation> ·
        .congress vote yes"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        if not text:
            lines = await asyncio.to_thread(
                _congress.status_text, self.db)
            view = CongressView(self, ctx.author.id)
            view.message = await ctx.send(
                embed=create_embed("🏛️ World Congress",
                                   "\n".join(lines)),
                view=view)
            return
        head, _, rest = text.partition(" ")
        action = head.lower()
        if action == "vote":
            result = await asyncio.to_thread(
                _congress.vote, self.db, uid, rest.strip())
            if result.get("status") != "ok":
                await ctx.send({
                    "bad_vote": "🗳️ Vote `.congress vote yes` or "
                                "`.congress vote no`.",
                    "none_open": "🏛️ No resolution open. Next: "
                                 "`.congress propose sanctions "
                                 "<nation>`.",
                    "no_civ": "❌ You need a civilization first! "
                              "Use `.start <name>`",
                }.get(result.get("reason"),
                      "🏛️ Vote failed — `.congress` for status."))
                return
            lines = [f"🗳️ Vote cast: **{result['choice']}** — "
                     f"tally Yes **{result['yes']}** vs No "
                     f"**{result['no']}**."]
            outcome = result.get("outcome")
            if outcome:
                lines.append(
                    ("✅ **Resolution PASSED.** "
                     if outcome["passed"] else
                     "❌ **Resolution FAILED.** ")
                    + (outcome.get("effect") or ""))
            await ctx.send("\n".join(lines))
            return
        if action == "propose":
            kind, _, name = rest.strip().partition(" ")
            resolution = _congress.normalize_resolution(kind)
            if resolution is None or not name.strip():
                await ctx.send(
                    "🏛️ Usage: `.congress propose "
                    "<sanctions|embargo|aid|condemn> <nation>` "
                    "(100 gold, one resolution at a time).")
                return
            tid, civ = await self._resolve(name.strip())
            if not tid or not civ:
                await self._no_nation(
                    ctx, name,
                    f".congress propose {resolution} <nation>")
                return
            result = await asyncio.to_thread(
                _congress.propose, self.db, uid, resolution, tid)
            if result.get("status") != "ok":
                await ctx.send({
                    "already_open": "🏛️ A resolution is already "
                                    "open — `.congress` to see "
                                    "it, `.congress vote yes/no` "
                                    "to vote.",
                    "cooldown": "🏛️ You proposed recently — next "
                                f"proposal after "
                                f"{result.get('ready_at')} UTC. "
                                "Vote on the open one meanwhile: "
                                "`.congress`.",
                    "empty_fund": "🕊️ Congress fund is too empty "
                                  f"for aid ({result.get('fund')} "
                                  "gold). Sanctions fill it: "
                                  "`.congress propose sanctions "
                                  "<nation>`.",
                    "insufficient": "💰 Proposing costs 100 gold. "
                                    "Next: `.tax`, then retry.",
                    "self_target": "🏛️ Can't propose that against "
                                   "yourself (aid excepted).",
                    "no_civ": "❌ You need a civilization first! "
                              "Use `.start <name>`",
                }.get(result.get("reason"),
                      "🏛️ Proposal failed — `.congress` for "
                      "status."))
                return
            spec = _congress.RESOLUTIONS[resolution]
            lines = [
                f"🏛️ **World Congress:** {spec['emoji']} "
                f"**{spec['label']}** vs **{civ.get('name')}** "
                f"proposed — {spec['blurb']}.",
                f"🗳️ Opening tally (bots voted by interest): "
                f"Yes **{result['yes']}** vs No "
                f"**{result['no']}** — passes at "
                f"{_congress.PASS_WEIGHT}+ yes-weight. "
                "Vote: `.congress vote yes` / `no`."]
            outcome = result.get("outcome")
            if outcome:
                lines.append(
                    ("✅ **Resolution PASSED immediately.** "
                     if outcome["passed"] else
                     "❌ **Resolution FAILED immediately.** ")
                    + (outcome.get("effect") or ""))
            await ctx.send("\n".join(lines))
            return
        lines = await asyncio.to_thread(
            _congress.status_text, self.db)
        await ctx.send("\n".join(lines)
                       + "\nCommands: `.congress propose "
                         "<sanctions|embargo|aid|condemn> <nation>`"
                         " · `.congress vote yes/no`")


async def setup(bot):
    await bot.add_cog(Round4Cog(bot))
