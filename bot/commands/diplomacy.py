"""Diplomacy: alliances, trade, mail, peace, ceasefires, coalitions.

Union treatment (mirrors bot/commands/unions.py): every proposal is an
embed with target-only Accept/Decline buttons, a channel ping and a
best-effort DM, expires in 24h, and can be answered without copying an
ID (no-arg = your only/latest pending proposal; several = a list to
pick from; the ID form still works). Guards run at proposal time AND
again inside the decision (button or command), because war/resource/
alliance state may have changed in between. Decisions are serialized
per proposal so a double-click / button+command race cannot apply a
deal twice; trade additionally goes through the transactional
Database.execute_trade, which re-checks both balances atomically.

Union partners share one economy, so ally/trade/send/peace/ceasefire
between members of the same union are refused (mirrors the same_union
guards in market/auction/espionage): a trade or send between them
would write the two member docs separately and corrupt the shared
pool. Mail between union partners is harmless and stays allowed.
"""
import asyncio
import logging
import random
import uuid
from datetime import timedelta
from typing import Optional, List

import discord
from discord import app_commands
from discord.ext import commands

from bot.utils import iso_utc, parse_iso_utc, utcnow
from bot.views import ProposalView


def _ac_factors(factors):
    from bot import ally_calls as _ac
    return _ac.format_factors(factors)


class _FakeMember:
    def __init__(self, uid):
        self.id = int(uid) if str(uid).isdigit() else uid
        self.mention = f'<@{uid}>'


logger = logging.getLogger(__name__)

MAX_ANNEX_TERRITORIES = 5
ANNEX_FRACTION_CAP = 0.25
PROPOSAL_TTL_HOURS = 24
RESOURCES = ("gold", "food", "wood", "stone")
ICONS = {"gold": "🪙", "food": "🌾", "wood": "🪵", "stone": "🪨"}
NO_CIV = "❌ You need a civilization first! Use `.start <name>`."


class _PactAidView(discord.ui.View):
    """Buttons: send preset aid to pact leader / weakest member."""
    def __init__(self, cog, author_id, pact):
        super().__init__(timeout=180)
        self.cog, self.author_id, self.pact = cog, str(author_id), pact
        for label, gold, soldiers in (
                ("💰 500 gold to leader", 500, 0),
                ("💰 1,000 gold to leader", 1000, 0),
                ("🪖 200 soldiers to leader", 0, 200),
                ("🤝 1,000g + 200🪖 to leader", 1000, 200)):
            btn = discord.ui.Button(
                label=label, style=discord.ButtonStyle.primary)
            btn.callback = self._make(gold, soldiers)
            self.add_item(btn)

    def _make(self, gold, soldiers):
        async def _cb(interaction):
            if str(interaction.user.id) != self.author_id:
                await interaction.response.send_message(
                    "Not your aid menu.", ephemeral=True)
                return
            from bot import pacts as _pacts
            leader = str(self.pact.get("leader_id"))
            if leader == self.author_id:
                await interaction.response.send_message(
                    "You lead this pact — `.pact aid <member> "
                    "<gold> [soldiers]`", ephemeral=True)
                return
            ok, text = await asyncio.to_thread(
                _pacts.send_aid, self.cog.db, self.author_id,
                leader, gold, soldiers)
            await interaction.response.send_message(text)
        return _cb


class DiplomacyCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self._locks = {}

    # ============================================================
    # INTERNAL HELPERS
    # ============================================================
    def _lock(self, key):
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = asyncio.Lock()
        return lock

    def _invalidate(self, *user_ids):
        """Drop per-civ caches + the bulk civilizations cache after a
        write that bypassed CivilizationManager (alliance/peace/war
        docs), mirroring UnionCommands._invalidate."""
        for uid in user_ids:
            if uid:
                try:
                    self.civ_manager._invalidate_civ(str(uid))
                except Exception:
                    pass
        try:
            self.db.invalidate_bulk_cache("civilizations")
        except Exception:
            pass

    @staticmethod
    def _same_union(civ_a, civ_b) -> bool:
        members_a = [str(m) for m in
                     ((civ_a or {}).get("union") or {}).get("members") or []]
        members_b = [str(m) for m in
                     ((civ_b or {}).get("union") or {}).get("members") or []]
        return len(members_a) >= 2 and bool(set(members_a) & set(members_b))

    @staticmethod
    def _label(civ, user=None) -> str:
        """'**Nation** (@username)' — username from the member object
        when we have it, else the stored discord_username. Bot
        countries get their 🤖 tier label."""
        from bot import bot_countries as _bc
        if _bc.is_bot(civ):
            return f"**{_bc.bot_label(civ)}**"
        name = (civ or {}).get("name") or "Unknown nation"
        username = getattr(user, "name", None) or \
            (civ or {}).get("discord_username")
        return f"**{name}** (@{username})" if username else f"**{name}**"

    async def _respond(self, ctx, content: str = None,
                       embed: discord.Embed = None,
                       ephemeral: bool = False):
        is_slash = getattr(ctx, "interaction", None) is not None
        if is_slash:
            kwargs = {"ephemeral": ephemeral}
            if content is not None:
                kwargs["content"] = content
            if embed is not None:
                kwargs["embed"] = embed
            try:
                if not ctx.interaction.response.is_done():
                    await ctx.interaction.response.send_message(**kwargs)
                else:
                    await ctx.interaction.followup.send(**kwargs)
                return
            except Exception:
                logger.exception("Interaction response failed")
        await ctx.send(content=content, embed=embed)

    async def _dm(self, target, text):
        """Best-effort DM; the channel ping is the reliable path."""
        try:
            user = target
            if not hasattr(user, "send"):
                user = await self.bot.fetch_user(int(target))
            await user.send(text)
        except Exception:
            pass  # DMs closed: channel ping still lands.

    def _are_allied(self, user_a: str, user_b: str) -> bool:
        try:
            docs = self.db.client.collection("alliances") \
                .where("members", "array_contains", user_a).stream()
            for doc in docs:
                if user_b in [str(m) for m in
                              doc.to_dict().get("members", [])]:
                    return True
            return False
        except Exception:
            logger.exception("_are_allied error")
            return False

    def _unique_pact_name(self, name: str) -> str:
        """name, or name II / III / ... until no alliance uses it."""
        try:
            taken = {(doc.to_dict() or {}).get("name")
                     for doc in self.db.client.collection(
                         "alliances").stream()}
        except Exception:
            logger.exception("pact name scan failed")
            return name
        if name not in taken:
            return name
        suffixes = ["II", "III", "IV", "V", "VI", "VII", "VIII",
                    "IX", "X"]
        for suffix in suffixes:
            cand = f"{name} {suffix}"[:50]
            if cand not in taken:
                return cand
        n = 11
        while f"{name} {n}"[:50] in taken:
            n += 1
        return f"{name} {n}"[:50]

    def _check_war(self, a_id: str, b_id: str) -> bool:
        for war in self.db.get_wars(status="ongoing", resolve_names=False):
            a, d = str(war.get("attacker_id")), str(war.get("defender_id"))
            if (a == str(a_id) and d == str(b_id)) or (a == str(b_id) and d == str(a_id)):
                return True
        try:
            from bot import coalition as _coal
            return _coal.war_between(self.db, a_id, b_id) is not None
        except Exception:
            logger.exception("coalition war check failed")
            return False

    def _scan_pending(self, collection):
        """All unexpired docs in a proposal collection (sync)."""
        out = []
        try:
            for doc in self.db.client.collection(collection).stream():
                data = doc.to_dict() or {}
                exp = parse_iso_utc(data.get("expires") or "")
                if exp is not None and exp <= utcnow():
                    continue
                data["id"] = doc.id
                out.append(data)
        except Exception:
            logger.exception("proposal scan failed for %s", collection)
        out.sort(key=lambda d: str(d.get("created_at") or ""))
        return out

    async def _pair_proposal(self, collection, user_id, target_id):
        """Pending proposal between the pair, either direction."""
        pending = await asyncio.to_thread(self._scan_pending, collection)
        for proposal in pending:
            pair = {str(proposal.get("proposer_id")),
                    str(proposal.get("target_id"))}
            if pair == {str(user_id), str(target_id)}:
                return proposal
        return None

    async def _resolve_pending(self, ctx, given_id, pending, verb,
                               describe, empty_hint):
        """Resolve an ID arg, or the caller's pending proposal.

        No ID + exactly one pending -> that one. No ID + several ->
        list them and ask for an ID (union pattern). Returns the
        proposal dict or None (message already sent)."""
        if given_id:
            for proposal in pending:
                if str(proposal["id"]) == str(given_id):
                    return proposal
            await self._respond(
                ctx, content="❌ That proposal isn't waiting for you "
                             "(it may have expired or already been "
                             f"answered). {empty_hint}")
            return None
        if not pending:
            await self._respond(
                ctx, content=f"❌ You have no pending proposal to {verb}. "
                             f"{empty_hint}")
            return None
        if len(pending) > 1:
            lines = "\n".join(f"• `{p['id']}` — {describe(p)}"
                              for p in pending)
            await self._respond(
                ctx, content=f"You have {len(pending)} pending "
                             f"proposals:\n{lines}\n"
                             f"Use `.{verb} <id>` for the one you want.")
            return None
        return pending[0]

    def _proposal_view(self, target_id, decision):
        """decision(accept: bool) -> awaitable[str]. Buttons reopen if
        the decision failed cleanly (e.g. can't afford it yet), so the
        target can retry before the 24h expiry."""
        return ProposalView(
            target_id,
            on_accept=lambda i: decision(True),
            on_decline=lambda i: decision(False),
            timeout=PROPOSAL_TTL_HOURS * 3600,
            reopen_on_error=True)

    async def _send_proposal(self, ctx, target, embed, view, dm_text):
        view.message = await ctx.send(
            f"<@{target.id}> — proposal for you!", embed=embed, view=view)
        await self._dm(target, dm_text)

    async def _pair_civs(self, ctx, target, verb):
        """(user_id, civ, target_id, target_civ) or None after sending
        the self / no-civ / same-union error. Target may be a Member,
        <@id>, or a nation name (bot countries)."""
        from bot import bot_countries as _bc
        user_id = str(ctx.author.id)
        if hasattr(target, "id"):
            target_id = str(target.id)
        else:
            target_id, _civ = await asyncio.to_thread(
                _bc.resolve_target, self.bot.db, target)
            if not target_id:
                _hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.bot.db, str(target))
                await self._respond(
                    ctx, content="❌ No civilization by that name — "
                                 "check `.bots` / `.leaderboard`."
                                 + _hint)
                return None
        if target_id == user_id:
            await self._respond(
                ctx, content=f"❌ You can't {verb} yourself.")
            return None
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return None
        target_civ = await self.bot.aciv.get_civilization(target_id)
        if not target_civ:
            await self._respond(
                ctx, content="❌ They doesn't have a civilization yet — "
                             "they need `.start <name>` first.")
            return None
        if self._same_union(civ, target_civ):
            await self._respond(
                ctx, content="❌ They're in your union — you already "
                             "share one nation, economy and military.")
            return None
        return user_id, civ, target_id, target_civ

    # ============================================================
    # AUTOCOMPLETE
    # ============================================================
    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction, current)

    async def _alliance_id_autocomplete(self, interaction, current: str):
        uid = str(interaction.user.id)
        candidates = []
        for proposal in await self.bot.adb.get_alliance_proposals_for_user(uid):
            label = f"{proposal['id']} - {proposal.get('alliance_name', '?')}"
            if current.lower() in label.lower():
                candidates.append(app_commands.Choice(
                    name=label[:100], value=proposal["id"]))
        return candidates[:25]

    async def _trade_id_autocomplete(self, interaction, current: str):
        uid = str(interaction.user.id)
        candidates = []
        for trade in await self.bot.adb.get_trade_proposals_for_user(uid):
            label = (f"{trade['id']} - {trade.get('offer_amount', '?')} "
                     f"{trade.get('offer_resource', '?')} for "
                     f"{trade.get('request_amount', '?')} "
                     f"{trade.get('request_resource', '?')}")
            if current.lower() in label.lower():
                candidates.append(app_commands.Choice(
                    name=label[:100], value=trade["id"]))
        return candidates[:25]

    async def _peace_id_autocomplete(self, interaction, current: str):
        uid = str(interaction.user.id)
        candidates = []
        try:
            offers = await self.bot.adb.get_peace_offers(uid)
        except Exception:
            offers = []
        for offer in offers:
            if offer.get("receiver_id") != uid or self._peace_expired(offer):
                continue
            label = (f"{offer['id']} - {offer.get('offerer_name', '?')} "
                     f"({offer.get('type', 'peace')})")
            if current.lower() in label.lower():
                candidates.append(app_commands.Choice(
                    name=label[:100], value=offer["id"]))
        return candidates[:25]

    # ============================================================
    # ALLIANCES
    # ============================================================
    @commands.hybrid_command(name='ally')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Civilization leader to ally with",
                           alliance_name="Name of the alliance")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def propose_alliance(self, ctx,
                               target: Optional[str] = None,
                               *, alliance_name: Optional[str] = None):
        # ".ally Kingdom of Prussia Iron Pact": split nation name from
        # alliance name by longest matching civ name.
        if isinstance(target, str) and alliance_name:
            from bot import bot_countries as _bc
            _civ, _rest = await asyncio.to_thread(
                _bc.match_name_prefix, self.bot.db,
                f"{target} {alliance_name}")
            if _civ is not None:
                target = _civ.get("name")
                alliance_name = _rest
        if not target:
            await self._respond(
                ctx, content="🤝 **Alliance Proposal**\n"
                             "Usage: `.ally <nation> [pact name]`\n"
                             "Example: `.ally @player Iron Pact` or "
                             "`.ally Republic of Venice` (auto-named).\n"
                             "You can hold **many** alliances at once "
                             "— one bilateral pact per nation.")
            return
        alliance_name = (alliance_name or "").strip()[:50]
        pair = await self._pair_civs(ctx, target, "ally with")
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        if not alliance_name:
            alliance_name = await asyncio.to_thread(
                self._unique_pact_name,
                f"{civ.get('name') or 'Nation'}-"
                f"{target_civ.get('name') or 'Nation'} Pact"[:50])
        if isinstance(target, str):
            from bot import bot_countries as _bc
            target = _bc._BotMember(target_civ)
            if target_id.isdigit():
                target.mention = f"<@{target_id}>"
        if await asyncio.to_thread(self._check_war, user_id, target_id):
            await self._respond(
                ctx, content="❌ You're at war with them — make peace "
                             "first (`.simplepeace` / `.peacedraft`).")
            return
        if await asyncio.to_thread(self._are_allied, user_id, target_id):
            await self._respond(
                ctx, content="❌ You're already in an alliance together!")
            return
        from bot import bot_countries as _bc2
        if _bc2.is_bot(target_civ):
            from bot import ally_calls as _ac
            left = _ac.ally_cooldown_left(civ, target_id)
            if left:
                await self._respond(
                    ctx, content=f"⌛ {_bc2.bot_label(target_civ)} "
                                 f"declined you recently — they "
                                 f"won't reconsider for "
                                 f"**{left.total_seconds() / 3600:.1f}h**. "
                                 f"Trade with them meanwhile "
                                 f"(`.trade`) to warm relations.")
                return
        # Multiple bilateral alliances allowed: no one-alliance
        # guard. A taken pact name just gets a suffix.
        if await self.bot.adb.get_alliance_by_name(alliance_name):
            alliance_name = await asyncio.to_thread(
                self._unique_pact_name, alliance_name)
        if await self._pair_proposal("alliance_proposals", user_id, target_id):
            await self._respond(
                ctx, content="⏳ There's already a pending alliance "
                             "proposal between you two — answer it with "
                             "`.acceptally` / `.rejectally` "
                             "(expires in 24h).")
            return
        alliance_id = str(random.randint(100000, 999999))
        while await self.bot.adb.get_alliance_proposal(alliance_id):
            alliance_id = str(random.randint(100000, 999999))
        saved = await self.bot.adb.save_alliance_proposal(alliance_id, {
            "proposer_id": user_id,
            "target_id": target_id,
            "alliance_name": alliance_name,
            "expires": iso_utc(utcnow() + timedelta(hours=PROPOSAL_TTL_HOURS)),
            "created_at": iso_utc(),
        })
        if not saved:
            await self._respond(
                ctx, content="❌ Couldn't save that proposal — try again.")
            return
        embed = discord.Embed(
            title="🤝 Alliance Proposal",
            description=(f"{self._label(civ, ctx.author)} proposes an "
                         f"alliance with {self._label(target_civ, target)}: "
                         f"**{alliance_name}**."),
            color=discord.Color.blue())
        embed.add_field(
            name="How to respond",
            value=("Use the buttons below, or `.acceptally` / "
                   "`.rejectally` (no ID needed).\n"
                   "Expires in 24 hours."),
            inline=False)
        from bot import bot_countries as _bc
        if _bc.is_bot(target_civ):
            from bot import ally_calls as _ac
            chance, factors = await asyncio.to_thread(
                _ac.ally_accept_chance, self.db, user_id, civ,
                target_id, target_civ)
            accept = random.random() < chance
            text = await self._alliance_decision_text(
                target_id, alliance_id, accept)
            if accept:
                await asyncio.to_thread(
                    _ac.bump_relation, self.db, user_id, target_id, 2)
            else:
                await asyncio.to_thread(
                    _ac.set_ally_cooldown, self.db, user_id, target_id)
            await self._respond(
                ctx, content=f"🤖 {_bc.bot_label(target_civ)} "
                             f"{'accepted' if accept else 'declined'} "
                             f"your alliance "
                             f"(**{chance:.0%}** chance).\n"
                             f"{_ac.format_factors(factors)}\n{text}"
                             + ("" if accept else
                                f"\n⌛ They won't reconsider for "
                                f"{_ac.ALLY_REJECT_COOLDOWN_HOURS}h."))
            return
        view = self._proposal_view(
            target_id,
            lambda accept: self._alliance_decision_text(
                target_id, alliance_id, accept))
        await self._send_proposal(
            ctx, target, embed, view,
            f"🤝 {self._label(civ)} proposed the **{alliance_name}** "
            f"alliance with {self._label(target_civ)}. Accept with the "
            "buttons in the channel or `.acceptally` (expires in 24h).")

    async def _alliance_decision_text(self, user_id, alliance_id, accept):
        """Shared accept/reject core for commands + proposal buttons.
        Returns a result message string (❌-prefixed = failed cleanly,
        proposal may still be answerable)."""
        async with self._lock(f"ally:{alliance_id}"):
            proposal = await self.bot.adb.get_alliance_proposal(alliance_id)
            if not proposal:
                return ("❌ That alliance proposal is gone (expired or "
                        "already answered).")
            if str(user_id) != str(proposal["target_id"]):
                return "❌ This proposal isn't addressed to you."
            proposer_id = str(proposal["proposer_id"])
            name = proposal["alliance_name"]
            if not accept:
                await self.bot.adb.delete_alliance_proposal(alliance_id)
                return (f"<@{proposer_id}> 🤝 **Alliance declined.** "
                        f"**{name}** was not formed; nothing changed.")
            # Stale-state recheck: the world may have moved in 24h.
            proposer_civ = await self.bot.aciv.get_civilization(proposer_id)
            target_civ = await self.bot.aciv.get_civilization(str(user_id))
            if not proposer_civ or not target_civ:
                await self.bot.adb.delete_alliance_proposal(alliance_id)
                return "❌ One of you no longer has a civilization."
            if self._same_union(proposer_civ, target_civ):
                await self.bot.adb.delete_alliance_proposal(alliance_id)
                return ("❌ You're in the same union now — an alliance "
                        "on top of that does nothing.")
            if await asyncio.to_thread(self._check_war, proposer_id,
                                       str(user_id)):
                return ("❌ You're at war with them now — make peace "
                        "before allying. The proposal stays open for 24h.")
            if await asyncio.to_thread(self._are_allied, proposer_id,
                                       str(user_id)):
                await self.bot.adb.delete_alliance_proposal(alliance_id)
                return "❌ You're already allied together."
            # Many alliances at once are fine; only the pair
            # itself must not already be allied (checked above).
            if await self.bot.adb.get_alliance_by_name(name):
                name = await asyncio.to_thread(
                    self._unique_pact_name, name)
            if not await self.bot.adb.create_alliance(
                    name, proposer_id, description=""):
                return "❌ Failed to create the alliance — try again."
            alliance = await self.bot.adb.get_alliance_by_name(name)
            added = alliance and await self.bot.adb.update_document(
                "alliances", alliance["id"],
                {"members": [proposer_id, str(user_id)]})
            if not added:
                if alliance:
                    await self.bot.adb.delete_document(
                        "alliances", alliance["id"])
                return "❌ Failed to form the alliance — try again."
            await self.bot.adb.delete_alliance_proposal(alliance_id)
            self._invalidate(proposer_id, user_id)
            return (f"🤝 **Alliance Formed!** **{name}**: "
                    f"{self._label(proposer_civ)} + "
                    f"{self._label(target_civ)}. "
                    f"<@{proposer_id}> `.break <nation>` ends this "
                    f"pact; `.allies` lists all your alliances.")

    async def _alliance_decision_command(self, ctx, alliance_id, accept):
        verb = "acceptally" if accept else "rejectally"
        pending = await self.bot.adb.get_alliance_proposals_for_user(
            str(ctx.author.id))
        proposal = await self._resolve_pending(
            ctx, alliance_id, pending, verb,
            lambda p: f"**{p.get('alliance_name', '?')}** alliance",
            "Proposals arrive via `.ally @player <name>`; check "
            "`.inbox`.")
        if proposal is None:
            return
        text = await self._alliance_decision_text(
            str(ctx.author.id), proposal["id"], accept)
        await self._respond(ctx, content=text)

    @commands.hybrid_command(name='acceptally')
    @app_commands.describe(
        alliance_id="Pending alliance proposal ID (optional)")
    @app_commands.autocomplete(alliance_id=_alliance_id_autocomplete)
    async def accept_alliance(self, ctx, alliance_id: str = None):
        await self._alliance_decision_command(ctx, alliance_id, True)

    @commands.hybrid_command(name='rejectally')
    @app_commands.describe(
        alliance_id="Pending alliance proposal ID (optional)")
    @app_commands.autocomplete(alliance_id=_alliance_id_autocomplete)
    async def reject_alliance(self, ctx, alliance_id: str = None):
        await self._alliance_decision_command(ctx, alliance_id, False)

    @commands.hybrid_command(name='allies')
    async def list_allies(self, ctx):
        """All your alliances/pacts + union partners, bot tiers
        included. You may hold many bilateral pacts at once."""
        from bot import coalition as coal
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        alliances = await self.bot.adb.find_alliances_for_user(user_id)
        lines = []
        allied_ids = set()
        for alliance in sorted(alliances,
                               key=lambda a: str(a.get("name") or "")):
            others = [str(m) for m in alliance.get("members") or []
                      if str(m) != user_id]
            allied_ids.update(others)
            labels = []
            for ally_id in others:
                ally_civ = await self.bot.aciv.get_civilization(ally_id)
                labels.append(self._label(ally_civ) if ally_civ
                              else f"<@{ally_id}>")
            kind = "pact" if len(others) == 1 else "alliance"
            lines.append(f"🤝 **{alliance.get('name')}** ({kind}): "
                         + ", ".join(labels))
        # Union partners count as allies too.
        ally_ids = await asyncio.to_thread(
            coal.ally_ids, self.db, user_id, civ)
        for ally_id in sorted(ally_ids - allied_ids):
            ally_civ = await self.bot.aciv.get_civilization(ally_id)
            if ally_civ:
                lines.append(f"🔗 Union partner: "
                             f"{self._label(ally_civ)}")
        embed = discord.Embed(
            title="🤝 Your Allies",
            description=("\n".join(lines) if lines else
                         "No allies yet. `.ally <nation> [pact name]` "
                         "— bot countries roll accept/reject by "
                         "tier, strength and history. You can ally "
                         "with **many** nations at once."),
            color=discord.Color.blue())
        embed.add_field(
            name="Manage / call them to war",
            value="`.break <nation>` ends one pact · "
                  "`.leavealliance [name]` leaves a group alliance.\n"
                  "In a war? `.coalition call` lists allies + "
                  "their answer odds; `.coalition call <ally>` "
                  "calls one in.",
            inline=False)
        await self._respond(ctx, embed=embed)

    async def _leave_alliance_doc(self, ctx, civ, alliance):
        """Leave one alliance/pact doc: -10 happiness, betrayal
        memory for its other members, announcement. Other pacts
        are untouched."""
        user_id = str(ctx.author.id)
        members = [str(m) for m in alliance.get("members", [])]
        left = await self.bot.adb.leave_alliance(alliance["id"], user_id)
        if not left:
            await self._respond(
                ctx, content="❌ Couldn't leave the alliance — "
                             "nothing changed, try again.")
            return False
        await self.bot.aciv.update_population(user_id, {"happiness": -10})
        # Betrayal memory: ex-allies (esp. bots) remember who left.
        def _remember():
            for other in members:
                if other == user_id:
                    continue
                try:
                    ociv = self.db.get_civilization(other) or {}
                    betrayals = dict(ociv.get("betrayals") or {})
                    betrayals[user_id] = iso_utc()
                    self.db.client.collection(
                        "civilizations").document(other).update(
                        {"betrayals": betrayals})
                except Exception:
                    logger.exception("betrayal memory failed")
        await asyncio.to_thread(_remember)
        self._invalidate(user_id, *members)
        dissolved = len(members) <= 2
        embed = discord.Embed(
            title="💔 Alliance Broken",
            description=(f"{self._label(civ, ctx.author)} left "
                         f"**{alliance['name']}**"
                         + (" — with only two members, the pact is "
                            "dissolved." if dissolved else ".")
                         + "\nConsequence: **-10 happiness**. "
                           "Your other alliances are untouched."),
            color=discord.Color.red())
        await self._respond(ctx, embed=embed)
        others = [m for m in members if m != user_id]
        if others:
            await ctx.send(
                " ".join(f"<@{m}>" for m in others)
                + f" 💔 {self._label(civ)} left the "
                  f"**{alliance['name']}** alliance.")
        return True

    @commands.hybrid_command(name='break')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(
        target="Ally to break with (optional if you have one pact)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def break_alliance(self, ctx, *,
                             target: Optional[str] = None):
        """Break ONE pact: `.break <nation>`. Bare `.break` works
        only when you hold a single alliance."""
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        alliances = await self.bot.adb.find_alliances_for_user(user_id)
        if not alliances:
            await self._respond(
                ctx, content="❌ You're not in any alliance. Form one "
                             "with `.ally <nation> [pact name]`.")
            return
        if target:
            pair = await self._pair_civs(ctx, target, "break with")
            if not pair:
                return
            _, _, target_id, target_civ = pair
            shared = [a for a in alliances
                      if target_id in [str(m) for m in
                                       a.get("members") or []]]
            if not shared:
                await self._respond(
                    ctx, content=f"❌ You're not allied with "
                                 f"{self._label(target_civ)} — "
                                 "`.allies` lists your pacts.")
                return
            bilateral = [a for a in shared
                         if len(a.get("members") or []) <= 2]
            if not bilateral:
                names = ", ".join(f"**{a.get('name')}**"
                                  for a in shared)
                await self._respond(
                    ctx, content=f"❌ You share the group alliance "
                                 f"{names} with them — leaving it "
                                 "breaks with every member. Use "
                                 "`.leavealliance <name>` if that's "
                                 "really what you want.")
                return
            await self._leave_alliance_doc(ctx, civ, bilateral[0])
            return
        if len(alliances) > 1:
            lines = "\n".join(
                f"• **{a.get('name')}**" for a in alliances)
            await self._respond(
                ctx, content="You hold several alliances — which "
                             f"one?\n{lines}\n`.break <nation>` ends "
                             "one pact, `.leavealliance <name>` "
                             "leaves a group.")
            return
        await self._leave_alliance_doc(ctx, civ, alliances[0])

    @commands.hybrid_command(name='leavealliance')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(
        name="Group alliance name (optional if you're in one)")
    async def leave_alliance_cmd(self, ctx, *, name=None):
        """Leave a multi-member group alliance (bilateral pacts
        are `.break <nation>`)."""
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        alliances = await self.bot.adb.find_alliances_for_user(user_id)
        groups = [a for a in alliances
                  if len(a.get("members") or []) > 2]
        if name:
            wanted = name.strip().lower()
            groups = [a for a in groups
                      if wanted in str(a.get("name") or "").lower()]
            if not groups:
                await self._respond(
                    ctx, content=f"❌ No group alliance matching "
                                 f"**{name}** — `.allies` lists "
                                 "yours (bilateral pacts end with "
                                 "`.break <nation>`).")
                return
        if not groups:
            await self._respond(
                ctx, content="❌ You're not in a group alliance. "
                             "Bilateral pacts end with "
                             "`.break <nation>`; `.allies` lists "
                             "everything you hold.")
            return
        if len(groups) > 1:
            lines = "\n".join(f"• **{a.get('name')}**" for a in groups)
            await self._respond(
                ctx, content="You're in several group alliances — "
                             f"which one?\n{lines}\n"
                             "`.leavealliance <name>`")
            return
        await self._leave_alliance_doc(ctx, civ, groups[0])

    # ============================================================
    # PACTS (HOI4-style factions: one per nation, leader-led)
    # ============================================================
    PACT_HELP = (
        "🛡️ **Pacts** — HOI4-style factions (one pact per nation; "
        "bilateral `.ally` pacts are separate and unlimited)\n"
        "`.pact create <name>` — found a pact (you lead it)\n"
        "`.pact invite <nation>` — invite (players get buttons, "
        "bots roll accept/reject)\n"
        "`.pact join` / `.pact decline` — answer an invite\n"
        "`.pact join <name>` — apply to a historic pact "
        "(Warsaw Pact/NATO/Central Powers; strength score "
        "provinces×100+soldiers/10+gold/100 ≥ 1,200, bot members "
        "vote; ≥2,500 and they invite you)\n"
        "`.pact leave` · `.pact kick <nation>` (leader)\n"
        "`.pact list` — every pact · `.pact info [name]` — members "
        "+ combined stats\n"
        "`.pact color <#hex|name>` · `.pact flag` (attach image) — "
        "leader sets the faction colour/flag (`.map pact` paints "
        "all members in it)\n"
        "`.pact union` — leader proposes merging the pact into one "
        "union (unanimous vote; `.pact unionaccept` / "
        "`.pact uniondecline`)\n"
        "⚔️ **Alliance wars:** `.pact war <pact>` (leader; justify "
        "vs their leader first) — every member piles in and is "
        "at war with EVERY enemy pact member, shared war score. `.pact war` = status. Bot leader declined? "
        "`.pact sneak <pact>` — pose as the palace cleaner and "
        "sway them (odds shown, low risk, no attempt cooldown, "
        "caught = fine + stacking suspicion). `.pact peace` "
        "(leader) "
        "offers coalition peace priced from the shared score; "
        "enemy leader answers `.pact peace accept|decline`\n"
        "🗣️ **Discuss:** `.pact discuss` / `.pact talk` — leader "
        "menu (war/peace/aid/counterattack/trade/message); bot "
        "leaders judge from ideology + memory (relationship/"
        "grievances/promises), human leaders get Accept/Decline. "
        "Text: `.pact discuss war <pact>` · `aid 500` · "
        "`counterattack [pact] [level]` · `message <text>` · "
        "`accept|decline|cancel [id]`.\n"
        "💰 **Aid:** `.pact aid <pact|member nation> <gold> "
        "[soldiers]` — e.g. `.pact aid NATO 1000 200` sends to "
        "that pact's leader; `.pact aid` alone opens buttons. "
        "Kill a pact leader and you 👑 seize leadership of "
        "their pact.\n"
        "Members are allies: `.coalition call` works on them.")

    async def _my_pact(self, ctx, need_leader=False):
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        pact = await asyncio.to_thread(_pacts.pact_for, self.db, user_id)
        if not pact:
            await self._respond(
                ctx, content="❌ You're not in a pact. "
                             "`.pact create <name>` founds one.")
            return None
        if need_leader and str(pact.get("leader_id")) != user_id:
            leader = await self.bot.aciv.get_civilization(
                str(pact.get("leader_id")))
            await self._respond(
                ctx, content=f"❌ Only the leader of "
                             f"**{pact.get('name')}** "
                             f"({self._label(leader) if leader else '?'}) "
                             "can do that. Next: ask them, or "
                             "`.pact leave` and `.pact create <name>` "
                             "your own.")
            return None
        return pact

    async def _pact_embed(self, pact):
        from bot import pacts as _pacts
        rows, totals = await asyncio.to_thread(
            _pacts.combined_stats, self.db, pact)
        lines = []
        for row in rows:
            crown = "👑 " if row["leader"] else ""
            lines.append(
                f"{crown}{self._label(row['civ'])} — "
                f"{row['provinces']} prov · "
                f"{row['soldiers']:,} soldiers · "
                f"{row['gold']:,} gold")
        embed = discord.Embed(
            title=f"🛡️ {pact.get('name')}",
            description="\n".join(lines) or "No members.",
            color=discord.Color.blue())
        from bot import cities as _cities
        _vp = sum(_cities.vp_total(
            (row["civ"] or {}).get("owned_territories"))
            for row in rows)
        embed.add_field(
            name="🛡️ Faction — Combined",
            value=(f"{totals['provinces']} provinces · "
                   f"{totals['soldiers']:,} soldiers · "
                   f"{totals['gold']:,} gold · "
                   f"{totals['citizens']:,} citizens · "
                   f"🏙️ {_vp} victory points"),
            inline=False)
        try:
            from bot import alliance_wars as _aw
            aw = await asyncio.to_thread(
                _aw.alliance_war_for_pact, self.db, pact.get("id"))
            if aw:
                atk, dfn, _war = await asyncio.to_thread(
                    _aw.shared_score, self.db, aw)
                embed.add_field(
                    name="⚔️ Alliance war",
                    value=(f"**{aw.get('attacker_pact_name')}** "
                           f"{atk} — {dfn} "
                           f"**{aw.get('defender_pact_name')}** "
                           "(shared score). `.pact war` for status, "
                           "leader: `.pact peace` to offer terms."),
                    inline=False)
        except Exception:
            logger.exception("pact embed alliance war failed")
        vote = pact.get("union_vote") or {}
        if vote.get("accepts") is not None and vote:
            embed.add_field(
                name="Union vote open",
                value=(f"{len(vote.get('accepts') or [])}/"
                       f"{len(pact['members'])} accepted — "
                       "`.pact unionaccept` / `.pact uniondecline`"),
                inline=False)
        return embed

    @commands.hybrid_command(name='pact')
    @commands.cooldown(1, 5, commands.BucketType.user)
    @app_commands.describe(
        action="create/invite/join/decline/leave/kick/list/info/"
               "create/invite/join/leave/list/info/war/sneak/peace/aid/discuss/talk",
        arg="Name / nation / colour, depending on the action")
    async def pact_cmd(self, ctx, action: str = None, *, arg: str = None):
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        action = (action or "info").strip().lower()
        arg = (arg or "").strip()

        if action == "help":
            await self._respond(ctx, content=self.PACT_HELP)
            return

        if action == "create":
            if not arg:
                await self._respond(
                    ctx, content="Usage: `.pact create <name>`")
                return
            name = arg[:50]
            existing = await asyncio.to_thread(
                _pacts.pact_for, self.db, user_id)
            if existing:
                await self._respond(
                    ctx, content=f"❌ You're already in "
                                 f"**{existing.get('name')}** — one "
                                 "pact per nation. `.pact leave` "
                                 "first.")
                return
            pact = await asyncio.to_thread(
                _pacts.create_pact, self.db, name, user_id,
                civ.get("map_color"), civ.get("flag_image_b64"))
            if not pact:
                await self._respond(
                    ctx, content=f"❌ A pact called **{name}** "
                                 "already exists — pick another name.")
                return
            await self._respond(
                ctx, content=f"🛡️ **{name}** founded — you lead it. "
                             "`.pact invite <nation>` to recruit; "
                             "`.map pact` paints members in the "
                             "pact colour.")
            return

        if action == "list":
            pacts = await asyncio.to_thread(_pacts.all_pacts, self.db)
            if not pacts:
                await self._respond(
                    ctx, content="No pacts yet. `.pact create <name>` "
                                 "founds the first faction.")
                return
            lines = []
            for pact in sorted(pacts, key=lambda p: -len(p["members"])):
                leader_civ = await self.bot.aciv.get_civilization(
                    str(pact.get("leader_id")))
                lines.append(
                    f"🛡️ **{pact.get('name')}** — "
                    f"{len(pact['members'])} member(s), led by "
                    f"{self._label(leader_civ) if leader_civ else '?'}")
            await self._respond(ctx, content="\n".join(lines))
            return

        if action == "info":
            if arg:
                pact, candidates = await asyncio.to_thread(
                    _pacts.find_pact, self.db, arg)
                if not pact:
                    hint = (" Did you mean: " + ", ".join(
                        f"`.pact info {c}`" for c in candidates[:5])
                        if candidates else "")
                    await self._respond(
                        ctx, content=f"❌ No pact matching **{arg}**."
                                     f"{hint} `.pact list` shows "
                                     "them all.")
                    return
            else:
                pact = await asyncio.to_thread(
                    _pacts.pact_for, self.db, user_id)
                if not pact:
                    await self._respond(ctx, content=self.PACT_HELP)
                    return
            await self._respond(ctx, embed=await self._pact_embed(pact))
            return

        if action == "invite":
            pact = await self._my_pact(ctx)  # any member may invite
            if not pact:
                return
            if not arg:
                await self._respond(
                    ctx, content="Usage: `.pact invite <nation>`")
                return
            pair = await self._pair_civs(ctx, arg, "invite")
            if not pair:
                return
            _, _, target_id, target_civ = pair
            if await asyncio.to_thread(self._check_war, user_id, target_id):
                await self._respond(
                    ctx, content="❌ You're at war with them — make "
                                 "peace before inviting them.")
                return
            their = await asyncio.to_thread(
                _pacts.pact_for, self.db, target_id)
            if their:
                await self._respond(
                    ctx, content=f"❌ {self._label(target_civ)} is "
                                 f"already in **{their.get('name')}** "
                                 "— one pact per nation.")
                return
            if await asyncio.to_thread(
                    _pacts.pending_invite_between, self.db,
                    pact["id"], target_id):
                await self._respond(
                    ctx, content="⏳ They already have a pending "
                                 "invite from your pact (24h).")
                return
            from bot import bot_countries as _bc
            if _bc.is_bot(target_civ):
                from bot import ally_calls as _ac
                # Same 6h rejection cooldown as .ally — pact
                # invite used to reroll every few seconds.
                left = _ac.ally_cooldown_left(civ, target_id)
                if left:
                    await self._respond(
                        ctx, content=(
                            f"🤖 {_bc.bot_label(target_civ)} "
                            "recently declined you — they'll "
                            f"reconsider in {left}."))
                    return
                chance, factors = await asyncio.to_thread(
                    _ac.ally_accept_chance, self.db, user_id, civ,
                    target_id, target_civ)
                if random.random() < chance:
                    await asyncio.to_thread(
                        _pacts.add_member, self.db, pact, target_id)
                    await asyncio.to_thread(
                        _ac.bump_relation, self.db, user_id, target_id, 2)
                    text = (f"🤖 {_bc.bot_label(target_civ)} joined "
                            f"**{pact.get('name')}** "
                            f"(**{chance:.0%}** chance).")
                else:
                    await asyncio.to_thread(
                        _ac.set_ally_cooldown, self.db,
                        user_id, target_id)
                    text = (f"🤖 {_bc.bot_label(target_civ)} declined "
                            f"**{pact.get('name')}** "
                            f"(**{chance:.0%}** chance).")
                await self._respond(
                    ctx, content=f"{text}\n{_ac.format_factors(factors)}")
                return
            invite = await asyncio.to_thread(
                _pacts.save_invite, self.db, pact["id"], user_id,
                target_id)
            embed = discord.Embed(
                title="🛡️ Pact Invitation",
                description=(f"{self._label(civ, ctx.author)} invites "
                             f"{self._label(target_civ)} to join "
                             f"**{pact.get('name')}**. Members are "
                             "allies and share the pact colour on "
                             "`.map pact`."),
                color=discord.Color.blue())
            embed.add_field(
                name="How to respond",
                value="Buttons below, or `.pact join` / "
                      "`.pact decline` (expires in 24h).",
                inline=False)
            target = _FakeMember(target_id)
            view = self._proposal_view(
                target_id,
                lambda accept: self._pact_invite_decision(
                    target_id, invite["id"], accept))
            await self._send_proposal(
                ctx, target, embed, view,
                f"🛡️ {self._label(civ)} invited you to the "
                f"**{pact.get('name')}** pact. `.pact join` to "
                "accept (expires in 24h).")
            return

        if action == "join" and arg:
            # Application to a (historic) pact by name (fuzzy).
            pact, candidates = await asyncio.to_thread(
                _pacts.find_pact, self.db, arg)
            if not pact:
                hint = (" Did you mean: " + ", ".join(
                    f"`.pact join {c}`" for c in candidates[:5])
                    if candidates else "")
                await self._respond(
                    ctx, content=f"❌ No pact matching **{arg}**."
                                 f"{hint} `.pact list` shows "
                                 "them all.")
                return
            if await asyncio.to_thread(
                    _pacts.pact_for, self.db, user_id):
                await self._respond(
                    ctx, content="❌ You're already in a pact — "
                                 "one per nation.")
                return
            member_civs = []
            for mid in pact["members"]:
                mc = await self.bot.aciv.get_civilization(mid)
                if mc:
                    member_civs.append(mc)
            war_pairs = []
            for mid in pact["members"]:
                if await asyncio.to_thread(
                        self._check_war, user_id, mid):
                    war_pairs.append(frozenset((user_id, mid)))
            accepted, reason = _pacts.application_decision(
                civ, member_civs, war_pairs=war_pairs)
            if not accepted:
                await self._respond(
                    ctx, content=f"🛡️ **{pact.get('name')}** "
                                 f"rejected your application: "
                                 f"{reason}.")
                return
            joined = await asyncio.to_thread(
                _pacts.add_member, self.db, pact, user_id)
            await self._respond(
                ctx, content=(f"🛡️ **{pact.get('name')}** accepted "
                              f"you ({reason})! `.map pact` paints "
                              "you in the pact colour."
                              if joined else
                              "❌ Couldn't join — try again."))
            return

        if action in ("join", "decline"):
            invites = await asyncio.to_thread(
                _pacts.pending_invites_for, self.db, user_id)
            if not invites:
                await self._respond(
                    ctx, content="❌ No pending pact invite for you.")
                return
            text = await self._pact_invite_decision(
                user_id, invites[0]["id"], action == "join")
            await self._respond(ctx, content=text)
            return

        if action == "leave":
            pact = await self._my_pact(ctx)
            if not pact:
                return
            removed, dissolved, new_leader = await asyncio.to_thread(
                _pacts.remove_member, self.db, pact, user_id)
            if not removed:
                await self._respond(ctx, content="❌ Couldn't leave.")
                return
            if dissolved:
                text = (f"🛡️ You left **{pact.get('name')}** — with "
                        "under two members the pact is dissolved.")
            elif new_leader:
                text = (f"🛡️ You left **{pact.get('name')}**; "
                        f"leadership passes to <@{new_leader}>.")
            else:
                text = f"🛡️ You left **{pact.get('name')}**."
            await self._respond(ctx, content=text)
            return

        if action == "kick":
            pact = await self._my_pact(ctx, need_leader=True)
            if not pact:
                return
            if not arg:
                await self._respond(
                    ctx, content="Usage: `.pact kick <nation>`")
                return
            pair = await self._pair_civs(ctx, arg, "kick")
            if not pair:
                return
            _, _, target_id, target_civ = pair
            if target_id not in pact["members"]:
                await self._respond(
                    ctx, content=f"❌ {self._label(target_civ)} "
                                 "isn't in your pact.")
                return
            await asyncio.to_thread(
                _pacts.remove_member, self.db, pact, target_id)
            await self._respond(
                ctx, content=f"🛡️ {self._label(target_civ)} was "
                             f"kicked from **{pact.get('name')}**.")
            return

        if action in ("color", "colour"):
            pact = await self._my_pact(ctx, need_leader=True)
            if not pact:
                return
            from bot.customize import parse_color
            color = parse_color(arg)
            if not color:
                await self._respond(
                    ctx, content="Usage: `.pact color <#hex|name>` "
                                 "(e.g. `.pact color crimson`)")
                return
            await asyncio.to_thread(
                _pacts.update_pact, self.db, pact, color=color)
            await self._respond(
                ctx, content=f"🎨 **{pact.get('name')}** colour set "
                             f"to `{color}` — see it on `.map pact`.")
            return

        if action == "flag":
            pact = await self._my_pact(ctx, need_leader=True)
            if not pact:
                return
            if arg.lower() == "reset":
                await asyncio.to_thread(
                    _pacts.update_pact, self.db, pact,
                    flag_image_b64=civ.get("flag_image_b64"))
                await self._respond(
                    ctx, content="🏳️ Pact flag reset to the "
                                 "leader's flag.")
                return
            atts = getattr(getattr(ctx, "message", None),
                           "attachments", None) or []
            if not atts:
                await self._respond(
                    ctx, content="Attach an image: `.pact flag` with "
                                 "a PNG/JPG attached, or "
                                 "`.pact flag reset`.")
                return
            from bot.customize import FlagError, process_flag_image
            try:
                raw = await atts[0].read()
                b64, _fmt, _size = process_flag_image(raw)
            except FlagError as exc:
                await self._respond(ctx, content=f"❌ {exc}")
                return
            except Exception:
                logger.exception("pact flag upload failed")
                await self._respond(
                    ctx, content="❌ Couldn't read that image.")
                return
            await asyncio.to_thread(
                _pacts.update_pact, self.db, pact, flag_image_b64=b64)
            await self._respond(
                ctx, content=f"🏳️ **{pact.get('name')}** flag set — "
                             "flags mode now flies it for every "
                             "member.")
            return

        if action == "union":
            pact = await self._my_pact(ctx, need_leader=True)
            if not pact:
                return
            await self._respond(
                ctx, content=await self._pact_union_propose(ctx, pact))
            return

        if action in ("unionaccept", "uniondecline"):
            pact = await self._my_pact(ctx)
            if not pact:
                return
            await self._respond(
                ctx, content=await self._pact_union_vote(
                    ctx, pact, action == "unionaccept"))
            return

        if action == "aid":
            target_name, gold, soldiers = _pacts.parse_aid_args(arg)
            if not target_name:
                # Button menu: aid your pact leader / members.
                pact = await asyncio.to_thread(
                    _pacts.pact_for, self.db, user_id)
                if not pact:
                    await self._respond(ctx, content=(
                        "🤝 **Send aid:** `.pact aid <pact name> "
                        "<gold> [soldiers]` sends to that pact's "
                        "leader — e.g. `.pact aid NATO 1000 200`. "
                        "Or `.pact aid <nation> 500` to any nation. "
                        "You're not in a pact yet: `.pact list` / "
                        "`.pact create <name>`."))
                    return
                view = _PactAidView(self, ctx.author.id, pact)
                await self._respond(ctx, content=(
                    f"🤝 **Aid {pact.get('name')}** — pick who + "
                    "amount (or `.pact aid <nation> <gold> "
                    "[soldiers]`):"), view=view)
                return
            # Pact name -> its leader; else nation name.
            pact, _cand = await asyncio.to_thread(
                _pacts.find_pact, self.db, target_name)
            if pact:
                target_id = str(pact.get("leader_id"))
                if target_id == user_id:
                    await self._respond(ctx, content=(
                        "❌ You lead that pact — aid a member: "
                        "`.pact aid <member nation> <gold> "
                        "[soldiers]`"))
                    return
            else:
                pair = await self._pair_civs(ctx, target_name, "aid")
                if not pair:
                    return
                _, _, target_id, _tc = pair
            ok, text = await asyncio.to_thread(
                _pacts.send_aid, self.db, user_id, target_id,
                gold, soldiers)
            await self._respond(ctx, content=text)
            return

        if action == "war":
            await self._respond(
                ctx, content=await self._pact_war(ctx, civ, arg))
            return

        if action in ("sneak", "cleaner"):
            await self._pact_sneak(ctx, civ, arg)
            return

        if action == "peace":
            await self._respond(
                ctx, content=await self._pact_peace(ctx, civ, arg))
            return

        if action in ("discuss", "talk"):
            await self._pact_discuss(ctx, civ, arg)
            return

        await self._respond(
            ctx, content=f"❌ Unknown pact action **{action}**.\n"
                         + self.PACT_HELP)

    async def _alliance_war_status(self, pact):
        from bot import alliance_wars as _aw
        aw = await asyncio.to_thread(
            _aw.alliance_war_for_pact, self.db, pact.get("id"))
        if not aw:
            return None, None
        atk, dfn, war = await asyncio.to_thread(
            _aw.shared_score, self.db, aw)
        war_name = (war or {}).get("war_name") or "the war"
        from bot import hoi4 as _hoi4
        _bar = _hoi4.score_bar(atk, dfn)
        text = (f"⚔️ **{aw.get('attacker_pact_name')}** vs "
                f"**{aw.get('defender_pact_name')}** — {war_name}\n"
                f"{atk} {_bar} {dfn}\n"
                f"Shared score: **{atk} — {dfn}** "
                f"({len(aw.get('attacker_members') or [])} vs "
                f"{len(aw.get('defender_members') or [])} nations). "
                "Fight with `.attack <enemy nation> 5 flank`; "
                "watch `.warpreview`. Leader ends it with "
                "`.pact peace` (terms priced from the shared "
                "score).")
        return aw, text

    async def _pact_war(self, ctx, civ, arg):
        """`.pact war [pact]` — status with no arg; leader declares
        an alliance war with a pact name (fuzzy)."""
        from bot import alliance_wars as _aw
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        pact = await asyncio.to_thread(
            _pacts.pact_for, self.db, user_id)
        if not pact:
            return ("❌ You're not in a pact. Next: "
                    "`.pact create <name>` or `.pact join <name>` "
                    "(`.pact list` shows factions).")
        if not arg:
            _aw_doc, text = await self._alliance_war_status(pact)
            if text:
                return text
            return (f"🛡️ **{pact.get('name')}** is at peace. "
                    "`.pact war <pact>` declares an alliance war "
                    "(human leader: justify vs their leader first; "
                    "bot leader judges member requests instantly). "
                    "`.pact list` shows targets.")
        enemy, candidates = await asyncio.to_thread(
            _pacts.find_pact, self.db, arg)
        if not enemy:
            hint = (" Did you mean: " + ", ".join(
                f"`.pact war {c}`" for c in candidates[:5])
                if candidates else "")
            return (f"❌ No pact matching **{arg}**.{hint} "
                    "`.pact list` shows them all.")
        if str(enemy.get("id")) == str(pact.get("id")):
            return ("❌ That's your own pact. Next: "
                    "`.pact list` and pick a rival faction.")
        enemy_leader = await self.bot.aciv.get_civilization(
            str(enemy.get("leader_id")))
        verdict_line = None
        bot_approved = False
        if str(pact.get("leader_id")) != user_id:
            leader = await self.bot.aciv.get_civilization(
                str(pact.get("leader_id")))
            if not (leader or {}).get("is_bot"):
                return (f"❌ Only the leader of "
                        f"**{pact.get('name')}** "
                        f"({self._label(leader) if leader else '?'}) "
                        "can declare an alliance war. Next: ask "
                        f"them to run `.pact war {arg}`.")
            # Bot leader can't be asked in chat: it judges the
            # member's request instantly, with its numbers.
            verdict = await asyncio.to_thread(
                _aw.bot_leader_war_verdict, self.db, pact, enemy,
                user_id)
            await asyncio.to_thread(
                _aw.stamp_war_request, self.db, pact, user_id)
            numbers = (f"{pact.get('name')} strength "
                       f"**{verdict['own_power']:,}** vs "
                       f"{enemy.get('name')} "
                       f"**{verdict['enemy_power']:,}** "
                       f"(**{verdict['ratio']}×**, appetite "
                       f"{verdict['appetite']}×"
                       + (", hostile ideology"
                          if verdict["hostile_ideology"] else "")
                       + (", grievance"
                          if verdict["grievance"] else "")
                       + ")")
            if not verdict["approved"]:
                why = {
                    "suicidal": "that's suicide, not a war",
                    "too_strong": "too strong for us right now",
                    "war_cooldown": (
                        "we declared an alliance war recently — "
                        f"cooldown **{verdict.get('seconds', 0)}s** left"),
                    "request_cooldown": (
                        "a war request was just judged — "
                        f"wait **{verdict.get('seconds', 0)}s**"),
                }.get(verdict["reason"], verdict["reason"])
                return (f"🤖 {self._label(leader)} considered "
                        f"your war request and **declined**: "
                        f"{why}. {numbers}. Next: grow the pact, "
                        "pick a weaker rival (`.pact list`), or "
                        f"🧹 `.pact sneak {enemy.get('name')}` — "
                        "pose as the palace cleaner and sway "
                        "them (low risk, odds shown first).")
            bot_approved = True
            verdict_line = (
                f"🤖 {self._label(leader)} considered your war "
                f"request and **approved** it. {numbers}.")
        if bot_approved:
            result = await asyncio.to_thread(
                _aw.bot_declare_alliance_war, self.db, pact, enemy)
        else:
            result = await asyncio.to_thread(
                _aw.declare_alliance_war, self.db, pact, enemy)
        if result.get("status") != "ok":
            reason = result.get("reason")
            leader_name = (enemy_leader or {}).get("name") or "them"
            if reason == "already_alliance_war":
                return (f"⚔️ **{result.get('pact_name')}** is "
                        "already in an alliance war. Next: "
                        "`.pact war` for the score, leader: "
                        "`.pact peace` to offer terms.")
            if reason == "justification_pending":
                return (f"📜 Justification vs **{leader_name}** "
                        f"still brewing — ready in "
                        f"**{result.get('seconds')}s**. Then "
                        f"`.pact war {enemy.get('name')}`.")
            if reason == "truce":
                return (f"🕊️ A truce/ceasefire with "
                        f"**{leader_name}** is still active — "
                        "alliance wars don't break truces. Next: "
                        "`.ceasefires` shows when it lifts, or "
                        "`.pact list` for another target.")
            if reason == "allied":
                return (f"🤝 You're bilaterally allied to "
                        f"**{leader_name}**. Next: `.break "
                        f"{leader_name}` first, then justify and "
                        f"`.pact war {enemy.get('name')}`.")
            if reason == "puppet":
                return ("🎭 Puppet/overlord relationship with "
                        f"**{leader_name}** — puppets use "
                        "`.independence`, overlords don't declare "
                        "on their own puppets.")
            if reason in ("justification_none",
                          "justification_expired"):
                return (f"📜 Justify first (same rule as "
                        f"`.declare`): `.justify {leader_name} "
                        "conquest`, wait 1 minute, then "
                        f"`.pact war {enemy.get('name')}`.")
            return ("❌ Alliance war declaration failed — nothing "
                    "changed. Next: `.pact war` to check status, "
                    "then retry.")
        await asyncio.to_thread(
            _aw.stamp_alliance_war, self.db, pact)
        self._invalidate(user_id, str(enemy.get("leader_id")),
                         *result.get("joined") or [])
        aw = result["alliance_war"]
        lines = ([verdict_line] if verdict_line else []) + [
            f"⚔️ **ALLIANCE WAR!** **{aw.get('attacker_pact_name')}** "
            f"vs **{aw.get('defender_pact_name')}** — "
            f"{len(result.get('joined') or [])} member(s) piled in "
            "as co-belligerents — every member is now at war with "
            "EVERY member of the enemy pact"
            + (" (attached to the leaders' existing war)."
               if result.get("attached") else "."),
            "Shared score starts 0 — 0. Fight: "
            "`.attack <enemy nation> 5 flank` · `.warpreview` · "
            "`.pact war` for the score. Leader: `.pact peace` "
            "offers coalition peace."]
        skip_reasons = {
            "no_border": "no border/port/navy reach — build a "
                         "port (`.buildport`) or join later via "
                         "`.coalition`",
            "allied_to_enemy": "bilaterally allied to the enemy "
                               "leader — `.break` them first",
            "puppet_of_enemy": "puppet of the enemy side",
            "rejoin_cooldown": "left a coalition <24h ago",
        }
        for uid, why in result.get("skipped") or []:
            member = await self.bot.aciv.get_civilization(uid)
            lines.append(
                f"• {self._label(member) if member else uid} "
                f"couldn't pile in: "
                f"{skip_reasons.get(why, why)}.")
        # War theatre ticker + call to arms: every player member
        # of both pacts gets their own dramatic ping with
        # Join/Send aid/Stay neutral buttons (Rally/aid when the
        # auto-join already piled them in).
        from bot import war_theatre as _theatre
        lines.append(_theatre.headline(
            "declaration", atk=aw.get("attacker_pact_name"),
            dfn=aw.get("defender_pact_name"),
            seed=f"declare:{aw.get('war_id')}"))
        lines.extend(_theatre.ticker_lines(
            atk_name=aw.get("attacker_pact_name"),
            dfn_name=aw.get("defender_pact_name"),
            members=len(aw.get("attacker_members") or [])
            + len(aw.get("defender_members") or []),
            seed=str(aw.get("war_id"))))
        lines.append("📺 Watch it live: `.livewar`")
        try:
            from bot.commands.war_depth import send_call_to_arms
            await send_call_to_arms(
                self.bot, self.db, ctx.channel, aw,
                joined_ids=result.get("joined") or [],
                declarer_id=user_id)
        except Exception:
            logger.exception("call to arms send failed")
        return "\n".join(lines)

    async def _pact_sneak(self, ctx, civ, arg):
        """`.pact sneak <rival pact>` — bot leader declined your
        war request? Pose as the palace cleaner, slip something
        in their drink, sway them. Odds shown, confirm button,
        low risk; caught = fine/happiness/relation + suspicion."""
        from bot import alliance_wars as _aw
        from bot import pacts as _pacts
        from bot.views import AuthorOnlyView
        user_id = str(ctx.author.id)
        pact = await asyncio.to_thread(
            _pacts.pact_for, self.db, user_id)
        if not pact:
            await self._respond(
                ctx, content="❌ You're not in a pact. Next: "
                             "`.pact join <name>` (`.pact list`).")
            return
        if not arg:
            await self._respond(
                ctx, content="🧹 Usage: `.pact sneak <rival "
                             "pact>` — after your bot leader "
                             "declines `.pact war <rival>`. "
                             "`.pact list` shows rivals.")
            return
        enemy, candidates = await asyncio.to_thread(
            _pacts.find_pact, self.db, arg)
        if not enemy:
            hint = (" Did you mean: " + ", ".join(
                f"`.pact sneak {c}`" for c in candidates[:5])
                if candidates else "")
            await self._respond(
                ctx, content=f"❌ No pact matching **{arg}**."
                             f"{hint} `.pact list` shows them.")
            return
        if str(enemy.get("id")) == str(pact.get("id")):
            await self._respond(
                ctx, content="❌ That's your own pact — the "
                             "cleaner disguise fools nobody "
                             "there. `.pact list` for rivals.")
            return
        leader = await self.bot.aciv.get_civilization(
            str(pact.get("leader_id")))
        plan = await asyncio.to_thread(
            _aw.cleaner_sway_plan, self.db, pact, enemy, user_id)
        label = self._label(leader) if leader else "?"
        blocked = {
            "not_bot_leader": (
                f"❌ {label} leads **{pact.get('name')}** and "
                "isn't a bot — no drink-swaying humans. Next: "
                f"ask them to run `.pact war {enemy.get('name')}`."),
            "suicidal": (
                f"🧹 Even the cleaner won't do it: "
                f"**{enemy.get('name')}** is "
                f"{plan.get('ratio')}× your strength — past "
                "the suicidal cap, no drink fixes that. Next: "
                "grow the pact or pick a weaker rival."),
            "already_alliance_war": (
                "⚔️ An alliance war is already running — "
                "`.pact war` for the score."),
            "not_declined": (
                f"🤖 {label} would approve this war anyway — "
                f"just run `.pact war {enemy.get('name')}`."),
            "not_member": "❌ You're not in that pact.",
        }
        if not plan["eligible"]:
            await self._respond(
                ctx, content=blocked.get(
                    plan["reason"],
                    "❌ The cleaner plan won't work right now."))
            return
        pct = round(plan["chance"] * 100)
        caught = round(plan["caught_risk"] * 100)
        embed = discord.Embed(
            title="🧹 Pose as the palace cleaner?",
            description=(
                f"{label} declined war on "
                f"**{enemy.get('name')}** "
                f"({plan['own_power']:,} vs "
                f"{plan['enemy_power']:,}, {plan['ratio']}×, "
                f"appetite {plan['appetite']}×).\n\n"
                "Mop bucket, borrowed uniform, one little "
                "something in the leader's drink… and suddenly "
                "war sounds like a *great* idea.\n\n"
                f"• **Success: {pct}%** — war declared, "
                "cooldown/appetite overridden\n"
                f"• **Caught: {caught}%** — "
                f"−{_aw.CLEANER_CAUGHT_GOLD} gold, "
                f"−{_aw.CLEANER_CAUGHT_HAPPINESS} happiness, "
                f"leader relation "
                f"−{_aw.CLEANER_CAUGHT_RELATION}, suspicion "
                f"+1 (now {plan['suspicion']}, each stack "
                "raises risk)\n"
                "• Your spies/tech improve the odds; a HARD "
                "leader's staff watch closer\n"
                "• No attempt cooldown — but every time caught "
                "stacks suspicion and the next sneak gets "
                "riskier"),
            color=discord.Color.dark_teal())
        cog = self

        class SneakView(AuthorOnlyView):
            def __init__(self):
                super().__init__(int(user_id), timeout=120)

            @discord.ui.button(label="Slip it in the drink",
                               style=discord.ButtonStyle.danger,
                               emoji="🧹")
            async def sneak_button(self, interaction, button):
                self.disable_all()
                await interaction.response.defer()
                text = await cog._pact_sneak_attempt(
                    ctx, pact, enemy, user_id)
                try:
                    await interaction.edit_original_response(
                        content=text, embed=None, view=self)
                except Exception:
                    await ctx.send(text)
                self.stop()

            @discord.ui.button(label="Abort",
                               style=discord.ButtonStyle.secondary)
            async def abort_button(self, interaction, button):
                self.disable_all()
                await interaction.response.edit_message(
                    content="🧹 Cleaner plan aborted — mop "
                            "returned, nothing changed.",
                    embed=None, view=self)
                self.stop()

        view = SneakView()
        view.message = await ctx.send(embed=embed, view=view)
        return view

    async def _pact_sneak_attempt(self, ctx, pact, enemy,
                                  user_id):
        from bot import alliance_wars as _aw
        leader = await self.bot.aciv.get_civilization(
            str(pact.get("leader_id")))
        label = self._label(leader) if leader else "?"
        plan = await asyncio.to_thread(
            _aw.attempt_cleaner_sway, self.db, pact, enemy,
            user_id)
        if plan["outcome"] == "blocked":
            return ("🧹 The moment passed — the cleaner plan "
                    "no longer works. Run `.pact sneak "
                    f"{enemy.get('name')}` to re-check odds.")
        if plan["outcome"] == "caught":
            pen = plan["penalty"]
            self._invalidate(user_id, str(pact.get("leader_id")))
            return (f"🚨 **CAUGHT!** Palace security grabbed "
                    f"the 'cleaner' mid-pour. {label} is "
                    f"furious: −{pen['gold']} gold, "
                    f"−{pen['happiness']} happiness, leader "
                    f"relation −{pen['relation']}. Suspicion "
                    f"now {plan['suspicion']} — next sneak is "
                    "riskier. No war declared.")
        if plan["outcome"] == "declare_failed":
            reason = (plan.get("declare") or {}).get("reason")
            return (f"🧹 It worked — {label} suddenly loves "
                    "the war idea… but declaration was blocked "
                    f"({reason}). Nothing else changed; "
                    "`.pact war` to check status.")
        result = plan["declare"]
        aw = result["alliance_war"]
        self._invalidate(user_id, str(enemy.get("leader_id")),
                         *result.get("joined") or [])
        lines = [
            f"🧹 **It worked.** {label} sips, blinks, and "
            f"declares: \"Actually… war with "
            f"**{enemy.get('name')}**. Brilliant idea. Mine.\"",
            f"⚔️ **ALLIANCE WAR!** "
            f"**{aw.get('attacker_pact_name')}** vs "
            f"**{aw.get('defender_pact_name')}** — "
            f"{len(result.get('joined') or [])} member(s) "
            "piled in as co-belligerents.",
            "Shared score starts 0 — 0. Fight: "
            "`.attack <enemy nation> 5 flank` · "
            "`.warpreview` · `.pact war` for the score.",
            "📺 Watch it live: `.livewar`"]
        try:
            from bot.commands.war_depth import send_call_to_arms
            await send_call_to_arms(
                self.bot, self.db, ctx.channel, aw,
                joined_ids=result.get("joined") or [],
                declarer_id=user_id)
        except Exception:
            logger.exception("call to arms send failed")
        return "\n".join(lines)

    async def _pact_peace(self, ctx, civ, arg):
        """`.pact peace [accept|decline]` — leader offers coalition
        peace priced from the shared score; enemy leader answers.
        Bot leaders roll instantly, like .wars peace offers."""
        from bot import alliance_wars as _aw
        from bot import bot_countries as _bc
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        pact = await asyncio.to_thread(
            _pacts.pact_for, self.db, user_id)
        if not pact:
            return ("❌ You're not in a pact. Next: "
                    "`.pact list` / `.pact create <name>`.")
        if str(pact.get("leader_id")) != user_id:
            leader = await self.bot.aciv.get_civilization(
                str(pact.get("leader_id")))
            return (f"❌ Only the leader of **{pact.get('name')}** "
                    f"({self._label(leader) if leader else '?'}) "
                    "negotiates coalition peace. Next: ask them "
                    "to run `.pact peace`.")
        arg = (arg or "").strip().lower()
        if arg in ("accept", "decline"):
            result = await asyncio.to_thread(
                _aw.decide_alliance_peace, self.db, pact,
                arg == "accept")
            if result.get("status") == "accepted":
                self._invalidate(user_id)
                amount = result.get("amount") or 0
                return ("🕊️ **Coalition peace!** The alliance war "
                        "is over"
                        + (f", {amount:,} gold tribute paid"
                           if amount else " (white peace)")
                        + ", truces in effect. `.pact war` "
                          "confirms you're at peace.")
            if result.get("status") == "declined":
                return ("✖ Coalition peace declined — the alliance "
                        "war goes on. `.pact war` for the score.")
            if result.get("reason") == "no_offer":
                return ("❌ No coalition peace offer is waiting "
                        "for you. Next: `.pact peace` offers your "
                        "own terms.")
            if result.get("reason") == "no_alliance_war":
                return ("❌ Your pact isn't in an alliance war. "
                        "Next: `.pact war` for status.")
            return ("❌ Couldn't decide that offer (payer may be "
                    "short on gold). Next: `.pact war`, then "
                    "`.pact peace accept` again.")
        if arg:
            return ("❌ Usage: `.pact peace` (offer terms), "
                    "`.pact peace accept`, or "
                    "`.pact peace decline`.")
        result = await asyncio.to_thread(
            _aw.offer_alliance_peace, self.db, pact)
        if result.get("status") != "ok":
            if result.get("reason") == "no_alliance_war":
                return ("❌ Your pact isn't in an alliance war. "
                        "Next: `.pact war <pact>` to start one, "
                        "`.pact list` for targets.")
            if result.get("reason") == "duplicate":
                return ("⏳ A peace offer is already pending with "
                        "their leader. Next: wait for "
                        "`.pact peace accept|decline` from them, "
                        "or check `.wars`.")
            return ("❌ Peace offer failed — nothing changed. "
                    "Next: `.pact war` for the score, then "
                    "`.pact peace` again.")
        terms = result["terms"]
        enemy_leader = await self.bot.aciv.get_civilization(
            result["enemy_leader_id"])
        if terms["kind"] == "tribute":
            terms_text = (f"they pay **{terms['amount']:,} gold** "
                          f"tribute (you lead {terms['lead']:+d} "
                          "shared score)")
        elif terms["kind"] == "offer":
            terms_text = (f"you pay **{terms['amount']:,} gold** "
                          f"goodwill (you trail {terms['lead']:+d} "
                          "shared score)")
        else:
            terms_text = (f"white peace (shared score "
                          f"{terms['atk']} — {terms['dfn']})")
        if _bc.is_bot(enemy_leader):
            from bot import ally_calls as _ac
            from bot import bot_reactions as _br
            points = (terms["enemy_points"],
                      terms["offerer_points"])
            chance, factors = _br.peace_accept_chance(
                enemy_leader or {}, civ or {},
                {"gold": terms["amount"]
                 if terms["kind"] == "tribute" else 0},
                "peace", points)
            accept = random.random() < chance
            enemy_pact = await asyncio.to_thread(
                _pacts.pact_for, self.db, result["enemy_leader_id"])
            decided = await asyncio.to_thread(
                _aw.decide_alliance_peace, self.db, enemy_pact,
                accept)
            self._invalidate(user_id, result["enemy_leader_id"])
            if decided.get("status") == "accepted":
                return (f"🤖 {_bc.bot_label(enemy_leader)} accepted "
                        f"coalition peace (**{chance:.0%}** chance) "
                        f"— {terms_text}. Alliance war over, "
                        f"truces in effect.\n"
                        f"{_ac.format_factors(factors)}")
            return (f"🤖 {_bc.bot_label(enemy_leader)} rejected "
                    f"coalition peace (**{chance:.0%}** chance) "
                    f"— {terms_text} wasn't enough. Win more "
                    "battles, then `.pact peace` again.\n"
                    f"{_ac.format_factors(factors)}")
        return (f"🕊️ Coalition peace offered to "
                f"{self._label(enemy_leader)}: {terms_text}. "
                f"<@{result['enemy_leader_id']}> answer with "
                "`.pact peace accept` / `.pact peace decline` "
                "(or `.acceptpeace`).")

    # ---- pact discussion + leader memory (.pact discuss/talk) ----
    async def _discuss_edit(self, interaction, embed=None, view=None,
                            content=None):
        if interaction is None:
            return None
        kwargs = {"content": content, "embed": embed, "view": view}
        try:
            if not interaction.response.is_done():
                await interaction.response.edit_message(**kwargs)
            else:
                await interaction.edit_original_response(**kwargs)
        except Exception:
            try:
                await interaction.followup.send(
                    content=content, embed=embed, view=view)
            except Exception:
                logger.exception("discussion edit failed")
        return getattr(interaction, "message", None)

    async def _discuss_defer(self, interaction):
        if interaction is None:
            return
        try:
            if not interaction.response.is_done():
                await interaction.response.defer()
        except Exception:
            pass

    def _discuss_result_view(self, ctx, discussion):
        from bot.pact_discussion_ui import DiscussResultView
        return DiscussResultView(
            ctx.author.id, discussion,
            on_confirm=lambda i: self._discuss_confirm(
                i, ctx, discussion),
            on_counter=lambda i: self._discuss_counter(
                i, ctx, discussion),
            on_cancel=lambda i: self._discuss_cancel(
                i, ctx, discussion),
            on_again=lambda i: self._discuss_menu(ctx, i))

    async def _discuss_show_result(self, ctx, discussion,
                                   interaction=None):
        from bot.pact_discussion_ui import (discussion_embed,
                                            leader_content)
        reply = discussion.get("reply")
        if discussion.get("leader_is_bot") and reply:
            from bot import pact_discussion as _pd
            try:
                reply = await asyncio.wait_for(
                    asyncio.to_thread(
                        _pd.llm_rephrase, reply,
                        f"{discussion.get('pact_name')} "
                        f"{discussion.get('topic')} discussion"),
                    timeout=6)
            except Exception:
                reply = discussion.get("reply")
        embed = discussion_embed(discussion, reply_override=reply)
        # Content carries the leader quote too, so what the AI
        # leader said shows even if the embed is collapsed.
        content = leader_content(discussion, reply_override=reply)
        view = self._discuss_result_view(ctx, discussion)
        if interaction is not None:
            view.message = await self._discuss_edit(
                interaction, embed=embed, view=view, content=content)
        else:
            view.message = await ctx.send(
                content, embed=embed, view=view)
        if discussion.get("status") == "pending_leader":
            await self._discuss_leader_proposal(ctx, discussion)
        return view

    async def _discuss_create_and_show(self, ctx, spec,
                                       interaction=None):
        from bot import pact_discussion as _pd
        await self._discuss_defer(interaction)
        discussion = await asyncio.to_thread(
            _pd.create_proposal, self.db, str(ctx.author.id),
            spec.get("topic"), target=spec.get("target") or "",
            gold=spec.get("gold") or 0,
            soldiers=spec.get("soldiers") or 0,
            give=bool(spec.get("give")),
            intensity=spec.get("intensity"),
            message=spec.get("message") or "",
            aid_gold=spec.get("aid_gold"),
            timing=spec.get("timing"))
        if discussion.get("error"):
            text = discussion.get("text") or "❌ Discussion failed."
            if interaction is not None:
                await self._discuss_edit(interaction, content=text)
            else:
                await self._respond(ctx, content=text)
            return discussion
        await self._discuss_show_result(ctx, discussion, interaction)
        return discussion

    async def _discuss_preview(self, interaction, ctx, spec, summary,
                               ctx_data=None):
        from bot.pact_discussion_ui import (DiscussConfirmView,
                                            menu_content,
                                            preview_embed)
        if ctx_data is None:
            from bot import pact_discussion as _pd
            ctx_data = await asyncio.to_thread(
                _pd.open_discussion, self.db, str(ctx.author.id))
            if ctx_data.get("error"):
                ctx_data = None
        embed = preview_embed(summary, ctx_data)
        view = DiscussConfirmView(
            ctx.author.id, "📨 Send proposal",
            on_confirm=lambda i: self._discuss_create_and_show(
                ctx, spec, i),
            on_cancel=lambda i: self._discuss_menu(ctx, i))
        view.message = await self._discuss_edit(
            interaction, embed=embed, view=view,
            content=menu_content(ctx_data) if ctx_data else None)

    async def _discuss_topic(self, interaction, ctx, topic):
        from bot import pact_discussion as _pd
        from bot.pact_discussion_ui import (DiscussAidView,
                                            DiscussTargetView,
                                            menu_content)
        # Leader greeting stays quoted in content through the
        # picker/preview screens instead of being cleared.
        data = await asyncio.to_thread(
            _pd.open_discussion, self.db, str(ctx.author.id))
        ctx_data = None if data.get("error") else data
        greeting = menu_content(ctx_data) if ctx_data else None
        if topic in ("war", "counterattack"):
            rivals = data.get("rivals") or []

            async def _pick(i, target):
                label = ("Declare alliance war on"
                         if topic == "war" else "Counterattack plan vs")
                await self._discuss_preview(
                    i, ctx, {"topic": topic, "target": target},
                    f"{label} **{target}**.", ctx_data=ctx_data)
            view = DiscussTargetView(
                ctx.author.id, rivals, _pick,
                lambda i: self._discuss_menu(ctx, i))
            embed = discord.Embed(
                title=("⚔️ War on which pact?" if topic == "war"
                       else "🧭 Counterattack which enemy?"),
                description="Active alliance-war enemies first. "
                            "The leader sees real strength/odds.",
                color=discord.Color.teal())
            view.message = await self._discuss_edit(
                interaction, embed=embed, view=view, content=greeting)
        elif topic == "aid":
            async def _pick_aid(i, gold, soldiers, give):
                summary = (f"{'Give' if give else 'Ask for'} "
                           f"**{gold:,} gold**"
                           + (f" + **{soldiers:,} soldiers**"
                              if soldiers else "")
                           + (" to your leader." if give
                              else " from your leader."))
                await self._discuss_preview(
                    i, ctx, {"topic": "aid", "gold": gold,
                             "soldiers": soldiers, "give": give},
                    summary, ctx_data=ctx_data)
            view = DiscussAidView(
                ctx.author.id, _pick_aid,
                lambda i: self._discuss_menu(ctx, i))
            embed = discord.Embed(
                title="💰 Aid — ask or give?",
                description="Presets, or text form: "
                            "`.pact discuss aid 750 100` / "
                            "`.pact discuss aid give 500`.",
                color=discord.Color.teal())
            view.message = await self._discuss_edit(
                interaction, embed=embed, view=view, content=greeting)
        elif topic == "peace":
            await self._discuss_preview(
                interaction, ctx, {"topic": "peace"},
                "Ask your leader to offer **coalition peace**, "
                "priced from the shared alliance-war score.",
                ctx_data=ctx_data)
        elif topic == "trade":
            await self._discuss_preview(
                interaction, ctx, {"topic": "trade"},
                "Propose a **fair resource swap** with your leader "
                "(terms priced from both stockpiles).",
                ctx_data=ctx_data)

    async def _discuss_menu(self, ctx, interaction=None):
        from bot import pact_discussion as _pd
        from bot.pact_discussion_ui import (DiscussMenuView,
                                            menu_content, menu_embed)
        await self._discuss_defer(interaction)
        data = await asyncio.to_thread(
            _pd.open_discussion, self.db, str(ctx.author.id))
        if data.get("error") == "is_leader":
            pending = data.get("pending_for_leader") or []
            if pending:
                await self._discuss_leader_proposal(
                    ctx, pending[0], interaction=interaction)
                if len(pending) > 1:
                    await ctx.send(
                        f"⏳ {len(pending)} proposals waiting — "
                        "answer this one, then `.pact discuss` "
                        "again for the next.")
            else:
                text = data.get("text")
                if interaction is not None:
                    await self._discuss_edit(interaction, content=text)
                else:
                    await self._respond(ctx, content=text)
            return
        if data.get("error"):
            text = data.get("text") or "❌ No pact discussion."
            if interaction is not None:
                await self._discuss_edit(interaction, content=text)
            else:
                await self._respond(ctx, content=text)
            return

        async def _pending(i):
            pending = data.get("pending_for_member") or []
            if pending:
                await self._discuss_show_result(ctx, pending[-1], i)
        view = DiscussMenuView(
            ctx.author.id,
            on_topic=lambda i, t: self._discuss_topic(i, ctx, t),
            on_message=lambda i, text: self._discuss_create_and_show(
                ctx, {"topic": "message", "message": text}, i),
            on_pending=_pending,
            has_pending=bool(data.get("pending_for_member")))
        embed = menu_embed(data)
        content = menu_content(data)
        if interaction is not None:
            view.message = await self._discuss_edit(
                interaction, embed=embed, view=view, content=content)
        else:
            view.message = await ctx.send(
                content, embed=embed, view=view)
        return view

    async def _discuss_attack(self, ctx, discussion, request):
        """Launch the requester's real .attack (all guards rerun);
        capture its output for the execution report."""
        military = self.bot.get_cog("MilitaryCommands") \
            if hasattr(self.bot, "get_cog") else None
        if military is None:
            return False, ("❌ Military cog unavailable — run "
                           f"`.attack {request['target_name']} "
                           f"{request['level']} flank` yourself.")
        captured = []
        outer = ctx

        class _CaptureCtx:
            author = outer.author
            channel = outer.channel
            guild = getattr(outer, "guild", None)
            interaction = None
            bot = outer.bot if hasattr(outer, "bot") else None
            message = getattr(outer, "message", None)
            command = getattr(outer, "command", None)
            prefix = "."

            async def send(self, content=None, **kwargs):
                captured.append({"content": content, **kwargs})
                return getattr(outer, "message", None)

            async def reply(self, content=None, **kwargs):
                return await self.send(content, **kwargs)

            def typing(self):
                class _T:
                    async def __aenter__(self):
                        return self

                    async def __aexit__(self, *exc):
                        return False
                return _T()

        await military.attack_civilization.callback(
            military, _CaptureCtx(),
            target=request["target_name"], level=request["level"],
            tactic=request.get("tactic") or "flank")
        parts = []
        for msg in captured:
            if msg.get("content"):
                parts.append(str(msg["content"]))
            embed = msg.get("embed")
            if embed is not None:
                if embed.title:
                    parts.append(str(embed.title))
                if embed.description:
                    parts.append(str(embed.description))
        text = "\n".join(parts)[:900] or "⚔️ Attack launched."
        blocked = any(marker in text for marker in (
            "❌", "⛔", "🕊️", "🤝", "⏳", "🎭", "not at war",
            "Not at war"))
        return not blocked, text

    async def _discuss_finish(self, ctx, result):
        """Run a deferred attack, then finalise + report text."""
        from bot import pact_discussion as _pd
        if result.get("error"):
            return result.get("text") or "❌ Discussion failed."
        discussion = result["discussion"]
        if result.get("attack_request"):
            ok, text = await self._discuss_attack(
                ctx, discussion, result["attack_request"])
            result = await asyncio.to_thread(
                _pd.finish_execution, self.db, discussion["id"],
                text, ok)
            discussion = result["discussion"]
        self._invalidate(discussion["member_id"],
                         discussion["leader_id"])
        lines = [_pd.leader_quote(
            discussion.get("leader_name"),
            discussion.get("reply"),
            status=discussion.get("status"))]
        lines.extend(step["text"] for step in result.get("steps")
                     or [])
        return "\n".join(x for x in lines if x)[:1900]

    async def _discuss_confirm(self, interaction, ctx, discussion):
        from bot import pact_discussion as _pd
        from bot.pact_discussion_ui import discussion_embed
        await self._discuss_defer(interaction)
        result = await asyncio.to_thread(
            _pd.confirm_execution, self.db, discussion["id"],
            str(ctx.author.id), None, True)
        text = await self._discuss_finish(ctx, result)
        done = result.get("discussion") or discussion
        view = self._discuss_result_view(ctx, done)
        # Content = leader quote + execution steps (incl. any
        # guard block), alongside the embed — never cleared.
        view.message = await self._discuss_edit(
            interaction, embed=discussion_embed(done), view=view,
            content=text[:1900] if text else None)

    async def _discuss_cancel(self, interaction, ctx, discussion):
        from bot import pact_discussion as _pd
        from bot.pact_discussion_ui import (discussion_embed,
                                            leader_content)
        await self._discuss_defer(interaction)
        result = await asyncio.to_thread(
            _pd.cancel_accepted, self.db, discussion["id"],
            str(ctx.author.id))
        if result.get("error"):
            await self._discuss_edit(
                interaction, embed=discussion_embed(discussion),
                view=self._discuss_result_view(ctx, discussion),
                content=leader_content(
                    discussion, extra=result.get("text")))
            return
        done = result["discussion"]
        view = self._discuss_result_view(ctx, done)
        view.message = await self._discuss_edit(
            interaction, embed=discussion_embed(done), view=view,
            content=leader_content(done, extra=result.get("text")))

    async def _discuss_counter(self, interaction, ctx, discussion):
        from bot.pact_discussion_ui import (DiscussAdjustView,
                                            counter_embed,
                                            leader_content)
        # Keep the leader's reply quoted on the counter screen
        # (embed + content) instead of dropping it.
        embed = counter_embed(discussion)
        view = DiscussAdjustView(
            ctx.author.id, discussion,
            on_adjust=lambda i, adj: self._discuss_adjust(
                i, ctx, discussion, adj),
            on_back=lambda i: self._discuss_show_result(
                ctx, discussion, i))
        view.message = await self._discuss_edit(
            interaction, embed=embed, view=view,
            content=leader_content(discussion))

    async def _discuss_adjust(self, interaction, ctx, discussion,
                              adjust):
        from bot import pact_discussion as _pd
        await self._discuss_defer(interaction)
        plan = discussion.get("plan") or {}
        proposal = discussion.get("proposal") or {}
        intensity = plan.get("intensity")
        if adjust.get("intensity_delta") and intensity:
            intensity = max(1, min(
                10, intensity + adjust["intensity_delta"]))
        aid_gold = plan.get("aid_gold")
        if adjust.get("aid_mult") and aid_gold is not None:
            aid_gold = int(aid_gold * adjust["aid_mult"])
        gold = proposal.get("gold")
        if adjust.get("gold_mult") and gold:
            gold = int(gold * adjust["gold_mult"])
        new = await asyncio.to_thread(
            _pd.counter_propose, self.db, discussion["id"],
            str(ctx.author.id), intensity=intensity,
            aid_gold=aid_gold, gold=gold)
        if new.get("error"):
            from bot.pact_discussion_ui import (discussion_embed,
                                                leader_content)
            await self._discuss_edit(
                interaction, embed=discussion_embed(discussion),
                view=self._discuss_result_view(ctx, discussion),
                content=leader_content(discussion,
                                       extra=new.get("text")))
            return
        await self._discuss_show_result(ctx, new, interaction)

    async def _discuss_leader_proposal(self, ctx, discussion,
                                       interaction=None):
        """Human leader: channel ping + Accept/Decline buttons
        (leader-only), best-effort DM.  Guard failures never lose
        the proposal — `.pact discuss accept|decline [id]` works."""
        from bot import pact_discussion as _pd
        from bot.pact_discussion_ui import discussion_embed
        leader_id = str(discussion["leader_id"])

        async def _decision(accept):
            result = await asyncio.to_thread(
                _pd.decide_human, self.db, discussion["id"],
                leader_id, accept, None, True)
            return await self._discuss_finish(ctx, result)

        view = self._proposal_view(leader_id, _decision)
        embed = discussion_embed(discussion)
        ping = (f"<@{leader_id}> — 🗣️ **{discussion.get('member_name')}"
                f"** proposes **{discussion.get('topic')}** to you "
                f"as leader of **{discussion.get('pact_name')}**.\n"
                f"📋 {_pd.proposal_summary(discussion)}\n"
                "Accept executes it (all guards rerun); or answer "
                f"`.pact discuss accept {discussion['id']}` / "
                f"`.pact discuss decline {discussion['id']}`.")
        sent = None
        try:
            if interaction is not None:
                view.message = await self._discuss_edit(
                    interaction, embed=embed, view=view, content=ping)
                sent = view.message
            else:
                sent = await ctx.send(ping, embed=embed, view=view)
                view.message = sent
        except Exception:
            logger.exception("leader proposal channel send failed")
        await self._dm(
            leader_id,
            ping + "\n(Buttons are in the channel; DMs may be "
                   "closed — the text commands always work.)")
        return sent

    async def _discuss_answer(self, ctx, answer, discussion_id):
        from bot import pact_discussion as _pd
        user_id = str(ctx.author.id)
        leader_pending, member_pending = await asyncio.gather(
            asyncio.to_thread(_pd.pending_for_leader, self.db,
                              user_id),
            asyncio.to_thread(_pd.pending_for_member, self.db,
                              user_id))

        def _pick(pending):
            if discussion_id:
                return next((d for d in pending
                             if str(d["id"]) == str(discussion_id)),
                            None)
            return pending[-1] if pending else None

        if answer in ("accept", "confirm"):
            discussion = _pick(leader_pending)
            if discussion:
                result = await asyncio.to_thread(
                    _pd.decide_human, self.db, discussion["id"],
                    user_id, True, None, True)
                text = await self._discuss_finish(ctx, result)
                await self._respond(ctx, content=text)
                return
            discussion = _pick(member_pending)
            if discussion:
                result = await asyncio.to_thread(
                    _pd.confirm_execution, self.db, discussion["id"],
                    user_id, None, True)
                text = await self._discuss_finish(ctx, result)
                await self._respond(ctx, content=text)
                return
        elif answer in ("decline", "cancel"):
            discussion = _pick(leader_pending)
            if discussion:
                result = await asyncio.to_thread(
                    _pd.decide_human, self.db, discussion["id"],
                    user_id, False)
                done = result.get("discussion") or discussion
                await self._respond(
                    ctx, content=_pd.leader_quote(
                        done.get("leader_name"),
                        done.get("reply") or "✖ Declined.",
                        status=done.get("status"))[:1900])
                return
            discussion = _pick(member_pending)
            if discussion:
                result = await asyncio.to_thread(
                    _pd.cancel_accepted, self.db, discussion["id"],
                    user_id)
                done = result.get("discussion") or discussion
                await self._respond(
                    ctx, content=(
                        _pd.leader_quote(
                            done.get("leader_name"),
                            done.get("reply"),
                            status=done.get("status"))
                        + "\n\n" + (result.get("text")
                                    or "💔 Cancelled."))[:1900])
                return
        await self._respond(
            ctx, content="❌ No pending discussion proposal for "
                         "you. `.pact discuss` opens the menu.")

    async def _pact_discuss(self, ctx, civ, arg):
        """`.pact discuss|talk [topic ...]` — menu with no arg,
        text proposal with a topic, accept/decline/cancel answers."""
        from bot import pact_discussion as _pd
        spec = _pd.parse_discussion_args(arg)
        if spec.get("answer"):
            await self._discuss_answer(
                ctx, spec["answer"], spec.get("discussion_id"))
            return
        if not spec.get("topic"):
            await self._discuss_menu(ctx)
            return
        await self._discuss_create_and_show(ctx, spec)


    async def _pact_invite_decision(self, user_id, invite_id, accept):
        from bot import pacts as _pacts
        invites = await asyncio.to_thread(
            _pacts.pending_invites_for, self.db, str(user_id))
        invite = next((i for i in invites
                       if str(i["id"]) == str(invite_id)), None)
        if not invite:
            return "❌ That pact invite is gone (expired or answered)."
        pact = next((p for p in await asyncio.to_thread(
            _pacts.all_pacts, self.db)
            if str(p["id"]) == str(invite["pact_id"])), None)
        await asyncio.to_thread(_pacts.delete_invite, self.db, invite_id)
        if not pact:
            return "❌ That pact no longer exists."
        if not accept:
            return (f"🛡️ Invite to **{pact.get('name')}** declined. "
                    "Nothing changed.")
        if await asyncio.to_thread(
                _pacts.pact_for, self.db, str(user_id)):
            return "❌ You're already in a pact — one per nation."
        joined = await asyncio.to_thread(
            _pacts.add_member, self.db, pact, str(user_id))
        if not joined:
            return "❌ Couldn't join the pact — try again."
        return (f"🛡️ **{pact.get('name')}** welcomes a new member! "
                "`.pact info` shows the faction; `.map pact` paints "
                "you in the pact colour.")

    async def _pact_union_propose(self, ctx, pact):
        """Leader proposes pact -> union. Bots roll now; players
        vote with buttons / .pact unionaccept. Unanimous or the
        pact stays a pact."""
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        if len(pact["members"]) < 2:
            return ("❌ A one-nation pact can't become a union — "
                    "invite someone first (`.pact invite <nation>`).")
        if pact.get("union_vote"):
            return ("⏳ A union vote is already open — members "
                    "answer with `.pact unionaccept` / "
                    "`.pact uniondecline`.")
        from bot import bot_countries as _bc
        accepts = [user_id]
        lines = []
        for member in pact["members"]:
            if member == user_id:
                continue
            member_civ = await self.bot.aciv.get_civilization(member)
            if not member_civ:
                return "❌ A member no longer has a civilization."
            if len(((member_civ.get("union") or {})
                    .get("members")) or []) >= 2:
                return (f"❌ {self._label(member_civ)} is already "
                        "in a union — they must `.leave` it first.")
            if _bc.is_bot(member_civ):
                # Bots can't enter a real union (pooled docs +
                # tick whole-doc writes desync/corrupt; .unite
                # already blocks this). Pact stays a pact.
                return (f"🤖 {_bc.bot_label(member_civ)} is a bot "
                        "country — bots can't unite (no second "
                        f"leader), so **{pact.get('name')}** stays "
                        "a pact. Kick the bot from the pact first "
                        "if the players want to union.")
        vote = {"proposer_id": user_id, "accepts": accepts,
                "expires": iso_utc(utcnow() + timedelta(
                    hours=_pacts.UNION_VOTE_TTL_HOURS))}
        await asyncio.to_thread(
            _pacts.update_pact, self.db, pact, union_vote=vote)
        pact["union_vote"] = vote
        pending = [m for m in pact["members"] if m not in accepts]
        text = ("\n".join(lines) + "\n" if lines else "")
        if not pending:
            return text + await self._pact_become_union(pact)
        pings = " ".join(f"<@{m}>" for m in pending)
        return (text + f"🗳️ **{pact.get('name')}** union vote open "
                f"({len(accepts)}/{len(pact['members'])} in). "
                f"{pings} answer with `.pact unionaccept` / "
                "`.pact uniondecline` (24h, unanimous or it stays "
                "a pact).")

    async def _pact_union_vote(self, ctx, pact, accept):
        from bot import pacts as _pacts
        user_id = str(ctx.author.id)
        vote = pact.get("union_vote") or {}
        if not vote:
            return ("❌ No union vote is open in your pact. The "
                    "leader starts one with `.pact union`.")
        if not accept:
            await asyncio.to_thread(
                _pacts.update_pact, self.db, pact, union_vote=None)
            return (f"🗳️ Union declined — **{pact.get('name')}** "
                    "stays a pact. Unanimous or nothing.")
        accepts = list(dict.fromkeys(
            [str(a) for a in vote.get("accepts") or []] + [user_id]))
        vote = dict(vote, accepts=accepts)
        await asyncio.to_thread(
            _pacts.update_pact, self.db, pact, union_vote=vote)
        pact["union_vote"] = vote
        if set(accepts) >= set(pact["members"]):
            return await self._pact_become_union(pact)
        return (f"🗳️ Vote recorded ({len(accepts)}/"
                f"{len(pact['members'])}). Waiting on the rest.")

    async def _pact_become_union(self, pact):
        """Unanimous: convert via the existing multi-member union
        machinery (shared name/colour/flag = the pact's, pooled
        stats, provinces stay with their owners)."""
        from bot import pacts as _pacts
        members = list(pact["members"])
        union_cog = self.bot.get_cog("UnionCommands") \
            if hasattr(self.bot, "get_cog") else None
        if union_cog is None:
            from bot.commands.unions import UnionCommands
            union_cog = UnionCommands.__new__(UnionCommands)
            union_cog.bot, union_cog.db = self.bot, self.db
            union_cog.civ_manager = self.bot.civ_manager
        agg = await asyncio.to_thread(union_cog._aggregate, members)
        union = {"id": f"pact:{pact['id']}", "name": pact.get("name"),
                 "members": members, "created_at": iso_utc()}
        identity = {}
        if pact.get("color"):
            identity["map_color"] = pact["color"]
        if pact.get("flag_image_b64"):
            identity["flag_image_b64"] = pact["flag_image_b64"]
        await asyncio.to_thread(
            union_cog._write_union, members, union, agg, identity)
        await asyncio.to_thread(
            lambda: self.db.client.collection(
                _pacts.COLLECTION).document(pact["id"]).delete())
        self._invalidate(*members)
        return (f"🤝 **{pact.get('name')}** is now a UNION! All "
                f"{len(members)} members share one country, economy, "
                "military and identity (provinces stay with their "
                "owners). `.status` / `.map` show it; `.leave` "
                "splits a member back out (500 gold).")

    # ============================================================
    # SEND / TRADE
    # ============================================================
    @commands.hybrid_command(name='send')
    @commands.cooldown(1, 5, commands.BucketType.user)
    @app_commands.describe(target="Recipient", resource_type="Resource",
                           amount="Amount")
    @app_commands.choices(resource_type=[
        app_commands.Choice(name=r, value=r) for r in RESOURCES])
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def send_resources(self, ctx,
                             target: Optional[str] = None,
                             resource_type: Optional[str] = None,
                             amount=None, *, rest: Optional[str] = None):
        # Multi-word nation names: .send Kingdom of Prussia gold 500
        _words = (" ".join(str(x) for x in
                           (target, resource_type, amount, rest)
                           if x is not None).split()
                  if isinstance(target, str) else [])
        if len(_words) >= 3 and _words[-2].lower() in RESOURCES \
                and _words[-1].lstrip("-").isdigit():
            target = " ".join(_words[:-2])
            resource_type, amount = _words[-2], int(_words[-1])
        if not target or not resource_type or amount is None:
            await self._respond(
                ctx, content="📦 **Resource Transfer**\n"
                             "Usage: `.send <user> <resource> <amount>`\n"
                             "Example: `.send @player gold 500` "
                             "(90% arrives, 95% if allied)")
            return
        resource_type = resource_type.lower()
        if resource_type not in RESOURCES:
            await self._respond(
                ctx, content="❌ Resource must be one of: "
                             + ", ".join(RESOURCES) + ".")
            return
        if not isinstance(amount, int) or isinstance(amount, bool) \
                or amount < 1:
            await self._respond(
                ctx, content="❌ Amount must be a positive whole number.")
            return
        pair = await self._pair_civs(ctx, target, "send resources to")
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        is_allied = await asyncio.to_thread(
            self._are_allied, user_id, target_id)
        efficiency = 0.95 if is_allied else 0.9
        received = int(amount * efficiency)
        if received < 1:
            await self._respond(
                ctx, content=f"❌ {amount} {resource_type} would arrive "
                             "as 0 after transfer losses — send at "
                             "least 2.")
            return
        async with self._lock(f"send:{':'.join(sorted([user_id, target_id]))}"):
            # Re-read inside the lock: balances may have moved.
            civ = await self.bot.aciv.get_civilization(user_id)
            target_civ = await self.bot.aciv.get_civilization(target_id)
            if not civ or not target_civ:
                await self._respond(
                    ctx, content="❌ One of those civilizations no "
                                 "longer exists — nothing was sent.")
                return
            before_from = (civ.get("resources") or {}).get(resource_type, 0)
            before_to = (target_civ.get("resources") or {}).get(
                resource_type, 0)
            if before_from < amount:
                await self._respond(
                    ctx, content=f"❌ You have {before_from:,} "
                                 f"{resource_type}, not {amount:,}. "
                                 "Nothing was sent.")
                return
            if not await self.bot.aciv.spend_resources(
                    user_id, {resource_type: amount}):
                await self._respond(
                    ctx, content="❌ The transfer failed before charging "
                                 "you — nothing was sent.")
                return
            if not await self.bot.aciv.update_resources(
                    target_id, {resource_type: received}):
                await self.bot.aciv.update_resources(
                    user_id, {resource_type: amount})  # refund
                await self._respond(
                    ctx, content="❌ The transfer failed and you were "
                                 "refunded in full.")
                return
        self._invalidate(user_id, target_id)
        icon = ICONS[resource_type]
        embed = discord.Embed(
            title="📦 Resources Sent",
            description=(f"{self._label(civ, ctx.author)} → "
                         f"{self._label(target_civ, target)}"),
            color=discord.Color.blue())
        embed.add_field(
            name="Transfer",
            value=(f"{icon} Sent: **{amount:,}** {resource_type} "
                   f"({before_from:,} → {before_from - amount:,})\n"
                   f"{icon} Received: **{received:,}** {resource_type} "
                   f"({before_to:,} → {before_to + received:,})\n"
                   f"📊 Efficiency: {int(efficiency * 100)}%"
                   + (" (alliance bonus)" if is_allied else "")),
            inline=False)
        if ctx.interaction is not None:
            await self._respond(ctx, embed=embed, ephemeral=True)
        else:
            await ctx.send(embed=embed)
            await ctx.send(
                f"<@{target_id}> 📦 {self._label(civ)} sent you "
                f"**{received:,} {resource_type}**!")
        await self._dm(
            target,
            f"📦 {self._label(civ)} sent you **{received:,} "
            f"{resource_type}** (your {resource_type}: {before_to:,} → "
            f"{before_to + received:,}).")

    @commands.hybrid_command(name='trade')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Trade partner",
                           offer_resource="You offer",
                           offer_amount="Amount",
                           request_resource="You want",
                           request_amount="Amount")
    @app_commands.choices(
        offer_resource=[app_commands.Choice(name=r, value=r)
                        for r in RESOURCES],
        request_resource=[app_commands.Choice(name=r, value=r)
                          for r in RESOURCES])
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def propose_trade(self, ctx,
                            target: Optional[str] = None,
                            offer_resource: Optional[str] = None,
                            offer_amount=None,
                            request_resource: Optional[str] = None,
                            request_amount=None):
        # ".trade Napoleonic France gold 500 food 300": nation names
        # with spaces shift the fixed args; re-split from the right.
        if isinstance(target, str) and request_amount is not None \
                and str(offer_resource).lower() not in RESOURCES:
            parts = [target, str(offer_resource), str(offer_amount),
                     str(request_resource), str(request_amount)]
            try:
                request_amount = int(parts[-1])
                request_resource = parts[-2]
                offer_amount = int(parts[-3])
                offer_resource = parts[-4]
                target = " ".join(parts[:-4])
            except (TypeError, ValueError):
                pass
        for _name in ("offer_amount", "request_amount"):
            _val = locals()[_name]
            if isinstance(_val, str) and _val.isdigit():
                if _name == "offer_amount":
                    offer_amount = int(_val)
                else:
                    request_amount = int(_val)
        if not target or not offer_resource or offer_amount is None \
                or not request_resource or request_amount is None:
            await self._respond(
                ctx, content="💰 **Trade**\n"
                             "Usage: `.trade <user> <offer_resource> "
                             "<offer_amount> <request_resource> "
                             "<request_amount>`\n"
                             "Example: `.trade @player gold 500 food 300`")
            return
        offer_resource = offer_resource.lower()
        request_resource = request_resource.lower()
        if offer_resource not in RESOURCES \
                or request_resource not in RESOURCES:
            await self._respond(
                ctx, content="❌ Resources must be one of: "
                             + ", ".join(RESOURCES) + ".")
            return
        if offer_resource == request_resource:
            await self._respond(
                ctx, content="❌ Trading a resource for itself makes "
                             "no sense — use `.send` for a gift.")
            return
        for amount in (offer_amount, request_amount):
            if not isinstance(amount, int) or isinstance(amount, bool) \
                    or amount < 1:
                await self._respond(
                    ctx, content="❌ Amounts must be positive whole "
                                 "numbers.")
                return
        pair = await self._pair_civs(ctx, target, "trade with")
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        from bot import trade_routes as _tr
        if _tr.embargo_between(civ, target_civ):
            await self._respond(
                ctx, content="❌ An embargo blocks trade between "
                             "you (`.embargo <nation>` lifts yours; "
                             "routes: `.traderoutes`).")
            return
        if isinstance(target, str):
            from bot import bot_countries as _bc
            target = _bc._BotMember(target_civ)
            if target_id.isdigit():
                target.mention = f"<@{target_id}>"
        have = (civ.get("resources") or {}).get(offer_resource, 0)
        if have < offer_amount:
            await self._respond(
                ctx, content=f"❌ You have {have:,} {offer_resource}, "
                             f"not {offer_amount:,} — you can't offer "
                             "what you don't have.")
            return
        if await self._pair_proposal("trade_proposals", user_id, target_id):
            await self._respond(
                ctx, content="⏳ There's already a pending trade between "
                             "you two — answer it with `.accepttrade` / "
                             "`.rejecttrade` (expires in 24h).")
            return
        trade_id = str(random.randint(100000, 999999))
        while await self.bot.adb.get_trade_proposal(trade_id):
            trade_id = str(random.randint(100000, 999999))
        saved = await self.bot.adb.save_trade_proposal(trade_id, {
            "proposer_id": user_id, "target_id": target_id,
            "offer_resource": offer_resource, "offer_amount": offer_amount,
            "request_resource": request_resource,
            "request_amount": request_amount,
            "expires": iso_utc(utcnow() + timedelta(hours=PROPOSAL_TTL_HOURS)),
            "created_at": iso_utc(),
        })
        if not saved:
            await self._respond(
                ctx, content="❌ Couldn't save that trade — try again.")
            return
        target_have = (target_civ.get("resources") or {}).get(
            request_resource, 0)
        embed = discord.Embed(
            title="💰 Trade Proposal",
            description=(f"{self._label(civ, ctx.author)} → "
                         f"{self._label(target_civ, target)}"),
            color=discord.Color.blue())
        embed.add_field(
            name="Terms",
            value=(f"They offer: {ICONS[offer_resource]} "
                   f"**{offer_amount:,} {offer_resource}**\n"
                   f"They request: {ICONS[request_resource]} "
                   f"**{request_amount:,} {request_resource}**"
                   + (f"\n⚠️ You currently have {target_have:,} "
                      f"{request_resource}."
                      if target_have < request_amount else "")),
            inline=False)
        embed.add_field(
            name="Respond",
            value=("Use the buttons below, or `.accepttrade` / "
                   "`.rejecttrade` (no ID needed).\n"
                   "Expires in 24 hours. Both balances are re-checked "
                   "on accept — nothing moves if either side can't pay."),
            inline=False)
        from bot import bot_countries as _bc
        if _bc.is_bot(target_civ):
            fair = offer_amount >= request_amount * 0.8
            accept = fair and random.random() < _bc.TIERS[
                _bc.tier_of(target_civ)]["ally_accept"]
            text = await self._trade_decision_text(
                target_id, trade_id, accept)
            await self._respond(
                ctx, content=f"🤖 {_bc.bot_label(target_civ)} "
                             f"{'accepted' if accept else 'declined'} "
                             f"your trade.\n{text}")
            return
        view = self._proposal_view(
            target_id,
            lambda accept: self._trade_decision_text(
                target_id, trade_id, accept))
        await self._send_proposal(
            ctx, target, embed, view,
            f"💰 {self._label(civ)} offers you {offer_amount:,} "
            f"{offer_resource} for {request_amount:,} "
            f"{request_resource}. Accept with the buttons in the "
            "channel or `.accepttrade` (expires in 24h).")

    async def _trade_decision_text(self, user_id, trade_id, accept):
        """Shared accept/reject core for commands + proposal buttons."""
        async with self._lock(f"trade:{trade_id}"):
            trade = await self.bot.adb.get_trade_proposal(trade_id)
            if not trade:
                return ("❌ That trade is gone (expired or already "
                        "answered) — nothing moved.")
            if str(user_id) != str(trade["target_id"]):
                return "❌ This trade isn't addressed to you."
            proposer_id = str(trade["proposer_id"])
            terms = (f"{trade['offer_amount']:,} {trade['offer_resource']} "
                     f"⇄ {trade['request_amount']:,} "
                     f"{trade['request_resource']}")
            if not accept:
                await self.bot.adb.delete_trade_proposal(trade_id)
                return (f"<@{proposer_id}> 💰 **Trade declined** "
                        f"({terms}). Nothing moved.")
            proposer_civ = await self.bot.aciv.get_civilization(proposer_id)
            target_civ = await self.bot.aciv.get_civilization(str(user_id))
            if not proposer_civ or not target_civ:
                await self.bot.adb.delete_trade_proposal(trade_id)
                return "❌ One of you no longer has a civilization."
            if self._same_union(proposer_civ, target_civ):
                await self.bot.adb.delete_trade_proposal(trade_id)
                return ("❌ You're in the same union now — you already "
                        "share one economy, so the trade is void.")
            from bot import trade_routes as _tr
            if _tr.embargo_between(proposer_civ, target_civ):
                await self.bot.adb.delete_trade_proposal(trade_id)
                return ("❌ An embargo now blocks trade between "
                        "you — the trade is void, nothing moved.")
            # One Firestore transaction: re-checks both balances and
            # swaps atomically, so double-accepts can't dupe and a
            # payer who spent meanwhile fails with no movement.
            ok, reason = await self.bot.adb.execute_trade(
                trade_id, proposer_id, str(user_id),
                trade["offer_resource"], trade["offer_amount"],
                trade["request_resource"], trade["request_amount"])
            if not ok:
                messages = {
                    "gone": "❌ That trade is gone (expired or already "
                            "answered) — nothing moved.",
                    "proposer_broke": "❌ They no longer have the "
                                      "offered resources — nothing "
                                      "moved and the trade is cancelled.",
                    "target_broke": "❌ You no longer have the requested "
                                    "resources — nothing moved and the "
                                    "trade is cancelled.",
                }
                return messages.get(
                    reason, "❌ Trade failed — nothing moved. Try again.")
            from bot import ally_calls as _ac
            await asyncio.to_thread(
                _ac.bump_relation, self.db, proposer_id,
                str(user_id), 1)
            self._invalidate(proposer_id, user_id)
            proposer_after = await self.bot.aciv.get_civilization(proposer_id)
            target_after = await self.bot.aciv.get_civilization(str(user_id))

            def bal(civ, res):
                return (civ.get("resources") or {}).get(res, 0) if civ else 0

            return (f"<@{proposer_id}> 💰 **Trade Accepted!** {terms}\n"
                    f"{self._label(proposer_after)}: "
                    f"{ICONS[trade['offer_resource']]} "
                    f"{bal(proposer_after, trade['offer_resource']):,} "
                    f"{trade['offer_resource']}, "
                    f"{ICONS[trade['request_resource']]} "
                    f"{bal(proposer_after, trade['request_resource']):,} "
                    f"{trade['request_resource']}\n"
                    f"{self._label(target_after)}: "
                    f"{ICONS[trade['offer_resource']]} "
                    f"{bal(target_after, trade['offer_resource']):,} "
                    f"{trade['offer_resource']}, "
                    f"{ICONS[trade['request_resource']]} "
                    f"{bal(target_after, trade['request_resource']):,} "
                    f"{trade['request_resource']}")

    async def _trade_decision_command(self, ctx, trade_id, accept):
        verb = "accepttrade" if accept else "rejecttrade"
        pending = await self.bot.adb.get_trade_proposals_for_user(
            str(ctx.author.id))
        trade = await self._resolve_pending(
            ctx, trade_id, pending, verb,
            lambda t: (f"{t['offer_amount']:,} {t['offer_resource']} ⇄ "
                       f"{t['request_amount']:,} {t['request_resource']}"),
            "Trades arrive via `.trade @player ...`; check `.inbox`.")
        if trade is None:
            return
        text = await self._trade_decision_text(
            str(ctx.author.id), trade["id"], accept)
        await self._respond(ctx, content=text)

    @commands.hybrid_command(name='accepttrade')
    @app_commands.describe(trade_id="Pending trade ID (optional)")
    @app_commands.autocomplete(trade_id=_trade_id_autocomplete)
    async def accept_trade(self, ctx, trade_id: str = None):
        await self._trade_decision_command(ctx, trade_id, True)

    @commands.hybrid_command(name='rejecttrade')
    @app_commands.describe(trade_id="Pending trade ID (optional)")
    @app_commands.autocomplete(trade_id=_trade_id_autocomplete)
    async def reject_trade(self, ctx, trade_id: str = None):
        await self._trade_decision_command(ctx, trade_id, False)

    # ============================================================
    # MAIL / INBOX
    # ============================================================
    @commands.hybrid_command(name='mail')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Recipient",
                           message="Diplomatic message")
    async def send_diplomatic_message(
            self, ctx, target=None,
            *, message: Optional[str] = None):
        if isinstance(target, str) and message:
            # .mail Kingdom of Prussia hello there
            _words = f"{target} {message}".split()
            for _cut in range(len(_words) - 1, 0, -1):
                _cand = " ".join(_words[:_cut])
                _tid, _civ = await asyncio.to_thread(
                    __import__("bot.bot_countries",
                               fromlist=["x"]).resolve_target,
                    self.db, _cand)
                if _tid and (_civ or {}).get("name", "").lower() \
                        == _cand.lower():
                    target, message = _cand, " ".join(_words[_cut:])
                    break
        if not target or not (message or "").strip():
            await self._respond(
                ctx, content="📜 **Mail**\n"
                             "Usage: `.mail <user> <message>`\n"
                             "Example: `.mail @player We should talk "
                             "about that border.`")
            return
        message = message.strip()
        if len(message) > 500:
            await self._respond(
                ctx, content=f"❌ Message too long ({len(message)} "
                             "chars) — max 500.")
            return
        from bot import bot_reactions as _br
        _resolved = await asyncio.to_thread(
            _br.resolve_target_arg, self.db, target)
        if _resolved is None:
            await self._respond(
                ctx, content="❌ No civilization by that name.")
            return
        if isinstance(target, str):
            target = _resolved
        user_id, target_id = str(ctx.author.id), str(_resolved.id)
        if target_id == user_id:
            await self._respond(
                ctx, content="❌ You can't mail yourself.")
            return
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        target_civ = await self.bot.aciv.get_civilization(target_id)
        if not target_civ:
            await self._respond(
                ctx, content=f"❌ {target.mention} doesn't have a "
                             "civilization yet — they need "
                             "`.start <name>` first.")
            return
        if not await self.bot.adb.send_message(user_id, target_id, message):
            await self._respond(
                ctx, content="❌ Couldn't deliver that mail — try again.")
            return
        if ctx.interaction is not None:
            await self._respond(
                ctx, content=f"📜 **Mail sent to "
                             f"{self._label(target_civ, target)}.** "
                             "Only you see this confirmation.",
                ephemeral=True)
        else:
            await ctx.send(
                f"<@{target_id}> 📜 Mail from {self._label(civ)}! "
                "Read it with `.inbox`.")
            await ctx.send(
                f"📜 **Sent** to {self._label(target_civ, target)}.")
        await self._dm(
            target,
            f"📜 **Mail from {self._label(civ)}:** {message}\n"
            "Reply with `.mail` in the server.")

    @commands.hybrid_command(name='inbox')
    async def check_inbox(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        embed = discord.Embed(
            title="📬 Inbox",
            description=(f"Pending proposals for "
                         f"{self._label(civ, ctx.author)}. Answer with "
                         "the buttons on each proposal, or the commands "
                         "below — no ID needed if there's only one of "
                         "each kind."),
            color=discord.Color.blue())

        def expiry_text(raw):
            exp = parse_iso_utc(raw or "")
            return f"Expires <t:{int(exp.timestamp())}:R>" if exp else ""

        alliance_lines = []
        for proposal in await self.bot.adb.get_alliance_proposals_for_user(user_id):
            proposer = await self.bot.aciv.get_civilization(
                proposal["proposer_id"])
            alliance_lines.append(
                f"**{proposal['alliance_name']}** — from "
                f"{self._label(proposer)}\n"
                f"`.acceptally {proposal['id']}` / "
                f"`.rejectally {proposal['id']}` | "
                f"{expiry_text(proposal.get('expires'))}")

        trade_lines = []
        for trade in await self.bot.adb.get_trade_proposals_for_user(user_id):
            proposer = await self.bot.aciv.get_civilization(
                trade["proposer_id"])
            trade_lines.append(
                f"From {self._label(proposer)}: "
                f"{ICONS[trade['offer_resource']]} "
                f"{trade['offer_amount']:,} {trade['offer_resource']} ⇄ "
                f"{ICONS[trade['request_resource']]} "
                f"{trade['request_amount']:,} {trade['request_resource']}\n"
                f"`.accepttrade {trade['id']}` / "
                f"`.rejecttrade {trade['id']}` | "
                f"{expiry_text(trade.get('expires'))}")

        peace_lines = []
        for offer in await self.bot.adb.get_peace_offers(user_id):
            if offer.get("receiver_id") != user_id \
                    or self._peace_expired(offer):
                continue
            peace_lines.append(
                f"From **{offer.get('offerer_name', '?')}** "
                f"({offer.get('type', 'peace')})\n"
                f"{self._format_terms(offer.get('terms') or {}, offer.get('type', 'peace'))}\n"
                f"`.acceptpeace {offer['id']}` / "
                f"`.rejectpeace {offer['id']}` | "
                f"{expiry_text(self._peace_expiry_iso(offer))}")

        message_lines = []
        try:
            for m in await self.bot.adb.get_messages(user_id):
                sender = await self.bot.aciv.get_civilization(
                    m["sender_id"])
                stamp = m.get("created_at")
                if isinstance(stamp, str):
                    stamp = parse_iso_utc(stamp)
                when = (f" <t:{int(stamp.timestamp())}:R>"
                        if stamp is not None else "")
                message_lines.append(
                    f"**From {self._label(sender)}**{when}\n"
                    f"{str(m.get('message', ''))[:300]}")
        except Exception:
            logger.exception("Error fetching messages")

        def field(lines, empty):
            if not lines:
                return empty
            shown = lines[:5]
            text = "\n\n".join(shown)
            if len(lines) > 5:
                text += f"\n\n… and {len(lines) - 5} more."
            return text[:1024]

        embed.add_field(
            name="🤝 Alliance Proposals",
            value=field(alliance_lines,
                        "None. Propose one with `.ally @player <name>`."),
            inline=False)
        embed.add_field(
            name="💰 Trade Proposals",
            value=field(trade_lines,
                        "None. Propose one with `.trade @player "
                        "gold 500 food 300`."),
            inline=False)
        embed.add_field(
            name="🕊️ Peace / Ceasefire Offers",
            value=field(peace_lines,
                        "None. At war? Offer `.simplepeace @player` "
                        "or `.ceasefire @player 24`."),
            inline=False)
        embed.add_field(
            name="📜 Messages",
            value=field(message_lines,
                        "None. Send one with `.mail @player <message>`."),
            inline=False)
        await self._respond(ctx, embed=embed, ephemeral=True)

    # ============================================================
    # PEACE / CEASEFIRE PROPOSALS
    # ============================================================
    @staticmethod
    def _peace_expiry_iso(offer):
        """Expiry stamped on new offers; legacy offers (no stamp)
        expire 24h after they were offered."""
        if offer.get("expires_at"):
            return offer["expires_at"]
        offered = parse_iso_utc(offer.get("offered_at") or "")
        if offered is None:
            return None
        return iso_utc(offered + timedelta(hours=PROPOSAL_TTL_HOURS))

    def _peace_expired(self, offer) -> bool:
        exp = parse_iso_utc(self._peace_expiry_iso(offer) or "")
        return exp is not None and exp <= utcnow()

    async def _pending_peace_between(self, user_id, target_id):
        for offer in await self.bot.adb.get_peace_offers(user_id):
            pair = {str(offer.get("offerer_id")),
                    str(offer.get("receiver_id"))}
            if pair == {str(user_id), str(target_id)} \
                    and not self._peace_expired(offer):
                return offer
        return None

    async def _create_peace_proposal(self, ctx, target, civ, target_civ,
                                     offer_type, terms, title):
        """Create + announce a peace/ceasefire proposal with buttons,
        ping and DM. Returns offer_id or None (message sent)."""
        from bot import bot_reactions as _br
        _resolved = await asyncio.to_thread(
            _br.resolve_target_arg, self.db, target)
        if isinstance(target, str) and _resolved:
            target = _resolved
        user_id = str(ctx.author.id)
        target_id = str(getattr(_resolved, "id", None)
                        or getattr(target, "id", target))
        from bot import bot_countries as _bc_cd
        if _bc_cd.is_bot(target_civ):
            from bot import ally_calls as _ac_cd
            _left = _ac_cd.peace_cooldown_left(civ, target_id)
            if _left:
                await self._respond(
                    ctx, content=(
                        f"🤖 {_bc_cd.bot_label(target_civ)} "
                        "recently rejected peace — they'll "
                        f"reconsider in {_left}."))
                return None
        if await self._pending_peace_between(user_id, target_id):
            await self._respond(
                ctx, content="⏳ There's already a pending peace/"
                             "ceasefire offer between you two — answer "
                             "it with `.acceptpeace` / `.rejectpeace` "
                             "(expires in 24h).")
            return None
        offer_id = await self.bot.adb.create_peace_offer(
            user_id, target_id, offer_type=offer_type, terms=terms)
        if not offer_id:
            await self._respond(
                ctx, content="❌ Failed to create that offer — "
                             "try again.")
            return None
        # create_peace_offer has no expiry field; stamp one so the
        # 24h rule is enforceable on accept/inbox.
        await self.bot.adb.update_document(
            "peace_offers", offer_id,
            {"expires_at": iso_utc(
                utcnow() + timedelta(hours=PROPOSAL_TTL_HOURS))})
        summary = self._format_terms(terms, offer_type)
        from bot import bot_countries as _bc
        if _bc.is_bot(target_civ):
            from bot import ally_calls as _ac
            from bot import bot_reactions as _br2
            # War score for the pair, if recorded.
            _points = None
            for _w in await self.bot.adb.get_wars(
                    status="ongoing", resolve_names=False):
                if {str(_w.get("attacker_id")),
                        str(_w.get("defender_id"))} == \
                        {user_id, target_id}:
                    _pts = ((_w.get("war_score") or {})
                            .get("points") or {})
                    _points = (_pts.get(target_id, 0),
                               _pts.get(user_id, 0))
                    break
            chance, factors = _br2.peace_accept_chance(
                target_civ, civ, terms, offer_type, _points)
            accept = random.random() < chance
            if not accept:
                await asyncio.to_thread(
                    _ac.set_peace_cooldown, self.db,
                    user_id, target_id)
            text = await self._peace_decision_text(
                target_id, offer_id, accept)
            await self._respond(
                ctx, content=f"🤖 {_bc.bot_label(target_civ)} "
                             f"{'accepted' if accept else 'rejected'} "
                             f"your {offer_type} offer "
                             f"(**{chance:.0%}** chance).\n"
                             f"{_ac.format_factors(factors)}\n"
                             f"Terms: {summary}\n{text}")
            return offer_id
        embed = discord.Embed(
            title=title,
            description=(f"{self._label(civ, ctx.author)} → "
                         f"{self._label(target_civ, target)}"),
            color=discord.Color.green())
        embed.add_field(name="Terms", value=summary, inline=False)
        embed.add_field(
            name="Respond",
            value=("Use the buttons below, or `.acceptpeace` / "
                   "`.rejectpeace` (no ID needed).\n"
                   "Expires in 24 hours."),
            inline=False)
        view = self._proposal_view(
            target_id,
            lambda accept: self._peace_decision_text(
                target_id, offer_id, accept))
        await self._send_proposal(
            ctx, target, embed, view,
            f"🕊️ {self._label(civ)} sent you a {offer_type} offer:\n"
            f"{summary}\nAccept with the buttons in the channel or "
            "`.acceptpeace` (expires in 24h).")
        return offer_id

    async def _war_pair(self, ctx, target, verb, principals_only=False):
        """_pair_civs + must actually be at war. principals_only:
        peace that ends the whole war can only be negotiated by the
        war's two principals — coalition members leave instead."""
        pair = await self._pair_civs(ctx, target, verb)
        if not pair:
            return None
        user_id, _civ, target_id, _target_civ = pair
        if not await asyncio.to_thread(self._check_war, user_id, target_id):
            await self._respond(
                ctx, content="❌ You're not at war with them, so "
                             "there's nothing to make peace over.")
            return None
        if principals_only:
            from bot import coalition as _coal
            if not await asyncio.to_thread(
                    _coal.is_principal_pair, self.db, user_id,
                    target_id):
                await self._respond(
                    ctx, content="⚔️ You're fighting in this war as "
                                 "a coalition co-belligerent — only "
                                 "the two nations who started it can "
                                 "end the whole war. Your separate "
                                 "peace is `.coalition leave`.")
                return None
        return pair

    @commands.hybrid_command(name='simplepeace', aliases=['sp'])
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Civilization leader to offer peace to")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def simple_peace(self, ctx, *, target: str = None):
        """Simple permanent peace — no terms."""
        if not target:
            await self._respond(
                ctx, content="🕊️ **Simple Peace**\n"
                             "Usage: `.simplepeace <user>` (alias `.sp`)\n"
                             "Example: `.sp @player` — permanent peace, "
                             "no terms. For a deal with terms, use "
                             "`.peacedraft @player`.")
            return
        pair = await self._war_pair(ctx, target, "make peace with",
                                    principals_only=True)
        if not pair:
            return
        _user_id, civ, _target_id, target_civ = pair
        await self._create_peace_proposal(
            ctx, target, civ, target_civ, "peace",
            {"gold": 0, "food": 0, "wood": 0, "stone": 0,
             "annex_territories": [], "ceasefire_hours": 0},
            "🕊️ Peace Offer — No Terms")

    @commands.hybrid_command(name='ceasefire')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Civilization leader",
                           hours="Duration in hours (1-720)")
    async def ceasefire(self, ctx, target=None, hours=None,
                        *, rest: Optional[str] = None):
        _words = (" ".join(str(x) for x in (target, hours, rest)
                           if x is not None).split()
                  if isinstance(target, str) else [])
        if len(_words) >= 2 and _words[-1].lstrip("-").isdigit():
            target = " ".join(_words[:-1])
            hours = int(_words[-1])
        if not target or hours is None:
            await self._respond(
                ctx, content="⏳ **Ceasefire**\n"
                             "Usage: `.ceasefire <user> <hours>`\n"
                             "Example: `.ceasefire @player 24` "
                             "(1–720 hours; the war pauses, it doesn't "
                             "end).")
            return
        if not isinstance(hours, int) or isinstance(hours, bool) \
                or hours < 1 or hours > 720:
            await self._respond(
                ctx, content="❌ Hours must be a whole number between "
                             "1 and 720 (30 days).")
            return
        pair = await self._war_pair(ctx, target, "ceasefire with")
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        active = await self.bot.adb.get_active_ceasefire(user_id, target_id)
        if active:
            await self._respond(
                ctx, content="❌ There's already an active ceasefire "
                             "between you — see `.ceasefires`.")
            return
        await self._create_peace_proposal(
            ctx, target, civ, target_civ, "ceasefire",
            {"ceasefire_hours": hours},
            f"⏳ Ceasefire Proposal — {hours}h")

    @commands.hybrid_command(name='peacedraft')
    @commands.cooldown(1, 30, commands.BucketType.user)
    @app_commands.describe(target="Civilization leader to negotiate with")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def peace_draft(self, ctx, *, target: str = None):
        """Interactive peace deal drafting — annex territories, demand
        resources, set ceasefire time."""
        if not target:
            await self._respond(
                ctx, content="🕊️ **Draft Peace**\n"
                             "Usage: `.peacedraft <user>`\n"
                             "Example: `.peacedraft @player` — then "
                             "answer each prompt (`skip` = 0).")
            return
        pair = await self._war_pair(ctx, target, "negotiate with",
                                    principals_only=True)
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        if await self._pending_peace_between(user_id, target_id):
            await self._respond(
                ctx, content="⏳ There's already a pending peace/"
                             "ceasefire offer between you two — answer "
                             "it first (`.acceptpeace` / "
                             "`.rejectpeace`).")
            return

        embed = discord.Embed(
            title="🕊️ Draft a Peace Deal",
            description=(
                f"Negotiating with {self._label(target_civ, target)}.\n"
                "You'll be asked for each term one at a time.\n"
                "**Type `skip` for any field** to leave it at 0, or "
                "`cancel` to abort.\n"
                "Each answer has 90 seconds."),
            color=discord.Color.blue())
        await ctx.send(embed=embed)

        def check(m):
            return m.author.id == ctx.author.id \
                and m.channel.id == ctx.channel.id

        async def ask(question, max_val=None):
            """int, or None after sending why the draft stopped."""
            await ctx.send(question)
            try:
                msg = await self.bot.wait_for(
                    'message', timeout=90, check=check)
            except asyncio.TimeoutError:
                await ctx.send("❌ Draft timed out — nothing was sent. "
                               "Run `.peacedraft` again when ready.")
                return None
            content = msg.content.strip().lower()
            if content == "cancel":
                await ctx.send("🛑 Draft cancelled — nothing was sent.")
                return None
            if content in ("skip", "0"):
                return 0
            try:
                val = int(content)
            except ValueError:
                await ctx.send(
                    f"❌ `{msg.content.strip()[:50]}` isn't a number — "
                    "draft cancelled, nothing was sent.")
                return None
            if val < 0:
                await ctx.send("❌ Demands can't be negative — draft "
                               "cancelled, nothing was sent.")
                return None
            if max_val is not None and val > max_val:
                await ctx.send(f"⚠️ Capped at **{max_val:,}** (all they "
                               "have / the maximum).")
                val = max_val
            return val

        demands = {}
        for resource in RESOURCES:
            have = (target_civ.get("resources") or {}).get(resource, 0)
            demands[resource] = await ask(
                f"{ICONS[resource]} **How much {resource}?** "
                f"They have {have:,}.", have)
            if demands[resource] is None:
                return
        hours = await ask(
            "⏳ **Ceasefire duration in hours?**\n"
            "`0` = permanent peace (ends the war)\n"
            "Any positive = temporary ceasefire (war continues after)\n"
            "Max 720 hours (30 days).",
            max_val=720)
        if hours is None:
            return

        target_territories = await self.bot.adb.get_player_territories(
            target_id)
        annex_list: List[str] = []
        if target_territories:
            max_annex = min(
                MAX_ANNEX_TERRITORIES,
                max(1, int(len(target_territories) * ANNEX_FRACTION_CAP)))
            preview = ", ".join(target_territories[:20])
            if len(target_territories) > 20:
                preview += f"... (+{len(target_territories) - 20} more)"
            await ctx.send(
                f"🏴 **Which territories to annex?**\n"
                f"You can annex up to **{max_annex}**.\n"
                f"They own: {preview}\n\n"
                "Type comma-separated names, or `skip` for none.")
            try:
                msg = await self.bot.wait_for(
                    'message', timeout=90, check=check)
            except asyncio.TimeoutError:
                await ctx.send("❌ Draft timed out — nothing was sent.")
                return
            content = msg.content.strip()
            if content.lower() == "cancel":
                await ctx.send("🛑 Draft cancelled — nothing was sent.")
                return
            if content.lower() != "skip":
                requested = [t.strip() for t in content.split(",")
                             if t.strip()]
                matched, unmatched = [], []
                for req in requested:
                    hit = next((t for t in target_territories
                                if t.lower() == req.lower()), None)
                    (matched if hit else unmatched).append(hit or req)
                if unmatched:
                    await ctx.send(
                        "⚠️ They don't own: "
                        + ", ".join(unmatched)
                        + " — left out of the deal.")
                annex_list = matched[:max_annex]
                if len(matched) > max_annex:
                    await ctx.send(
                        f"⚠️ Only the first **{max_annex}** will be "
                        "included.")

        terms = {**demands, "annex_territories": annex_list,
                 "ceasefire_hours": hours}
        summary = self._format_terms(terms, "peace")
        embed = discord.Embed(
            title="📜 Peace Deal Summary",
            description=(f"{self._label(civ, ctx.author)} → "
                         f"{self._label(target_civ, target)}"),
            color=discord.Color.gold())
        embed.add_field(name="Terms", value=summary, inline=False)
        embed.set_footer(
            text="Type 'confirm' within 60s to send, anything else "
                 "to abort.")
        await ctx.send(embed=embed)
        try:
            msg = await self.bot.wait_for('message', timeout=60,
                                          check=check)
        except asyncio.TimeoutError:
            await ctx.send("❌ Draft timed out — nothing was sent.")
            return
        if msg.content.strip().lower() != "confirm":
            await ctx.send("🛑 Draft cancelled — nothing was sent.")
            return
        # Re-check war state: it may have ended while drafting.
        if not await asyncio.to_thread(self._check_war, user_id, target_id):
            await ctx.send("❌ That war is already over — no offer "
                           "was sent.")
            return
        await self._create_peace_proposal(
            ctx, target, civ, target_civ, "peace", terms,
            "🕊️ Peace Offer Sent")

    # ============================================================
    # ACCEPT / REJECT PEACE
    # ============================================================
    # ---- peace escrow -------------------------------------------------
    # Accepting used to credit the offerer BEFORE annexing, then
    # "roll back" by spending the costs back off the offerer. If
    # the offerer spent the credited gold in between, that spend
    # silently failed (return value ignored) while the receiver
    # was refunded in full — gold created from nothing. Escrow
    # instead: claim the offer + deduct the receiver atomically
    # (status pending -> settling, so no second accept can claim
    # it), do the annex/ceasefire/war-end steps, and only then
    # credit the offerer + delete the offer in one transaction.
    # Every rollback path refunds the receiver from escrow; the
    # offerer is never clawed back. Union pools are written on
    # every member doc inside the same transaction.

    @staticmethod
    def _pool_members(civ, user_id):
        members = [str(m) for m in
                   ((civ or {}).get("union") or {}).get("members") or []]
        return members if len(members) >= 2 and str(user_id) in members \
            else [str(user_id)]

    def _escrow_txn(self, phase, offer_id, token, user_id,
                    other_id, costs, members):
        """One escrow phase in one transaction. phase is
        "claim" (deduct user_id), "rollback" (refund user_id +
        offer back to pending) or "finalize" (credit user_id +
        delete offer). Returns a status dict."""
        members = list(dict.fromkeys(str(m) for m in members))
        specs = [("peace_offers", str(offer_id))] + \
            [("civilizations", m) for m in members]

        def _mutate(docs):
            offer = docs.get(("peace_offers", str(offer_id)))
            if offer is None:
                return ({"status": "gone"}, [])
            if phase == "claim":
                if offer.get("status") != "pending":
                    return ({"status": "gone"}, [])
                if str(offer.get("receiver_id")) != str(user_id) \
                        or str(offer.get("offerer_id")) != str(other_id):
                    return ({"status": "changed"}, [])
            elif offer.get("status") != "settling" \
                    or offer.get("escrow_token") != token:
                return ({"status": "gone"}, [])
            civs = [docs.get(("civilizations", m)) for m in members]
            if any(civ is None for civ in civs):
                return ({"status": "missing"}, [])
            for civ in civs:
                current = [str(m) for m in
                           ((civ.get("union") or {})
                            .get("members") or [])]
                if len(current) >= 2 and set(current) != set(members):
                    return ({"status": "union_changed",
                             "members": current}, [])
                if len(members) >= 2 and len(current) < 2:
                    return ({"status": "union_changed",
                             "members": [str(user_id)]}, [])
            raw = civs[0].get("resources")
            resources = dict(raw) if isinstance(raw, dict) else {}
            if phase == "claim":
                have = {}
                for resource, amount in costs.items():
                    balance = resources.get(resource) or 0
                    if not isinstance(balance, (int, float)) \
                            or isinstance(balance, bool):
                        balance = 0
                    have[resource] = balance
                    if balance < amount:
                        return ({"status": "insufficient",
                                 "have": have}, [])
                for resource, amount in costs.items():
                    resources[resource] = have[resource] - amount
                writes = [("update", "peace_offers", str(offer_id), {
                    "status": "settling", "escrow_token": token,
                    "escrow_costs": dict(costs),
                    "settling_at": iso_utc()})]
            elif phase == "rollback":
                for resource, amount in costs.items():
                    balance = resources.get(resource) or 0
                    if not isinstance(balance, (int, float)) \
                            or isinstance(balance, bool):
                        balance = 0
                    resources[resource] = balance + amount
                writes = [("update", "peace_offers", str(offer_id), {
                    "status": "pending", "escrow_token": None,
                    "escrow_costs": None, "settling_at": None})]
            else:  # finalize: credit + delete the offer atomically
                for resource, amount in costs.items():
                    balance = resources.get(resource) or 0
                    if not isinstance(balance, (int, float)) \
                            or isinstance(balance, bool):
                        balance = 0
                    resources[resource] = balance + amount
                writes = [("delete", "peace_offers", str(offer_id),
                           None)]
            if costs:
                writes += [("update", "civilizations", m,
                            {"resources": dict(resources)})
                           for m in members]
            return ({"status": "ok"}, writes)

        ok, result = self.db.transact_documents(specs, _mutate)
        return result if ok and isinstance(result, dict) \
            else {"status": "failed"}

    async def _peace_escrow(self, phase, offer_id, token, user_id,
                            other_id, costs, civ):
        """Run an escrow phase, retrying with the fresh union
        member list if membership moved under us."""
        members = self._pool_members(civ, user_id)
        result = {"status": "failed"}
        for _attempt in range(3):
            result = await asyncio.to_thread(
                self._escrow_txn, phase, offer_id, token, user_id,
                other_id, costs, members)
            if result.get("status") != "union_changed":
                break
            discovered = [str(m) for m in result.get("members") or []]
            if str(user_id) not in discovered \
                    or discovered == members:
                break
            members = discovered
        if result.get("status") == "ok":
            self._invalidate(user_id, *members)
        return result

    async def _peace_decision_text(self, user_id, offer_id, accept):
        """Shared accept/reject core for commands + buttons. Serialized
        per offer; every term is re-validated before anything moves,
        and payment is checked before the other side is credited."""
        async with self._lock(f"peace:{offer_id}"):
            offer = await self.bot.adb.get_peace_offer_by_id(offer_id)
            if not offer:
                return ("❌ That offer is gone (expired or already "
                        "answered) — nothing changed.")
            if str(offer.get("receiver_id")) != str(user_id):
                return "❌ This offer isn't addressed to you."
            offerer_id = str(offer.get("offerer_id"))
            offer_type = offer.get("type", "peace")
            terms = offer.get("terms") or {}
            if self._peace_expired(offer):
                await self.bot.adb.delete_peace_offer(offer_id)
                return ("⌛ That offer expired (24h limit) — nothing "
                        "changed. Ask them to send a new one.")
            if offer.get("bot_diplomacy"):
                # Bot-negotiated peace (bot/bot_diplomacy.py): the
                # tribute may flow offerer -> receiver (surrender),
                # which the terms.gold path below cannot express, so
                # decide it through the transactional war_score
                # accept + truce recording.
                from bot import bot_diplomacy as _bd
                offerer_civ = await self.bot.aciv.get_civilization(
                    offerer_id)
                receiver_civ = await self.bot.aciv.get_civilization(
                    str(user_id))
                if offerer_civ and receiver_civ and self._same_union(
                        offerer_civ, receiver_civ):
                    await self.bot.adb.delete_peace_offer(offer_id)
                    return ("❌ You're in the same union now — this "
                            "offer is void.")
                offerer_name = (offerer_civ or {}).get(
                    "name", "The bot country")
                if not accept:
                    await asyncio.to_thread(
                        _bd.decline_bot_peace_offer, self.db, offer_id,
                        str(user_id))
                    return (f"🕊️ **Peace offer declined.** "
                            f"{offerer_name} will keep fighting — "
                            "nothing changed.")
                result = await asyncio.to_thread(
                    _bd.accept_bot_peace_offer, self.db, offer_id,
                    str(user_id))
                if result.get("status") != "accepted":
                    if result.get("reason") == "insufficient_gold":
                        return (f"❌ You can't cover the "
                                f"**{result.get('amount', 0):,} gold** "
                                f"tribute right now (you have "
                                f"{result.get('payer_gold', 0):,}). "
                                "Nothing was paid; the offer stays "
                                "open until it expires.")
                    return ("❌ That offer couldn't be accepted "
                            f"({result.get('reason', 'failed')}) — "
                            "nothing changed.")
                self._invalidate(offerer_id, user_id)
                lines = [f"🕊️ **Peace Accepted!** {offerer_name} "
                         "and you are no longer at war."]
                amount = result.get("amount") or 0
                if amount and str(result.get("payer_id")) == offerer_id:
                    lines.append(
                        f"🪙 {offerer_name} paid you **{amount:,} "
                        "gold** tribute.")
                elif amount:
                    lines.append(
                        f"🪙 You paid **{amount:,} gold** tribute to "
                        f"{offerer_name}.")
                if result.get("truce_hours"):
                    lines.append(
                        f"🕊️ Truce: neither side can redeclare for "
                        f"**{result['truce_hours']}h**.")
                lines.append("Both nations gain **+15 happiness**.")
                return "\n".join(lines)
            if not accept:
                await self.bot.adb.delete_peace_offer(offer_id)
                return (f"<@{offerer_id}> 🕊️ **{offer_type.capitalize()} "
                        "offer declined.** The war continues; nothing "
                        "changed.")
            offerer_civ = await self.bot.aciv.get_civilization(offerer_id)
            receiver_civ = await self.bot.aciv.get_civilization(
                str(user_id))
            if not offerer_civ or not receiver_civ:
                await self.bot.adb.delete_peace_offer(offer_id)
                return "❌ One of you no longer has a civilization."
            if self._same_union(offerer_civ, receiver_civ):
                await self.bot.adb.delete_peace_offer(offer_id)
                return ("❌ You're in the same union now — this offer "
                        "is void.")
            if not await asyncio.to_thread(
                    self._check_war, offerer_id, str(user_id)):
                await self.bot.adb.delete_peace_offer(offer_id)
                return ("❌ That war is already over — this offer is "
                        "void and nothing was paid.")
            try:
                ceasefire_hours = int(terms.get("ceasefire_hours", 0) or 0)
            except (TypeError, ValueError):
                ceasefire_hours = 0
            if ceasefire_hours > 0:
                active = await self.bot.adb.get_active_ceasefire(
                    offerer_id, str(user_id))
                if active:
                    await self.bot.adb.delete_peace_offer(offer_id)
                    return ("❌ There's already an active ceasefire "
                            "between you — this offer is void.")
            try:
                costs = {r: int(terms.get(r, 0) or 0) for r in RESOURCES}
            except (TypeError, ValueError):
                await self.bot.adb.delete_peace_offer(offer_id)
                return "❌ That offer has invalid terms — voided."
            if any(amt < 0 for amt in costs.values()):
                await self.bot.adb.delete_peace_offer(offer_id)
                return "❌ That offer has invalid terms — voided."
            costs = {r: amt for r, amt in costs.items() if amt > 0}
            have = receiver_civ.get("resources") or {}
            if not isinstance(have, dict):
                have = {}
            def _balance(resource):
                value = have.get(resource) or 0
                return value if isinstance(value, (int, float)) \
                    and not isinstance(value, bool) else 0
            short = [f"{amt:,} {r} (you have {_balance(r):,})"
                     for r, amt in costs.items()
                     if _balance(r) < amt]
            if short:
                # Keep the offer: they may earn the difference before
                # the 24h expiry. Nothing has moved.
                return ("❌ You can't cover those terms right now: "
                        + ", ".join(short)
                        + ". Nothing was paid; the offer stays open "
                          "until it expires.")
            annex_raw = terms.get("annex_territories") or []
            annex_list = [t for t in annex_raw if isinstance(t, str)] \
                if isinstance(annex_raw, list) else []
            owned = set(await self.bot.adb.get_player_territories(
                str(user_id)))
            missing = [t for t in annex_list if t not in owned]
            if missing:
                return (f"❌ You no longer own: {', '.join(missing)}. "
                        "Nothing was paid; the offer stays open until "
                        "it expires.")

            # Escrow: claim the offer and deduct the receiver in
            # one transaction. The offerer is credited LAST (see
            # _escrow_txn), so no rollback ever has to claw gold
            # back off them.
            escrow_token = uuid.uuid4().hex
            claim = await self._peace_escrow(
                "claim", offer_id, escrow_token, str(user_id),
                offerer_id, costs, receiver_civ)
            if claim.get("status") == "insufficient":
                fresh = claim.get("have") or {}
                short = [f"{amt:,} {r} (you have "
                         f"{fresh.get(r, 0):,})"
                         for r, amt in costs.items()
                         if (fresh.get(r) or 0) < amt]
                return ("❌ You can't cover those terms right now: "
                        + ", ".join(short)
                        + ". Nothing was paid; the offer stays open "
                          "until it expires.")
            if claim.get("status") != "ok":
                return ("❌ That offer changed while you were "
                        "accepting it — nothing was paid. "
                        "Check `.peaceinfo` and try again.")

            async def _rollback(transferred):
                """Undo annexation + refund escrow + reopen offer."""
                for territory in transferred:
                    await self.bot.adb.conquer_territory(
                        str(user_id), offerer_id, territory)
                    area = (territory_cog.province_areas.get(
                        territory, 1000) if territory_cog else 1000)
                    await self.bot.aciv.update_territory(
                        offerer_id, {"land_size": -area})
                    await self.bot.aciv.update_territory(
                        str(user_id), {"land_size": area})
                await self._peace_escrow(
                    "rollback", offer_id, escrow_token, str(user_id),
                    offerer_id, costs, receiver_civ)
                self._invalidate(offerer_id, user_id)

            transferred = []
            territory_cog = self.bot.get_cog("TerritoryCog")
            for territory in annex_list:
                if await self.bot.adb.conquer_territory(
                        offerer_id, str(user_id), territory):
                    area = (territory_cog.province_areas.get(
                        territory, 1000) if territory_cog else 1000)
                    await self.bot.aciv.update_territory(
                        offerer_id, {"land_size": area})
                    await self.bot.aciv.update_territory(
                        str(user_id), {"land_size": -area})
                    transferred.append(territory)
            if len(transferred) != len(annex_list):
                await _rollback(transferred)
                return ("❌ A territory changed hands mid-deal, so "
                        "the whole deal was rolled back — nothing "
                        "was paid and the offer stays open. "
                        "Ask for a fresh offer if it keeps happening.")

            war_name = "The War"
            if ceasefire_hours > 0:
                created = await self.bot.adb.create_ceasefire(
                    offerer_id, str(user_id), ceasefire_hours)
                war_ended = False
                if not created:
                    await _rollback(transferred)
                    return ("❌ Couldn't start the ceasefire — "
                            "nothing was paid and the offer stays "
                            "open, try again.")
            else:
                from bot import war_names as _wn
                _wars = await asyncio.to_thread(
                    _wn.ensure_war_names, self.db)
                war_name = next(
                    (w.get("war_name") for w in _wars
                     if {str(w.get("attacker_id")),
                         str(w.get("defender_id"))} ==
                     {str(offerer_id), str(user_id)}
                     and w.get("result") == "ongoing"), "The War")
                ended = await self.bot.adb.end_war(
                    offerer_id, str(user_id), "peace")
                if not ended:
                    await _rollback(transferred)
                    return ("❌ That war couldn't be ended — "
                            "nothing was paid and the offer stays "
                            "open, try again.")
                war_ended = True

            # Finalize: credit the offerer and delete the offer in
            # one transaction. If that somehow fails, refund the
            # receiver from escrow and undo the annexation rather
            # than clawing anything back (the war/ceasefire change
            # stands, but no gold is created or lost).
            finalize = await self._peace_escrow(
                "finalize", offer_id, escrow_token, offerer_id,
                str(user_id), costs, offerer_civ)
            if finalize.get("status") != "ok":
                logger.error(
                    "peace escrow finalize failed for offer %s: %s",
                    offer_id, finalize)
                await _rollback(transferred)
                return ("❌ Payment couldn't be delivered, so you "
                        "were refunded in full and the annexation "
                        "was undone — the offer stays open.")
            await self.bot.aciv.update_population(
                str(user_id), {"happiness": 15})
            await self.bot.aciv.update_population(
                offerer_id, {"happiness": 15})
            self._invalidate(offerer_id, user_id)

            lines = [
                f"<@{offerer_id}> "
                + ("🕊️ **Peace Accepted!**" if war_ended
                   else "⏳ **Ceasefire Accepted!**"),
                f"{self._label(receiver_civ)} accepted terms from "
                f"{self._label(offerer_civ)}.",
            ]
            if costs:
                lines.append("Paid: " + ", ".join(
                    f"{ICONS[r]} {amt:,} {r}"
                    for r, amt in costs.items()))
            if transferred:
                lines.append("Annexed: " + ", ".join(transferred))
            if war_ended:
                lines.append(f"⚔️ **{war_name} ended** — permanent "
                             f"peace.")
                # Post-peace truce: no instant redeclaration
                # (3h for every peace).
                try:
                    from bot import bot_diplomacy as _bd
                    _until, _hours = await asyncio.to_thread(
                        _bd.record_truce, self.db, offerer_id,
                        str(user_id))
                    lines.append(
                        f"🕊️ Truce: neither side can redeclare for "
                        f"**{_hours}h**.")
                except Exception:
                    logger.exception("truce record on peace failed")
            else:
                lines.append(
                    f"⏳ Ceasefire for **{ceasefire_hours}h** — the "
                    "war pauses, then resumes unless peace is made "
                    "(`.ceasefires` to check).")
            lines.append("Both nations gain **+15 happiness**.")
            return "\n".join(lines)

    async def _peace_decision_command(self, ctx, offer_id, accept):
        verb = "acceptpeace" if accept else "rejectpeace"
        user_id = str(ctx.author.id)
        pending = [o for o in await self.bot.adb.get_peace_offers(user_id)
                   if o.get("receiver_id") == user_id
                   and not self._peace_expired(o)]
        offer = await self._resolve_pending(
            ctx, offer_id, pending, verb,
            lambda o: (f"{o.get('type', 'peace')} from "
                       f"**{o.get('offerer_name', '?')}**"),
            "Offers arrive via `.simplepeace` / `.peacedraft` / "
            "`.ceasefire`; check `.inbox`.")
        if offer is None:
            return
        text = await self._peace_decision_text(
            user_id, offer["id"], accept)
        await self._respond(ctx, content=text)

    @commands.hybrid_command(name='acceptpeace')
    @app_commands.describe(offer_id="Peace offer ID (optional)")
    @app_commands.autocomplete(offer_id=_peace_id_autocomplete)
    async def accept_peace(self, ctx, offer_id: str = None):
        await self._peace_decision_command(ctx, offer_id, True)

    @commands.hybrid_command(name='rejectpeace')
    @app_commands.describe(offer_id="Peace offer ID (optional)")
    @app_commands.autocomplete(offer_id=_peace_id_autocomplete)
    async def reject_peace(self, ctx, offer_id: str = None):
        await self._peace_decision_command(ctx, offer_id, False)

    @commands.hybrid_command(name='peaceinfo')
    @app_commands.describe(offer_id="Peace offer ID (optional)")
    @app_commands.autocomplete(offer_id=_peace_id_autocomplete)
    async def peace_info(self, ctx, offer_id: str = None):
        user_id = str(ctx.author.id)
        mine = [o for o in await self.bot.adb.get_peace_offers(user_id)
                if not self._peace_expired(o)]
        if offer_id:
            offer = next((o for o in mine
                          if str(o["id"]) == str(offer_id)), None)
            if offer is None:
                await self._respond(
                    ctx, content="❌ No pending offer with that ID "
                                 "involving you (it may have expired). "
                                 "See `.myoffers`.")
                return
        elif not mine:
            await self._respond(
                ctx, content="📭 No pending peace/ceasefire offers "
                             "involving you. At war? Offer "
                             "`.simplepeace @player`, `.peacedraft "
                             "@player` or `.ceasefire @player 24`.")
            return
        elif len(mine) > 1:
            lines = "\n".join(
                f"• `{o['id']}` — {o.get('type', 'peace')} from "
                f"**{o.get('offerer_name', '?')}** to "
                f"**{o.get('receiver_name', '?')}**" for o in mine)
            await self._respond(
                ctx, content=f"You have {len(mine)} pending offers:\n"
                             f"{lines}\nUse `.peaceinfo <id>`.")
            return
        else:
            offer = mine[0]
        offerer = await self.bot.aciv.get_civilization(
            offer.get("offerer_id"))
        receiver = await self.bot.aciv.get_civilization(
            offer.get("receiver_id"))
        offer_type = offer.get("type", "peace")
        embed = discord.Embed(
            title=f"📜 {offer_type.capitalize()} Offer",
            description=(f"{self._label(offerer)} → "
                         f"{self._label(receiver)}"),
            color=discord.Color.blue())
        embed.add_field(
            name="Terms",
            value=self._format_terms(offer.get("terms") or {}, offer_type),
            inline=False)
        exp = parse_iso_utc(self._peace_expiry_iso(offer) or "")
        if exp:
            embed.add_field(name="Expires",
                            value=f"<t:{int(exp.timestamp())}:R>",
                            inline=False)
        if offer.get("receiver_id") == user_id:
            embed.set_footer(
                text=f"Answer with `.acceptpeace {offer['id']}` / "
                     f"`.rejectpeace {offer['id']}` or the buttons "
                     "on the proposal.")
        await self._respond(ctx, embed=embed, ephemeral=True)

    @commands.hybrid_command(name='myoffers')
    async def my_offers(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        offers = [o for o in await self.bot.adb.get_peace_offers(user_id)
                  if not self._peace_expired(o)]
        if not offers:
            await self._respond(
                ctx, content="📭 No pending peace/ceasefire offers. "
                             "At war? Offer `.simplepeace @player`, "
                             "`.peacedraft @player` or "
                             "`.ceasefire @player 24`.")
            return
        embed = discord.Embed(
            title="📭 Your Peace / Ceasefire Offers",
            description="Offers expire 24h after they're sent.",
            color=discord.Color.blue())
        for offer in offers[:10]:
            sent = offer.get("offerer_id") == user_id
            other = (offer.get("receiver_name") if sent
                     else offer.get("offerer_name")) or "?"
            exp = parse_iso_utc(self._peace_expiry_iso(offer) or "")
            expiry = f"\nExpires <t:{int(exp.timestamp())}:R>" if exp else ""
            action = ("" if sent else
                      f"\n`.acceptpeace {offer['id']}` / "
                      f"`.rejectpeace {offer['id']}`")
            embed.add_field(
                name=(f"{'📤 SENT to' if sent else '📥 RECEIVED from'} "
                      f"**{other}** ({offer.get('type', 'peace')})"),
                value=(self._format_terms(offer.get("terms") or {},
                                          offer.get("type", "peace"))
                       + expiry + action)[:1024],
                inline=False)
        if len(offers) > 10:
            embed.set_footer(text=f"… and {len(offers) - 10} more.")
        await self._respond(ctx, embed=embed, ephemeral=True)

    # ============================================================
    # CEASEFIRE LIST / BREAK
    # ============================================================
    @commands.hybrid_command(name='ceasefires')
    async def list_ceasefires(self, ctx):
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        ceasefires = await self.bot.adb.get_all_ceasefires_for_user(user_id)
        if not ceasefires:
            await self._respond(
                ctx, content="📭 No active ceasefires. At war? "
                             "Propose one with `.ceasefire @player 24`.")
            return
        embed = discord.Embed(title="⏳ Active Ceasefires",
                              color=discord.Color.blue())
        for cf in ceasefires[:10]:
            other_id = cf.get("civ_b") if cf.get("civ_a") == user_id \
                else cf.get("civ_a")
            other_civ = await self.bot.aciv.get_civilization(other_id)
            exp = parse_iso_utc(cf.get("expires_at") or "")
            expiry = (f"Ends <t:{int(exp.timestamp())}:R> — then the "
                      "war resumes." if exp else "Expiry unknown.")
            embed.add_field(
                name=f"vs {self._label(other_civ)}",
                value=expiry + f"\nBreak it early: "
                               f"`.breakceasefire <@{other_id}>`",
                inline=False)
        await self._respond(ctx, embed=embed, ephemeral=True)

    @commands.hybrid_command(name='breakceasefire')
    @commands.cooldown(1, 10, commands.BucketType.user)
    @app_commands.describe(target="Civilization leader")
    async def break_ceasefire(self, ctx,
                              target: Optional[discord.Member] = None):
        if not target:
            await self._respond(
                ctx, content="💔 **Break Ceasefire**\n"
                             "Usage: `.breakceasefire <user>`\n"
                             "Example: `.breakceasefire @player` "
                             "(costs 15 happiness; the war resumes). "
                             "See yours with `.ceasefires`.")
            return
        pair = await self._pair_civs(ctx, target, "break a ceasefire with")
        if not pair:
            return
        user_id, civ, target_id, target_civ = pair
        cf = await self.bot.adb.get_active_ceasefire(user_id, target_id)
        if not cf:
            await self._respond(
                ctx, content=f"❌ No active ceasefire with "
                             f"{self._label(target_civ, target)}. "
                             "See `.ceasefires`.")
            return
        if not await self.bot.adb.delete_document("ceasefires", cf["id"]):
            await self._respond(
                ctx, content="❌ Couldn't break the ceasefire — "
                             "nothing changed, try again.")
            return
        await self.bot.aciv.update_population(user_id, {"happiness": -15})
        self._invalidate(user_id, target_id)
        embed = discord.Embed(
            title="💔 Ceasefire Broken",
            description=(f"{self._label(civ, ctx.author)} broke the "
                         f"ceasefire with "
                         f"{self._label(target_civ, target)}.\n"
                         "⚔️ The war resumes now.\n"
                         "Consequence: **-15 happiness**."),
            color=discord.Color.red())
        await ctx.send(f"<@{target_id}>", embed=embed)
        await self._dm(
            target,
            f"💔 {self._label(civ)} broke your ceasefire — the war "
            "has resumed.")

    # ============================================================
    # UTIL
    # ============================================================
    def _format_terms(self, terms: dict, offer_type: str) -> str:
        if offer_type == "ceasefire":
            return (f"⏳ Ceasefire for **{terms.get('ceasefire_hours', 0)}"
                    "** hours (war pauses, then resumes)")
        lines = []
        for resource in RESOURCES:
            amount = terms.get(resource, 0) or 0
            if amount:
                lines.append(f"{ICONS[resource]} **{amount:,}** {resource}")
        tribute_from_offerer = terms.get("tribute_from_offerer", 0) or 0
        if tribute_from_offerer:
            lines.append(
                f"🪙 **{tribute_from_offerer:,}** gold tribute "
                "paid to you by the offerer")
        annex = terms.get("annex_territories") or []
        if annex:
            lines.append(f"🏴 Annex: **{', '.join(annex)}**")
        hours = terms.get("ceasefire_hours", 0) or 0
        if hours > 0:
            lines.append(f"⏳ Ceasefire: **{hours}** hours (war continues)")
        else:
            lines.append("🕊️ **Permanent peace** (war ends)")
        return "\n".join(lines)

    # ============================================================
    # COALITION — join your ally's war as a co-belligerent.
    # Core rules/storage: bot/coalition.py. Joining is the joiner's
    # own choice (confirm-with-numbers button; the ally does not
    # approve help — smoothness first), but the enemy + both sides
    # are pinged/DM'd so it is never a stealth pile-on.
    # ============================================================
    async def _civ_name(self, user_id):
        civ = await self.bot.aciv.get_civilization(str(user_id))
        return self._label(civ) if civ else f"<@{user_id}>"

    async def _coalition_notify(self, ctx, user_ids, text):
        pings = [str(u) for u in dict.fromkeys(user_ids)
                 if str(u) != str(ctx.author.id)]
        if pings:
            try:
                await ctx.send(
                    " ".join(f"<@{u}>" for u in pings[:20]) + " " + text)
            except Exception:
                pass
            for uid in pings:
                await self._dm(uid, text)

    async def _coalition_join_text(self, ctx, user_id, entry):
        """Execute a confirmed join; returns result text."""
        from bot import coalition as coal
        war = entry["war"]
        # Stale-state recheck at click time.
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            return NO_CIV
        joinable = await asyncio.to_thread(
            coal.joinable_wars, self.db, user_id, civ)
        match = [e for e in joinable
                 if str(e["war"].get("id")) == str(war.get("id"))
                 and e["ally_id"] == entry["ally_id"]]
        if not match:
            return ("❌ That war is no longer joinable (it may have "
                    "ended, or you're already in it). Run `.coalition` "
                    "to see current options.")
        entry = match[0]
        ceasefire = await self.bot.adb.get_active_ceasefire(
            user_id, entry["enemy_id"])
        if ceasefire:
            return ("🕊️ You have an active ceasefire with the enemy "
                    "— you can't join a war against them until it "
                    "ends (`.ceasefires`).")
        result = await asyncio.to_thread(
            coal.join_coalition, self.db, user_id,
            war.get("id"), entry["ally_id"])
        if result.get("status") != "ok":
            reasons = {
                "war_over": "❌ That war just ended — nothing to join.",
                "already_in": "❌ You're already in this war.",
                "already_principal": "❌ That's your own war already.",
                "civil_war": ("🏴 That's a civil war — outsiders "
                              "can't pile in."),
                "no_border": ("🗺️ Neither you nor your ally borders "
                              "the enemy — expand toward them first."),
                "rejoin_cooldown": (
                    f"⌛ You left this coalition recently — you can "
                    f"rejoin {coal.REJOIN_COOLDOWN_HOURS}h after "
                    f"leaving."),
            }
            return reasons.get(result.get("reason"),
                               "❌ Joining failed — try again.")
        self._invalidate(user_id, entry["ally_id"], entry["enemy_id"])
        ally_name = await self._civ_name(entry["ally_id"])
        enemy_name = await self._civ_name(entry["enemy_id"])
        side_size = entry["side_size"] + 1
        buff = int(round(coal.buff_for_side_size(side_size) * 100))
        verb = "formed" if result.get("created") else "joined"
        war_name = result.get("war_name") or "the war"
        text = (f"⚔️ **Coalition {verb}!** {self._label(civ)} now "
                f"fights beside {ally_name} against {enemy_name} "
                f"in **{war_name}**. "
                f"Side: {side_size} nation(s) → **+{buff}% "
                f"coordination** on `.attack`. Attack the enemy with "
                f"`.attack <@{entry['enemy_id']}>`; your battles "
                f"feed the war score (`.wars`, `.warpreview`).")
        members = [str(m) for m in
                   result["coalition"].get("members") or []]
        await self._coalition_notify(
            ctx, [entry["ally_id"], entry["enemy_id"]] + members, text)
        return text

    async def _coalition_confirm(self, ctx, user_id, entry):
        """Confirm-with-numbers embed + Join/Cancel buttons."""
        from bot import coalition as coal
        from bot.views import AuthorOnlyView
        ally_name = await self._civ_name(entry["ally_id"])
        enemy_name = await self._civ_name(entry["enemy_id"])
        new_size = entry["side_size"] + 1
        buff = int(round(coal.buff_for_side_size(new_size) * 100))
        embed = discord.Embed(
            title="⚔️ Join Coalition?",
            description=(
                f"Fight beside {ally_name} against {enemy_name}.\n\n"
                f"• Your side becomes **{new_size} nation(s)** vs "
                f"**{entry['enemy_side_size']}**\n"
                f"• Coordination buff: **+{buff}% attack power** "
                f"for your whole side (+5% per extra nation, "
                f"max +20%)\n"
                f"• You can `.attack` the enemy side; they can "
                f"attack you back\n"
                f"• Your battles feed the war score; no friendly "
                f"fire on your side\n"
                f"• Leaving later = separate peace "
                f"(-{coal.LEAVE_HAPPINESS_COST} happiness, "
                f"{coal.REJOIN_COOLDOWN_HOURS}h rejoin cooldown)\n"
                f"• Coalition dissolves automatically when the "
                f"war ends"),
            color=discord.Color.red())
        cog = self

        class JoinView(AuthorOnlyView):
            def __init__(self):
                super().__init__(int(user_id), timeout=120)

            @discord.ui.button(label="Join the war",
                               style=discord.ButtonStyle.danger,
                               emoji="⚔️")
            async def join_button(self, interaction, button):
                self.disable_all()
                await interaction.response.defer()
                text = await cog._coalition_join_text(
                    ctx, user_id, entry)
                try:
                    await interaction.edit_original_response(
                        content=text, embed=None, view=self)
                except Exception:
                    await ctx.send(text)
                self.stop()

            @discord.ui.button(label="Cancel",
                               style=discord.ButtonStyle.secondary)
            async def cancel_button(self, interaction, button):
                self.disable_all()
                await interaction.response.edit_message(
                    content="⚔️ Coalition join cancelled — nothing "
                            "changed.", embed=None, view=self)
                self.stop()

        view = JoinView()
        view.message = await ctx.send(embed=embed, view=view)
        return view

    async def _coalition_status(self, ctx, user_id, civ):
        from bot import coalition as coal
        from bot.views import AuthorOnlyView
        mine, joinable = await asyncio.gather(
            asyncio.to_thread(coal.coalitions_for_user, self.db,
                              user_id),
            asyncio.to_thread(coal.joinable_wars, self.db, user_id,
                              civ))
        embed = discord.Embed(
            title="⚔️ Coalitions",
            description=("Join an ally's war and fight beside them: "
                         "`.coalition @ally` (or their nation/"
                         "alliance name). +5% attack coordination "
                         "per extra nation on your side, max +20%."),
            color=discord.Color.red())
        for entry_coal in mine:
            ally_name = await self._civ_name(
                entry_coal.get("side_principal_id"))
            enemy_name = await self._civ_name(
                entry_coal.get("enemy_principal_id"))
            members = [str(m) for m in entry_coal.get("members") or []]
            buff = int(round(coal.buff_for_side_size(
                len(members) + 1) * 100))
            embed.add_field(
                name="🛡️ You're in a coalition",
                value=(f"Beside {ally_name} vs {enemy_name} — "
                       f"{len(members) + 1} nation(s), "
                       f"+{buff}% coordination.\n"
                       f"Leave (separate peace): `.coalition leave`"),
                inline=False)
        joinable = joinable[:5]
        for entry in joinable:
            ally_name = await self._civ_name(entry["ally_id"])
            enemy_name = await self._civ_name(entry["enemy_id"])
            embed.add_field(
                name="🔥 Ally at war — you can join",
                value=(f"{ally_name} vs {enemy_name} "
                       f"({entry['side_size']} vs "
                       f"{entry['enemy_side_size']} nations)\n"
                       f"Join: `.coalition <@{entry['ally_id']}>` "
                       f"or the button below"),
                inline=False)
        if not mine and not joinable:
            embed.add_field(
                name="No coalition options right now",
                value=("None of your allies are in a war you can "
                       "join. Ally up with `.ally @player <name>`; "
                       "when an ally is at war, `.coalition` will "
                       "offer you their war here."),
                inline=False)
        view = None
        if joinable:
            cog = self

            class JoinListView(AuthorOnlyView):
                def __init__(self):
                    super().__init__(int(user_id), timeout=180)
                    for i, entry in enumerate(joinable):
                        btn = discord.ui.Button(
                            label=f"Join war #{i + 1}",
                            style=discord.ButtonStyle.danger,
                            emoji="⚔️")
                        btn.callback = self._make_callback(entry)
                        self.add_item(btn)

                def _make_callback(self, entry):
                    async def _callback(interaction):
                        await interaction.response.defer()
                        await cog._coalition_confirm(
                            ctx, user_id, entry)
                    return _callback

            view = JoinListView()
        if view is not None:
            view.message = await ctx.send(embed=embed, view=view)
        else:
            await self._respond(ctx, embed=embed)

    async def _coalition_leave(self, ctx, user_id, civ):
        from bot import coalition as coal
        from bot.views import AuthorOnlyView
        mine = await asyncio.to_thread(
            coal.coalitions_for_user, self.db, user_id)
        if not mine:
            await self._respond(
                ctx, content="❌ You're not in a coalition. "
                             "`.coalition` shows wars you can join.")
            return
        entry_coal = mine[-1]
        ally_name = await self._civ_name(
            entry_coal.get("side_principal_id"))
        enemy_name = await self._civ_name(
            entry_coal.get("enemy_principal_id"))
        embed = discord.Embed(
            title="🕊️ Leave Coalition?",
            description=(
                f"Separate peace: you stop fighting beside "
                f"{ally_name} against {enemy_name}.\n"
                f"Cost: **-{coal.LEAVE_HAPPINESS_COST} happiness**, "
                f"and you can't rejoin this war for "
                f"{coal.REJOIN_COOLDOWN_HOURS}h. The war itself "
                f"continues without you."),
            color=discord.Color.orange())
        cog = self

        class LeaveView(AuthorOnlyView):
            def __init__(self):
                super().__init__(int(user_id), timeout=120)

            @discord.ui.button(label="Leave (separate peace)",
                               style=discord.ButtonStyle.danger,
                               emoji="🕊️")
            async def leave_button(self, interaction, button):
                self.disable_all()
                await interaction.response.defer()
                result = await asyncio.to_thread(
                    coal.leave_coalition, cog.db, user_id,
                    entry_coal["id"])
                if result.get("status") != "ok":
                    text = ("❌ You're no longer in that coalition "
                            "— nothing changed.")
                else:
                    await cog.bot.aciv.update_population(
                        user_id,
                        {"happiness": -coal.LEAVE_HAPPINESS_COST})
                    cog._invalidate(user_id)
                    text = (f"🕊️ **Separate peace.** "
                            f"{cog._label(civ)} left the coalition "
                            f"beside {ally_name} vs {enemy_name} "
                            f"(-{coal.LEAVE_HAPPINESS_COST} "
                            f"happiness).")
                    remaining = [str(m) for m in
                                 result["coalition"].get("members")
                                 or []]
                    await cog._coalition_notify(
                        ctx,
                        [entry_coal.get("side_principal_id"),
                         entry_coal.get("enemy_principal_id")]
                        + remaining, text)
                try:
                    await interaction.edit_original_response(
                        content=text, embed=None, view=self)
                except Exception:
                    await ctx.send(text)
                self.stop()

            @discord.ui.button(label="Stay",
                               style=discord.ButtonStyle.secondary)
            async def stay_button(self, interaction, button):
                self.disable_all()
                await interaction.response.edit_message(
                    content="⚔️ Staying in the coalition.",
                    embed=None, view=self)
                self.stop()

        view = LeaveView()
        view.message = await ctx.send(embed=embed, view=view)

    # ---- call allies to war -------------------------------------
    def _caller_war_entries(self, user_id):
        """Wars the caller fights in: [{war, principal, enemy,
        side_ids, enemy_side_ids}] (sync; call via to_thread)."""
        from bot import coalition as coal
        coalitions = coal.active_coalitions(self.db)
        out = []
        for war in coal._ongoing_wars(self.db):
            if war.get("war_type") == "civil":
                continue
            principal = coal.side_principal(war, coalitions, user_id)
            if not principal:
                continue
            enemy = (str(war.get("defender_id"))
                     if principal == str(war.get("attacker_id"))
                     else str(war.get("attacker_id")))
            sides = coal.war_sides(war, coalitions)
            out.append({"war": war, "principal": principal,
                        "enemy": enemy,
                        "side_ids": sides.get(principal, [principal]),
                        "enemy_side_ids": sides.get(enemy, [enemy])})
        return out

    async def _call_chance(self, user_id, civ, ally_id, ally_civ,
                           entry):
        from bot import ally_calls as _ac
        war = dict(entry["war"])
        war["_caller_principal"] = entry["principal"]
        side_civs = [await self.bot.aciv.get_civilization(uid)
                     for uid in entry["side_ids"]]
        enemy_civs = [await self.bot.aciv.get_civilization(uid)
                      for uid in entry["enemy_side_ids"]]
        enemy_civ = enemy_civs[0] if enemy_civs else None
        return await asyncio.to_thread(
            _ac.call_accept_chance, self.db, user_id, civ, ally_id,
            ally_civ, war, entry["enemy"], enemy_civ,
            [c for c in side_civs if c],
            [c for c in enemy_civs if c])

    async def _call_ally_text(self, ctx, user_id, civ, ally_id, entry):
        """Roll a bot ally / propose to a player ally. Returns text."""
        from bot import ally_calls as _ac
        from bot import bot_countries as _bc
        from bot import coalition as coal
        ally_civ = await self.bot.aciv.get_civilization(ally_id)
        if not ally_civ:
            return "❌ That ally no longer has a civilization."
        war = entry["war"]
        if ally_id in entry["side_ids"] + entry["enemy_side_ids"]:
            return (f"❌ {self._label(ally_civ)} is already in "
                    f"this war.")
        ceasefire = await self.bot.adb.get_active_ceasefire(
            ally_id, entry["enemy"])
        if ceasefire:
            return (f"🕊️ {self._label(ally_civ)} has a ceasefire "
                    f"with the enemy — they can't join.")
        if not _bc.is_bot(ally_civ):
            return await self._call_player_proposal(
                ctx, user_id, civ, ally_id, ally_civ, entry)
        fresh_civ = await asyncio.to_thread(
            self.db.get_civilization, user_id) or civ
        left = _ac.call_cooldown_left(fresh_civ, ally_id, war)
        if left:
            return (f"⌛ {self._label(ally_civ)} already declined "
                    f"this call — ask again in "
                    f"**{left.total_seconds() / 3600:.1f}h** or "
                    f"when the war score shifts.")
        chance, factors = await self._call_chance(
            user_id, civ, ally_id, ally_civ, entry)
        accept = random.random() < chance
        enemy_name = await self._civ_name(entry["enemy"])
        if not accept:
            await asyncio.to_thread(
                _ac.set_call_cooldown, self.db, user_id, ally_id, war)
            worst = min(factors[1:], key=lambda f: f[1],
                        default=("not convinced", 0))
            return (f"🤖 {self._label(ally_civ)} **declined** the "
                    f"call to war vs {enemy_name} "
                    f"(**{chance:.0%}** chance).\n"
                    f"{_ac.format_factors(factors)}\n"
                    f"Main reason: {worst[0]}. Re-ask in "
                    f"{_ac.CALL_REJECT_COOLDOWN_HOURS}h or after "
                    f"the score shifts.")
        result = await asyncio.to_thread(
            coal.join_coalition, self.db, ally_id, war.get("id"),
            entry["principal"])
        if result.get("status") != "ok":
            return (f"❌ {self._label(ally_civ)} agreed "
                    f"(**{chance:.0%}**) but couldn't join "
                    f"({result.get('reason')}) — no border/naval "
                    f"reach to the front.")
        await asyncio.to_thread(
            _ac.bump_relation, self.db, user_id, ally_id, 3)
        self._invalidate(user_id, ally_id, entry["enemy"])
        war_name = result.get("war_name") or war.get("war_name") \
            or "the war"
        text = (f"⚔️ **Call answered!** {self._label(ally_civ)} "
                f"joins {self._label(civ)} against {enemy_name} "
                f"in **{war_name}** (**{chance:.0%}** chance).\n"
                f"{_ac.format_factors(factors)}\n"
                f"They'll attack enemy provinces on their ticks "
                f"(border/navy rules apply).")
        await self._coalition_notify(
            ctx, [entry["enemy"]] + entry["side_ids"], text)
        return text

    async def _call_player_proposal(self, ctx, user_id, civ, ally_id,
                                    ally_civ, entry):
        war = entry["war"]
        pending = await asyncio.to_thread(
            self._scan_pending, "coalition_calls")
        for p in pending:
            if str(p.get("caller_id")) == user_id and \
                    str(p.get("target_id")) == ally_id and \
                    str(p.get("war_id")) == str(war.get("id")):
                return ("⏳ Already called — waiting on their "
                        "answer (`.acceptcall` / `.rejectcall`, "
                        "expires in 24h).")
        call_id = str(random.randint(100000, 999999))
        doc = {"caller_id": user_id, "target_id": ally_id,
               "war_id": str(war.get("id")),
               "principal_id": entry["principal"],
               "enemy_id": entry["enemy"],
               "expires": iso_utc(utcnow() + timedelta(hours=24)),
               "created_at": iso_utc()}
        await asyncio.to_thread(
            lambda: self.db.client.collection(
                "coalition_calls").document(call_id).set(doc))
        enemy_name = await self._civ_name(entry["enemy"])
        embed = discord.Embed(
            title="📯 Call to War!",
            description=(f"{self._label(civ, ctx.author)} calls "
                         f"{self._label(ally_civ)} into the war "
                         f"against {enemy_name} "
                         f"(**{war.get('war_name') or 'the war'}**)."),
            color=discord.Color.red())
        embed.add_field(
            name="Answer",
            value="Buttons below, or `.acceptcall` / "
                  "`.rejectcall` (expires in 24h). Joining = "
                  "co-belligerent: you can attack the enemy, "
                  "they can attack you, +5% coordination per "
                  "extra nation (max +20%).",
            inline=False)
        view = self._proposal_view(
            ally_id,
            lambda accept: self._call_decision_text(
                ally_id, call_id, accept))
        target = _FakeMember(ally_id)
        view.message = await ctx.send(
            f"<@{ally_id}> — call to war!", embed=embed, view=view)
        await self._dm(
            ally_id,
            f"📯 {self._label(civ)} calls you into the war "
            f"against {enemy_name}. Answer with the buttons in "
            f"the channel or `.acceptcall` (24h).")
        return (f"📯 Call sent to {self._label(ally_civ)} — "
                f"they decide (buttons / `.acceptcall`).")

    async def _call_decision_text(self, user_id, call_id, accept):
        from bot import ally_calls as _ac
        from bot import coalition as coal
        async with self._lock(f"call:{call_id}"):
            def _get():
                doc = self.db.client.collection(
                    "coalition_calls").document(str(call_id)).get()
                return (doc.to_dict() or {}) if doc.exists else None
            call = await asyncio.to_thread(_get)
            if not call:
                return "❌ That call is gone (expired/answered)."
            if str(user_id) != str(call.get("target_id")):
                return "❌ This call isn't addressed to you."
            await asyncio.to_thread(
                lambda: self.db.client.collection(
                    "coalition_calls").document(
                    str(call_id)).delete())
            caller_name = await self._civ_name(call["caller_id"])
            if not accept:
                return (f"🕊️ **Call declined.** "
                        f"{await self._civ_name(user_id)} won't "
                        f"join {caller_name}'s war.")
            result = await asyncio.to_thread(
                coal.join_coalition, self.db, str(user_id),
                call["war_id"], call["principal_id"])
            if result.get("status") != "ok":
                return (f"❌ Couldn't join "
                        f"({result.get('reason')}) — the war may "
                        f"have ended or there's no border/naval "
                        f"reach.")
            await asyncio.to_thread(
                _ac.bump_relation, self.db, call["caller_id"],
                str(user_id), 3)
            self._invalidate(str(user_id), call["caller_id"],
                             call["enemy_id"])
            return (f"⚔️ **Call answered!** "
                    f"{await self._civ_name(user_id)} joins "
                    f"{caller_name} against "
                    f"{await self._civ_name(call['enemy_id'])} in "
                    f"**{result.get('war_name') or 'the war'}**.")

    async def _coalition_call(self, ctx, user_id, civ, arg):
        """`.coalition call` list / `.coalition call <ally>`."""
        from bot import bot_countries as _bc
        from bot import coalition as coal
        from bot.views import AuthorOnlyView
        entries = await asyncio.to_thread(
            self._caller_war_entries, user_id)
        if not entries:
            await self._respond(
                ctx, content="❌ You're not in a war — nothing to "
                             "call allies into. `.declare` first, "
                             "or `.coalition` to join an ally's war.")
            return
        ally_ids = await asyncio.to_thread(
            coal.ally_ids, self.db, user_id, civ)
        if not ally_ids:
            await self._respond(
                ctx, content="❌ You have no allies to call. "
                             "`.ally <nation> <pact name>` first "
                             "(bots roll accept/reject).")
            return
        entry = entries[0]
        enemy_name = await self._civ_name(entry["enemy"])
        if arg:
            target_id, _c = await asyncio.to_thread(
                _bc.resolve_target, self.db, arg)
            if not target_id:
                hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, arg)
                await self._respond(
                    ctx, content="❌ No civilization by that name."
                                 + hint)
                return
            if target_id not in ally_ids:
                await self._respond(
                    ctx, content="❌ They're not your ally — "
                                 "`.allies` lists who you can call.")
                return
            text = await self._call_ally_text(
                ctx, user_id, civ, target_id, entry)
            await self._respond(ctx, content=text)
            return
        embed = discord.Embed(
            title="📯 Call Allies to War",
            description=(f"Your war vs {enemy_name}"
                         + (f" (+{len(entries) - 1} more war(s); "
                            f"calling into this one)"
                            if len(entries) > 1 else "")
                         + ". Bot allies roll their odds; player "
                           "allies get a proposal."),
            color=discord.Color.red())
        callable_allies = []
        for ally_id in sorted(ally_ids):
            ally_civ = await self.bot.aciv.get_civilization(ally_id)
            if not ally_civ:
                continue
            if ally_id in entry["side_ids"] + entry["enemy_side_ids"]:
                embed.add_field(
                    name=self._label(ally_civ),
                    value="Already in this war.", inline=False)
                continue
            if _bc.is_bot(ally_civ):
                chance, factors = await self._call_chance(
                    user_id, civ, ally_id, ally_civ, entry)
                embed.add_field(
                    name=f"{self._label(ally_civ)} — {chance:.0%}",
                    value=_ac_factors(factors), inline=False)
            else:
                embed.add_field(
                    name=self._label(ally_civ),
                    value="Player ally — gets a proposal to "
                          "accept/decline.", inline=False)
            callable_allies.append(ally_id)
        view = None
        if callable_allies:
            cog = self

            class CallView(AuthorOnlyView):
                def __init__(self):
                    super().__init__(int(user_id), timeout=180)
                    for ally_id in callable_allies[:5]:
                        btn = discord.ui.Button(
                            label=f"Call {ally_id}"[:80],
                            style=discord.ButtonStyle.danger,
                            emoji="📯")
                        btn.callback = self._make(ally_id)
                        self.add_item(btn)

                def _make(self, ally_id):
                    async def _cb(interaction):
                        await interaction.response.defer()
                        fresh = await cog.bot.aciv.get_civilization(
                            user_id)
                        text = await cog._call_ally_text(
                            ctx, user_id, fresh or civ, ally_id,
                            entry)
                        await ctx.send(text)
                    return _cb

            # Button labels need names; rebuild with labels.
            view = CallView()
            for btn, ally_id in zip(view.children,
                                    callable_allies[:5]):
                aciv = await self.bot.aciv.get_civilization(ally_id)
                btn.label = f"Call {(aciv or {}).get('name', ally_id)}"[:80]
        if view is not None:
            view.message = await ctx.send(embed=embed, view=view)
        else:
            await self._respond(ctx, embed=embed)

    @commands.hybrid_command(name='coalition')
    @commands.cooldown(1, 5, commands.BucketType.user)
    @app_commands.describe(
        target="Ally to join (@player, nation or alliance name), "
               "'leave', or empty for status/options")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def form_coalition(self, ctx, *, target: str = None):
        from bot import coalition as coal
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await self._respond(ctx, content=NO_CIV)
            return
        if target is not None and not isinstance(target, str):
            # Slash/smoke may hand us a Member object directly.
            target = f"<@{target.id}>"
        arg = (target or "").strip()
        if not arg:
            await self._coalition_status(ctx, user_id, civ)
            return
        if arg.lower() in ("leave", "quit", "exit"):
            await self._coalition_leave(ctx, user_id, civ)
            return
        if arg.lower() == "call" or arg.lower().startswith("call "):
            await self._coalition_call(
                ctx, user_id, civ, arg[4:].strip() or None)
            return

        # Resolve the ally: mention, nation name, or alliance name.
        import re as _re
        mention = _re.search(r"<@!?(\d+)>", arg)
        ally_id = mention.group(1) if mention else None
        if ally_id is None and arg.isdigit():
            ally_id = arg
        if ally_id is None:
            civs = await self.bot.adb.get_all_civilizations()
            exact = [c for c in civs
                     if str(c.get("name", "")).lower() == arg.lower()]
            partial = [c for c in civs
                       if arg.lower() in str(c.get("name", "")).lower()]
            found = exact or (partial if len(partial) == 1 else [])
            if len(found) == 1:
                ally_id = str(found[0].get("user_id"))
            elif len(partial) > 1:
                names = ", ".join(
                    f"**{c.get('name')}**" for c in partial[:5])
                await self._respond(
                    ctx, content=f"❌ Several nations match "
                                 f"**{arg}**: {names}. Use the exact "
                                 f"name or `.coalition @player`.")
                return
        if ally_id is None:
            # Back-compat: old `.coalition <alliance name>`. If it's
            # YOUR alliance, join a member's war; otherwise explain
            # the new meaning instead of the old RNG declaration.
            alliance = await self.bot.adb.get_alliance_by_name(arg)
            if alliance is None:
                def _scan():
                    for doc in self.db.client.collection(
                            "alliances").stream():
                        data = doc.to_dict() or {}
                        if str(data.get("name", "")).lower() == \
                                arg.lower():
                            data["id"] = doc.id
                            return data
                    return None
                alliance = await asyncio.to_thread(_scan)
            if alliance:
                members = [str(m) for m in
                           alliance.get("members") or []]
                if user_id in members:
                    joinable = await asyncio.to_thread(
                        coal.joinable_wars, self.db, user_id, civ)
                    mine = [e for e in joinable
                            if e["ally_id"] in members]
                    if len(mine) == 1:
                        await self._coalition_confirm(
                            ctx, user_id, mine[0])
                        return
                    await self._coalition_status(ctx, user_id, civ)
                    return
                await self._respond(
                    ctx, content=(
                        f"⚔️ Coalitions now join an **ally's war** "
                        f"— they no longer declare against an "
                        f"alliance by RNG. **{alliance.get('name')}** "
                        f"isn't your alliance, so there's no ally "
                        f"war to join there. Ally with one of their "
                        f"enemies (`.ally @player <name>`) and join "
                        f"that war, or `.declare` on a member "
                        f"yourself."))
                return
            await self._respond(
                ctx, content=f"❌ No nation or alliance called "
                             f"**{arg}**. Usage: `.coalition @ally`, "
                             f"`.coalition <nation name>`, "
                             f"`.coalition leave`, or `.coalition` "
                             f"alone for options.")
            return

        if ally_id == user_id:
            await self._respond(
                ctx, content="❌ You can't join your own war as a "
                             "coalition — you're already fighting it. "
                             "`.coalition` shows ally wars you can "
                             "join.")
            return
        ally_civ = await self.bot.aciv.get_civilization(ally_id)
        if not ally_civ:
            await self._respond(
                ctx, content="❌ They don't have a civilization yet "
                             "— they need `.start <name>` first.")
            return
        allies = await asyncio.to_thread(
            coal.ally_ids, self.db, user_id, civ)
        if ally_id not in allies:
            await self._respond(
                ctx, content=f"❌ {self._label(ally_civ)} isn't your "
                             f"ally — coalitions join an ally's war. "
                             f"Ally first with `.ally @player "
                             f"<name>`, or check `.coalition` for "
                             f"wars you can join.")
            return
        joinable = await asyncio.to_thread(
            coal.joinable_wars, self.db, user_id, civ)
        mine = [e for e in joinable if e["ally_id"] == ally_id]
        if not mine:
            # Distinguish the common reasons for a useful message.
            ally_wars = await asyncio.to_thread(
                lambda: [w for w in coal._ongoing_wars(self.db)
                         if ally_id in (str(w.get("attacker_id")),
                                        str(w.get("defender_id")))])
            if not ally_wars:
                text = (f"❌ {self._label(ally_civ)} isn't in a war "
                        f"right now — there's nothing to join. "
                        f"When they're at war, `.coalition "
                        f"<@{ally_id}>` joins their side.")
            else:
                text = (f"❌ You can't join "
                        f"{self._label(ally_civ)}'s war — you're "
                        f"already in it, or the enemy is also your "
                        f"ally. `.coalition` shows your options.")
            await self._respond(ctx, content=text)
            return
        if len(mine) > 1:
            lines = []
            for i, entry in enumerate(mine, 1):
                enemy_name = await self._civ_name(entry["enemy_id"])
                lines.append(f"{i}. vs {enemy_name} "
                             f"({entry['side_size']} vs "
                             f"{entry['enemy_side_size']} nations)")
            await self._respond(
                ctx, content=f"⚔️ {self._label(ally_civ)} is in "
                             f"{len(mine)} wars you can join:\n"
                             + "\n".join(lines)
                             + "\nUse `.coalition` and pick from the "
                               "buttons there.")
            return
        entry = mine[0]
        ceasefire = await self.bot.adb.get_active_ceasefire(
            user_id, entry["enemy_id"])
        if ceasefire:
            enemy_name = await self._civ_name(entry["enemy_id"])
            await self._respond(
                ctx, content=f"🕊️ You have an active ceasefire "
                             f"with {enemy_name} — you can't join "
                             f"a war against them until it ends "
                             f"(`.ceasefires`).")
            return
        await self._coalition_confirm(ctx, user_id, entry)

    @commands.hybrid_command(name='acceptcall')
    async def accept_call(self, ctx):
        pending = [p for p in await asyncio.to_thread(
            self._scan_pending, "coalition_calls")
            if str(p.get("target_id")) == str(ctx.author.id)]
        if not pending:
            await self._respond(
                ctx, content="❌ No call to war waiting for you.")
            return
        text = await self._call_decision_text(
            str(ctx.author.id), pending[-1]["id"], True)
        await self._respond(ctx, content=text)

    @commands.hybrid_command(name='rejectcall')
    async def reject_call(self, ctx):
        pending = [p for p in await asyncio.to_thread(
            self._scan_pending, "coalition_calls")
            if str(p.get("target_id")) == str(ctx.author.id)]
        if not pending:
            await self._respond(
                ctx, content="❌ No call to war waiting for you.")
            return
        text = await self._call_decision_text(
            str(ctx.author.id), pending[-1]["id"], False)
        await self._respond(ctx, content=text)

async def setup(bot):
    await bot.add_cog(DiplomacyCommands(bot))
