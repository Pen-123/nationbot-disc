"""Wonders cog: .wonders list + Select/Build (hybrid command).

Builds are instant for a big multi-resource cost (see bot/wonders.py
for the balance audit and why there is no build timer). Payment and
the ownership grant happen in ONE Firestore transaction with an
already-owned guard — the same pattern as the store — so double
clicks / racing .wonders <id> invocations cannot charge twice.
Union members keep the shared-state spend path, like the store.
"""
import asyncio
import logging
from typing import Literal, Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot.utils import create_embed, format_number, iso_utc, utcnow
from bot.views import AuthorOnlyView
from bot.wonders import (
    BY_ID,
    RACE_COLLECTION,
    RACE_DOC,
    RESOURCE_ICONS,
    WONDERS,
    afford_progress,
    buff_text,
    cost_text,
    first_builder_refund,
    owned_ids,
    race_firsts,
    race_line,
    suggest_wonder,
    wonder_buffs,
)

logger = logging.getLogger(__name__)


def _progress_bar(pct, width=10):
    filled = int(width * pct / 100)
    return "█" * filled + "░" * (width - filled)


class WondersCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager

    # ---------- display ----------
    def _wonders_embed(self, civ, race_doc=None,
                       viewer_id=None):
        owned = set(owned_ids(civ))
        embed = create_embed(
            f"🏛️ Wonders — {civ.get('name', 'Unknown')}",
            f"**{len(owned)}/{len(WONDERS)} built.** Wonders are unique, "
            "permanent, and built instantly once you can pay. "
            "Pick one below and hit Build, or use `.wonders <id>`. "
            "🏁 First builder worldwide of each wonder gets 20% "
            "of its gold cost back and the permanent credit.",
            discord.Color.gold())
        summary = buff_text(wonder_buffs(civ))
        if summary:
            embed.add_field(name="✨ Active wonder buffs", value=summary,
                            inline=False)
        for wonder in WONDERS:
            if wonder["id"] in owned:
                embed.add_field(
                    name=f"✅ {wonder['emoji']} {wonder['name']} — built",
                    value=(wonder["description"] + "\n"
                           + race_line(wonder, race_doc, viewer_id)),
                    inline=False)
                continue
            progress = afford_progress(civ, wonder)
            if progress["affordable"]:
                status = "💰 **You can afford this now!**"
            else:
                missing = ", ".join(
                    f"{format_number(amt)} more {r}"
                    for r, amt in progress["missing"].items())
                status = (f"`{_progress_bar(progress['pct'])}` "
                          f"{progress['pct']}% — need {missing}")
            embed.add_field(
                name=f"{wonder['emoji']} {wonder['name']} (`{wonder['id']}`)",
                value=(f"{wonder['description']}\n"
                       f"Cost: {cost_text(wonder)}\n{status}\n"
                       f"{race_line(wonder, race_doc, viewer_id)}"),
                inline=False)
        embed.set_footer(text="Buffs are permanent · owned wonders "
                              "show on .status")
        return embed

    # ---------- purchase (shared by command + Build button) ----------
    async def build_wonder(self, user_id, wonder_id):
        """Returns (ok, embed_or_error_text). Idempotent: building an
        owned wonder or one you cannot afford changes nothing."""
        wonder = BY_ID.get(wonder_id) or suggest_wonder(wonder_id)
        if wonder is None:
            ids = ", ".join(f"`{w['id']}`" for w in WONDERS)
            return False, (f"❌ Wonder '{wonder_id}' not found! "
                           f"Next: `.wonders <id>` with one of "
                           f"{ids} — or plain `.wonders` to "
                           "browse with buttons.")
        locks = getattr(self.bot, "user_locks", None)
        if locks is not None:
            async with locks.lock(user_id):
                return await self._build_locked(user_id, wonder)
        return await self._build_locked(user_id, wonder)

    async def _build_locked(self, user_id, wonder):
        # Own doc (not the union-merged view): ownership is per player.
        civ = await self.bot.adb.get_civilization(user_id)
        if not civ:
            return False, ("❌ You need to start a civilization first! "
                           "Use `.start <name>`")
        if wonder["id"] in owned_ids(civ):
            return False, (f"✅ You already own the {wonder['emoji']} "
                           f"**{wonder['name']}**!")
        members = ((civ.get("union") or {}).get("members")) or []
        before = dict((civ.get("resources") or {}))
        if len(members) >= 2:
            # Union shared bookkeeping goes through civ_manager hooks;
            # a single-doc transaction would corrupt shared totals
            # (same trade-off as the store purchase path).
            merged = await self.bot.aciv.get_civilization(user_id)
            before = dict(((merged or {}).get("resources") or {}))
            if wonder["id"] in owned_ids(merged):
                return False, (f"✅ Your union already owns the "
                               f"{wonder['emoji']} **{wonder['name']}**!")
            if not await self.bot.aciv.spend_resources(
                    user_id, wonder["cost"]):
                return False, self._cannot_afford(
                    wonder, (merged or {}).get("resources"))
            await self.bot.adb.update_civilization(
                user_id, {"wonders": owned_ids(civ) + [wonder["id"]]})
        else:
            def _guard(doc):
                return wonder["id"] not in owned_ids(doc)

            def _extra(doc):
                return {"wonders": owned_ids(doc) + [wonder["id"]]}

            ok, reason = await self.bot.adb.spend_resources_transactional(
                user_id, wonder["cost"], extra_updates=_extra, guard=_guard)
            if not ok:
                if reason == "guard":
                    return False, (f"✅ You already own the "
                                   f"{wonder['emoji']} **{wonder['name']}**!")
                if reason == "no_civilization":
                    return False, ("❌ You need to start a civilization "
                                   "first! Use `.start <name>`")
                return False, self._cannot_afford(
                    wonder, (civ or {}).get("resources"))
        race = await self._claim_first(
            user_id, civ.get("name") or "Unknown", wonder,
            members if len(members) >= 2 else [user_id])
        self.civ_manager._invalidate_civ(user_id)
        self.db.invalidate_bulk_cache("civilizations")
        await self.bot.adb.log_event(
            user_id, "wonder_built", "Wonder Built",
            f"Built the {wonder['name']}")
        embed = create_embed(
            f"🏛️ {wonder['emoji']} {wonder['name']} built!",
            wonder["description"], discord.Color.gold())
        embed.add_field(
            name="Cost paid",
            value="\n".join(
                f"{RESOURCE_ICONS.get(r, '📦')} {format_number(amt)} "
                f"{r.capitalize()}: {before.get(r, 0):,} → "
                f"{before.get(r, 0) - amt:,}"
                for r, amt in wonder["cost"].items()),
            inline=True)
        embed.add_field(name="Buff", value=buff_text(wonder["buff"]),
                        inline=True)
        if race and race.get("claimed"):
            embed.add_field(
                name="🏁 First builder worldwide!",
                value=(f"Your nation built the "
                       f"{wonder['name']} before anyone else — "
                       f"**{race['refund']:,} gold** refunded "
                       "and the credit in `.wonders` is yours "
                       "forever (this season)."),
                inline=False)
        if len(owned_ids(civ)) + 1 >= len(WONDERS):
            embed.add_field(
                name="👑 Wonder victory path complete",
                value=(f"All **{len(WONDERS)}/{len(WONDERS)}** "
                       "wonders built — show it off with "
                       "`.card`."),
                inline=False)
        return True, embed

    async def _claim_first(self, user_id, civ_name, wonder,
                           member_ids):
        """Atomically claim the worldwide first-builder credit +
        gold refund. Returns {claimed, refund} or {claimed:
        False}; never raises into the build path (the wonder is
        already paid for and owned either way)."""
        refund = first_builder_refund(wonder)
        members = list(dict.fromkeys(str(m) for m in member_ids))
        specs = [(RACE_COLLECTION, RACE_DOC)] + [
            ("civilizations", m) for m in members]

        def _mutate(docs):
            race_doc = docs.get((RACE_COLLECTION, RACE_DOC)) or {}
            firsts = race_firsts(race_doc)
            if wonder["id"] in firsts:
                return ({"claimed": False}, [])
            if docs.get(("civilizations", str(user_id))) is None:
                return ({"claimed": False}, [])
            firsts[wonder["id"]] = {
                "user_id": str(user_id), "name": civ_name,
                "at": iso_utc(utcnow())}
            writes = [("set", RACE_COLLECTION, RACE_DOC,
                       {"first": firsts})]
            for member in members:
                doc = docs.get(("civilizations", member))
                if doc is None:
                    continue
                resources = dict(doc.get("resources") or {})
                resources["gold"] = \
                    int(resources.get("gold") or 0) + refund
                writes.append(("update", "civilizations", member,
                               {"resources": resources}))
            return ({"claimed": True, "refund": refund}, writes)

        try:
            ok, result = await asyncio.to_thread(
                self.db.transact_documents, specs, _mutate)
        except Exception:
            logger.exception("wonder race claim failed")
            return {"claimed": False}
        return result if ok and isinstance(result, dict) \
            else {"claimed": False}

    def _race_doc(self):
        try:
            snap = self.db.client.collection(
                RACE_COLLECTION).document(RACE_DOC).get()
            return snap.to_dict() or {} if snap.exists else {}
        except Exception:
            return {}

    @staticmethod
    def _cannot_afford(wonder, resources=None):
        missing = ""
        if resources is not None:
            parts = [f"{amt - resources.get(r, 0):,} more {r} "
                     f"(have {resources.get(r, 0):,}, need {amt:,})"
                     for r, amt in wonder["cost"].items()
                     if resources.get(r, 0) < amt]
            if parts:
                missing = " — need " + ", ".join(parts)
        return (f"❌ Cannot afford the {wonder['emoji']} "
                f"**{wonder['name']}**! Requires: {cost_text(wonder)}"
                f"{missing}. Nothing was charged.")

    # ---------- command ----------
    @commands.hybrid_command(name="wonders")
    @app_commands.describe(
        wonder="Wonder to build now (omit to browse the list)")
    @app_commands.choices(wonder=[
        app_commands.Choice(name=w["name"], value=w["id"]) for w in WONDERS
    ])
    async def wonders(
        self, ctx,
        wonder: Optional[Literal[
            "hanging_gardens", "great_pyramid", "colossus", "lighthouse",
            "great_library", "statue_of_zeus", "mausoleum", "orbital_spire",
        ]] = None,
    ):
        user_id = str(ctx.author.id)
        # One fetch serves existence + display. Display uses the
        # merged view so union members see shared resources/progress;
        # ownership in the embed is the merged civ's (first member's
        # list — see coordinator notes). This used to read the civ
        # doc twice (adb for existence, aciv for display).
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! "
                           "Use `.start <name>`")
            return
        if wonder:
            ok, result = await self.build_wonder(user_id, wonder)
            if ok:
                await ctx.send(embed=result)
            else:
                await ctx.send(result)
            return
        display_civ = civ
        view = None
        if len(owned_ids(display_civ)) < len(WONDERS):
            view = WondersView(self, ctx.author.id, display_civ)
        race_doc = await asyncio.to_thread(self._race_doc)
        msg = await ctx.send(
            embed=self._wonders_embed(display_civ, race_doc,
                                      user_id),
            view=view)
        if view is not None:
            view.message = msg


class WondersView(AuthorOnlyView):
    """Wonder select + Build button for .wonders (no argument)."""

    def __init__(self, cog, author_id, civ):
        super().__init__(author_id, timeout=180)
        self.cog = cog
        self.selected = None
        self.decided = False
        owned = set(owned_ids(civ))
        options = []
        for wonder in WONDERS:
            if wonder["id"] in owned:
                continue
            progress = afford_progress(civ, wonder)
            options.append(discord.SelectOption(
                label=wonder["name"], value=wonder["id"],
                emoji=wonder["emoji"],
                description=(
                    f"{progress['pct']}% affordable · "
                    f"{cost_text(wonder)} — "
                    f"{buff_text(wonder['buff'])}")[:100]))
        self.wonder_select.options = options
        self.build_button.disabled = True

    @discord.ui.select(placeholder="Choose a wonder to build…",
                       min_values=1, max_values=1)
    async def wonder_select(self, interaction: discord.Interaction,
                            select: discord.ui.Select):
        self.selected = select.values[0]
        self.build_button.disabled = False
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Build", style=discord.ButtonStyle.success,
                       emoji="🏛️")
    async def build_button(self, interaction: discord.Interaction,
                           button: discord.ui.Button):
        if not self.selected:
            await interaction.response.send_message(
                "Pick a wonder first.", ephemeral=True)
            return
        if self.decided:
            await interaction.response.send_message(
                "Already decided — run `.wonders` again.",
                ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        ok, result = await self.cog.build_wonder(
            str(interaction.user.id), self.selected)
        self.disable_all()
        if ok:
            await interaction.edit_original_response(
                content=None, embed=result, view=self)
        else:
            await interaction.edit_original_response(
                content=result, embed=None, view=self)
        self.stop()


async def setup(bot):
    await bot.add_cog(WondersCog(bot))
