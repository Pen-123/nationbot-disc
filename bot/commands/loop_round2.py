"""Roadmap loop round 2 cog: .fleet / .squadron / .spectate.

Dot commands (primary; keeps slash groups under the cap) with
buttons. Logic: bot/task_forces.py + bot/spectator.py. A 60s
loop settles movement/upkeep, runs mission effects + bot orders,
and posts spectator updates (final result + warpreview on end).
"""
import asyncio
import logging

import discord
from discord.ext import commands, tasks

from bot import spectator, task_forces
from bot.utils import create_embed
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

REASONS = {
    "no_civilization": "❌ Start a civilization first: `.start <name>`",
    "empty_pool": "❌ Nothing to deploy — build ships/planes first "
                  "(`.buildship` / `.buildplane`), or build a ⚓ port "
                  "for an expedition fleet.",
    "max_units": "❌ Max 3 units of that kind — recall one first.",
    "no_unit": "❌ No such unit — check `.fleet` / `.squadron`.",
    "bad_zone": "❌ Unknown sea zone — try `.fleet zones`.",
    "unreachable": "❌ No route to that zone.",
    "out_of_range": "❌ Squadrons can't base that far from home "
                    "(max 3 hops).",
    "already_there": "ℹ️ Already in that zone.",
    "bad_mission": "❌ Missions: patrol, blockade, bombard, "
                   "intercept, idle.",
    "wrong_kind": "❌ That unit can't run that mission "
                  "(blockade = fleets only).",
    "underway": "❌ Unit is underway — wait for landfall.",
    "no_target": "❌ Name a target nation.",
    "self": "❌ Can't target yourself.",
    "not_at_war": "❌ Blockade/bombard need a declared war "
                  "(`.justify` then `.declare`).",
    "not_on_coast": "❌ Unit isn't off their coast — sail to a "
                    "zone touching their land first.",
    "already_following": "ℹ️ Already following that war here.",
    "max_follows": "❌ Following 5 wars already — `.spectate "
                   "unfollow` one first.",
    "failed": "❌ Something went wrong — try again.",
}


def _err(result):
    return REASONS.get(result.get("reason"),
                       f"❌ {result.get('reason', 'failed')}")


class _ChannelCtx:
    """ctx-shaped adapter so WarDepthCog._send_warpreview can post
    to a spectator channel with no invoking user."""

    def __init__(self, channel, author_id):
        self.channel = channel
        self.interaction = None

        class _Author:
            id = author_id
        self.author = _Author()

    async def send(self, *args, **kwargs):
        return await self.channel.send(*args, **kwargs)


class LoopRound2Cog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    async def cog_load(self):
        self._campaign_loop.start()

    async def cog_unload(self):
        self._campaign_loop.cancel()

    # ---------------------------------------------------------- loop
    @tasks.loop(seconds=60)
    async def _campaign_loop(self):
        try:
            if getattr(self.db, "breaker", None) is not None and \
                    self.db.breaker.is_open():
                return
            civs = await asyncio.to_thread(
                lambda: self.db.get_all_civilizations(
                    max_stale_age=240) or [])
            events = await asyncio.to_thread(
                lambda: task_forces.tick_world(self.db, civs=civs))
            for event in events[:5]:
                logger.info("campaign: %s", event)
            updates = []
            if any(c.get("spectating") for c in civs):
                updates = await asyncio.to_thread(
                    spectator.check_follows, self.db)
            for uid, entry, snap, kind, war in updates:
                await self._post_spectator(uid, entry, snap, kind,
                                           war)
        except Exception:
            logger.exception("campaign loop failed")

    @_campaign_loop.before_loop
    async def _before_loop(self):
        await self.bot.wait_until_ready()

    async def _post_spectator(self, uid, entry, snap, kind, war):
        try:
            channel = self.bot.get_channel(
                int(entry["channel_id"]))
            if channel is None:
                channel = await self.bot.fetch_channel(
                    int(entry["channel_id"]))
        except Exception:
            return
        embed = self._spectate_embed(snap)
        try:
            if kind == "ended":
                await channel.send(
                    f"🏁 <@{uid}> the war you were spectating is "
                    f"over!", embed=embed)
                cog = self.bot.get_cog("WarDepthCog")
                if cog is not None:
                    await cog._send_warpreview(
                        _ChannelCtx(channel, uid), war,
                        user_id=uid)
            else:
                await channel.send(
                    f"👀 <@{uid}> spectated war update:",
                    embed=embed)
        except Exception:
            logger.exception("spectator post failed")

    # ---------------------------------------------------- task forces
    def _units_embed(self, civ, kind, pool):
        units = [u for u in task_forces.state_of(civ)
                 if u["kind"] == kind]
        icon = "🚢" if kind == "fleet" else "✈️"
        title = f"{icon} {'Fleets' if kind == 'fleet' else 'Squadrons'}"
        title += f" — {civ.get('name', 'Unknown')}"
        home = task_forces.zone_name(task_forces.home_zone(civ))
        pool_text = ", ".join(f"{n} {t.replace('_', ' ')}"
                              for t, n in pool.items() if n) \
            or "empty"
        desc = (f"🏠 Home waters: **{home}** · in port: {pool_text}\n"
                f"Deploy with `.{kind} deploy [count]`, sail with "
                f"`.{kind} move <zone>`, missions: "
                + ("blockade/bombard/intercept/patrol"
                   if kind == "fleet"
                   else "bombard/intercept/patrol")
                + f" — `.{kind} zones` lists sea zones.")
        if civ.get("has_port"):
            desc += ("\n⚓ Port: expedition fleet, 25% faster, "
                     "free home upkeep.")
        embed = create_embed(title, desc, discord.Color.blue()
                             if kind == "fleet"
                             else discord.Color.orange())
        if units:
            embed.add_field(
                name="Deployed",
                value="\n".join(task_forces.unit_line(u, civ)
                                for u in units)[:1024],
                inline=False)
        else:
            embed.add_field(name="Deployed", value="None yet.",
                            inline=False)
        # Enemy units sharing a zone (patrol/intel)
        try:
            civs = self.db.get_all_civilizations() or []
            my_zones = {u["zone"] for u in units}
            spotted = []
            for other in civs:
                if str(other.get("user_id")) == \
                        str(civ.get("user_id")):
                    continue
                for ou in task_forces.state_of(other):
                    if ou["zone"] in my_zones:
                        spotted.append(
                            f"👀 {other.get('name')} "
                            f"{ou['kind']} in "
                            f"{task_forces.zone_name(ou['zone'])} "
                            f"(⚔️{task_forces.unit_strength(ou, other):.0f})")
            if spotted:
                embed.add_field(name="Spotted in your zones",
                                value="\n".join(spotted[:8])[:1024],
                                inline=False)
        except Exception:
            pass
        return embed

    async def _unit_command(self, ctx, kind, args):
        uid = str(ctx.author.id)
        tokens = (args or "").strip().split()
        sub = tokens[0].lower() if tokens else ""
        rest = tokens[1:]
        if sub == "zones":
            lines = []
            for zid, (name, _lo, _la, subs, nb) in \
                    task_forces.SEA_ZONES.items():
                lines.append(
                    f"🌊 **{name}** (`{zid}`) — coast: "
                    f"{', '.join(subs[:4])} · sails to: "
                    f"{', '.join(task_forces.zone_name(n) for n in nb)}")
            embed = create_embed(
                "🌊 Sea Zones",
                "\n".join(lines)[:4000], discord.Color.blue())
            embed.set_footer(
                text=f".{kind} move <zone> · fleets 12m/hop, "
                     "squadrons 4m/hop (max 3 hops from home)")
            await ctx.send(embed=embed)
            return
        civ, events = await asyncio.to_thread(
            task_forces.settle_and_persist, self.db, uid)
        if not civ:
            await ctx.send(REASONS["no_civilization"])
            return
        for event in events:
            await ctx.send(event)
        if sub in ("", "list", "status"):
            pool = await asyncio.to_thread(
                self.db.get_navy if kind == "fleet"
                else self.db.get_airforce, uid)
            embed = self._units_embed(civ, kind, pool)
            view = self._unit_view(ctx, kind)
            view.message = await ctx.send(embed=embed, view=view)
            return
        if sub == "deploy":
            count = int(rest[0]) if rest and rest[0].isdigit() \
                else None
            unit_type = rest[1].lower() if len(rest) > 1 else \
                (rest[0].lower() if rest and
                 not rest[0].isdigit() else None)
            result = await asyncio.to_thread(
                task_forces.deploy, self.db, uid, kind, count,
                unit_type)
            if result["status"] != "ok":
                await ctx.send(_err(result))
                return
            unit = result["unit"]
            await ctx.send(
                f"{'🚢' if kind == 'fleet' else '✈️'} Deployed "
                f"**{unit['name']}** in "
                f"**{task_forces.zone_name(unit['zone'])}** — "
                f"sail it with `.{kind} move <zone>`.")
            return
        # unit-targeting subs: [unit_id] may be omitted (first unit)
        unit_id = kind
        if rest and rest[0].lower() in (
                f"{kind}1", f"{kind}2", f"{kind}3"):
            unit_id, rest = rest[0].lower(), rest[1:]
        if sub == "move":
            zone = task_forces.resolve_zone(" ".join(rest))
            if zone is None:
                # maybe a nation: sail to their coast
                target = await self._resolve_nation(" ".join(rest))
                if target:
                    coast = task_forces.coast_zones(target[1])
                    zone = coast[0] if coast else None
            if zone is None:
                await ctx.send(REASONS["bad_zone"])
                return
            result = await asyncio.to_thread(
                task_forces.order_move, self.db, uid, unit_id, zone)
            if result["status"] != "ok":
                await ctx.send(_err(result))
                return
            await ctx.send(
                f"🧭 **{result['unit']['name']}** underway: "
                f"{' → '.join(task_forces.zone_name(z) for z in result['path'])}"
                f" (~{result['eta_minutes']}m).")
            return
        if sub in task_forces.MISSIONS or sub in (
                "blockade", "bombard", "intercept", "patrol"):
            target, at_war = None, False
            if sub in ("blockade", "bombard"):
                target = await self._resolve_nation(" ".join(rest))
                if not target:
                    await ctx.send("❌ No civilization by that "
                                   "name — check `.bots`.")
                    return
                at_war = await asyncio.to_thread(
                    task_forces._at_war, self.db, uid, target[0])
            result = await asyncio.to_thread(
                task_forces.set_mission, self.db, uid, unit_id,
                sub, target, at_war)
            if result["status"] != "ok":
                await ctx.send(_err(result))
                return
            await ctx.send(
                f"🎯 **{result['unit']['name']}** mission: "
                f"**{sub}**"
                + (f" vs **{target[1].get('name')}**"
                   if target else "")
                + " (effects every 30m).")
            return
        if sub == "recall":
            result = await asyncio.to_thread(
                task_forces.recall, self.db, uid, unit_id)
            if result["status"] != "ok":
                await ctx.send(_err(result))
                return
            if result.get("recalling"):
                await ctx.send("🏠 Recalling — sailing home, "
                               "units return to port on arrival.")
            else:
                await ctx.send("🏠 Recalled — units back in port.")
            return
        await ctx.send(
            f"Usage: `.{kind}` · `.{kind} deploy [count]` · "
            f"`.{kind} move <zone|nation>` · `.{kind} "
            f"{'blockade|bombard' if kind == 'fleet' else 'bombard'}"
            f" <nation>` · `.{kind} intercept|patrol|idle|recall`"
            f" · `.{kind} zones`")

    def _unit_view(self, ctx, kind):
        cog = self

        class UnitView(AuthorOnlyView):
            @discord.ui.button(label="Deploy",
                               style=discord.ButtonStyle.success,
                               emoji="🚢" if kind == "fleet"
                               else "✈️")
            async def deploy_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    result = await asyncio.to_thread(
                        task_forces.deploy, cog.db,
                        str(interaction.user.id), kind)
                    await interaction.followup.send(
                        f"Deployed **{result['unit']['name']}**!"
                        if result["status"] == "ok"
                        else _err(result))
                finally:
                    self.end()

            @discord.ui.button(label="Patrol",
                               style=discord.ButtonStyle.primary,
                               emoji="👀")
            async def patrol_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    result = await asyncio.to_thread(
                        task_forces.set_mission, cog.db,
                        str(interaction.user.id), kind, "patrol")
                    await interaction.followup.send(
                        "🎯 Patrolling." if result["status"] == "ok"
                        else _err(result))
                finally:
                    self.end()

            @discord.ui.button(label="Intercept",
                               style=discord.ButtonStyle.danger,
                               emoji="💥")
            async def intercept_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    result = await asyncio.to_thread(
                        task_forces.set_mission, cog.db,
                        str(interaction.user.id), kind, "intercept")
                    await interaction.followup.send(
                        "🎯 Intercepting enemy units in zone."
                        if result["status"] == "ok"
                        else _err(result))
                finally:
                    self.end()

            @discord.ui.button(label="Recall",
                               style=discord.ButtonStyle.secondary,
                               emoji="🏠")
            async def recall_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    result = await asyncio.to_thread(
                        task_forces.recall, cog.db,
                        str(interaction.user.id), kind)
                    await interaction.followup.send(
                        "🏠 Recall ordered."
                        if result["status"] == "ok"
                        else _err(result))
                finally:
                    self.end()

            @discord.ui.button(label="Refresh",
                               style=discord.ButtonStyle.secondary,
                               emoji="🔄")
            async def refresh_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    uid = str(interaction.user.id)
                    civ, _ev = await asyncio.to_thread(
                        task_forces.settle_and_persist, cog.db, uid)
                    pool = await asyncio.to_thread(
                        cog.db.get_navy if kind == "fleet"
                        else cog.db.get_airforce, uid)
                    await interaction.edit_original_response(
                        embed=cog._units_embed(civ, kind, pool),
                        view=self)
                finally:
                    self.end()
        return UnitView(ctx.author.id)

    async def _resolve_nation(self, text):
        def resolve():
            from bot.bot_countries import resolve_target
            target_id, civ = resolve_target(self.db, text)
            if target_id and civ is None:
                civ = self.db.get_civilization(target_id)
            return (target_id, civ) if civ else None
        return await asyncio.to_thread(resolve)

    @commands.hybrid_command(name="fleet", aliases=["fleets"])
    async def fleet_cmd(self, ctx, *, args: str = ""):
        """Fleets: deploy ships, sail sea zones, blockade/bombard."""
        await self._unit_command(ctx, "fleet", args)

    @commands.hybrid_command(name="squadron", aliases=["squadrons"])
    async def squadron_cmd(self, ctx, *, args: str = ""):
        """Squadrons: deploy planes, fly zones, bombard/intercept."""
        await self._unit_command(ctx, "squadron", args)

    # ------------------------------------------------------ spectate
    def _spectate_embed(self, snap):
        embed = create_embed(
            f"👀 {snap['war_name']}",
            spectator.snapshot_text(snap)[:4000],
            discord.Color.purple())
        embed.set_footer(
            text=f"war {snap['war_id']} · .spectate follow "
                 f"{snap['war_id']} for live updates + warpreview "
                 "at the end")
        return embed

    @commands.hybrid_command(name="spectate",
                      aliases=["spectator"])
    async def spectate_cmd(self, ctx, *, args: str = ""):
        """Watch a war live: .spectate [war|nation], follow/unfollow."""
        uid = str(ctx.author.id)
        text = (args or "").strip()
        lowered = text.lower()
        if lowered in ("list", "wars", ""):
            wars = await asyncio.to_thread(
                spectator.all_wars, self.db, 10)
            if not wars:
                await ctx.send("👀 No wars yet — declare one or "
                               "wait for the bots.")
                return
            lines = []
            for war in wars:
                snap = await asyncio.to_thread(
                    spectator.war_snapshot, self.db, war)
                a, d = snap["sides"]
                lines.append(
                    f"{'⚔️' if war.get('result') == 'ongoing' else '🏁'}"
                    f" **{snap['war_name']}** (`{war['id']}`) — "
                    f"{a['name']} {a['points']}-{d['points']} "
                    f"{d['name']} · {snap['battles']} battles")
            embed = create_embed(
                "👀 Wars to spectate", "\n".join(lines)[:4000],
                discord.Color.purple())
            embed.set_footer(
                text=".spectate <war id|name|nation> · "
                     ".spectate follow <...> for live posts here")
            view = self._spectate_view(ctx, wars[0])
            view.message = await ctx.send(embed=embed, view=view)
            return
        if lowered.startswith("unfollow"):
            rest = text[len("unfollow"):].strip()
            war = await asyncio.to_thread(
                spectator.resolve_war, self.db, rest) if rest \
                else None
            result = await asyncio.to_thread(
                spectator.unfollow, self.db, uid,
                war["id"] if war else None)
            await ctx.send(
                f"👀 Unfollowed {result['removed']} war(s)."
                if result["status"] == "ok" else _err(result))
            return
        following = lowered.startswith("follow")
        query = text[len("follow"):].strip() if following else text
        war = await asyncio.to_thread(
            spectator.resolve_war, self.db, query)
        if not war:
            await ctx.send("❌ No war by that id/name/nation — "
                           "`.spectate list` shows wars.")
            return
        snap = await asyncio.to_thread(
            spectator.war_snapshot, self.db, war)
        if following:
            if war.get("result") != "ongoing":
                await ctx.send("🏁 That war already ended — "
                               "here's the final score:",
                               embed=self._spectate_embed(snap))
                return
            result = await asyncio.to_thread(
                spectator.follow, self.db, uid, war, ctx.channel.id)
            if result["status"] != "ok":
                await ctx.send(_err(result))
                return
            await ctx.send(
                f"👀 Following **{snap['war_name']}** — updates "
                f"post here after every battle, plus the "
                f"warpreview GIF when it ends. "
                f"`.spectate unfollow {war['id']}` to stop.",
                embed=self._spectate_embed(snap))
            return
        view = self._spectate_view(ctx, war)
        view.message = await ctx.send(
            embed=self._spectate_embed(snap), view=view)

    def _spectate_view(self, ctx, war):
        cog = self

        class SpectateView(AuthorOnlyView):
            @discord.ui.button(label="Refresh",
                               style=discord.ButtonStyle.primary,
                               emoji="🔄")
            async def refresh_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    fresh = await asyncio.to_thread(
                        spectator.get_war, cog.db, war["id"])
                    snap = await asyncio.to_thread(
                        spectator.war_snapshot, cog.db, fresh)
                    await interaction.edit_original_response(
                        embed=cog._spectate_embed(snap), view=self)
                finally:
                    self.end()

            @discord.ui.button(label="Follow here",
                               style=discord.ButtonStyle.success,
                               emoji="👀")
            async def follow_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    result = await asyncio.to_thread(
                        spectator.follow, cog.db,
                        str(interaction.user.id), war,
                        interaction.channel_id)
                    await interaction.followup.send(
                        "👀 Following — live updates + warpreview "
                        "at the end post here."
                        if result["status"] == "ok"
                        else _err(result))
                finally:
                    self.end()

            @discord.ui.button(label="Warpreview",
                               style=discord.ButtonStyle.secondary,
                               emoji="🎬")
            async def preview_btn(self, interaction, button):
                if not await self.begin(interaction):
                    return
                try:
                    await interaction.response.defer()
                    cog_wd = cog.bot.get_cog("WarDepthCog")
                    if cog_wd is None:
                        await interaction.followup.send(
                            "❌ Warpreview unavailable.")
                        return
                    await cog_wd._send_warpreview(
                        _ChannelCtx(interaction.channel,
                                    interaction.user.id),
                        war, user_id=interaction.user.id)
                finally:
                    self.end()
        return SpectateView(ctx.author.id)


async def setup(bot):
    await bot.add_cog(LoopRound2Cog(bot))
