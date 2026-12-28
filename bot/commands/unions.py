import asyncio
import logging
from copy import deepcopy
from datetime import datetime, timezone
import discord
from discord import app_commands
from discord.ext import commands
from bot.commands.territory import PROVINCE_TO_SUBREGION, PROVINCE_AREAS
from bot.achievements import title_for
from bot.views import PaginatorView, ProfileView

logger = logging.getLogger(__name__)
UNION_FINE = 500

def now_iso():
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()

class UnionCommands(commands.Cog):
    def __init__(self, bot):
        self.bot, self.db, self.civ_manager = bot, bot.db, bot.civ_manager
        bot.remove_command("status")
        self._install_shared_state_hooks()

    def _ref(self, uid): return self.db.client.collection("civilizations").document(str(uid))
    def _civ(self, uid): return self.db.get_civilization(str(uid))
    def _union(self, uid): return (self._civ(uid) or {}).get("union")
    def _members(self, uid): return [str(x) for x in ((self._union(uid) or {}).get("members", []))]
    def _own_land(self, uid): return sum(PROVINCE_AREAS.get(p, 1000) for p in self.db.get_player_territories(uid))
    def _proposal(self, collection, rid): return self.db.client.collection(collection).document(rid)

    def _invalidate(self, members):
        """Direct civ-doc writes must drop BOTH caches: the manager's
        per-civ cache (done before) and Database's bulk cache, which
        union writes used to leave serving pre-write balances/names
        to leaderboard/map/dashboard for its 12s TTL."""
        for m in members:
            self.civ_manager._invalidate_civ(m)
        self.db.invalidate_bulk_cache("civilizations")

    def _remove_gold(self, uid, amount):
        # Transactional spend (shared pool when in a union): the old
        # read-check-write on one member doc both raced and left
        # the other members' copies of the pool untouched.
        return self.civ_manager.spend_resources(str(uid),
                                                {"gold": amount})

    def _reps(self, members):
        reps=[]; seen=set()
        for m in dict.fromkeys(str(x) for x in members):
            u=self._union(m) or {}; key=str(u.get("id")) if u.get("id") else m
            if key not in seen: seen.add(key); reps.append(m)
        return reps

    @staticmethod
    def _num(value):
        return value if isinstance(value, (int, float)) \
            and not isinstance(value, bool) else 0

    def _aggregate_from(self, fetched):
        """Aggregate a {member_id: civ} snapshot (pure; safe to run
        inside a transaction mutator on freshly-read docs). One rep
        per union id, so an existing union's shared pool counts
        once, while pre-union civs sum."""
        reps=[]; seen=set()
        for m, civ in fetched.items():
            civ=civ if isinstance(civ, dict) else {}
            u=civ.get("union") or {}; key=str(u.get("id")) if isinstance(u, dict) and u.get("id") else m
            if key not in seen: seen.add(key); reps.append(m)
        civs=[fetched[m] for m in reps if isinstance(fetched.get(m), dict)]
        if not civs: return {}
        out=deepcopy(civs[0])
        for field in ("resources","military"):
            result={}; keys=set()
            for c in civs:
                raw=c.get(field)
                if isinstance(raw, dict): keys.update(raw.keys())
            for k in keys:
                vals=[self._num((c.get(field) or {}).get(k)) if isinstance(c.get(field), dict) else 0 for c in civs]
                result[k]=max(vals) if k=="tech_level" else sum(vals)
            out[field]=result
        pops=[c.get("population") if isinstance(c.get("population"), dict) else {} for c in civs]
        if pops:
            p=deepcopy(pops[0]); p["citizens"]=sum(self._num(x.get("citizens")) for x in pops); p["employed"]=sum(self._num(x.get("employed")) for x in pops); p["happiness"]=round(sum(self._num(x.get("happiness")) for x in pops)/len(pops)); p["hunger"]=round(sum(self._num(x.get("hunger")) for x in pops)/len(pops)); out["population"]=p
        for field in ("bonuses","policies","corporations","megaprojects"):
            merged={}
            for c in civs:
                v=c.get(field) or {}
                if isinstance(v,dict):
                    for k,x in v.items(): merged[k]=merged.get(k,0)+x if isinstance(x,(int,float)) and not isinstance(x,bool) else deepcopy(x)
            if merged: out[field]=merged
        for field in ("wonders","hyper_items","selected_cards","purchased_cards","owned_territories","black_market_history"):
            vals=[]; seen=set()
            for c in civs:
                raw=c.get(field)
                for x in (raw if isinstance(raw, list) else []):
                    marker=repr(x)
                    if marker not in seen: seen.add(marker); vals.append(deepcopy(x))
            if vals: out[field]=vals
        if not isinstance(out.get("territory"), dict): out["territory"]={}
        out["territory"]["land_size"]=sum(
            PROVINCE_AREAS.get(prov, 1000)
            for civ in fetched.values() if isinstance(civ, dict)
            for prov in (civ.get("owned_territories") or [])
            if isinstance(civ.get("owned_territories"), list))
        return out

    def _aggregate(self, members):
        fetched={m:(self._civ(m) or {}) for m in dict.fromkeys(str(x) for x in members)}
        return self._aggregate_from(fetched)

    def _combine_aggregates(self, a, b, members):
        out=deepcopy(a or b or {})
        for field in ("resources","military"):
            x=(a or {}).get(field,{}) ; y=(b or {}).get(field,{}) ; keys=set(x)|set(y)
            out[field]={k:(max(x.get(k,0),y.get(k,0)) if k=="tech_level" else x.get(k,0)+y.get(k,0)) for k in keys}
        ap=(a or {}).get("population",{}); bp=(b or {}).get("population",{}); p=deepcopy(ap or bp)
        p["citizens"]=ap.get("citizens",0)+bp.get("citizens",0); p["employed"]=min(p["citizens"],ap.get("employed",0)+bp.get("employed",0)); total=p["citizens"] or 1
        p["happiness"]=round((ap.get("happiness",0)*ap.get("citizens",0)+bp.get("happiness",0)*bp.get("citizens",0))/total); p["hunger"]=round((ap.get("hunger",0)*ap.get("citizens",0)+bp.get("hunger",0)*bp.get("citizens",0))/total); out["population"]=p
        for field in ("bonuses","policies","corporations","megaprojects"):
            x=(a or {}).get(field,{}) ; y=(b or {}).get(field,{}) ; merged=deepcopy(x)
            for k,v in y.items(): merged[k]=merged.get(k,0)+v if isinstance(v,(int,float)) and isinstance(merged.get(k),int|float) else deepcopy(v)
            if merged: out[field]=merged
        for field in ("wonders","hyper_items","selected_cards","purchased_cards","owned_territories","black_market_history"):
            vals=[]; seen=set()
            for c in (a or {},b or {}):
                for x in c.get(field,[]) or []:
                    marker=repr(x)
                    if marker not in seen: seen.add(marker); vals.append(deepcopy(x))
            if vals: out[field]=vals
        out.setdefault("territory",{})["land_size"]=sum(self._own_land(m) for m in members); return out

    def _write_union(self, members, union, agg=None, identity=None):
        """Write the shared union state to every member atomically.

        The aggregate is recomputed from the member docs re-read
        inside the transaction (the passed agg is only a hint for
        land_size): a spend/earn by either side between the
        caller's aggregate snapshot and this write used to be
        clobbered by the stale whole-dict write. Returns True on
        success, False if a member doc vanished."""
        members=list(dict.fromkeys(str(m) for m in members))
        land_hint=None
        if isinstance(agg, dict):
            territory=agg.get("territory")
            if isinstance(territory, dict):
                land_hint=territory.get("land_size")

        def _mutate(docs):
            fetched={m: docs.get(("civilizations", m)) for m in members}
            if any(civ is None for civ in fetched.values()):
                return (False, [])
            fresh=self._aggregate_from(fetched)
            land_size=land_hint
            if not isinstance(land_size, (int, float)):
                land_size=(fresh.get("territory") or {}).get(
                    "land_size", 0)
            writes=[]
            for m in members:
                current=fetched[m]
                updates={"resources": deepcopy(fresh.get("resources", {})),
                         "military": deepcopy(fresh.get("military", {})),
                         "population": deepcopy(fresh.get("population", {})),
                         "territory.land_size": int(land_size or 0),
                         "name": union.get("name", fresh.get("name", "Union")),
                         "union": union, "leaders": members,
                         "last_active": now_iso()}
                # Remember the pre-union name so .leave can restore it.
                # (Never overwritten while already in a union.)
                current_union=current.get("union")
                current_members=(current_union.get("members")
                                 if isinstance(current_union, dict)
                                 else None) or []
                if len(current_members) < 2:
                    updates["original_union_name"]=current.get("name")
                if identity:
                    updates.update(identity)
                writes.append(("update", "civilizations", m, updates))
            return (True, writes)

        ok, result=self.db.transact_documents(
            [("civilizations", m) for m in members], _mutate)
        if ok and result:
            self._invalidate(members)
            return True
        return False

    def _sync_union(self,members,agg=None):
        members=list(dict.fromkeys(str(x) for x in members))
        if len(members)<2:return False
        u=self._union(members[0]) or {}; u={**u,"members":members}
        return self._write_union(members,u,agg)

    def _install_shared_state_hooks(self):
        manager=self.civ_manager
        if getattr(manager,"_union_hooks_installed",False):return
        original_get=manager.get_civilization; original_territory=manager.update_territory
        def merged(uid, force=False, members=None):
            # Accept force so cache-refreshing commands keep working after the
            # union cog wraps CivilizationManager.get_civilization.
            base=original_get(str(uid), force=force)
            if not base:return base
            if members is None:
                # Fast path: the base civ's own union field says
                # whether merging is needed at all. This hook wraps
                # EVERY get_civilization, and it used to pay a fresh
                # doc read (_members) even for non-union players.
                # Union join/leave writes invalidate member civ
                # caches, so base's union field is coherent within
                # the manager cache's existing 5s semantics; the
                # fresh _members check below still guards the
                # merge itself.
                base_members=((base.get("union") or {}).get("members")) or []
                if len(base_members)<2:return base
                members=self._members(uid)
            if len(members)<2:return base
            out=self._aggregate(members); u=out.get("union") or {}; out["name"]=u.get("name",out.get("name")); out["union"]=u; out["leaders"]=members; return out
        # resources/population/military/employment: the manager
        # methods themselves are union-transactional now
        # (CivilizationManager._apply_field_delta), so the old
        # read-merged-then-write-every-member hooks — the
        # double-spend race — are gone; only the merged read view
        # and the shared land_size total still need wrapping.
        def th(uid,c):
            members=self._members(uid)
            if len(members)<2:return original_territory(uid,c)
            result=original_territory(uid,c);total=sum(self._own_land(m) for m in members)
            def _mutate(docs):
                writes=[]
                for m in members:
                    civ=docs.get(("civilizations", m))
                    if civ is None:return (False, [])
                    current=[str(x) for x in ((civ.get("union") or {}).get("members") or [])]
                    if set(current)!=set(members):return (False, [])
                    writes.append(("update", "civilizations", m,
                                   {"territory.land_size": int(total),
                                    "last_active": now_iso()}))
                return (True, writes)
            self.db.transact_documents(
                [("civilizations", m) for m in members], _mutate)
            self._invalidate(members)
            return result
        manager.get_civilization=merged;manager.update_territory=th;manager._union_hooks_installed=True

    def _profile_handlers(self, uid):
        """Button handlers for .status, reusing other cogs' renderers."""
        bot = self.bot

        async def _map(interaction):
            cog = bot.get_cog("MapCog")
            if cog is None:
                await interaction.response.send_message(
                    "Map isn't available right now.", ephemeral=True)
                return
            await interaction.response.defer()
            from io import BytesIO
            png = await cog.render_current_map(force=True)
            await interaction.followup.send(
                "🗺️ Here's the current world map:",
                file=discord.File(BytesIO(png), filename="world_map.png"))

        async def _quests(interaction):
            cog = bot.get_cog("QuestsCog")
            if cog is None:
                await interaction.response.send_message(
                    "Quests aren't available right now.", ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            day, quests, state, profile = await cog._state_and_quests(uid)
            await interaction.followup.send(
                embed=cog._quests_embed(day, quests, state, profile),
                ephemeral=True)

        async def _achievements(interaction):
            cog = bot.get_cog("AchievementsCog")
            if cog is None:
                await interaction.response.send_message(
                    "Achievements aren't available right now.",
                    ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            from bot.commands.achievements import achievements_embed
            granted, rows, civ = await cog.check_unlocks(uid)
            if civ is None:
                await interaction.followup.send(
                    "❌ You need a civilization first!", ephemeral=True)
                return
            count = sum(1 for r in rows if r["unlocked"])
            await interaction.followup.send(
                embed=achievements_embed(civ.get("name", "Unknown"),
                                         rows, count),
                ephemeral=True)
            await cog._announce(interaction.channel, uid, granted)

        async def _leaderboard(interaction):
            cog = bot.get_cog("BasicCommands")
            if cog is None:
                await interaction.response.send_message(
                    "Leaderboard isn't available right now.", ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            pages = await cog.leaderboard_pages()
            view = (PaginatorView(interaction.user.id, pages)
                    if len(pages) > 1 else None)
            msg = await interaction.followup.send(
                embed=pages[0], view=view, ephemeral=True)
            if view is not None:
                view.message = msg

        async def _wonders(interaction):
            cog = bot.get_cog("WondersCog")
            if cog is None:
                await interaction.response.send_message(
                    "Wonders aren't available right now.", ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            civ = await bot.aciv.get_civilization(uid)
            if civ is None:
                await interaction.followup.send(
                    "❌ You need a civilization first!", ephemeral=True)
                return
            await interaction.followup.send(
                embed=cog._wonders_embed(civ), ephemeral=True)

        async def _market(interaction):
            cog = bot.get_cog("MarketCog")
            if cog is None:
                await interaction.response.send_message(
                    "Market isn't available right now.", ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            from bot.commands.market import BrowseView as MarketView
            listings = await cog.fetch_listings()
            view = MarketView(cog, interaction.user.id, listings)
            msg = await interaction.followup.send(
                embed=view.embed(), view=view, ephemeral=True)
            view.message = msg

        async def _auction(interaction):
            cog = bot.get_cog("AuctionCog")
            if cog is None:
                await interaction.response.send_message(
                    "Auctions aren't available right now.", ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            from bot.commands.auction import BrowseView as AuctionView
            auctions = await cog.fetch_active()
            view = AuctionView(cog, interaction.user.id, auctions)
            msg = await interaction.followup.send(
                embed=view.embed(), view=view, ephemeral=True)
            view.message = msg

        async def _card(interaction):
            await interaction.response.defer()
            civ = await bot.aciv.get_civilization(uid)
            if civ is None:
                await interaction.followup.send(
                    "❌ You need a civilization first — "
                    "`.start <name>`.", ephemeral=True)
                return
            from io import BytesIO
            png, filename = await self._render_card(uid, civ)
            await interaction.followup.send(
                f"🪪 **{civ.get('name')}** — profile card",
                file=discord.File(BytesIO(png), filename=filename))

        return {"map": _map, "quests": _quests,
                "achievements": _achievements,
                "leaderboard": _leaderboard, "wonders": _wonders,
                "market": _market, "auction": _auction,
                "card": _card}

    async def _card_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(
            self.bot, interaction, current, exclude_self=False)

    async def _render_card(self, uid, civ):
        """(png_bytes, filename) — rank/power match .leaderboard's
        bulk power math; achievements/title match .status."""
        from bot.profile_card import render_card

        def _rank_power():
            civs = self.db.get_all_civilizations() or []
            powers = self.civ_manager.get_powers_for_civs(civs)
            _bulk_power, prestige_pts = \
                powers.get(str(uid)) or (0, 0)
            try:
                mine = self.civ_manager.power_from_civ(
                    civ, prestige_pts)
            except Exception:
                mine = _bulk_power
            rank = 1 + sum(1 for p, _pts in powers.values()
                           if p > mine)
            return rank, mine

        rank, power = await asyncio.to_thread(_rank_power)
        achievements = 0
        title = None
        if not civ.get("is_bot"):
            unlocked = await self.bot.adb.get_achievements(uid)
            achievements = len(unlocked or [])
            title = title_for(achievements)
        civ = dict(civ)
        # Riding with rebels: card shows the rebel faction, not home.
        try:
            from bot import rebels as _rebels
            _view = await asyncio.to_thread(
                _rebels.active_view_for, self.db, uid, civ)
            if _view:
                civ = _rebels.pseudo_civ(_view, civ)
        except Exception:
            pass
        if civ.get("puppet_of") and not civ.get("puppet_of_name"):
            overlord = await self.bot.aciv.get_civilization(
                str(civ["puppet_of"]))
            if overlord:
                civ["puppet_of_name"] = overlord.get("name")
        png = await asyncio.to_thread(
            render_card, civ, achievements, title, rank, power)
        safe = "".join(c if c.isalnum() else "-"
                       for c in str(civ.get("name") or "nation"))
        return png, f"{safe.strip('-').lower() or 'nation'}-card.png"

    @commands.hybrid_command(name="card", aliases=["profilecard"])
    @app_commands.describe(
        target="Nation name or @user (default: your nation)")
    @app_commands.autocomplete(target=_card_autocomplete)
    async def card(self, ctx, *, target: str = None):
        """Shareable profile card: .card [nation/@user]."""
        from io import BytesIO
        if not target:
            uid = str(ctx.author.id)
            civ = await self.bot.aciv.get_civilization(uid)
            if not civ:
                return await ctx.send(
                    "❌ You don't have a civilization yet — start "
                    "one with `.start <name>`, then `.card` shows "
                    "it off. Or view someone else: "
                    "`.card <nation>`.")
        else:
            from bot import bot_countries as bc
            uid, civ = await asyncio.to_thread(
                bc.resolve_target, self.db, target)
            if civ is None and uid:
                civ = await self.bot.aciv.get_civilization(
                    str(uid))
            if not civ:
                hint = await asyncio.to_thread(
                    bc.did_you_mean, self.db, target)
                return await ctx.send(
                    f"❌ No nation called **{target}**.{hint} "
                    "Try `.card` for your own card, or check "
                    "`.bots` / `.leaderboard` for exact names.")
            uid = str(uid)
        png, filename = await self._render_card(uid, civ)
        _card_name = civ.get('name')
        try:
            from bot import rebels as _rebels
            _view = await asyncio.to_thread(
                _rebels.active_view_for, self.db, uid, civ)
            if _view:
                _card_name = _view["rebel_name"]
        except Exception:
            pass
        await ctx.send(
            f"🪪 **{_card_name}** — profile card "
            f"(`.status` for the full hub)",
            file=discord.File(BytesIO(png), filename=filename))

    # Replaces BasicCommands' .status (removed in __init__ above) with
    # the union-aware profile.
    @commands.hybrid_command(name="status", aliases=["profile"])
    async def status(self, ctx):
        uid = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            return await ctx.send(
                "❌ You need to start a civilization first! Use `.start <name>`.")
        # Riding with rebels: rebel faction is your active nation.
        try:
            from bot import rebels as _rebels
            _view = await asyncio.to_thread(
                _rebels.active_view_for, self.db, uid, civ)
        except Exception:
            _view = None
        if _view:
            _embed = discord.Embed(
                title=f"🏴 {_view['rebel_name']}",
                description=(
                    f"**Leader**: {ctx.author.name} (rebel "
                    f"commander)\n" + _rebels.status_text(_view)),
                color=int(_view["rebel_color"].lstrip("#"), 16))
            _embed.set_footer(
                text=".rebels attack/fund · .return home · "
                     ".map shows your rebels highlighted")
            _v = ProfileView(ctx.author.id,
                             self._profile_handlers(uid))
            _v.message = await ctx.send(embed=_embed, view=_v)
            return
        # Members from the civ already fetched (merged view carries
        # the union); _members would re-read the same doc.
        members = [str(m) for m in
                   ((civ.get("union") or {}).get("members") or [])] or [uid]
        names = []
        for m in members:
            try:
                # Cached user first; fetch_user is a Discord API call.
                user = self.bot.get_user(int(m)) or \
                    await self.bot.fetch_user(int(m))
                names.append(user.name)
            except Exception:
                names.append(m)
        unlocked = await self.bot.adb.get_achievements(uid)
        title = title_for(len(unlocked))
        r = civ.get("resources", {})
        pop = civ.get("population", {})
        mil = civ.get("military", {})
        land = civ.get("territory", {}).get("land_size")
        if land is None:
            land = await asyncio.to_thread(self._own_land, uid)
        NL = chr(10)
        description = NL.join([
            f"**Leaders**: {' & '.join(names)}",
            f"**Ideology**: {str(civ.get('ideology') or 'None').capitalize()}",
            f"**Region**: {civ.get('region', 'Not selected')}",
        ])
        if title:
            description += NL + f"**Title**: {title} ({len(unlocked)} achievements)"
        from bot.customize import civ_color as _civ_color, flag_bytes
        _custom = _civ_color(civ)
        embed = discord.Embed(
            title=f"🏛️ {civ.get('name', 'Unknown')}",
            description=description,
            color=int(_custom[1:], 16) if _custom else 0x0099ff)
        _flag_raw, _flag_fmt = flag_bytes(civ, fallback=True)
        _flag_file = None
        if _flag_raw:
            from io import BytesIO as _BytesIO
            _flag_file = discord.File(
                _BytesIO(_flag_raw), filename=f"flag.{_flag_fmt}")
            embed.set_thumbnail(url=f"attachment://flag.{_flag_fmt}")
        embed.add_field(
            name="💰 Resources",
            value=NL.join([
                f"🪙 Gold: {r.get('gold', 0):,}",
                f"🌾 Food: {r.get('food', 0):,}",
                f"🪨 Stone: {r.get('stone', 0):,}",
                f"🪵 Wood: {r.get('wood', 0):,}",
            ]), inline=True)
        embed.add_field(
            name="👥 Population",
            value=NL.join([
                f"Citizens: {pop.get('citizens', 0):,}",
                f"Employed: {pop.get('employed', 0):,}",
                f"Happiness: {pop.get('happiness', 0)}%",
                f"Hunger: {pop.get('hunger', 0)}%",
            ]), inline=True)
        embed.add_field(
            name="⚔️ Military",
            value=NL.join([
                f"Soldiers: {mil.get('soldiers', 0):,}",
                f"Spies: {mil.get('spies', 0):,}",
                f"Tech: {mil.get('tech_level', 1)}",
            ]), inline=True)
        embed.add_field(
            name="🗺️ Territory",
            value=NL.join([f"Land: {land:,} km²",
                           f"Members: {len(members)}"]),
            inline=True)
        from bot.port import status_line as _port_line
        embed.add_field(name="⚓ Port", value=_port_line(civ),
                        inline=False)
        from bot.wonders import WONDERS, owned_ids, status_lines
        wonder_lines = status_lines(civ) or [
            f"🏛️ **Wonders (0/{len(WONDERS)}):** none yet — "
            "build one with `.wonders`"]
        embed.add_field(name="🏛️ Wonders",
                        value=NL.join(wonder_lines), inline=False)
        try:
            from bot.daily import get_profile as _daily_profile, status_line as _daily_line
            from bot.tutorial import get_progress as _tut_progress, progress_summary as _tut_line
            from bot.seasons import status_line as _season_line
            _lines = [l for l in (
                _daily_line(await asyncio.to_thread(_daily_profile, self.db, uid)),
                _tut_line(await asyncio.to_thread(_tut_progress, self.db, uid)),
                await asyncio.to_thread(_season_line, self.db, uid, civ)) if l]
            if _lines:
                embed.add_field(name="📅 Daily & Season",
                                value=NL.join(_lines), inline=False)
        except Exception:
            pass
        try:
            from bot.prestige import get_prestige, status_line as prestige_line
            _prestige = await asyncio.to_thread(get_prestige, self.bot.db, uid)
            _pline = prestige_line(_prestige["points"], _prestige["prestiges"])
            if _pline:
                embed.add_field(name="🌟 Prestige", value=_pline, inline=False)
        except Exception:
            pass
        try:
            from bot import coalition as _coal
            _mine = await asyncio.to_thread(
                _coal.coalitions_for_user, self.db, uid)
            _joinable = await asyncio.to_thread(
                _coal.joinable_wars, self.db, uid, civ)
            _lines = []
            for _c in _mine:
                _ally = await self.bot.aciv.get_civilization(
                    str(_c.get("side_principal_id"))) or {}
                _enemy = await self.bot.aciv.get_civilization(
                    str(_c.get("enemy_principal_id"))) or {}
                _lines.append(
                    f"⚔️ Coalition beside **{_ally.get('name')}** "
                    f"vs **{_enemy.get('name')}** "
                    f"(`.warpreview`, leave: `.coalition leave`)")
            if _joinable:
                _lines.append(
                    f"🔥 {len(_joinable)} ally war(s) you can join "
                    f"— `.coalition`")
            if _lines:
                embed.add_field(name="⚔️ Coalition",
                                value=NL.join(_lines), inline=False)
        except Exception:
            pass
        try:
            from bot import bonds as _bonds
            from bot import cities as _cities
            from bot import companies as _companies
            from bot import dynasty as _dynasty
            from bot import rebels as _rebels
            from bot import focus_tree as _ft
            from bot import hoi4 as _hoi4
            _provs = civ.get("owned_territories") or []
            _vp = _cities.vp_total(_provs)
            _top = ", ".join(
                f"{name} ({vp})" for name, _p, vp
                in _cities.top_cities(_provs, 3))
            embed.add_field(
                name="🎯 National Focus",
                value=(_ft.focus_line(civ) + "\n"
                       f"🏙️ Cities: **{_vp} victory points**"
                       + (f" ({_top})" if _top else "")
                       + f" · tax bonus "
                         f"+{_cities.city_tax_bonus(_provs):,} gold"
                         f" · `.cities` for all"),
                inline=False)
            embed.add_field(
                name="📋 Decisions",
                value=NL.join([
                    _ft.decisions_line(civ),
                    _bonds.bonds_line(civ),
                    _dynasty.dynasty_line(civ),
                    _companies.companies_line(civ),
                ] + ([_rebels.rebels_line(civ)]
                     if _rebels.rebels_line(civ) else [])
                + _hoi4.decisions(
                    civ, provinces=len(_provs))[:2]),
                inline=False)
        except Exception:
            pass
        embed.set_footer(text="Buttons below: map, quests, achievements, "
                              "leaderboard, wonders, market, auction, "
                              "card · .warhelp for all commands")
        view = ProfileView(ctx.author.id, self._profile_handlers(uid))
        if _flag_file is not None:
            view.message = await ctx.send(
                embed=embed, view=view, file=_flag_file)
        else:
            view.message = await ctx.send(embed=embed, view=view)

    # ------------------------------------------------------------------
    # Union proposals: .unite / .acceptunite / .declineunite / .leave
    # Rules (also in help): one union at a time; proposals expire in
    # 24h; union name/colour/flag are shared — whoever sets .rename /
    # .color / .flag while in a union changes it for the whole union;
    # leaving costs 500 gold from the shared pool, then resources,
    # population and military split equally (leaver takes the floor
    # share, remainder stays), territory stays with whoever owns each
    # province, and pre-union nation names are restored. If one member
    # remains, the union dissolves for them too.
    # ------------------------------------------------------------------
    UNION_REQUEST_TTL_HOURS = 24

    def _pending_union_requests(self):
        try:
            docs = self.db.client.collection("union_requests").stream()
            out = []
            for snap in docs:
                data = snap.to_dict() or {}
                if data.get("status") == "pending":
                    out.append((snap.id, data))
            return out
        except Exception:
            logger.exception("union request scan failed")
            return []

    def _request_expired(self, req):
        try:
            created = datetime.fromisoformat(req.get("created_at") or "")
        except ValueError:
            return False
        age = datetime.now(timezone.utc).replace(tzinfo=None) - created
        return age.total_seconds() > self.UNION_REQUEST_TTL_HOURS * 3600

    async def _find_request(self, ctx, request_id, verb):
        """Resolve a request by id, or the caller's latest pending one."""
        uid = str(ctx.author.id)
        pending = await asyncio.to_thread(self._pending_union_requests)
        if request_id:
            for rid, req in pending:
                if rid == request_id:
                    if req.get("target_id") != uid:
                        await ctx.send("❌ That union request isn't "
                                       "addressed to you.")
                        return None, None
                    return rid, req
            await ctx.send("❌ Union request not found (it may have "
                           "expired or already been answered).")
            return None, None
        mine = [(rid, req) for rid, req in pending
                if req.get("target_id") == uid]
        if not mine:
            await ctx.send(f"❌ You have no pending union request to {verb}.")
            return None, None
        if len(mine) > 1:
            lines = "\n".join(
                f"• `{rid}` — become **{req.get('new_country')}**"
                for rid, req in mine)
            await ctx.send(
                f"You have {len(mine)} pending union requests:\n{lines}\n"
                f"Use `.{verb}unite <request id>`.")
            return None, None
        return mine[0]

    async def _accept_union(self, request_id, actor_id):
        """Returns (ok, message). Shared by command + buttons."""
        uid = str(actor_id)
        ref = await asyncio.to_thread(
            self._proposal, "union_requests", request_id)
        snap = ref.get()
        if not snap.exists:
            return False, "❌ Union request not found."
        req = snap.to_dict() or {}
        if req.get("status") != "pending":
            return False, "❌ That union request was already answered."
        if req.get("target_id") != uid:
            return False, "❌ That union request isn't addressed to you."
        if self._request_expired(req):
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, ("⌛ That union request expired (24h limit). "
                           "Ask them to send a new `.unite`.")
        requester = str(req.get("requester_id"))
        civ_a = await asyncio.to_thread(self._civ, requester)
        civ_b = await asyncio.to_thread(self._civ, uid)
        if not civ_a or not civ_b:
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, "❌ One of you no longer has a civilization."
        for civ, who in ((civ_a, "They are"), (civ_b, "You are")):
            if len(((civ.get("union") or {}).get("members")) or []) >= 2:
                ref.update({"status": "expired", "resolved_at": now_iso()})
                return False, (f"❌ {who} already in a union — "
                               "`.leave` it first.")
        members = [requester, uid]
        agg = await asyncio.to_thread(
            self._combine_aggregates,
            await asyncio.to_thread(self._aggregate, [requester]),
            await asyncio.to_thread(self._aggregate, [uid]), members)
        union = {"id": request_id, "name": req["new_country"],
                 "members": members, "created_at": now_iso()}
        # Union identity: first member (requester first) who has a
        # colour/flag lends it to the whole union.
        identity = {}
        for field in ("map_color", "flag_image_b64", "flag_format"):
            for civ in (civ_a, civ_b):
                if civ.get(field):
                    identity[field] = civ[field]
                    break
        await asyncio.to_thread(
            self._write_union, members, union, agg, identity)
        ref.update({"status": "accepted", "resolved_at": now_iso()})
        return True, (f"🤝 **{req['new_country']}** is born! "
                      f"**{civ_a.get('name')}** + **{civ_b.get('name')}** "
                      "now share one country, economy, military, "
                      "population and territory. `.status` / `.map` "
                      "show the union; `.leave` splits it (500 gold).")

    async def _decline_union(self, request_id, actor_id):
        uid = str(actor_id)
        ref = await asyncio.to_thread(
            self._proposal, "union_requests", request_id)
        snap = ref.get()
        if not snap.exists:
            return False, "❌ Union request not found."
        req = snap.to_dict() or {}
        if req.get("status") != "pending":
            return False, "❌ That union request was already answered."
        if req.get("target_id") != uid:
            return False, "❌ That union request isn't addressed to you."
        ref.update({"status": "declined", "resolved_at": now_iso()})
        return True, "❌ Union request declined. Nothing changed."

    @commands.hybrid_command(name="unite")
    @commands.cooldown(1, 10, commands.BucketType.user)
    async def unite(self, ctx, member: str = None, *,
                    new_country: str = None):
        """Propose uniting with another player as one country."""
        if member is None:
            return await ctx.send(
                "❌ Usage: `.unite @player [new country name]`")
        if isinstance(member, str) and new_country:
            # ".unite Kingdom of Prussia New Name": member arrives
            # as "Kingdom"; recombine by longest nation name.
            from bot import bot_countries as _bc
            _civ0, _rest = await asyncio.to_thread(
                _bc.match_name_prefix, self.db,
                f"{member} {new_country}")
            if _civ0 is not None:
                member = _civ0.get("name")
                new_country = _rest or None
        if isinstance(member, str):
            from bot import bot_countries as _bc
            _tid, _civ = await asyncio.to_thread(
                _bc.resolve_target, self.db, member)
            if not _tid:
                _hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, member)
                return await ctx.send(
                    "❌ No civilization by that name." + _hint)
            if _civ is not None and _bc.is_bot(_civ):
                return await ctx.send(
                    f"🤖 **{_civ.get('name')}** is a bot country — "
                    "bots can't unite (no second leader). Ally with "
                    f"them instead: `.ally {_civ.get('name')} "
                    "Iron Pact`.")
            member = _bc._BotMember(_civ) if _civ else member
            if isinstance(member, str):
                return await ctx.send(
                    "❌ Use `.unite @player` for that nation.")
        uid, target = str(ctx.author.id), str(member.id)
        if uid == target:
            return await ctx.send("❌ You can't unite with yourself.")
        civ_a = await asyncio.to_thread(self._civ, uid)
        civ_b = await asyncio.to_thread(self._civ, target)
        if not civ_a:
            return await ctx.send(
                "❌ You need a civilization first! Use `.start <name>`.")
        if not civ_b:
            return await ctx.send(
                f"❌ {member.mention} doesn't have a civilization yet.")
        for civ, who in ((civ_a, "You are"), (civ_b, "They are")):
            if len(((civ.get("union") or {}).get("members")) or []) >= 2:
                return await ctx.send(
                    f"❌ {who} already in a union — `.leave` it first.")
        pending = await asyncio.to_thread(self._pending_union_requests)
        for _rid, req in pending:
            pair = {req.get("requester_id"), req.get("target_id")}
            if pair == {uid, target} and not self._request_expired(req):
                return await ctx.send(
                    "⏳ There's already a pending union request between "
                    "you two — answer it with `.acceptunite` / "
                    "`.declineunite` (expires in 24h).")
        name = (new_country or "").strip() or \
            f"{civ_a.get('name', 'A')} & {civ_b.get('name', 'B')}"
        name = name[:50]
        if len(name) < 2:
            return await ctx.send(
                "❌ The new country name must be 2-50 characters.")
        req_id = await self.bot.adb.create_document("union_requests", {
            "requester_id": uid, "target_id": target,
            "new_country": name, "status": "pending",
            "created_at": now_iso()})
        gold = sum((c.get("resources") or {}).get("gold", 0)
                   for c in (civ_a, civ_b))
        pop = sum((c.get("population") or {}).get("citizens", 0)
                  for c in (civ_a, civ_b))
        soldiers = sum((c.get("military") or {}).get("soldiers", 0)
                       for c in (civ_a, civ_b))
        land = await asyncio.to_thread(
            lambda: self._own_land(uid) + self._own_land(target))
        embed = discord.Embed(
            title=f"🤝 Union proposal: {name}",
            description=(
                f"{ctx.author.mention} (**{civ_a.get('name')}**) proposes "
                f"uniting with {member.mention} (**{civ_b.get('name')}**) "
                f"as one country: **{name}**.\n\n"
                "Accepting merges your economy, military, population "
                "and territory into one shared nation (both of you "
                "lead it). Either leader can `.leave` later for "
                "500 gold, splitting everything equally.\n\n"
                f"Combined: 🪙 {gold:,} gold · 👥 {pop:,} citizens · "
                f"⚔️ {soldiers:,} soldiers · 🗺️ {land:,} km²\n"
                f"{member.mention}, use the buttons below or "
                f"`.acceptunite` / `.declineunite`. "
                "Expires in 24 hours."),
            color=0x2f9e44)
        view = UnionProposalView(self, req_id, target)
        view.message = await ctx.send(
            f"{member.mention} — union proposal!", embed=embed, view=view)
        try:
            await member.send(
                f"🤝 **{civ_a.get('name')}** proposed uniting with "
                f"**{civ_b.get('name')}** as **{name}** in "
                f"{getattr(ctx.guild, 'name', 'the server')}. "
                "Accept with `.acceptunite` there (expires in 24h).")
        except Exception:
            pass  # DMs closed: the channel ping above still lands.

    @commands.hybrid_command(name="acceptunite")
    async def accept_unite(self, ctx, request_id: str = None):
        """Accept a union request (latest pending one if no id given)."""
        rid, _req = await self._find_request(ctx, request_id, "accept")
        if rid is None:
            return
        _ok, message = await self._accept_union(rid, ctx.author.id)
        await ctx.send(message)

    @commands.hybrid_command(name="declineunite")
    async def decline_unite(self, ctx, request_id: str = None):
        """Decline a union request (latest pending one if no id given)."""
        rid, _req = await self._find_request(ctx, request_id, "decline")
        if rid is None:
            return
        _ok, message = await self._decline_union(rid, ctx.author.id)
        await ctx.send(message)

    def _leave_union_txn(self, uid, members):
        """Split the shared pool and leave, in one transaction.

        The split is computed from member docs re-read inside the
        transaction: a concurrent spend/earn by another leader
        between the old aggregate snapshot and the split writes
        used to be clobbered (or double-counted) by the stale
        whole-dict writes. Returns a result dict for messaging.
        """
        uid=str(uid)
        members=list(dict.fromkeys(str(m) for m in members))
        land={m: int(self._own_land(m)) for m in members}

        def restore_name(member_civ):
            return ((member_civ or {}).get("original_union_name")
                    or "Independent Nation")

        def _mutate(docs):
            fetched={m: docs.get(("civilizations", m)) for m in members}
            if any(civ is None for civ in fetched.values()):
                return ({"status": "missing"}, [])
            union=fetched[uid].get("union")
            current=[str(m) for m in
                     ((union or {}).get("members") or [])
                     ] if isinstance(union, dict) else []
            if set(current)!=set(members) or uid not in current:
                return ({"status": "changed"}, [])
            shared=self._aggregate_from(fetched)
            gold=self._num((shared.get("resources") or {}).get("gold"))
            if gold < UNION_FINE:
                return ({"status": "insufficient", "gold": gold}, [])
            count=len(members)
            remaining=[m for m in members if m!=uid]

            def split(field):
                total=shared.get(field) or {}
                mine, rest={}, {}
                for key, value in total.items():
                    if isinstance(value, (int, float)) \
                            and not isinstance(value, bool) \
                            and key!="tech_level":
                        mine[key]=int(value)//count
                        rest[key]=int(value)-mine[key]
                    else:
                        mine[key]=rest[key]=value
                return mine, rest

            my_res, rest_res=split("resources")
            my_res["gold"]=max(0, my_res.get("gold", 0)-UNION_FINE)
            my_mil, rest_mil=split("military")
            my_pop=dict(shared.get("population") or {})
            rest_pop=dict(my_pop)
            for key in ("citizens", "employed"):
                total=int(self._num(my_pop.get(key)))
                my_pop[key]=total//count
                rest_pop[key]=total-my_pop[key]
            my_pop["employed"]=min(my_pop["employed"], my_pop["citizens"])
            rest_pop["employed"]=min(rest_pop["employed"],
                                     rest_pop["citizens"])
            writes=[("update", "civilizations", uid, {
                "union": None, "leaders": [uid],
                "name": restore_name(fetched[uid]),
                "original_union_name": None,
                "resources": my_res, "military": my_mil,
                "population": my_pop,
                "territory.land_size": land[uid],
                "last_active": now_iso()})]
            if len(remaining)>=2:
                new_union={**union, "members": remaining}
                for m in remaining:
                    writes.append(("update", "civilizations", m, {
                        "resources": deepcopy(rest_res),
                        "military": deepcopy(rest_mil),
                        "population": deepcopy(rest_pop),
                        "union": new_union, "leaders": remaining,
                        "territory.land_size": int(sum(
                            land[x] for x in remaining)),
                        "last_active": now_iso()}))
            elif remaining:  # last member: union dissolves for them too
                m=remaining[0]
                writes.append(("update", "civilizations", m, {
                    "union": None, "leaders": [m],
                    "name": restore_name(fetched[m]),
                    "original_union_name": None,
                    "resources": rest_res, "military": rest_mil,
                    "population": rest_pop,
                    "territory.land_size": land[m],
                    "last_active": now_iso()}))
            return ({"status": "left", "remaining": remaining,
                     "union_name": union.get("name", "the union"),
                     "restored": restore_name(fetched[uid])}, writes)

        ok, result=self.db.transact_documents(
            [("civilizations", m) for m in members], _mutate)
        if ok and isinstance(result, dict) \
                and result.get("status")=="left":
            self._invalidate(members)
        return result if ok and isinstance(result, dict) \
            else {"status": "failed"}

    @commands.hybrid_command(name="leave")
    async def leave_union(self, ctx):
        """Leave your union: 500 gold fine, everything splits equally."""
        uid = str(ctx.author.id)
        civ = await asyncio.to_thread(self._civ, uid)
        union = (civ or {}).get("union") or {}
        members = [str(m) for m in union.get("members") or []] \
            if isinstance(union, dict) else []
        if len(members) < 2:
            return await ctx.send("❌ You aren't in a union.")
        result = await asyncio.to_thread(
            self._leave_union_txn, uid, members)
        if result.get("status") == "insufficient":
            return await ctx.send(
                f"❌ Leaving costs **{UNION_FINE} gold** from the shared "
                f"pool — you only have {result.get('gold', 0):,}.")
        if result.get("status") != "left":
            return await ctx.send(
                "❌ The union changed while you were leaving — "
                "nothing was split. Try again.")
        fate = ("The union continues without you."
                if len(result["remaining"]) >= 2 else
                "The union is dissolved; both nations are independent "
                "again with their old names back.")
        await ctx.send(
            f"🚪 You left **{result['union_name']}** and paid "
            f"the **{UNION_FINE} gold** fine. Resources, population and "
            f"military split equally; your provinces stay yours. "
            f"{fate} You're **{result['restored']}** again.")


    # ------------------------------------------------------------------
    # Annex proposals: .annex / .acceptannex / .declineannex
    # Same standard as .unite: target-only Accept/Decline buttons +
    # ping + DM attempt, 24h expiry, no-arg accept/decline (latest
    # pending), duplicate guard, and a stale-state recheck on accept
    # (territory still the target's, both civs still exist, target
    # not now in a union). Only the province transfers — no
    # resources, population or military move with it.
    # ------------------------------------------------------------------
    ANNEX_REQUEST_TTL_HOURS = 24

    def _pending_annex_requests(self):
        try:
            docs = self.db.client.collection("annex_requests").stream()
            return [(snap.id, snap.to_dict() or {}) for snap in docs
                    if (snap.to_dict() or {}).get("status") == "pending"]
        except Exception:
            logger.exception("annex request scan failed")
            return []

    def _annex_expired(self, req):
        try:
            created = datetime.fromisoformat(req.get("created_at") or "")
        except ValueError:
            return False
        age = datetime.now(timezone.utc).replace(tzinfo=None) - created
        return age.total_seconds() > self.ANNEX_REQUEST_TTL_HOURS * 3600

    async def _find_annex_request(self, ctx, request_id, verb):
        """Resolve by id, or the caller's latest pending request."""
        uid = str(ctx.author.id)
        pending = await asyncio.to_thread(self._pending_annex_requests)
        if request_id:
            for rid, req in pending:
                if rid == request_id:
                    if req.get("target_id") != uid:
                        await ctx.send("❌ That annex request isn't "
                                       "addressed to you.")
                        return None, None
                    return rid, req
            await ctx.send("❌ Annex request not found (it may have "
                           "expired or already been answered).")
            return None, None
        mine = [(rid, req) for rid, req in pending
                if req.get("target_id") == uid
                and not self._annex_expired(req)]
        if not mine:
            await ctx.send(f"❌ You have no pending annex request "
                           f"to {verb}.")
            return None, None
        if len(mine) > 1:
            lines = "\n".join(
                f"• `{rid}` — **{req.get('territory')}** to "
                f"<@{req.get('requester_id')}>" for rid, req in mine)
            await ctx.send(
                f"You have {len(mine)} pending annex requests:\n"
                f"{lines}\nUse `.{verb}annex <request id>`.")
            return None, None
        return mine[0]

    async def _accept_annex(self, request_id, actor_id):
        """Returns (ok, message). Shared by command + buttons."""
        uid = str(actor_id)
        ref = await asyncio.to_thread(
            self._proposal, "annex_requests", request_id)
        snap = ref.get()
        if not snap.exists:
            return False, "❌ Annex request not found."
        req = snap.to_dict() or {}
        if req.get("status") != "pending":
            return False, "❌ That annex request was already answered."
        if req.get("target_id") != uid:
            return False, "❌ That annex request isn't addressed to you."
        if self._annex_expired(req):
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, ("⌛ That annex request expired (24h limit). "
                           "Ask them to send a new `.annex`.")
        territory = req.get("territory")
        requester = str(req.get("requester_id"))
        # Stale-state recheck: everything the proposal assumed must
        # still hold, or nothing moves.
        owner = await self.bot.adb.get_territory_owner(territory)
        if str(owner) != uid:
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, (f"❌ You no longer own **{territory}**, so "
                           "the request expired. Nothing changed.")
        civ_req = await asyncio.to_thread(self._civ, requester)
        civ_tgt = await asyncio.to_thread(self._civ, uid)
        if not civ_req or not civ_tgt:
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, "❌ One of you no longer has a civilization."
        tgt_members = ((civ_tgt.get("union") or {}).get("members")) or []
        if len(tgt_members) >= 2:
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, ("❌ You're in a union now — one member "
                           "can't give away union territory. "
                           "Nothing changed.")
        req_members = ((civ_req.get("union") or {}).get("members")) or []
        if uid in [str(m) for m in req_members]:
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, ("❌ You're in the same union now — the "
                           "territory is already shared.")
        if not await self.bot.adb.conquer_territory(
                requester, uid, territory):
            return False, ("❌ The territory transfer failed. "
                           "Nothing was changed.")

        def _sync_land():
            # conquer_territory moves ownership but not the cached
            # territory.land_size display totals.
            for who in (requester, uid):
                members = self._members(who)
                total = sum(self._own_land(m)
                            for m in (members if len(members) >= 2
                                      else [who]))
                self._ref(who).update(
                    {"territory.land_size": int(total),
                     "last_active": now_iso()})
            self._invalidate([requester, uid])
            self.db.invalidate_bulk_cache("territories")

        await asyncio.to_thread(_sync_land)
        ref.update({"status": "accepted", "resolved_at": now_iso()})
        return True, (f"🗺️ **{territory}** has been peacefully "
                      f"annexed by **{civ_req.get('name', 'Unknown')}** "
                      f"(<@{requester}>) from "
                      f"**{civ_tgt.get('name', 'Unknown')}**. Only the "
                      "province transferred — no resources, population "
                      "or military moved.")

    async def _decline_annex(self, request_id, actor_id):
        uid = str(actor_id)
        ref = await asyncio.to_thread(
            self._proposal, "annex_requests", request_id)
        snap = ref.get()
        if not snap.exists:
            return False, "❌ Annex request not found."
        req = snap.to_dict() or {}
        if req.get("status") != "pending":
            return False, "❌ That annex request was already answered."
        if req.get("target_id") != uid:
            return False, "❌ That annex request isn't addressed to you."
        if self._annex_expired(req):
            ref.update({"status": "expired", "resolved_at": now_iso()})
            return False, "⌛ That annex request had already expired."
        ref.update({"status": "declined", "resolved_at": now_iso()})
        return True, (f"❌ Annexation of **{req.get('territory')}** "
                      "declined. Nothing changed.")

    @commands.hybrid_command(name="annex")
    @commands.cooldown(1, 10, commands.BucketType.user)
    async def annex(self, ctx, *, country: str = None):
        """Annex: victory settlement vs a nation, or propose
        peacefully annexing another player's province."""
        # Victory settlement: .annex <nation> [n|half|all] while
        # at war -> Annex/Puppet/Liberate choice screen.
        _wg_cog = self.bot.get_cog("WarGoalsCog")
        if _wg_cog is not None:
            if not country or not country.strip():
                # Any ongoing war? Show its settlement screen.
                _wars = await self.bot.adb.get_wars(
                    str(ctx.author.id), "ongoing",
                    resolve_names=False)
                _mine = [w for w in (_wars or [])
                         if str(ctx.author.id) in (
                             str(w.get("attacker_id")),
                             str(w.get("defender_id")))]
                if _mine:
                    _w = _mine[0]
                    _opp = (_w.get("defender_id")
                            if str(_w.get("attacker_id"))
                            == str(ctx.author.id)
                            else _w.get("attacker_id"))
                    return await _wg_cog.show_settlement(ctx, _opp)
            else:
                _parts = country.rsplit(None, 1)
                _amt = None
                _name = country
                if len(_parts) == 2 and (
                        _parts[1].lower() in ("all", "half")
                        or _parts[1].isdigit()):
                    _name = _parts[0]
                    _amt = None if _parts[1].lower() == "all" else \
                        "half" if _parts[1].lower() == "half" \
                        else int(_parts[1])
                _tid, _tciv = await _wg_cog._resolve(_name)
                if _tid and await asyncio.to_thread(
                        _wg_cog._war_between,
                        str(ctx.author.id), _tid):
                    if len(_parts) == 2 and (
                            _amt is not None
                            or _parts[1].lower() == "all"):
                        return await ctx.send(
                            await _wg_cog._do_annex(
                                str(ctx.author.id), _tid, _amt))
                    return await _wg_cog.show_settlement(ctx, _tid)
        if not country or not country.strip():
            return await ctx.send(
                "❌ Usage: `.annex <province>` — e.g. `.annex Spain`. "
                "The owner gets Accept/Decline buttons; only the "
                "province transfers. At war? `.annex <nation>` "
                "opens the victory settlement.")
        uid = str(ctx.author.id)
        civ = await asyncio.to_thread(self._civ, uid)
        if not civ:
            return await ctx.send(
                "❌ You need a civilization first! Use `.start <name>`.")
        q = country.strip().lower()
        from bot.regions import resolve_province
        province = resolve_province(country.strip()) or next(
            (p for p in PROVINCE_TO_SUBREGION
             if p.lower() == q), None)
        if province is None:
            matches = [p for p in PROVINCE_TO_SUBREGION
                       if q in p.lower()]
            if len(matches) == 1:
                province = matches[0]
            elif len(matches) > 1:
                return await ctx.send(
                    "❌ Ambiguous province — did you mean "
                    + ", ".join(f"**{m}**" for m in matches[:6])
                    + "? Use the full name, e.g. `.annex Spain`.")
        if not province:
            return await ctx.send(
                f"❌ No province called **{country.strip()}**. "
                "Check `.map` / `.territories` for exact names.")
        owner = await self.bot.adb.get_territory_owner(province)
        if not owner:
            return await ctx.send(
                f"❌ Nobody owns **{province}** — claim it with "
                "`.expand` instead of annexing.")
        owner = str(owner)
        members = await asyncio.to_thread(self._members, uid)
        if owner == uid or owner in members:
            return await ctx.send(
                f"❌ **{province}** is already yours"
                + (" (shared with your union)." if owner != uid else "."))
        target_civ = await asyncio.to_thread(self._civ, owner)
        if not target_civ:
            return await ctx.send(
                f"❌ The owner of **{province}** no longer has a "
                "civilization.")
        tgt_members = ((target_civ.get("union") or {})
                       .get("members")) or []
        if len(tgt_members) >= 2:
            return await ctx.send(
                f"❌ **{province}** belongs to the union "
                f"**{target_civ.get('name', 'Unknown')}** — one member "
                "can't give away union territory.")
        pending = await asyncio.to_thread(self._pending_annex_requests)
        for _rid, req in pending:
            if (req.get("requester_id") == uid
                    and req.get("territory") == province
                    and not self._annex_expired(req)):
                return await ctx.send(
                    f"⏳ You already have a pending annex request for "
                    f"**{province}** — it expires in 24h if unanswered.")
        req_id = await self.bot.adb.create_document("annex_requests", {
            "requester_id": uid, "target_id": owner,
            "territory": province, "status": "pending",
            "created_at": now_iso()})
        from bot import bot_countries as _bc
        if _bc.is_bot(target_civ):
            import random as _random
            _tier = _bc.tier_of(target_civ)
            _core = province in _bc.core_provinces(
                target_civ.get("name"))
            _chance = 0.0 if _core else {
                "easy": 0.15, "medium": 0.07, "hard": 0.02}[_tier]
            _accept = _random.random() < _chance
            _ok, _msg = await (self._accept_annex(req_id, owner)
                               if _accept else
                               self._decline_annex(req_id, owner))
            return await ctx.send(
                f"🤖 {_bc.bot_label(target_civ)} "
                f"{'accepted' if _accept else 'rejected'} your "
                f"annexation of **{province}** "
                f"(**{_chance:.0%}** chance"
                + (", core homeland — never given away" if _core
                   else "") + f").\n{_msg}")
        area = PROVINCE_AREAS.get(province, 1000)
        embed = discord.Embed(
            title=f"📜 Annexation proposal: {province}",
            description=(
                f"{ctx.author.mention} (**{civ.get('name')}**) asks "
                f"<@{owner}> (**{target_civ.get('name', 'Unknown')}**) "
                f"to peacefully hand over **{province}** "
                f"({area:,} km²).\n\n"
                "Accepting transfers **only the province** — no "
                "resources, population or military move with it. "
                "Declining changes nothing.\n"
                f"<@{owner}>, use the buttons below or "
                "`.acceptannex` / `.declineannex`. "
                "Expires in 24 hours."),
            color=0x2f9e44)
        view = AnnexProposalView(self, req_id, owner)
        view.message = await ctx.send(
            f"<@{owner}> — annexation proposal!", embed=embed, view=view)
        try:
            user = self.bot.get_user(int(owner)) or \
                await self.bot.fetch_user(int(owner))
            await user.send(
                f"📜 **{civ.get('name')}** proposed annexing your "
                f"province **{province}** in "
                f"{getattr(ctx.guild, 'name', 'the server')}. "
                "Accept with `.acceptannex` there (expires in 24h).")
        except Exception:
            pass  # DMs closed: the channel ping above still lands.

    @commands.hybrid_command(name="acceptannex")
    async def accept_annex(self, ctx, request_id: str = None):
        """Accept an annex request (latest pending one if no id)."""
        rid, _req = await self._find_annex_request(
            ctx, request_id, "accept")
        if rid is None:
            return
        _ok, message = await self._accept_annex(rid, ctx.author.id)
        await ctx.send(message)

    @commands.hybrid_command(name="declineannex")
    async def decline_annex(self, ctx, request_id: str = None):
        """Decline an annex request (latest pending one if no id)."""
        rid, _req = await self._find_annex_request(
            ctx, request_id, "decline")
        if rid is None:
            return
        _ok, message = await self._decline_annex(rid, ctx.author.id)
        await ctx.send(message)

class UnionProposalView(discord.ui.View):
    """Accept/Decline buttons on a .unite proposal (target only)."""

    def __init__(self, cog, request_id, target_id):
        super().__init__(timeout=24 * 3600)
        self.cog = cog
        self.request_id = request_id
        self.target_id = str(target_id)
        self.message = None

    async def _resolve(self, interaction, accept):
        if str(interaction.user.id) != self.target_id:
            await interaction.response.send_message(
                "❌ This union proposal isn't for you.", ephemeral=True)
            return
        if accept:
            _ok, message = await self.cog._accept_union(
                self.request_id, interaction.user.id)
        else:
            _ok, message = await self.cog._decline_union(
                self.request_id, interaction.user.id)
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(view=self)
        await interaction.followup.send(message)
        self.stop()

    @discord.ui.button(label="Accept union", style=discord.ButtonStyle.success,
                       emoji="🤝")
    async def accept_button(self, interaction, button):
        await self._resolve(interaction, True)

    @discord.ui.button(label="Decline", style=discord.ButtonStyle.danger,
                       emoji="✖️")
    async def decline_button(self, interaction, button):
        await self._resolve(interaction, False)



class AnnexProposalView(discord.ui.View):
    """Accept/Decline buttons on an .annex proposal (target only)."""

    def __init__(self, cog, request_id, target_id):
        super().__init__(timeout=24 * 3600)
        self.cog = cog
        self.request_id = request_id
        self.target_id = str(target_id)
        self.message = None
        self.decided = False

    async def _resolve(self, interaction, accept):
        if str(interaction.user.id) != self.target_id:
            await interaction.response.send_message(
                "❌ This annex proposal isn't for you.", ephemeral=True)
            return
        if self.decided:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self.decided = True
        if accept:
            _ok, message = await self.cog._accept_annex(
                self.request_id, interaction.user.id)
        else:
            _ok, message = await self.cog._decline_annex(
                self.request_id, interaction.user.id)
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(view=self)
        await interaction.followup.send(message)
        self.stop()

    @discord.ui.button(label="Accept annexation",
                       style=discord.ButtonStyle.success, emoji="🗺️")
    async def accept_button(self, interaction, button):
        await self._resolve(interaction, True)

    @discord.ui.button(label="Decline", style=discord.ButtonStyle.danger,
                       emoji="✖️")
    async def decline_button(self, interaction, button):
        await self._resolve(interaction, False)


async def setup(bot):
    await bot.add_cog(UnionCommands(bot))