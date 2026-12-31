"""Dropship + niche company cog: .dropship / .corp dashboards.

Buttons/selects/modals primary, text args fallback. Author-only,
180s timeout. Logic in bot/dropship.py.
"""
import asyncio
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import dropship as ds
from bot.utils import create_embed
from bot.views import AuthorOnlyView


def _resolve(db, query, exclude=None):
    needle = (query or "").strip().lower()
    if not needle:
        return None
    civs = [c for c in (db.get_all_civilizations() or [])
            if c.get("name") and str(c.get("user_id")) != str(exclude)]
    for tier in (lambda n: n == needle,
                 lambda n: n.startswith(needle),
                 lambda n: needle in n):
        for civ in civs:
            if tier(str(civ["name"]).lower()):
                return civ
    return None


def store_embed(civ):
    store = ds.store_of(civ)
    tier = ds.STORE_TIERS[max(0, min(3, ds._int(store["tier"])))]
    logi = ds.LOGISTICS[max(0, min(3, ds._int(store["logistics"])))]
    lines = [f"🏪 **{tier[0]}** (x{tier[1]}) · 🚚 {logi[0]} "
             f"(x{logi[1]}, refunds {int(logi[2] * 100)}%)",
             f"📦 Slots {len(store['products'])}/{store['slots']} · "
             f"💰 **{ds.store_hourly(civ):,.1f} gold/hour** · "
             f"lifetime {ds._int(store.get('lifetime_earned')):,}g"]
    for p in store["products"]:
        lines.append(
            f"• **{p['name']}** {ds.NICHES.get(p['niche'], ('',))[0]} "
            f"hype {p['hype']} margin {p['margin']}% trend "
            f"{p['lifespan_h']}h → "
            f"{ds.product_hourly(civ, store, p):,.1f}g/h"
            + (f" (from {p.get('source_name')})"
               if str(p.get("source_id")) else ""))
    if not store["products"]:
        lines.append("No products — hit **Source New Product**!")
    sponsor = store.get("sponsor") or {}
    if sponsor.get("name"):
        lines.append(f"📣 Sponsor {sponsor['name']} x{sponsor.get('mult')}")
    comps = ds.companies_of(civ)
    if comps:
        lines.append("🏢 " + ", ".join(
            f"{ds.NICHES[c['niche']][0]} {c['name']}"
            for c in comps))
    lines.append("`.dropship collect` banks income · `.corp` companies")
    return create_embed("🛒 Dropshipping Storefront",
                        "\n".join(lines)[:4000])


def corp_embed(civ):
    policy = ds.policy_of(civ)
    lines = [f"🧾 Your nation: corporate tax **{policy['tax_rate']}%**"
             f" · import tariff **{policy['tariff_rate']}%**"
             + (f" · ⚔️ trade wars vs {len(policy['trade_wars'])} nation(s)"
                if policy["trade_wars"] else "")]
    comps = ds.companies_of(civ)
    for c in comps:
        staff = ", ".join(f"{r}:{v.get('name')}"
                          for r, v in (c.get("staff") or {}).items())
        lines.append(
            f"• {ds.NICHES[c['niche']][0]} **{c['name']}** "
            f"({c['kind'].upper()} in {c.get('host_name')}) "
            f"🏭x{c.get('factories', 0)}"
            + (f" 👥 {staff}" if staff else "")
            + (" 📈 IPO'd" if c.get("ipo_listing_id") else ""))
    if not comps:
        lines.append("No companies yet — one per niche: "
                     + ", ".join(ds.NICHES))
    lines.append("`.corp register <niche> [llc|corp] [in <nation>]` · "
                 "`.corp factory/hire/ipo <niche>` · "
                 "`.corp policy tax 10 tariff 20` · "
                 "`.corp tradewar <nation>` · "
                 "`.corp sabotage ddos|steal|smear <nation>` · "
                 "`.corp buy/sell <ticker> <amt>`")
    return create_embed("🏢 Company Empire", "\n".join(lines)[:4000])


class SourceModal(discord.ui.Modal, title="Source New Product"):
    product_name = discord.ui.TextInput(
        label="Product Name", max_length=80,
        placeholder="e.g. Sunset Lamp")
    pitch = discord.ui.TextInput(
        label="Product Pitch / Description", max_length=400,
        style=discord.TextStyle.paragraph,
        placeholder="Why will everyone buy this?")
    source = discord.ui.TextInput(
        label="Source nation (optional, tariffs apply)",
        max_length=60, required=False)

    def __init__(self, cog, uid):
        super().__init__()
        self.cog, self.uid = cog, str(uid)

    async def on_submit(self, interaction):
        await interaction.response.defer(ephemeral=True)
        result = await self.cog.source_product(
            self.uid, str(self.product_name), str(self.pitch),
            str(self.source or ""))
        await interaction.followup.send(result, ephemeral=True)


class DropshipView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog, self.uid = cog, str(author_id)
        self._build()

    def _build(self):
        self.clear_items()
        for label, cb, style in (
                ("🛒 Source New Product", self._source,
                 discord.ButtonStyle.success),
                ("💰 Collect", self._collect,
                 discord.ButtonStyle.primary),
                ("📣 Find Sponsor", self._sponsor,
                 discord.ButtonStyle.primary),
                ("✅ Accept Sponsor", self._accept,
                 discord.ButtonStyle.secondary)):
            btn = discord.ui.Button(label=label, style=style)
            btn.callback = cb
            self.add_item(btn)
        select = discord.ui.Select(
            placeholder="Manage Products / Upgrade / Logistics / Marketing",
            options=[
                discord.SelectOption(label="📦 Unlock product slot",
                                     value="slot"),
                discord.SelectOption(label="🏪 Upgrade store tier",
                                     value="store"),
                discord.SelectOption(label="🚚 Upgrade logistics",
                                     value="logistics"),
                discord.SelectOption(label="📣 Marketing: Ads blast",
                                     value="marketing:ads"),
                discord.SelectOption(label="🔥 Marketing: Viral",
                                     value="marketing:viral"),
                discord.SelectOption(label="🏟️ Marketing: Superbowl",
                                     value="marketing:superbowl"),
                discord.SelectOption(label="🏢 Company empire (.corp)",
                                     value="corp")])
        select.callback = self._select
        self.add_item(select)

    async def _refresh(self, interaction, text):
        civ = await asyncio.to_thread(
            self.cog.db.get_civilization, self.uid)
        await interaction.response.edit_message(
            content=text, embed=store_embed(civ) if civ else None,
            view=self)

    async def _source(self, interaction):
        await interaction.response.send_modal(
            SourceModal(self.cog, self.uid))

    async def _collect(self, interaction):
        r = await asyncio.to_thread(ds.collect, self.cog.db, self.uid)
        await self._refresh(interaction, self.cog.collect_text(r))

    async def _sponsor(self, interaction):
        r = await asyncio.to_thread(
            ds.sponsor_offer, self.cog.db, self.uid)
        if r.get("status") != "ok":
            await self._refresh(interaction, "❌ No civilization yet.")
            return
        o = r["offer"]
        await self._refresh(
            interaction,
            f"📣 **{o['name']}** ({o['kind']}): {o['pitch']} "
            f"Cost **{o['cost']:,}g**, x{o['mult']} income "
            f"{o['hours']}h, risk {o['risk']}%. Accept button!")

    async def _accept(self, interaction):
        r = await asyncio.to_thread(
            ds.accept_sponsor, self.cog.db, self.uid)
        await self._refresh(interaction, self.cog.sponsor_text(r))

    async def _select(self, interaction):
        value = interaction.data["values"][0]
        if value == "corp":
            civ = await asyncio.to_thread(
                self.cog.db.get_civilization, self.uid)
            await interaction.response.edit_message(
                content=None, embed=corp_embed(civ), view=self)
            return
        r = await asyncio.to_thread(
            ds.upgrade, self.cog.db, self.uid, value)
        await self._refresh(interaction, self.cog.upgrade_text(r))


class CorpView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=180)
        self.cog, self.uid = cog, str(author_id)
        select = discord.ui.Select(
            placeholder="Register company in a niche (LLC 1,000g)",
            options=[discord.SelectOption(
                label=f"{label} company", value=niche)
                for niche, (label, _b, _k) in ds.NICHES.items()])
        select.callback = self._register
        self.add_item(select)
        btn = discord.ui.Button(label="🛒 Open Dropship Store",
                                style=discord.ButtonStyle.success)
        btn.callback = self._store
        self.add_item(btn)

    async def _register(self, interaction):
        niche = interaction.data["values"][0]
        r = await asyncio.to_thread(
            ds.register_company, self.cog.db, self.uid, niche)
        civ = await asyncio.to_thread(
            self.cog.db.get_civilization, self.uid)
        text = (f"🏢 **{r['company']['name']}** registered!"
                if r.get("status") == "ok" else
                f"❌ {r.get('reason')} (niche taken / need gold)")
        await interaction.response.edit_message(
            content=text, embed=corp_embed(civ), view=self)

    async def _store(self, interaction):
        civ = await asyncio.to_thread(
            self.cog.db.get_civilization, self.uid)
        await interaction.response.edit_message(
            content=None, embed=store_embed(civ),
            view=DropshipView(self.cog, self.uid))


class DropshipCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # text helpers
    def collect_text(self, r):
        if r.get("status") != "ok":
            return "❌ You need a civilization first! `.start <name>`"
        return (f"💰 Collected **{r['net']:,}g** (gross {r['gross']:,}, "
                f"refunds -{r['refunds']:,}, tax -{r['tax']:,}, "
                f"tariff -{r['tariff']:,}"
                + (f" → {r['host_name']} treasury"
                   if r["treasury"] else "")
                + f") · now {r['hourly']:,.1f}g/h")

    def sponsor_text(self, r):
        if r.get("status") != "ok":
            return f"❌ Sponsor: {r.get('reason')} — Find Sponsor first."
        event = {"controversy": "💀 PR CONTROVERSY! Multiplier tanked",
                 "viral_boom": "🚀 VIRAL BOOM!",
                 "smooth": "✅ Deal signed"}[r["event"]]
        return f"{event} **{r['offer']['name']}** x{r['mult']} income."

    def upgrade_text(self, r):
        if r.get("status") == "ok":
            return f"✅ **{r['label']}** for {r['cost']:,}g!"
        if r.get("reason") == "need_tier":
            return f"❌ Requires store tier: {r['need']}"
        if r.get("reason") == "insufficient":
            return f"❌ Costs {r['cost']:,}g (you have {r['gold']:,})."
        return f"❌ {r.get('reason')}"

    async def source_product(self, uid, name, pitch, source_query=""):
        ev = await asyncio.to_thread(ds.evaluate_product, name, pitch)
        if not ev["approved"]:
            return f"🚫 {ev['verdict']}"
        source_id = source_name = None
        if source_query:
            host = await asyncio.to_thread(
                _resolve, self.db, source_query)
            if host:
                source_id = str(host["user_id"])
                source_name = host.get("name")
        r = await asyncio.to_thread(
            ds.add_product, self.db, uid, ev, source_id, source_name)
        if r.get("status") == "ok":
            return (f"✅ **{ev['name']}** approved! "
                    f"{ds.NICHES[ev['niche']][0]} hype {ev['hype']}, "
                    f"margin {ev['margin']}%, trend {ev['lifespan_h']}h, "
                    f"sourced {r['cost']:,}g → "
                    f"**{r['hourly']:,.1f}g/hour**. {ev['verdict']}")
        return f"❌ {r.get('reason')} {r.get('cost', '')}"

    @commands.hybrid_command(
        name="dropship", aliases=["shop", "storefront"],
        description="Dropshipping store: source AI-judged products, "
                    "upgrades, sponsors, passive income")
    @app_commands.describe(
        query="collect · source <name> | <pitch> · upgrade "
              "slot/store/logistics · sponsor · accept (blank=dashboard)")
    async def dropship(self, ctx, *, query: Optional[str] = None):
        uid, text = str(ctx.author.id), (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()
        if action == "collect":
            r = await asyncio.to_thread(ds.collect, self.db, uid)
            await ctx.send(self.collect_text(r))
        elif action == "source":
            name, _, pitch = rest.partition("|")
            await ctx.send(await self.source_product(
                uid, name.strip(), pitch.strip() or name.strip()))
        elif action == "upgrade":
            r = await asyncio.to_thread(
                ds.upgrade, self.db, uid, rest.lower() or "slot")
            await ctx.send(self.upgrade_text(r))
        elif action == "marketing":
            r = await asyncio.to_thread(
                ds.upgrade, self.db, uid,
                f"marketing:{rest.lower() or 'ads'}")
            await ctx.send(self.upgrade_text(r))
        elif action == "sponsor":
            r = await asyncio.to_thread(ds.sponsor_offer, self.db, uid)
            if r.get("status") == "ok":
                o = r["offer"]
                await ctx.send(
                    f"📣 **{o['name']}** ({o['kind']}): {o['pitch']} "
                    f"Cost {o['cost']:,}g x{o['mult']} {o['hours']}h "
                    f"risk {o['risk']}% — `.dropship accept`")
            else:
                await ctx.send("❌ Need a civilization first.")
        elif action == "accept":
            r = await asyncio.to_thread(ds.accept_sponsor, self.db, uid)
            await ctx.send(self.sponsor_text(r))
        elif action == "remove":
            r = await asyncio.to_thread(ds.remove_product, self.db, uid,
                                        rest)
            await ctx.send("🗑️ Removed." if r.get("status") == "ok"
                           else "❌ No such product.")
        else:
            civ = await asyncio.to_thread(
                self.db.get_civilization, uid)
            if not civ:
                await ctx.send("❌ You need a civilization first! "
                               "`.start <name>`")
                return
            view = DropshipView(self, uid)
            msg = await ctx.send(embed=store_embed(civ), view=view)
            view.message = msg

    @commands.hybrid_command(
        name="corp", aliases=["empire"],
        description="Niche companies: register/factory/staff/IPO, "
                    "taxes, tariffs, trade wars, sabotage")
    @app_commands.describe(
        query="register <niche> [llc|corp] [in <nation>] · factory/"
              "hire/ipo <niche> · policy · tradewar · sabotage · "
              "buy/sell (blank=dashboard)")
    async def corp(self, ctx, *, query: Optional[str] = None):
        uid, text = str(ctx.author.id), (query or "").strip()
        parts = text.split()
        action = parts[0].lower() if parts else ""
        rest = " ".join(parts[1:])
        if action == "register" and len(parts) >= 2:
            niche = parts[1].lower()
            kind = "corp" if "corp" in parts[2:3] else "llc"
            host_id = host_name = None
            if " in " in f" {rest} ":
                host = await asyncio.to_thread(
                    _resolve, self.db, rest.split(" in ", 1)[1])
                if host:
                    host_id, host_name = str(host["user_id"]), \
                        host.get("name")
            r = await asyncio.to_thread(
                ds.register_company, self.db, uid, niche, kind, None,
                host_id, host_name)
            await ctx.send(
                f"🏢 **{r['company']['name']}** ({kind.upper()} in "
                f"{r['company']['host_name']}) registered "
                f"{r['cost']:,}g! One company per niche — collect "
                f"more niches!" if r.get("status") == "ok"
                else f"❌ {r.get('reason')} — niches: "
                     + ", ".join(ds.NICHES))
        elif action == "factory" and len(parts) >= 2:
            r = await asyncio.to_thread(
                ds.build_factory, self.db, uid, parts[1].lower())
            await ctx.send(
                f"🏭 Factory #{r['company']['factories']} built — "
                f"sourcing cheaper + B2B 4g/h each."
                if r.get("status") == "ok" else f"❌ {r.get('reason')}")
        elif action == "hire" and len(parts) >= 3:
            r = await asyncio.to_thread(
                ds.hire_staff, self.db, uid, parts[1].lower(),
                parts[2].lower(),
                " ".join(parts[3:]) or None)
            await ctx.send(
                f"👔 **{r['exec']['name']}** hired as "
                f"{ds.STAFF_ROLES[r['role']][0]} "
                f"({ds.STAFF_ROLES[r['role']][2]})."
                if r.get("status") == "ok" else f"❌ {r.get('reason')}")
        elif action == "ipo" and len(parts) >= 2:
            r = await asyncio.to_thread(
                ds.ipo, self.db, uid, parts[1].lower())
            await ctx.send(
                f"📈 **{r['listing']['name']}** IPO! "
                f"{r['listing']['ticker']} @ {r['listing']['price']}g, "
                f"max raise {r['max_raise']:,}g. Others: "
                f"`.corp buy {r['listing']['ticker']} 10`"
                if r.get("status") == "ok"
                else f"❌ {r.get('reason')} {r.get('need', '')}")
        elif action in ("buy", "sell") and len(parts) >= 3:
            from bot import living_economy as le
            listing = await asyncio.to_thread(
                le.resolve_listing, self.db, parts[1])
            if not listing:
                await ctx.send("❌ No such listing — `.market` lists.")
                return
            fn = le.buy_shares if action == "buy" else le.sell_shares
            r = await asyncio.to_thread(
                fn, self.db, uid, listing["id"],
                int(parts[2]) if parts[2].isdigit() else 0)
            await ctx.send(
                f"📈 {action.title()} {r['amount']} {r['ticker']} "
                f"for {r['gold']:,}g."
                if r.get("status") == "ok" else f"❌ {r.get('reason')}")
        elif action == "policy":
            tax = tariff = None
            for i, p in enumerate(parts):
                if p == "tax" and i + 1 < len(parts) \
                        and parts[i + 1].isdigit():
                    tax = int(parts[i + 1])
                if p == "tariff" and i + 1 < len(parts) \
                        and parts[i + 1].isdigit():
                    tariff = int(parts[i + 1])
            r = await asyncio.to_thread(
                ds.set_policy, self.db, uid, tax, tariff)
            p = r.get("policy") or {}
            await ctx.send(
                f"🧾 Your nation: tax **{p.get('tax_rate')}%**, "
                f"tariff **{p.get('tariff_rate')}%**. Companies "
                f"registered/sourcing here pay your treasury.")
        elif action in ("tradewar", "peace") and rest:
            target = await asyncio.to_thread(_resolve, self.db, rest)
            if not target:
                await ctx.send("❌ No such nation.")
                return
            r = await asyncio.to_thread(
                ds.declare_trade_war, self.db, uid,
                str(target["user_id"]), target.get("name"),
                action == "peace")
            await ctx.send(
                f"🕊️ Trade war with {target['name']} ended."
                if action == "peace" else
                f"⚔️🧾 **TRADE WAR** on {target['name']}! "
                f"+{ds.TRADE_WAR_SURCHARGE}% tariffs on their goods.")
        elif action == "sabotage" and len(parts) >= 3:
            target = await asyncio.to_thread(
                _resolve, self.db, " ".join(parts[2:]))
            if not target:
                await ctx.send("❌ No such nation.")
                return
            r = await asyncio.to_thread(
                ds.sabotage, self.db, uid, str(target["user_id"]),
                parts[1].lower())
            await ctx.send(
                f"🕵️ {'✅ ' + r['effect'] if r['success'] else '❌ Failed'}"
                + (f" CAUGHT! Fine {r['fine']:,}g to "
                   f"{r['target_name']}." if r.get("caught") else "")
                if r.get("status") == "ok" else f"❌ {r.get('reason')}")
        else:
            civ = await asyncio.to_thread(
                self.db.get_civilization, uid)
            if not civ:
                await ctx.send("❌ You need a civilization first! "
                               "`.start <name>`")
                return
            view = CorpView(self, uid)
            msg = await ctx.send(embed=corp_embed(civ), view=view)
            view.message = msg
