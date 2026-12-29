"""Living economy cog: .market / .printgold / .inflation /
.forge / .appraiser / .appraise / .frontcompany.

Dot-first text; every command is hybrid (slash group placement
is the coordinator's — 7 commands, split across economy/
commerce). ``.market`` is the Apple-Stocks-style exchange
(commodities + company shares, chart PNG attached) and
REPLACES the old listings market; ``.stocks``/``.exchange``
are prefix aliases. Logic lives in bot/living_economy.py.
"""
import asyncio
import io
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import living_economy as _le
from bot.utils import create_embed

NO_CIV = "❌ You need a civilization first! Use `.start <name>`"
MARKET_HELP = (
    "`.market buy food 100` · `.market sell wood 50` · "
    "`.market chart stone 1w` · `.market ipo <province>` · "
    "`.market buy <ticker> 50` (shares) · "
    "`.market dividends`")


def _i(value):
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return "0"


def _f(value, places=2):
    try:
        return f"{float(value):,.{places}f}"
    except (TypeError, ValueError):
        return "0.00"


def _pct(value):
    try:
        return f"{float(value):+.2f}%"
    except (TypeError, ValueError):
        return "+0.00%"


def _wait(seconds):
    seconds = max(0, int(seconds or 0))
    if seconds >= 3600:
        return f"{seconds // 3600}h {(seconds % 3600) // 60}m"
    if seconds >= 60:
        return f"{seconds // 60}m"
    return f"{seconds}s"


def _amount(text):
    text = str(text or "").replace(",", "").strip().lower()
    multiplier = 1
    if text.endswith("k"):
        multiplier, text = 1000, text[:-1]
    return int(text) * multiplier if text.isdigit() else None


def _resolve_nation(db, query, exclude_id=None):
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


class LivingEconomyCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db

    # ------------------------------------------------------ market
    @commands.hybrid_command(
        name="market", aliases=["stocks", "exchange"],
        description="Living market: commodity + share prices, "
                    "charts, trading, IPOs, dividends")
    @app_commands.describe(
        query="buy/sell <food|wood|stone|ticker> <amount> · "
              "chart <target> [1d|1w|1m] · ipo <province> · "
              "dividends (blank = market + chart)")
    async def market(self, ctx, *, query: Optional[str] = None):
        """📈 .market — prices + chart. buy/sell/chart/ipo/
        dividends. (.stocks works too)"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()

        if action in ("buy", "sell"):
            await self._market_trade(ctx, uid, action, rest)
            return
        if action == "chart":
            await self._market_chart(ctx, uid, rest)
            return
        if action == "ipo":
            await self._market_ipo(ctx, uid, rest)
            return
        if action in ("dividends", "dividend", "claim"):
            result = await asyncio.to_thread(
                _le.claim_dividends, self.db, uid)
            if result.get("status") == "ok":
                lines = "\n".join(
                    f"• **{p.get('ticker')}** "
                    f"({_i(p.get('shares'))} shares, "
                    f"{_f(p.get('days'), 1)}d): "
                    f"+{_i(p.get('payout'))} gold"
                    for p in result.get("payouts") or [])
                await ctx.send(
                    f"💸 **Dividends paid: "
                    f"+{_i(result.get('total'))} gold** "
                    f"(balance {_i(result.get('gold'))})\n{lines}")
            elif result.get("reason") == "no_shares":
                await ctx.send(
                    "💸 No shares held — buy some: "
                    "`.market` lists companies, "
                    "`.market buy <ticker> 50`.")
            elif result.get("reason") == "no_civ":
                await ctx.send(NO_CIV)
            else:
                await ctx.send(
                    "💸 No dividends banked yet — they accrue "
                    "daily per share. Check back tomorrow: "
                    "`.market dividends`")
            return
        if action in ("shares", "portfolio", "holdings"):
            overview = await asyncio.to_thread(
                _le.market_overview, self.db, uid)
            await ctx.send(embed=self._portfolio_embed(overview))
            return
        if action in ("listings", "companies"):
            overview = await asyncio.to_thread(
                _le.market_overview, self.db, uid)
            lines = []
            for listing in overview.get("listings") or []:
                lines.append(
                    f"🏢 **{listing.get('ticker')}** "
                    f"{listing.get('name')} "
                    f"({listing.get('owner_name')}) — "
                    f"{_f(listing.get('price'))} gold/share, "
                    f"{_i(listing.get('float_remaining'))}/"
                    f"{_i(listing.get('float_total'))} float left"
                    + (" 💤 dormant" if listing.get("dormant")
                       else "")
                    + f" → `.market buy "
                      f"{listing.get('ticker')} 50`")
            await ctx.send(
                "\n".join(lines) if lines else
                "🏢 No companies listed yet — list yours: "
                "`.market ipo <province>` (needs a trade "
                "company: `.company charter <province>`)")
            return
        if text:
            await ctx.send(
                f"📈 Unknown market action **{head}**. "
                + MARKET_HELP)
            return
        await self._market_home(ctx, uid)

    async def _market_home(self, ctx, uid, featured=None,
                           range_label="1D"):
        overview = await asyncio.to_thread(
            _le.market_overview, self.db, uid)
        rows = overview.get("rows") or []
        if featured is None and rows:
            featured = max(rows, key=lambda r: abs(
                r.get("change_pct") or 0))
        lines = []
        for row in rows:
            emoji = _le.EMOJI.get(row.get("resource"), "🏢")
            lines.append(
                f"{emoji} **{row.get('ticker')}** "
                f"{row.get('name')} — "
                f"**{_f(row.get('price'))}** gold "
                f"({_pct(row.get('change_pct'))}) "
                f"`{row.get('sparkline')}`")
        event = overview.get("last_event")
        if event:
            lines.append(
                f"📰 {_le.EMOJI.get(event.get('resource'), '')} "
                f"{event.get('reason')} "
                f"({_pct(event.get('pct'))})")
        if overview.get("inflation"):
            lines.append(
                f"🔥 Your inflation: "
                f"**{_f(overview.get('inflation'), 1)}%** — "
                "buys cost more, sells pay less "
                "(`.inflation`)")
        embed = create_embed(
            "📈 The Market", "\n".join(lines) + "\n\n"
            + MARKET_HELP, discord.Color.green())
        self._add_portfolio_fields(embed, overview)
        file = None
        if featured:
            png = await asyncio.to_thread(
                _le.render_stock_chart,
                featured.get("name"), featured.get("ticker"),
                featured.get("history"),
                price=featured.get("price"),
                range_label=range_label, watchlist=rows,
                subtitle="NationBot Exchange")
            file = discord.File(io.BytesIO(png),
                                filename="market.png")
            embed.set_image(url="attachment://market.png")
        await ctx.send(embed=embed, file=file)

    def _add_portfolio_fields(self, embed, overview):
        portfolio = overview.get("portfolio") or []
        if portfolio:
            embed.add_field(
                name="🧺 Commodity portfolio",
                value="\n".join(
                    f"{_le.EMOJI.get(r.get('resource'), '')} "
                    f"{_i(r.get('amount'))} {r.get('resource')} "
                    f"@ avg {_f(r.get('avg_cost'))} → "
                    f"{_f(r.get('value'))} gold "
                    f"({_pct(r.get('pl_pct'))})"
                    for r in portfolio)
                + f"\nRealized P/L: "
                  f"{_f(overview.get('realized'))} gold",
                inline=False)
        shares = overview.get("shares") or []
        if shares:
            embed.add_field(
                name="🏢 Your shares",
                value="\n".join(
                    f"**{r.get('ticker')}** "
                    f"{_i(r.get('shares'))} @ avg "
                    f"{_f(r.get('avg_cost'))} → "
                    f"{_f(r.get('value'))} gold "
                    f"({_pct(r.get('pl_pct'))})"
                    for r in shares)
                + "\nCollect: `.market dividends`",
                inline=False)

    def _portfolio_embed(self, overview):
        embed = create_embed(
            "🧺 Portfolio",
            f"🪙 Gold: **{_i(overview.get('gold'))}** · "
            f"inflation {_f(overview.get('inflation'), 1)}%",
            discord.Color.gold())
        self._add_portfolio_fields(embed, overview)
        if not embed.fields:
            embed.description += (
                "\n\nNothing held yet — `.market buy food 100` "
                "or `.market buy <ticker> 50`.")
        return embed

    async def _market_chart(self, ctx, uid, rest):
        parts = rest.split()
        range_label = "1D"
        if parts and parts[-1].lower() in ("1d", "1w", "1m"):
            range_label = parts.pop().upper()
        target = " ".join(parts)
        if not target:
            await ctx.send(
                "📈 Usage: `.market chart <food|wood|stone|"
                "ticker|company> [1d|1w|1m]` — e.g. "
                "`.market chart stone 1w`")
            return
        overview = await asyncio.to_thread(
            _le.market_overview, self.db, uid)
        rows = overview.get("rows") or []
        needle = target.lower()
        featured = next(
            (r for r in rows
             if needle in (str(r.get("ticker", "")).lower(),
                           str(r.get("name", "")).lower(),
                           str(r.get("resource", "")).lower())),
            None) or next(
            (r for r in rows
             if needle in str(r.get("name", "")).lower()), None)
        if featured is None:
            await ctx.send(
                f"📈 Nothing called **{target}** on the "
                "market — `.market` shows what's trading.")
            return
        await self._market_home(ctx, uid, featured=featured,
                                range_label=range_label)

    async def _market_trade(self, ctx, uid, action, rest):
        parts = rest.split()
        amount = _amount(parts[-1]) if len(parts) >= 2 else None
        target = " ".join(parts[:-1]) if amount is not None \
            else ""
        if amount is None or not target:
            await ctx.send(
                f"📈 Usage: `.market {action} "
                f"<food|wood|stone|ticker> <amount>` — e.g. "
                f"`.market {action} food 100`")
            return
        resource = _le.normalize_resource(target)
        if resource:
            fn = (_le.buy_commodity if action == "buy"
                  else _le.sell_commodity)
            result = await asyncio.to_thread(
                fn, self.db, uid, resource, amount)
            await self._trade_reply(ctx, result, action)
            return
        listing = await asyncio.to_thread(
            _le.resolve_listing, self.db, target)
        if listing is None:
            await ctx.send(
                f"📈 **{target}** isn't a resource or a listed "
                "company — `.market` shows both, "
                "`.market listings` for shares.")
            return
        fn = _le.buy_shares if action == "buy" \
            else _le.sell_shares
        result = await asyncio.to_thread(
            fn, self.db, uid, listing["id"], amount)
        await self._share_reply(ctx, result, action)

    async def _trade_reply(self, ctx, result, action):
        if result.get("status") == "ok":
            emoji = _le.EMOJI.get(result.get("resource"), "")
            verb = "Bought" if action == "buy" else "Sold"
            await ctx.send(
                f"{emoji} **{verb} {_i(result.get('amount'))} "
                f"{result.get('resource')}** @ "
                f"{_f(result.get('price'))} = "
                f"**{_i(result.get('gold'))} gold** "
                f"(balance {_i(result.get('gold_balance'))}, "
                f"stock {_i(result.get('stock'))}). "
                f"Price now {_f(result.get('new_price'))}. "
                "`.market` for the board.")
            return
        msgs = {
            "no_civ": NO_CIV,
            "bad_amount":
                f"📈 Trade {_le.MIN_TRADE}–"
                f"{_i(_le.MAX_TRADE)} units — "
                f"`.market {action} food 100`",
            "insufficient_gold":
                f"🪙 That costs **{_i(result.get('cost'))} "
                f"gold** (you have {_i(result.get('gold'))}). "
                "Smaller: `.market buy food 50`, or earn: "
                "`.tax`",
            "insufficient_goods":
                f"🧺 You only hold "
                f"{_i(result.get('have'))} "
                f"{result.get('resource')}. Sell that many: "
                f"`.market sell {result.get('resource')} "
                f"{result.get('have')}`",
        }
        await ctx.send(msgs.get(
            result.get("reason"),
            "📈 Trade failed — `.market` for prices."))

    async def _share_reply(self, ctx, result, action):
        if result.get("status") == "ok":
            holding = result.get("holding") or {}
            verb = "Bought" if action == "buy" else "Sold"
            await ctx.send(
                f"🏢 **{verb} {_i(result.get('amount'))} "
                f"{result.get('ticker')}** shares @ "
                f"{_f(result.get('price'))} = "
                f"**{_i(result.get('gold'))} gold** "
                f"(balance {_i(result.get('gold_balance'))}, "
                f"you hold {_i(holding.get('shares'))}, "
                f"{_i(result.get('float_remaining'))} float "
                "left). Dividends: `.market dividends`")
            return
        msgs = {
            "no_civ": NO_CIV,
            "own_company":
                "🏢 That's your own company — you already "
                "hold the retained shares. `.market listings`",
            "float_exhausted":
                f"🏢 Only {_i(result.get('float_remaining'))} "
                f"{result.get('ticker')} shares left in the "
                "float. Buy fewer.",
            "insufficient_gold":
                f"🪙 That costs **{_i(result.get('cost'))} "
                f"gold** (you have {_i(result.get('gold'))}). "
                "Buy fewer shares.",
            "insufficient_shares":
                f"🏢 You hold {_i(result.get('have'))} shares "
                "— sell that many or fewer: "
                "`.market shares`",
            "owner_illiquid":
                f"🏢 **{result.get('owner_name')}** can't fund "
                f"the buyback right now (their gold: "
                f"{_i(result.get('owner_gold'))}, owed "
                f"{_i(result.get('proceeds'))}). Try a "
                "smaller sale later.",
            "bad_amount":
                f"🏢 Trade 1–{_i(_le.SHARES_TOTAL)} shares — "
                f"`.market {action} <ticker> 50`",
        }
        await ctx.send(msgs.get(
            result.get("reason"),
            "🏢 Share trade failed — `.market listings`"))

    async def _market_ipo(self, ctx, uid, rest):
        parts = rest.split()
        float_pct = _le.IPO_FLOAT_DEFAULT
        if len(parts) >= 2 and parts[-1].isdigit():
            float_pct = int(parts.pop())
        province = " ".join(parts)
        if not province:
            await ctx.send(
                "🏢 Usage: `.market ipo <province> [float%]` — "
                "lists your trade company there (default 30% "
                "float). Charter one first: "
                "`.company charter <province>`")
            return
        result = await asyncio.to_thread(
            _le.ipo, self.db, uid, province, float_pct)
        if result.get("status") == "ok":
            listing = result.get("listing") or {}
            await ctx.send(
                f"🔔 **IPO! {listing.get('name')} "
                f"({listing.get('ticker')}) lists at "
                f"{_f(listing.get('price'))} gold/share** — "
                f"{_i(listing.get('float_total'))} shares "
                f"({float_pct}% float) on sale; a sellout "
                f"raises you **{_i(result.get('max_raise'))} "
                "gold**. Keep a gold reserve: sell-backs are "
                "funded by you. Watch it: `.market chart "
                f"{listing.get('ticker')}`")
            return
        msgs = {
            "no_civ": NO_CIV,
            "no_company":
                "🏢 No trade company there. Yours: "
                + (", ".join(result.get("provinces") or [])
                   or "none — `.company charter <province>` "
                      "first"),
            "already_listed":
                "🏢 Already listed — `.market listings`",
            "bad_float":
                f"🏢 Float must be {_le.IPO_FLOAT_MIN}–"
                f"{_le.IPO_FLOAT_MAX}% — `.market ipo "
                "<province> 30`",
        }
        await ctx.send(msgs.get(
            result.get("reason"), "🏢 IPO failed — `.market`"))

    @market.autocomplete("query")
    async def market_autocomplete(self, interaction, current):
        try:
            needle = (current or "").lower()
            options = ["buy food 100", "sell food 100",
                       "buy wood 100", "sell stone 100",
                       "chart food 1w", "chart wood 1w",
                       "chart stone 1w", "ipo ", "dividends",
                       "shares", "listings"]
            return [app_commands.Choice(name=o, value=o)
                    for o in options if needle in o][:25]
        except Exception:
            return []

    # --------------------------------------------------- printgold
    @commands.hybrid_command(
        name="printgold",
        description="Print gold (100-5000) — inflation rises, "
                    "decays over time")
    @app_commands.describe(amount="Gold to print (100-5000)")
    async def printgold(self, ctx,
                        amount: Optional[str] = None):
        """🖨️ .printgold <100-5000> — mint gold, pay in
        inflation. Blank = your inflation status."""
        uid = str(ctx.author.id)
        parsed = _amount(amount) if amount else None
        if amount and parsed is None:
            await ctx.send(
                f"🖨️ Usage: `.printgold <{_le.PRINT_MIN}–"
                f"{_i(_le.PRINT_MAX)}>` — e.g. "
                "`.printgold 1000` (+10% inflation)")
            return
        if parsed is None:
            status = await asyncio.to_thread(
                _le.settle_inflation, self.db, uid)
            if status.get("status") != "ok":
                await ctx.send(NO_CIV)
                return
            await ctx.send(
                f"🖨️ **{status.get('name')}** inflation: "
                f"**{_f(status.get('inflation'), 1)}%** "
                f"(printed {_i(status.get('printed_total'))} "
                "gold all-time). Print more: "
                "`.printgold 1000` — every 100 gold = +1% "
                "inflation, decaying ~1%/hour.")
            return
        result = await asyncio.to_thread(
            _le.print_gold, self.db, uid, parsed)
        if result.get("status") == "ok":
            penalty = result.get("happiness_penalty") or 0
            await ctx.send(
                f"🖨️💸 **Printed {_i(result.get('amount'))} "
                f"gold!** Balance {_i(result.get('gold'))}. "
                f"Inflation {_f(result.get('inflation_before'), 1)}"
                f"% → **{_f(result.get('inflation'), 1)}%** "
                "(market buys cost more, sells pay less; "
                "decays ~1%/hour)"
                + (f". 😡 Happiness −{penalty} — the people "
                   "smell the ink." if penalty else ".")
                + " Next print in "
                f"{_le.PRINT_COOLDOWN_HOURS}h.")
            return
        msgs = {
            "no_civ": NO_CIV,
            "range":
                f"🖨️ Print {_le.PRINT_MIN}–"
                f"{_i(_le.PRINT_MAX)} at a time — "
                "`.printgold 1000`",
            "cooldown":
                f"🖨️ Presses cooling down — print again in "
                f"**{_wait(result.get('wait_seconds'))}**. "
                f"Inflation now "
                f"{_f(result.get('inflation'), 1)}% "
                "(`.inflation`).",
        }
        await ctx.send(msgs.get(
            result.get("reason"), "🖨️ Printing failed."))

    # --------------------------------------------------- inflation
    @commands.hybrid_command(
        name="inflation",
        description="Inflation: yours, a nation's, and the "
                    "worst printers")
    @app_commands.describe(nation="Nation to inspect (blank "
                                  "= you + leaderboard)")
    async def inflation(self, ctx,
                        nation: Optional[str] = None):
        """🔥 .inflation [nation] — who printed too much?"""
        uid = str(ctx.author.id)
        if nation:
            target = await asyncio.to_thread(
                _resolve_nation, self.db, nation)
            if not target:
                await ctx.send(
                    f"🔥 No nation called **{nation}** — "
                    "`.inflation` for the leaderboard.")
                return
            status = await asyncio.to_thread(
                _le.settle_inflation, self.db,
                str(target.get("user_id")))
            await ctx.send(
                f"🔥 **{status.get('name')}** inflation: "
                f"**{_f(status.get('inflation'), 1)}%** "
                f"(printed {_i(status.get('printed_total'))} "
                "gold all-time). Their market buys cost "
                f"{_f(status.get('inflation'), 1)}% more, "
                "sells pay half that in tax.")
            return
        status = await asyncio.to_thread(
            _le.settle_inflation, self.db, uid)
        board = await asyncio.to_thread(
            _le.inflation_board, self.db)
        lines = []
        if status.get("status") == "ok":
            lines.append(
                f"🔥 You: **{_f(status.get('inflation'), 1)}%** "
                f"(printed {_i(status.get('printed_total'))} "
                "gold). Decays ~1%/hour.")
        if board:
            lines.append("\n🖨️ **Worst printers:**")
            for row in board:
                lines.append(
                    f"• {row.get('name')} — "
                    f"**{_f(row.get('inflation'), 1)}%** "
                    f"({_i(row.get('printed_total'))} printed)")
        else:
            lines.append("No inflation anywhere — nobody's "
                         "printing. `.printgold 1000` to start.")
        await ctx.send("\n".join(lines))

    # -------------------------------------------------------- forge
    @commands.hybrid_command(
        name="forge",
        description="Forge counterfeit resources and sell "
                    "them (risky!)")
    @app_commands.describe(
        query="<resource> <amount> to forge · sell <resource> "
              "<amount> [nation] (blank = your stockpile)")
    async def forge(self, ctx, *, query: Optional[str] = None):
        """🪙 .forge <resource> <amount> · .forge sell
        <resource> <amount> [nation]"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        parts = text.split()
        if parts and parts[0].lower() == "sell":
            await self._forge_sell(ctx, uid, parts[1:])
            return
        if len(parts) >= 2 and _amount(parts[-1]) is not None:
            resource = _le.normalize_resource(parts[0])
            amount = _amount(parts[-1])
            if resource is None:
                await ctx.send(
                    "🪙 Forge food, wood or stone — "
                    "`.forge stone 500`")
                return
            result = await asyncio.to_thread(
                _le.forge_create, self.db, uid, resource, amount)
            if result.get("status") == "ok":
                forged = result.get("forged") or {}
                await ctx.send(
                    f"🪙 **Forged {_i(result.get('amount'))} "
                    f"counterfeit {resource}** for "
                    f"{_i(result.get('cost'))} gold (20% of "
                    f"market value @ "
                    f"{_f(result.get('price'))}). Stockpile: "
                    f"{_i(forged.get(resource))} fake "
                    f"{resource}. Sell it: `.forge sell "
                    f"{resource} {result.get('amount')}` "
                    f"(⚠️ {_pct((result.get('detect_exchange') or 0) * 100)} "
                    "detection at the exchange, less to a "
                    "nation — unless they have an appraiser).")
                return
            msgs = {
                "no_civ": NO_CIV,
                "bad_amount":
                    f"🪙 Forge {_le.FORGE_MIN}–"
                    f"{_i(_le.FORGE_MAX)} at a time — "
                    "`.forge stone 500`",
                "insufficient":
                    f"🪙 Forging costs "
                    f"{_i(result.get('cost'))} gold (you have "
                    f"{_i(result.get('gold'))}). Forge less "
                    "or `.tax` first.",
            }
            await ctx.send(msgs.get(
                result.get("reason"), "🪙 Forging failed."))
            return
        if text:
            await ctx.send(
                "🪙 Usage: `.forge <food|wood|stone> <amount>` "
                "or `.forge sell <resource> <amount> [nation]`")
            return
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send(NO_CIV)
            return
        forged = _le.forged_of(civ)
        stock = ", ".join(
            f"{_le.EMOJI[r]} {_i(forged[r])} fake {r}"
            for r in _le.RESOURCES if forged[r]) \
            or "nothing forged yet"
        await ctx.send(
            f"🪙 **Counterfeit stockpile:** {stock}. "
            "Forge at 20% of market value: `.forge stone 500`, "
            "then `.forge sell stone 500 [nation]`. Caught = "
            "2x fine. Appraisers spot fakes 90% of the time.")

    async def _forge_sell(self, ctx, uid, parts):
        if len(parts) < 2 or _amount(parts[1]) is None:
            await ctx.send(
                "🪙 Usage: `.forge sell <resource> <amount> "
                "[nation]` — no nation = sell to the exchange.")
            return
        resource = _le.normalize_resource(parts[0])
        amount = _amount(parts[1])
        if resource is None:
            await ctx.send(
                "🪙 Sell forged food, wood or stone — "
                "`.forge sell stone 500`")
            return
        buyer_id, buyer_name = None, None
        if len(parts) > 2:
            target = await asyncio.to_thread(
                _resolve_nation, self.db,
                " ".join(parts[2:]), uid)
            if not target:
                await ctx.send(
                    f"🪙 No nation called "
                    f"**{' '.join(parts[2:])}** — sell to the "
                    f"exchange instead: `.forge sell {resource} "
                    f"{amount}`")
                return
            buyer_id = str(target.get("user_id"))
            buyer_name = target.get("name")
        result = await asyncio.to_thread(
            _le.forge_sell, self.db, uid, resource, amount,
            buyer_id)
        if result.get("status") == "ok":
            if result.get("caught"):
                await ctx.send(result.get("announcement")
                               or "🚨 Forgery exposed!")
                await ctx.send(
                    f"💸 Fine paid: "
                    f"{_i(result.get('fine_paid'))} gold "
                    f"(balance {_i(result.get('gold'))}). "
                    "The goods were seized.")
            else:
                where = (f"to **{buyer_name}**" if buyer_id
                         else "to the exchange")
                await ctx.send(
                    f"🪙😏 **Sold {_i(amount)} counterfeit "
                    f"{resource} {where} for "
                    f"{_i(result.get('proceeds'))} gold** "
                    f"(balance {_i(result.get('gold'))}). "
                    "Nobody noticed... yet."
                    + (" Their appraiser could still audit it."
                       if buyer_id else ""))
            return
        msgs = {
            "no_civ": NO_CIV,
            "insufficient_forged":
                f"🪙 You only have {_i(result.get('have'))} "
                f"fake {resource} — forge more: "
                f"`.forge {resource} 500`",
            "buyer_insufficient":
                f"🪙 **{result.get('buyer_name')}** can't pay "
                f"{_i(result.get('price'))} gold (they have "
                f"{_i(result.get('buyer_gold'))}). Sell less "
                "or to the exchange.",
            "bad_amount":
                f"🪙 Sell {_le.FORGE_MIN}–"
                f"{_i(_le.FORGE_MAX)} at a time.",
        }
        await ctx.send(msgs.get(
            result.get("reason"), "🪙 Sale failed — `.forge`"))

    # ---------------------------------------------------- appraiser
    @commands.hybrid_command(
        name="appraiser",
        description="Hire an appraiser: spots forged goods and "
                    "spy fronts")
    @app_commands.describe(
        query="hire · auto on/off (blank = status)")
    async def appraiser(self, ctx,
                        query: Optional[str] = None):
        """🔎 .appraiser hire (500g) · auto on/off"""
        uid = str(ctx.author.id)
        action = (query or "").strip().lower()
        if action == "hire":
            result = await asyncio.to_thread(
                _le.hire_appraiser, self.db, uid)
            if result.get("status") == "ok":
                await ctx.send(
                    f"🔎 **Appraiser hired** for "
                    f"{_i(result.get('cost'))} gold (balance "
                    f"{_i(result.get('gold'))}). Auto-check ON: "
                    "incoming forged sales are caught 90% of "
                    "the time, and spy fronts in your nation "
                    "risk exposure daily. Audit past deals: "
                    "`.appraise` · hunt fronts: "
                    "`.appraise <nation>`")
            elif result.get("reason") == "already":
                await ctx.send(
                    "🔎 You already have an appraiser — "
                    "`.appraise` to audit, `.appraiser auto "
                    "off` to relax.")
            elif result.get("reason") == "insufficient":
                await ctx.send(
                    f"🔎 Hiring costs {_le.APPRAISER_COST} gold "
                    f"(you have {_i(result.get('gold'))}). "
                    "Next: `.tax`")
            else:
                await ctx.send(NO_CIV)
            return
        if action.startswith("auto"):
            auto = not action.endswith("off")
            result = await asyncio.to_thread(
                _le.set_appraiser_auto, self.db, uid, auto)
            if result.get("status") == "ok":
                await ctx.send(
                    "🔎 Auto-check **ON** — incoming fakes "
                    "caught 90%, fronts risk daily exposure."
                    if auto else
                    "🔎 Auto-check **OFF** — you're trusting "
                    "everyone. `.appraiser auto on` to resume.")
            else:
                await ctx.send(
                    "🔎 No appraiser yet — `.appraiser hire` "
                    f"({_le.APPRAISER_COST} gold).")
            return
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            await ctx.send(NO_CIV)
            return
        appraiser = _le.appraiser_of(civ)
        if appraiser:
            await ctx.send(
                f"🔎 Appraiser on staff since "
                f"{str(appraiser.get('hired_at'))[:10]} · "
                f"auto-check "
                f"{'ON' if appraiser.get('auto', True) else 'OFF'}"
                ". `.appraise` audits fraud claims against "
                "you; `.appraise <nation>` hunts their spy "
                "fronts in your nation.")
        else:
            await ctx.send(
                f"🔎 No appraiser — forgers and spy fronts "
                f"love you. Hire one: `.appraiser hire` "
                f"({_le.APPRAISER_COST} gold, catches 90% of "
                "incoming fakes).")

    # ----------------------------------------------------- appraise
    @commands.hybrid_command(
        name="appraise",
        description="Audit fraud claims against you, or hunt "
                    "a nation's spy fronts in your country")
    @app_commands.describe(
        query="blank/resource = audit claims · <nation> = "
              "hunt their fronts in your nation")
    async def appraise(self, ctx,
                       query: Optional[str] = None):
        """🔎 .appraise [resource|nation]"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        resource = _le.normalize_resource(text) if text else None
        if text and resource is None:
            target = await asyncio.to_thread(
                _resolve_nation, self.db, text, uid)
            if target:
                result = await asyncio.to_thread(
                    _le.hunt_fronts, self.db, uid,
                    str(target.get("user_id")))
                await self._hunt_reply(ctx, result,
                                       target.get("name"))
                return
            await ctx.send(
                f"🔎 **{text}** isn't a resource or a nation. "
                "`.appraise` audits claims, `.appraise "
                "<nation>` hunts their fronts in your country.")
            return
        result = await asyncio.to_thread(
            _le.appraise, self.db, uid, resource)
        if result.get("status") == "ok":
            lines = []
            for hit in result.get("detected") or []:
                lines.append(hit.get("announcement") or "")
            if result.get("checked"):
                lines.append(
                    f"🔎 Checked {_i(result.get('checked'))} "
                    f"claim(s): "
                    f"{len(result.get('detected') or [])} "
                    f"forgeries proven, "
                    f"{_i(result.get('refunded'))} gold "
                    f"refunded, {_i(result.get('still_pending'))}"
                    " still unverified.")
            else:
                lines.append(
                    "🔎 No pending fraud claims against you — "
                    "everyone's been honest (or lucky).")
            risk = result.get("risk") or {}
            for res, info in risk.items():
                lines.append(
                    f"🪙 Your fake {res}: "
                    f"{_i(info.get('amount'))} units "
                    f"(~{_i(info.get('value'))} gold, "
                    f"{_pct((info.get('detect_exchange') or 0) * 100)}"
                    " detection if sold to the exchange).")
            await ctx.send("\n".join(lines))
            return
        msgs = {
            "no_civ": NO_CIV,
            "no_appraiser":
                f"🔎 You need an appraiser first: "
                f"`.appraiser hire` ({_le.APPRAISER_COST} gold)",
            "cooldown":
                f"🔎 Appraiser resting — audit again in "
                f"**{_wait(result.get('wait_seconds'))}** "
                f"({_i(result.get('pending'))} claim(s) "
                "waiting).",
        }
        await ctx.send(msgs.get(
            result.get("reason"), "🔎 Appraisal failed."))

    async def _hunt_reply(self, ctx, result, target_name):
        if result.get("status") == "ok":
            found = result.get("found") or []
            if found:
                for hit in found:
                    await ctx.send(hit.get("announcement") or "")
                await ctx.send(
                    f"🔎 Hunt complete: {len(found)} front(s) "
                    f"seized, balance {_i(result.get('gold'))} "
                    "gold.")
            else:
                await ctx.send(
                    f"🔎 No **{target_name}** fronts found in "
                    "your nation"
                    + (" (none were operating here)."
                       if not result.get("suspects") else
                       " — this time. Hunt again in 1h."))
            return
        msgs = {
            "no_civ": NO_CIV,
            "no_defence":
                f"🔎 Hunting needs an appraiser "
                f"(`.appraiser hire`, {_le.APPRAISER_COST} "
                "gold) or counter-intel (`.counterintel`).",
            "cooldown":
                f"🔎 Hunters resting — again in "
                f"**{_wait(result.get('wait_seconds'))}**.",
        }
        await ctx.send(msgs.get(
            result.get("reason"), "🔎 Hunt failed."))

    # ------------------------------------------------- frontcompany
    @commands.hybrid_command(
        name="frontcompany", aliases=["front"],
        description="Spy front companies: secretly operate "
                    "inside a host nation for intel")
    @app_commands.describe(
        query="found <weapons|shipping|tech> <host> · reports "
              "· ipo <company> · close <company> (blank = list)")
    async def frontcompany(self, ctx,
                           query: Optional[str] = None):
        """🕵️ .frontcompany found <type> <host> · reports ·
        ipo · close"""
        uid = str(ctx.author.id)
        text = (query or "").strip()
        head, _, rest = text.partition(" ")
        action, rest = head.lower(), rest.strip()

        if action == "found":
            kind_text, _, host_query = rest.partition(" ")
            kind = _le.normalize_front_type(kind_text)
            if kind is None or not host_query.strip():
                await ctx.send(
                    "🕵️ Usage: `.frontcompany found "
                    "<weapons|shipping|tech> <host nation>` — "
                    "weapons 2,000g, shipping 1,500g, tech "
                    "2,500g. Intel accrues hourly; exposure "
                    "risk daily.")
                return
            target = await asyncio.to_thread(
                _resolve_nation, self.db, host_query.strip(), uid)
            if not target:
                await ctx.send(
                    f"🕵️ No nation called "
                    f"**{host_query.strip()}** to infiltrate.")
                return
            result = await asyncio.to_thread(
                _le.found_front_company, self.db, uid, kind,
                str(target.get("user_id")))
            if result.get("status") == "ok":
                company = result.get("company") or {}
                await ctx.send(
                    f"🕵️ **{company.get('cover_name')}** "
                    f"quietly opens in "
                    f"**{company.get('host_name')}** "
                    f"({kind}, {_i(result.get('cost'))} gold; "
                    f"cover earns {_i(result.get('income'))}/day"
                    f" vs {_i(result.get('upkeep'))} upkeep). "
                    "Intel builds hourly — `.frontcompany "
                    "reports`. If exposed, it's seized and "
                    "they'll know it was you.")
                return
            msgs = {
                "no_civ": NO_CIV,
                "too_many":
                    f"🕵️ Max {_le.MAX_FRONT_COMPANIES} active "
                    "fronts. Close one: `.frontcompany close "
                    "<company>`",
                "already_there":
                    f"🕵️ You already run a front in "
                    f"**{result.get('host_name')}**.",
                "insufficient":
                    f"🕵️ Founding costs "
                    f"{_i(result.get('cost'))} gold (you have "
                    f"{_i(result.get('gold'))}). Next: `.tax`",
            }
            await ctx.send(msgs.get(
                result.get("reason"), "🕵️ Founding failed."))
            return

        if action in ("reports", "report", "intel"):
            result = await asyncio.to_thread(
                _le.front_reports, self.db, uid)
            if result.get("status") != "ok":
                await ctx.send(NO_CIV)
                return
            for event in result.get("events") or []:
                await ctx.send(event.get("announcement") or "")
            reports = result.get("reports") or []
            if not reports:
                await ctx.send(
                    "🕵️ No active fronts reporting — found "
                    "one: `.frontcompany found shipping "
                    "<nation>`")
                return
            lines = []
            for report in reports:
                company = report.get("company") or {}
                plans = report.get("war_plans")
                if plans is None:
                    plan_text = "war plans unknown (intel <40)"
                elif plans:
                    plan_text = "war plans: " + ", ".join(
                        f"{p.get('target_name') or p.get('target_id')}"
                        f" ({p.get('goal') or '?'})"
                        for p in plans)
                else:
                    plan_text = "no war plans detected"
                lines.append(
                    f"🕵️ **{company.get('cover_name')}** in "
                    f"{report.get('host_name')} — intel "
                    f"{_f(report.get('intel'), 0)}/100 "
                    f"(accuracy {_f(report.get('accuracy'), 0)}%)"
                    f"\n⚔️ soldiers "
                    f"{_i((report.get('soldiers') or [0])[0])}–"
                    f"{_i((report.get('soldiers') or [0, 0])[1])}"
                    f" · 🪙 gold "
                    f"{_i((report.get('gold') or [0])[0])}–"
                    f"{_i((report.get('gold') or [0, 0])[1])}"
                    f" · 🔬 tech {report.get('tech_level')} · "
                    f"🗺️ {_i(report.get('provinces'))} provinces"
                    f" · 📜 {plan_text}")
            if result.get("profit"):
                lines.append(
                    f"💰 Cover profit collected: "
                    f"{_i(result.get('profit'))} gold.")
            await ctx.send("\n".join(lines))
            return

        if action == "ipo":
            parts = rest.split()
            float_pct = _le.IPO_FLOAT_DEFAULT
            if len(parts) >= 2 and parts[-1].isdigit():
                float_pct = int(parts.pop())
            result = await asyncio.to_thread(
                _le.ipo_front, self.db, uid,
                " ".join(parts), float_pct)
            if result.get("status") == "ok":
                listing = result.get("listing") or {}
                await ctx.send(
                    f"🔔 **{listing.get('name')} "
                    f"({listing.get('ticker')}) lists** at "
                    f"{_f(listing.get('price'))} gold/share — "
                    "the market sees a normal company; nobody "
                    "knows it's yours. A sellout raises "
                    f"**{_i(result.get('max_raise'))} gold** "
                    "to fund the operation.")
            elif result.get("reason") == "already_listed":
                await ctx.send(
                    "🕵️ That front is already listed — "
                    "`.market listings`")
            else:
                await ctx.send(
                    "🕵️ No active front matching that — "
                    "`.frontcompany` lists yours, "
                    "`.frontcompany ipo <host>` lists one.")
            return

        if action == "close":
            result = await asyncio.to_thread(
                _le.close_front_company, self.db, uid, rest)
            if result.get("status") == "ok":
                company = result.get("company") or {}
                await ctx.send(
                    f"🕵️ **{company.get('cover_name')}** "
                    "quietly winds down. No refund, no trace.")
            else:
                await ctx.send(
                    "🕵️ No active front matching that — "
                    "`.frontcompany` lists yours.")
            return

        if text:
            await ctx.send(
                "🕵️ Usage: `.frontcompany found "
                "<weapons|shipping|tech> <host>` · `reports` "
                "· `ipo <company>` · `close <company>`")
            return
        result = await asyncio.to_thread(
            _le.tick_front_companies, self.db, uid)
        if result.get("status") != "ok":
            await ctx.send(NO_CIV)
            return
        for event in result.get("events") or []:
            await ctx.send(event.get("announcement") or "")
        fronts = [c for c in result.get("companies") or []
                  if c.get("status") == "active"]
        if not fronts:
            await ctx.send(
                "🕵️ No front companies. Found one secretly: "
                "`.frontcompany found shipping <nation>` "
                "(1,500g) — intel on their army, gold and "
                "war plans accrues hourly.")
            return
        lines = [
            f"🕵️ **{c.get('cover_name')}** ({c.get('type')}) "
            f"in {c.get('host_name')} — intel "
            f"{_f(c.get('intel'), 0)}/100, profit "
            f"{_i(c.get('profit_total'))} gold"
            + (" · 📈 listed" if c.get("listed") else "")
            for c in fronts]
        await ctx.send(
            "\n".join(lines)
            + "\n`.frontcompany reports` for intel · "
              "`.frontcompany ipo <host>` to list shares")

    @frontcompany.autocomplete("query")
    async def frontcompany_autocomplete(self, interaction,
                                        current):
        try:
            needle = (current or "").lower()
            options = ["found weapons ", "found shipping ",
                       "found tech ", "reports", "ipo ",
                       "close "]
            return [app_commands.Choice(name=o.strip(), value=o)
                    for o in options if needle in o][:25]
        except Exception:
            return []


async def setup(bot):
    await bot.add_cog(LivingEconomyCog(bot))
