"""Text/embed helpers shared by living-economy commands + buttons."""
import asyncio
import io

import discord

from bot import living_economy as _le
from bot.utils import create_embed

NO_CIV = "❌ You need a civilization first! Use `.start <name>`"
MARKET_HELP = (
    "`.market buy food 100` · `.market sell wood 50` · "
    "`.market chart stone 1w` · `.market ipo <province>` · "
    "`.market buy <ticker> 50` (shares) · `.market dividends`")


def _i(v):
    try:
        return f"{int(v):,}"
    except (TypeError, ValueError):
        return "0"


def _f(v, places=2):
    try:
        return f"{float(v):,.{places}f}"
    except (TypeError, ValueError):
        return "0.00"


def _pct(v):
    try:
        return f"{float(v):+.2f}%"
    except (TypeError, ValueError):
        return "+0.00%"


def _wait(seconds):
    seconds = max(0, int(seconds or 0))
    if seconds >= 3600:
        return f"{seconds // 3600}h {(seconds % 3600) // 60}m"
    if seconds >= 60:
        return f"{seconds // 60}m"
    return f"{seconds}s"


class EconomyHelpers:
    async def market_payload(self, uid, featured=None,
                             selected=None, range_label="1D"):
        overview = await asyncio.to_thread(
            _le.market_overview, self.db, uid)
        rows = overview.get("rows") or []
        if featured is None and selected:
            featured = next((r for r in rows if str(
                r.get("ticker")) == str(selected)), None)
        if featured is None and rows:
            featured = max(rows, key=lambda r: abs(
                r.get("change_pct") or 0))
        lines = []
        for row in rows:
            emoji = _le.EMOJI.get(row.get("resource"), "🏢")
            lines.append(
                f"{emoji} **{row.get('ticker')}** "
                f"{row.get('name')} — **{_f(row.get('price'))}** "
                f"gold ({_pct(row.get('change_pct'))}) "
                f"`{row.get('sparkline')}`")
        event = overview.get("last_event")
        if event:
            lines.append(
                f"📰 {_le.EMOJI.get(event.get('resource'), '')} "
                f"{event.get('reason')} ({_pct(event.get('pct'))})")
        if overview.get("inflation"):
            lines.append(
                f"🔥 Your inflation: "
                f"**{_f(overview.get('inflation'), 1)}%** — buys "
                "cost more, sells pay less (`.inflation`)")
        lines.append("\n👇 Pick an asset + amount, then Buy/Sell.")
        embed = create_embed(
            "📈 The Market",
            "\n".join(lines) + "\n\n" + MARKET_HELP,
            discord.Color.green())
        self._add_portfolio_fields(embed, overview)
        file = None
        if featured:
            png = await asyncio.to_thread(
                _le.render_stock_chart, featured.get("name"),
                featured.get("ticker"), featured.get("history"),
                price=featured.get("price"),
                range_label=range_label, watchlist=rows,
                subtitle="NationBot Exchange")
            file = discord.File(io.BytesIO(png),
                                filename="market.png")
            embed.set_image(url="attachment://market.png")
        return embed, file, rows, featured

    def _trade_text_result(self, result, action):
        if result.get("status") == "ok":
            emoji = _le.EMOJI.get(result.get("resource"), "")
            verb = "Bought" if action == "buy" else "Sold"
            return (
                f"{emoji} **{verb} {_i(result.get('amount'))} "
                f"{result.get('resource')}** @ "
                f"{_f(result.get('price'))} = "
                f"**{_i(result.get('gold'))} gold** (balance "
                f"{_i(result.get('gold_balance'))}, stock "
                f"{_i(result.get('stock'))}). Price now "
                f"{_f(result.get('new_price'))}.")
        return {
            "no_civ": NO_CIV,
            "bad_amount": f"📈 Trade {_le.MIN_TRADE}–"
                          f"{_i(_le.MAX_TRADE)} units.",
            "insufficient_gold": "🪙 That costs "
                                 f"**{_i(result.get('cost'))} gold** "
                                 f"(you have {_i(result.get('gold'))}).",
            "insufficient_goods": "🧺 You only hold "
                                  f"{_i(result.get('have'))} "
                                  f"{result.get('resource')}.",
        }.get(result.get("reason"), "📈 Trade failed.")

    def _share_text_result(self, result, action):
        if result.get("status") == "ok":
            holding = result.get("holding") or {}
            verb = "Bought" if action == "buy" else "Sold"
            return (
                f"🏢 **{verb} {_i(result.get('amount'))} "
                f"{result.get('ticker')}** shares @ "
                f"{_f(result.get('price'))} = "
                f"**{_i(result.get('gold'))} gold** (balance "
                f"{_i(result.get('gold_balance'))}, you hold "
                f"{_i(holding.get('shares'))}).")
        return {
            "no_civ": NO_CIV,
            "own_company": "🏢 That's your own company.",
            "float_exhausted": "🏢 Only "
                               f"{_i(result.get('float_remaining'))} "
                               "shares left in the float.",
            "insufficient_gold": "🪙 That costs "
                                 f"**{_i(result.get('cost'))} gold** "
                                 f"(you have {_i(result.get('gold'))}).",
            "insufficient_shares": "🏢 You hold "
                                   f"{_i(result.get('have'))} shares.",
            "owner_illiquid": "🏢 Owner can't fund the buyback "
                              "right now. Try a smaller sale later.",
            "bad_amount": f"🏢 Trade 1–{_i(_le.SHARES_TOTAL)} shares.",
        }.get(result.get("reason"), "🏢 Share trade failed.")

    async def trade_text(self, uid, action, target, amount):
        resource = _le.normalize_resource(target or "")
        if resource:
            fn = (_le.buy_commodity if action == "buy"
                  else _le.sell_commodity)
            result = await asyncio.to_thread(
                fn, self.db, uid, resource, amount)
            return self._trade_text_result(result, action)
        listing = await asyncio.to_thread(
            _le.resolve_listing, self.db, target or "")
        if listing is None:
            return f"📈 **{target}** isn't trading — pick another."
        fn = _le.buy_shares if action == "buy" else _le.sell_shares
        result = await asyncio.to_thread(
            fn, self.db, uid, listing["id"], amount)
        return self._share_text_result(result, action)

    async def dividends_text(self, uid):
        result = await asyncio.to_thread(
            _le.claim_dividends, self.db, uid)
        if result.get("status") == "ok":
            return (f"💸 Dividends paid: +{_i(result.get('total'))} "
                    f"gold (balance {_i(result.get('gold'))})")
        if result.get("reason") == "no_shares":
            return "💸 No shares held — buy some above."
        if result.get("reason") == "no_civ":
            return NO_CIV
        return "💸 No dividends banked yet — check back tomorrow."

    async def print_text(self, uid, amount):
        result = await asyncio.to_thread(
            _le.print_gold, self.db, uid, amount)
        if result.get("status") == "ok":
            penalty = result.get("happiness_penalty") or 0
            return (f"🖨️💸 Printed {_i(result.get('amount'))} gold! "
                    f"Balance {_i(result.get('gold'))}. Inflation "
                    f"{_f(result.get('inflation_before'), 1)}% → "
                    f"{_f(result.get('inflation'), 1)}%"
                    + (f". 😡 Happiness −{penalty}." if penalty
                       else "."))
        return {
            "no_civ": NO_CIV,
            "range": f"🖨️ Print {_le.PRINT_MIN}–"
                     f"{_i(_le.PRINT_MAX)} at a time.",
            "cooldown": "🖨️ Presses cooling down — print again in "
                        f"{_wait(result.get('wait_seconds'))}.",
        }.get(result.get("reason"), "🖨️ Printing failed.")

    async def print_status_embed(self, uid):
        status = await asyncio.to_thread(
            _le.settle_inflation, self.db, uid)
        if status.get("status") != "ok":
            return create_embed("🖨️ Print gold", NO_CIV,
                                discord.Color.orange())
        return create_embed(
            "🖨️ Print gold",
            f"**{status.get('name')}** inflation: "
            f"**{_f(status.get('inflation'), 1)}%** (printed "
            f"{_i(status.get('printed_total'))} gold all-time).\n"
            "Pick an amount below — every 100 gold = +1% "
            "inflation, decaying ~1%/hour, 6h cooldown. You'll "
            "confirm before anything prints.",
            discord.Color.orange())

    async def inflation_embed(self, uid):
        status = await asyncio.to_thread(
            _le.settle_inflation, self.db, uid)
        board = await asyncio.to_thread(_le.inflation_board, self.db)
        lines = []
        if status.get("status") == "ok":
            lines.append(
                f"🔥 You: **{_f(status.get('inflation'), 1)}%** "
                f"(printed {_i(status.get('printed_total'))} gold). "
                "Decays ~1%/hour.")
        if board:
            lines.append("\n🖨️ **Worst printers:**")
            lines += [f"• {r.get('name')} — "
                      f"**{_f(r.get('inflation'), 1)}%** "
                      f"({_i(r.get('printed_total'))} printed)"
                      for r in board]
        else:
            lines.append("No inflation anywhere — nobody's "
                         "printing yet.")
        return create_embed("🔥 Inflation", "\n".join(lines),
                            discord.Color.orange())

    async def forge_embed(self, uid):
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            return create_embed("🪙 Forge", NO_CIV,
                                discord.Color.dark_gold())
        forged = _le.forged_of(civ)
        stock = ", ".join(
            f"{_le.EMOJI[r]} {_i(forged[r])} fake {r}"
            for r in _le.RESOURCES if forged[r]) \
            or "nothing forged yet"
        return create_embed(
            "🪙 Counterfeit stockpile",
            f"**Stock:** {stock}\nForge at 45% of market value, 1h cooldown, 30% exchange detection; unpaid fines become debt "
            "with the pickers below, then sell to the exchange. "
            "Caught = 2x fine. Appraisers spot fakes 90%. Sell to "
            "a nation: `.forge sell stone 500 <nation>`",
            discord.Color.dark_gold())

    async def forge_text(self, uid, resource, amount):
        result = await asyncio.to_thread(
            _le.forge_create, self.db, uid, resource, amount)
        if result.get("status") == "ok":
            return (f"🪙 Forged {_i(result.get('amount'))} "
                    f"counterfeit {resource} for "
                    f"{_i(result.get('cost'))} gold.")
        return {
            "no_civ": NO_CIV,
            "bad_amount": f"🪙 Forge {_le.FORGE_MIN}–"
                          f"{_i(_le.FORGE_MAX)} at a time.",
            "fraud_debt": f"🪙 Unpaid forgery fines "
                          f"({_i(result.get('fraud_debt'))}g) — "
                          "no new forging until paid.",
            "insufficient": "🪙 Forging costs "
                            f"{_i(result.get('cost'))} gold "
                            f"(you have {_i(result.get('gold'))}).",
        }.get(result.get("reason"), "🪙 Forging failed.")

    async def forge_sell_text(self, uid, resource, amount):
        result = await asyncio.to_thread(
            _le.forge_sell, self.db, uid, resource, amount, None)
        if result.get("status") == "ok":
            if result.get("caught"):
                return ((result.get("announcement")
                         or "🚨 Forgery exposed!")
                        + f" Fine paid: "
                          f"{_i(result.get('fine_paid'))} gold.")
            return (f"🪙😏 Sold {_i(amount)} counterfeit {resource} "
                    f"to the exchange for "
                    f"{_i(result.get('proceeds'))} gold. Nobody "
                    "noticed... yet.")
        return {
            "no_civ": NO_CIV,
            "insufficient_forged": "🪙 You only have "
                                   f"{_i(result.get('have'))} fake "
                                   f"{resource}.",
            "bad_amount": f"🪙 Sell {_le.FORGE_MIN}–"
                          f"{_i(_le.FORGE_MAX)} at a time.",
        }.get(result.get("reason"), "🪙 Sale failed.")

    async def appraiser_embed(self, uid):
        civ = await self.bot.aciv.get_civilization(uid)
        if not civ:
            return create_embed("🔎 Appraiser", NO_CIV,
                                discord.Color.blurple())
        appraiser = _le.appraiser_of(civ)
        if appraiser:
            text = (f"On staff since "
                    f"{str(appraiser.get('hired_at'))[:10]} · "
                    "auto-check "
                    f"{'ON' if appraiser.get('auto', True) else 'OFF'}"
                    ". Appraise audits fraud claims against you.")
        else:
            text = ("No appraiser — forgers and spy fronts love "
                    f"you. Hire below ({_le.APPRAISER_COST} gold, "
                    "catches 90% of incoming fakes).")
        return create_embed("🔎 Appraiser", text,
                            discord.Color.blurple())

    async def appraiser_action_text(self, uid, action):
        if action == "hire":
            result = await asyncio.to_thread(
                _le.hire_appraiser, self.db, uid)
            if result.get("status") == "ok":
                return (f"🔎 Appraiser hired for "
                        f"{_i(result.get('cost'))} gold (balance "
                        f"{_i(result.get('gold'))}). Auto-check ON.")
            if result.get("reason") == "already":
                return "🔎 You already have an appraiser."
            if result.get("reason") == "insufficient":
                return (f"🔎 Hiring costs {_le.APPRAISER_COST} gold "
                        f"(you have {_i(result.get('gold'))}).")
            return NO_CIV
        civ = await self.bot.aciv.get_civilization(uid)
        appraiser = _le.appraiser_of(civ) if civ else None
        if not appraiser:
            return (f"🔎 No appraiser yet — hire below "
                    f"({_le.APPRAISER_COST} gold).")
        auto = not appraiser.get("auto", True)
        result = await asyncio.to_thread(
            _le.set_appraiser_auto, self.db, uid, auto)
        if result.get("status") == "ok":
            return ("🔎 Auto-check **ON**." if auto
                    else "🔎 Auto-check **OFF**.")
        return "🔎 No appraiser yet."

    async def appraise_text(self, uid):
        result = await asyncio.to_thread(
            _le.appraise, self.db, uid, None)
        if result.get("status") == "ok":
            lines = [h.get("announcement") or ""
                     for h in result.get("detected") or []]
            if result.get("checked"):
                lines.append(
                    f"🔎 Checked {_i(result.get('checked'))} "
                    f"claim(s): "
                    f"{len(result.get('detected') or [])} "
                    f"forgeries proven, "
                    f"{_i(result.get('refunded'))} gold refunded.")
            else:
                lines.append("🔎 No pending fraud claims — "
                             "everyone's been honest (or lucky).")
            return "\n".join(lines)
        return {
            "no_civ": NO_CIV,
            "no_appraiser": "🔎 Hire an appraiser first "
                            f"({_le.APPRAISER_COST} gold).",
            "cooldown": "🔎 Appraiser resting — audit again in "
                        f"{_wait(result.get('wait_seconds'))}.",
        }.get(result.get("reason"), "🔎 Appraisal failed.")

    async def front_embed(self, uid):
        result = await asyncio.to_thread(
            _le.tick_front_companies, self.db, uid)
        if result.get("status") != "ok":
            return (create_embed("🕵️ Front companies", NO_CIV,
                                 discord.Color.dark_purple()), [])
        fronts = [c for c in result.get("companies") or []
                  if c.get("status") == "active"]
        if not fronts:
            text = ("No front companies. Found one secretly: "
                    "`.frontcompany found shipping <nation>` "
                    "(1,500g) — intel accrues hourly.")
        else:
            text = "\n".join(
                f"🕵️ **{c.get('cover_name')}** ({c.get('type')}) "
                f"in {c.get('host_name')} — intel "
                f"{_f(c.get('intel'), 0)}/100, profit "
                f"{_i(c.get('profit_total'))} gold"
                + (" · 📈 listed" if c.get("listed") else "")
                for c in fronts)
        return (create_embed("🕵️ Front companies", text,
                             discord.Color.dark_purple()), fronts)

    async def front_reports_text(self, uid):
        result = await asyncio.to_thread(
            _le.front_reports, self.db, uid)
        if result.get("status") != "ok":
            return NO_CIV
        reports = result.get("reports") or []
        if not reports:
            return ("🕵️ No active fronts reporting — found one: "
                    "`.frontcompany found shipping <nation>`")
        lines = []
        for report in reports:
            company = report.get("company") or {}
            plans = report.get("war_plans")
            if plans is None:
                plan_text = "war plans unknown (intel <40)"
            elif plans:
                plan_text = "war plans: " + ", ".join(
                    str(p.get("target_name") or p.get("target_id"))
                    for p in plans)
            else:
                plan_text = "no war plans detected"
            lines.append(
                f"🕵️ **{company.get('cover_name')}** in "
                f"{report.get('host_name')} — intel "
                f"{_f(report.get('intel'), 0)}/100, soldiers "
                f"{_i((report.get('soldiers') or [0])[0])}–"
                f"{_i((report.get('soldiers') or [0, 0])[1])}, "
                f"gold {_i((report.get('gold') or [0])[0])}–"
                f"{_i((report.get('gold') or [0, 0])[1])}, tech "
                f"{report.get('tech_level')}, {plan_text}")
        return "\n".join(lines)[:1900]

    async def front_ipo_text(self, uid, selected):
        if not selected:
            return "🕵️ No front selected."
        result = await asyncio.to_thread(
            _le.ipo_front, self.db, uid, selected,
            _le.IPO_FLOAT_DEFAULT)
        if result.get("status") == "ok":
            listing = result.get("listing") or {}
            return (f"🔔 {listing.get('name')} "
                    f"({listing.get('ticker')}) lists at "
                    f"{_f(listing.get('price'))} gold/share.")
        if result.get("reason") == "already_listed":
            return "🕵️ That front is already listed."
        return "🕵️ IPO failed for that front."

    async def front_close_text(self, uid, selected):
        if not selected:
            return "🕵️ No front selected."
        result = await asyncio.to_thread(
            _le.close_front_company, self.db, uid, selected)
        if result.get("status") == "ok":
            company = result.get("company") or {}
            return (f"🕵️ {company.get('cover_name')} quietly "
                    "winds down. No refund, no trace.")
        return "🕵️ Close failed for that front."
