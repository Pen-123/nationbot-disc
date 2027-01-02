"""Interactive .tactics button/select menu.

Primary UX: `.tactics` opens this menu; every domain/formation/
level change recalculates the simulation live and edits the same
message. Text args still work as a shortcut into the same state.

The view is deliberately generic: the cog supplies plan_fn
(state, refetch) -> plan dict, embed_fn(plan, state) -> Embed and
launch_fn(interaction, state, plan). Only the invoker can interact
(AuthorOnlyView), timeout disables everything.
"""
import inspect

import discord

from bot.province_campaign import (PROVINCE_FILTERS,
                                   filter_province_entries,
                                   resolve_province_query)
from bot.tactics import FORMATIONS
from bot.views import AuthorOnlyView

LEVEL_CHOICES = list(range(1, 11))
BATTLE_TACTICS = [("frontal","⚔️ Frontal"),("flank","🌀 Flank"),("siege","🏰 Siege"),("blitz","⚡ Blitz"),("guerrilla","🌲 Guerrilla"),("naval","🚢 Naval landing"),("air","✈️ Air support")]


async def _maybe_await(value):
    if inspect.isawaitable(value):
        return await value
    return value


class TacticsTargetView(AuthorOnlyView):
    """Step 1 when no target given: pick a rival civilization.

    Discord selects cap at 25 options, but the world now holds
    36+ bot nations plus humans — the old rivals[:25] slice made
    every nation past the first alphabetical page unreachable
    (most bots). Paginate instead, with All/Bots/Humans filters,
    so every rival is pickable. Rivals are (uid, label, desc)
    or (uid, label, desc, kind) with kind 'bot'/'human'; a
    'bot:' uid also counts as a bot."""

    PAGE_SIZE = 25

    def __init__(self, author_id, rivals, on_pick, timeout=180):
        super().__init__(author_id, timeout=timeout)
        self.on_pick = on_pick
        self.rivals = [self._normalize(r) for r in rivals]
        self.filter = "all"
        self.page = 0
        self._rebuild()

    @staticmethod
    def _normalize(rival):
        uid, label, desc = rival[0], rival[1], rival[2]
        kind = rival[3] if len(rival) > 3 else None
        if kind not in ("bot", "human"):
            kind = "bot" if str(uid).startswith("bot:") else "human"
        return (str(uid), str(label), str(desc or ""), kind)

    def filtered(self):
        if self.filter == "all":
            return list(self.rivals)
        return [r for r in self.rivals if r[3] == self.filter]

    def page_count(self):
        return max(1, -(-len(self.filtered()) // self.PAGE_SIZE))

    def page_options(self):
        """SelectOptions for the current page (never >25)."""
        start = self.page * self.PAGE_SIZE
        return [discord.SelectOption(label=label[:100],
                                     value=uid[:100],
                                     description=desc[:100] or None)
                for uid, label, desc, _kind
                in self.filtered()[start:start + self.PAGE_SIZE]]

    def _rebuild(self):
        self.clear_items()
        self.page = min(self.page, self.page_count() - 1)
        options = self.page_options() or [discord.SelectOption(
            label="No nations in this filter", value="__none__")]
        select = discord.ui.Select(
            placeholder=(f"🎯 Choose target civilization… "
                         f"(page {self.page + 1}/{self.page_count()})"),
            options=options, row=0)
        select.callback = self._picked
        self.add_item(select)
        for value, label in (("all", "🌍 All"),
                             ("bot", "🤖 Bots"),
                             ("human", "👤 Humans")):
            btn = discord.ui.Button(
                label=label, row=1,
                style=(discord.ButtonStyle.primary
                       if self.filter == value
                       else discord.ButtonStyle.secondary))
            btn.callback = self._make_filter(value)
            self.add_item(btn)
        prev_btn = discord.ui.Button(
            label="◀ Prev", row=2,
            style=discord.ButtonStyle.secondary,
            disabled=self.page <= 0)
        prev_btn.callback = self._make_page(-1)
        self.add_item(prev_btn)
        next_btn = discord.ui.Button(
            label="Next ▶", row=2,
            style=discord.ButtonStyle.secondary,
            disabled=self.page >= self.page_count() - 1)
        next_btn.callback = self._make_page(1)
        self.add_item(next_btn)
        cancel = discord.ui.Button(label="Cancel",
                                   style=discord.ButtonStyle.secondary,
                                   row=2)
        cancel.callback = self._cancel
        self.add_item(cancel)

    def _make_filter(self, value):
        async def _cb(interaction):
            self.filter, self.page = value, 0
            self._rebuild()
            await interaction.response.edit_message(view=self)
        return _cb

    def _make_page(self, delta):
        async def _cb(interaction):
            self.page = max(0, min(self.page + delta,
                                   self.page_count() - 1))
            self._rebuild()
            await interaction.response.edit_message(view=self)
        return _cb

    async def _picked(self, interaction):
        value = interaction.data["values"][0]
        if value == "__none__":
            await interaction.response.defer()
            return
        await self.on_pick(interaction, value)

    async def _cancel(self, interaction):
        self.disable_all()
        await interaction.response.edit_message(
            content="❌ Tactics menu closed.", embed=None, view=self)
        self.stop()



class ProvinceSearchModal(discord.ui.Modal,
                          title="🔎 Search provinces"):
    """Partial-name search for huge nations (200+ provinces)."""

    query = discord.ui.TextInput(
        label="Province name (partial is fine)",
        placeholder="e.g. mosc, new yor, siberia…",
        required=False, max_length=80)

    def __init__(self, view):
        super().__init__()
        self.menu_view = view
        if view.prov_query:
            self.query.default = view.prov_query

    async def on_submit(self, interaction):
        await self.menu_view.apply_province_search(
            interaction, str(self.query.value or "").strip())


class TacticsMenuView(AuthorOnlyView):
    """Domain/formation/level selects + compare/recalc/launch."""

    def __init__(self, author_id, state, plan, plan_fn, embed_fn,
                 launch_fn, timeout=180):
        super().__init__(author_id, timeout=timeout)
        # state: {domain, formation, level, compare, confirming}
        self.state = dict(state)
        self.plan = plan
        self.plan_fn = plan_fn
        self.embed_fn = embed_fn
        self.launch_fn = launch_fn
        # Province picker state (huge nations): paging + search +
        # filter inside Discord's 25-option select cap.
        self.prov_page = 0
        self.prov_filter = "all"
        self.prov_query = ""
        self._rebuild()

    # -- state transitions (unit-testable without Discord) ----------
    async def apply(self, **changes):
        """Apply a menu change and recalculate the simulation."""
        refetch = changes.pop("refetch", False)
        self.state.update(changes)
        if "domain" in changes and "formation" not in changes:
            # Keep formation if compatible, else AI picks in-domain.
            key = self.state.get("formation")
            if key and self.state["domain"] not in (
                    FORMATIONS[key][0], "combined"):
                self.state["formation"] = None
        self.plan = await _maybe_await(
            self.plan_fn(self.state, refetch))
        # Adopt AI-picked formation/level so selects show reality.
        chosen = self.plan.get("chosen_formation")
        if chosen and not self.state.get("formation"):
            self.state["formation"] = chosen["key"]
            self.state["domain"] = chosen["domain"]
        if not self.state.get("level"):
            self.state["level"] = self.plan["level"]
        self._rebuild()
        return self.plan

    def formation_options(self):
        """Select options filtered by current domain."""
        domain = self.state.get("domain") or "land"
        feasibility = {f["key"]: f for f in
                       self.plan.get("formation_options", [])}
        options = []
        for key, (dom, name, summary, req) in FORMATIONS.items():
            if domain != "combined" and dom != domain:
                continue
            info = feasibility.get(key)
            mark = ""
            if info is not None:
                mark = (" ✅" if info["feasible"] else " ⛔")
                if info["probability"] is not None:
                    mark += f" {info['probability']:.0%}"
            options.append(discord.SelectOption(
                label=f"{name}{mark}"[:100], value=key,
                description=summary[:100],
                default=key == self.state.get("formation")))
        return options[:25]


    # -- province picker (200+ provinces, 25-option cap) -------
    PROV_PAGE_SIZE = 21  # + prev/next/search/filter pseudo-rows

    def province_entries(self):
        campaign = self.plan.get("campaign") or {}
        return filter_province_entries(
            campaign.get("provinces") or [],
            query=self.prov_query, filter_name=self.prov_filter)

    def prov_page_count(self):
        return max(1, -(-len(self.province_entries())
                        // self.PROV_PAGE_SIZE))

    def province_options(self):
        """<=25 options: page of provinces + control rows."""
        entries = self.province_entries()
        self.prov_page = max(0, min(self.prov_page,
                                    self.prov_page_count() - 1))
        start = self.prov_page * self.PROV_PAGE_SIZE
        page = entries[start:start + self.PROV_PAGE_SIZE]
        options = []
        if self.prov_page > 0:
            options.append(discord.SelectOption(
                label=f"◀ Prev provinces ({start} before)",
                value="__prov_prev__"))
        for pr in page:
            icons = ("👑" if pr.get("capital") else "") + \
                ("⚓" if pr.get("coastal") else "") + \
                ("⚔️" if pr.get("bordering") else "")
            options.append(discord.SelectOption(
                label=(f"{icons} {pr['province']} — "
                       f"{pr.get('progress', 0):.0f}%")[:100],
                value=pr["province"][:100],
                description=(pr.get("hint") or "")[:100] or None,
                default=pr["province"] == self.state.get(
                    "province")))
        if not page:
            options.append(discord.SelectOption(
                label="No provinces match — clear search/filter",
                value="__prov_clear__"))
        if start + self.PROV_PAGE_SIZE < len(entries):
            options.append(discord.SelectOption(
                label=(f"Next provinces ▶ "
                       f"({len(entries) - start - len(page)} more)"),
                value="__prov_next__"))
        options.append(discord.SelectOption(
            label=("🔎 Search provinces…"
                   + (f" (now: {self.prov_query})"
                      if self.prov_query else ""))[:100],
            value="__prov_search__"))
        options.append(discord.SelectOption(
            label=f"🎚️ Filter: {self.prov_filter} (tap to change)",
            value="__prov_filter__"))
        if self.prov_query or self.prov_filter != "all":
            options.append(discord.SelectOption(
                label="✖ Clear search/filter (show all)",
                value="__prov_clear__"))
        return options[:25]

    async def apply_province_search(self, interaction, query):
        self.prov_query = query or ""
        self.prov_page = 0
        entries = self.province_entries()
        exact = resolve_province_query(
            [e["province"] for e in entries], query) if query else None
        # Unique/exact hit: jump straight to that province.
        if exact and (len(entries) == 1 or
                      exact.lower() == query.lower()):
            await self.apply(province=exact, strategy=None,
                             confirming=False, refetch=True)
        else:
            self._rebuild()
        await self._refresh(interaction)

    # -- components ---------------------------------------------------
    def _rebuild(self):
        self.clear_items()
        domain = self.state.get("domain") or "land"
        domain_select = discord.ui.Select(
            placeholder="🌍 Domain", row=0, options=[
                discord.SelectOption(
                    label=f"{icon} {name}", value=value,
                    default=value == domain)
                for value, name, icon in [
                    ("land", "Land", "🪖"), ("sea", "Sea", "🚢"),
                    ("air", "Air", "✈️"),
                    ("combined", "Combined arms", "🧩")]])
        domain_select.callback = self._on_domain
        self.add_item(domain_select)

        formation_select = discord.ui.Select(
            placeholder="🎖️ Formation / tactic", row=1,
            options=self.formation_options())
        formation_select.callback = self._on_formation
        self.add_item(formation_select)

        campaign = self.plan.get("campaign") or {}
        if campaign.get("provinces"):
            total = campaign.get("province_total") or len(
                campaign["provinces"])
            shown = len(self.province_entries())
            prov_select = discord.ui.Select(
                placeholder=(
                    f"🗺️ Province {self.state.get('province')} · "
                    f"{shown}/{total} shown · page "
                    f"{self.prov_page + 1}/{self.prov_page_count()}"
                    + (f" · 🔎{self.prov_query}"
                       if self.prov_query else ""))[:100],
                row=2, options=self.province_options())
            prov_select.callback = self._on_province
            self.add_item(prov_select)
            strat_select = discord.ui.Select(
                placeholder="🎯 Direct province strategy", row=3,
                options=[
                    discord.SelectOption(
                        label=(f"{s['label']}"
                               + (" ✅" if s["acceptable"]
                                  else " ⛔"))[:100],
                        value=s["key"],
                        description=(s.get("desc") or "")[:100],
                        default=s["key"] == self.state.get(
                            "strategy"))
                    for s in campaign.get("strategies", [])[:25]])
            strat_select.callback = self._on_strategy
            self.add_item(strat_select)
            self._campaign_buttons()
            return

        level = self.state.get("level") or self.plan["level"]
        level_select = discord.ui.Select(
            placeholder="🔥 Intensity level", row=2, options=[
                discord.SelectOption(
                    label=f"Level {lv}", value=str(lv),
                    description=("AI recommended"
                                 if lv == self.plan[
                                     "recommended_level"] else None),
                    default=lv == level)
                for lv in sorted(set(LEVEL_CHOICES + [level]))])
        level_select.callback = self._on_level
        self.add_item(level_select)
        bt = self.state.get("battle_tactic") or "frontal"
        tactic_select = discord.ui.Select(
            placeholder="⚔️ Battle tactic (province capture)",
            row=3, options=[
                discord.SelectOption(label=label, value=value,
                                     default=value == bt)
                for value, label in BATTLE_TACTICS])
        tactic_select.callback = self._on_battle_tactic
        self.add_item(tactic_select)

        if self.state.get("confirming"):
            confirm = discord.ui.Button(
                label="🚀 Confirm — launching the attack",
                style=discord.ButtonStyle.danger, row=4)
            confirm.callback = self._on_confirm_launch
            self.add_item(confirm)
            back = discord.ui.Button(
                label="← Back to planning",
                style=discord.ButtonStyle.secondary, row=4)
            back.callback = self._on_back
            self.add_item(back)
            return

        compare = discord.ui.Button(
            label=("📊 Hide comparison" if self.state.get("compare")
                   else "📊 Compare formations"),
            style=discord.ButtonStyle.primary, row=4)
        compare.callback = self._on_compare
        self.add_item(compare)
        recalc = discord.ui.Button(
            label="🔄 Recalculate",
            style=discord.ButtonStyle.secondary, row=4)
        recalc.callback = self._on_recalc
        self.add_item(recalc)
        chosen = self.plan.get("chosen_formation") or {}
        launch = discord.ui.Button(
            label="🚀 Launch attack",
            style=discord.ButtonStyle.danger, row=4,
            disabled=not chosen.get("feasible", True))
        launch.callback = self._on_launch
        self.add_item(launch)
        cancel = discord.ui.Button(
            label="Cancel", style=discord.ButtonStyle.secondary,
            row=4)
        cancel.callback = self._on_cancel
        self.add_item(cancel)

    def _campaign_buttons(self):
        if self.state.get("confirming"):
            confirm = discord.ui.Button(
                label="🚀 Confirm — launching the attack",
                style=discord.ButtonStyle.danger, row=4)
            confirm.callback = self._on_confirm_launch
            self.add_item(confirm)
            back = discord.ui.Button(
                label="← Back", style=discord.ButtonStyle.secondary,
                row=4)
            back.callback = self._on_back
            self.add_item(back)
            return
        for label, delta in (("🔥 Level −", -1), ("🔥 Level +", 1)):
            btn = discord.ui.Button(
                label=label, style=discord.ButtonStyle.secondary,
                row=4)
            btn.callback = (lambda d: lambda i: self._on_level_step(
                i, d))(delta)
            self.add_item(btn)
        bt = self.state.get("battle_tactic") or "frontal"
        tactic_btn = discord.ui.Button(
            label=f"⚔️ {bt.title()}", style=discord.ButtonStyle.primary,
            row=4)
        tactic_btn.callback = self._on_battle_tactic_cycle
        self.add_item(tactic_btn)
        campaign = self.plan.get("campaign") or {}
        chosen = self.plan.get("chosen_formation") or {}
        launch = discord.ui.Button(
            label="🚀 Launch attack",
            style=discord.ButtonStyle.danger, row=4,
            disabled=not (chosen.get("feasible", True)
                          and campaign.get("gate_ok", True)))
        launch.callback = self._on_launch
        self.add_item(launch)
        cancel = discord.ui.Button(
            label="Cancel", style=discord.ButtonStyle.secondary,
            row=4)
        cancel.callback = self._on_cancel
        self.add_item(cancel)

    async def _on_province(self, interaction):
        value = interaction.data["values"][0]
        if value == "__prov_search__":
            await interaction.response.send_modal(
                ProvinceSearchModal(self))
            return
        if value in ("__prov_prev__", "__prov_next__"):
            self.prov_page += -1 if value == "__prov_prev__" else 1
            self._rebuild()
            await self._refresh(interaction)
            return
        if value == "__prov_filter__":
            idx = PROVINCE_FILTERS.index(self.prov_filter) \
                if self.prov_filter in PROVINCE_FILTERS else 0
            self.prov_filter = PROVINCE_FILTERS[
                (idx + 1) % len(PROVINCE_FILTERS)]
            self.prov_page = 0
            self._rebuild()
            await self._refresh(interaction)
            return
        if value == "__prov_clear__":
            self.prov_query, self.prov_filter = "", "all"
            self.prov_page = 0
            self._rebuild()
            await self._refresh(interaction)
            return
        await self.apply(province=value, strategy=None,
                         confirming=False, refetch=True)
        await self._refresh(interaction)

    async def _on_strategy(self, interaction):
        await self.apply(strategy=interaction.data["values"][0],
                         confirming=False)
        await self._refresh(interaction)

    async def _on_level_step(self, interaction, delta):
        level = max(1, min(10, (self.state.get("level") or 5)
                           + delta * 2))
        await self.apply(level=level, confirming=False)
        await self._refresh(interaction)

    async def _refresh(self, interaction):
        await interaction.response.edit_message(
            content=None, embed=self.embed_fn(self.plan, self.state),
            view=self)

    async def _on_domain(self, interaction):
        await self.apply(domain=interaction.data["values"][0],
                         confirming=False)
        await self._refresh(interaction)

    async def _on_formation(self, interaction):
        await self.apply(formation=interaction.data["values"][0],
                         confirming=False)
        await self._refresh(interaction)

    async def _on_level(self, interaction):
        await self.apply(level=int(interaction.data["values"][0]),
                         confirming=False)
        await self._refresh(interaction)

    async def _on_battle_tactic(self, interaction):
        await self.apply(
            battle_tactic=interaction.data["values"][0],
            confirming=False)
        await self._refresh(interaction)

    async def _on_battle_tactic_cycle(self, interaction):
        keys = [k for k, _ in BATTLE_TACTICS]
        cur = self.state.get("battle_tactic") or "frontal"
        nxt = keys[(keys.index(cur) + 1) % len(keys)] \
            if cur in keys else "frontal"
        await self.apply(battle_tactic=nxt, confirming=False)
        await self._refresh(interaction)

    async def _on_compare(self, interaction):
        self.state["compare"] = not self.state.get("compare")
        self._rebuild()
        await self._refresh(interaction)

    async def _on_recalc(self, interaction):
        await self.apply(refetch=True)
        await self._refresh(interaction)

    async def _on_launch(self, interaction):
        self.state["confirming"] = True
        self._rebuild()
        await self._refresh(interaction)

    async def _on_back(self, interaction):
        self.state["confirming"] = False
        self._rebuild()
        await self._refresh(interaction)

    async def _on_confirm_launch(self, interaction):
        self.disable_all()
        chosen = self.plan.get("chosen_formation") or {}
        await interaction.response.edit_message(
            content=(f"🚀 **Launching the attack** — "
                     f"{self.state.get('domain')} / "
                     f"{chosen.get('name', 'AI formation')}…"),
            embed=None, view=self)
        self.stop()
        await _maybe_await(
            self.launch_fn(interaction, self.state, self.plan))

    async def _on_cancel(self, interaction):
        self.disable_all()
        await interaction.response.edit_message(
            content="❌ Tactics menu closed — no attack launched.",
            embed=None, view=self)
        self.stop()
