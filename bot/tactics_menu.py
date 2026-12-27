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

from bot.tactics import FORMATIONS
from bot.views import AuthorOnlyView

LEVEL_CHOICES = [1, 3, 5, 7, 10]


async def _maybe_await(value):
    if inspect.isawaitable(value):
        return await value
    return value


class TacticsTargetView(AuthorOnlyView):
    """Step 1 when no target given: pick a rival civilization."""

    def __init__(self, author_id, rivals, on_pick, timeout=180):
        super().__init__(author_id, timeout=timeout)
        self.on_pick = on_pick
        options = [discord.SelectOption(label=label[:100],
                                        value=str(uid),
                                        description=desc[:100])
                   for uid, label, desc in rivals[:25]]
        select = discord.ui.Select(
            placeholder="🎯 Choose target civilization…",
            options=options, row=0)
        select.callback = self._picked
        self.add_item(select)
        cancel = discord.ui.Button(label="Cancel",
                                   style=discord.ButtonStyle.secondary,
                                   row=1)
        cancel.callback = self._cancel
        self.add_item(cancel)

    async def _picked(self, interaction):
        await self.on_pick(interaction, interaction.data["values"][0])

    async def _cancel(self, interaction):
        self.disable_all()
        await interaction.response.edit_message(
            content="❌ Tactics menu closed.", embed=None, view=self)
        self.stop()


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
            prov_select = discord.ui.Select(
                placeholder="🗺️ Province to capture (direct "
                            "strategy required)", row=2, options=[
                    discord.SelectOption(
                        label=(f"{pr['province']} — "
                               f"{pr.get('progress', 0):.0f}%")[:100],
                        value=pr["province"],
                        description=(pr.get("hint") or "")[:100],
                        default=pr["province"] == self.state.get(
                            "province"))
                    for pr in campaign["provinces"][:25]])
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

        if self.state.get("confirming"):
            confirm = discord.ui.Button(
                label="🚀 Confirm — launching the attack",
                style=discord.ButtonStyle.danger, row=3)
            confirm.callback = self._on_confirm_launch
            self.add_item(confirm)
            back = discord.ui.Button(
                label="← Back to planning",
                style=discord.ButtonStyle.secondary, row=3)
            back.callback = self._on_back
            self.add_item(back)
            return

        compare = discord.ui.Button(
            label=("📊 Hide comparison" if self.state.get("compare")
                   else "📊 Compare formations"),
            style=discord.ButtonStyle.primary, row=3)
        compare.callback = self._on_compare
        self.add_item(compare)
        recalc = discord.ui.Button(
            label="🔄 Recalculate",
            style=discord.ButtonStyle.secondary, row=3)
        recalc.callback = self._on_recalc
        self.add_item(recalc)
        chosen = self.plan.get("chosen_formation") or {}
        launch = discord.ui.Button(
            label="🚀 Launch attack",
            style=discord.ButtonStyle.danger, row=3,
            disabled=not chosen.get("feasible", True))
        launch.callback = self._on_launch
        self.add_item(launch)
        cancel = discord.ui.Button(
            label="Cancel", style=discord.ButtonStyle.secondary,
            row=3)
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
        compare = discord.ui.Button(
            label="📊 Compare", style=discord.ButtonStyle.primary,
            row=4)
        compare.callback = self._on_compare
        self.add_item(compare)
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
        await self.apply(province=interaction.data["values"][0],
                         strategy=None, confirming=False,
                         refetch=True)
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
