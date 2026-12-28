"""Interactive flag editor view (.flag editor / .flageditor).

Fully interactive, one message edited in place on every change:
pattern dropdown, primary/secondary/accent preset-palette
dropdowns (each with a "Custom hex…" entry opening a modal),
Swap / Random / Reset buttons, a live preview image re-rendered
on every change, and Save/Cancel buttons. Owner-only
(AuthorOnlyView); on timeout the components disable and the
message says the editor closed. The view holds
only editor state; persistence is the caller's `apply_design`
coroutine, which receives the validated design dict and returns
True once it is saved (union-wide handling lives in the command).
"""
import io
import logging
import random

import discord

from bot.customize import (FLAG_PALETTE, FLAG_PATTERNS, FlagError,
                           render_flag_design, validate_flag_design)
from bot.views import AuthorOnlyView

logger = logging.getLogger(__name__)

_SLOTS = ("primary", "secondary", "accent")
_SLOT_LABELS = {"primary": "Primary", "secondary": "Secondary",
                "accent": "Accent"}
CUSTOM_HEX_VALUE = "__custom_hex__"


def _palette_name(hex_color):
    for name, value in FLAG_PALETTE:
        if value == hex_color:
            return name
    return hex_color


class CustomHexModal(discord.ui.Modal):
    """Custom hex entry for one colour slot, opened from that
    slot's dropdown ("Custom hex…" option)."""

    def __init__(self, view, slot):
        super().__init__(
            title=f"{_SLOT_LABELS[slot]} colour — custom hex")
        self.editor = view
        self.slot = slot
        self.hex_input = discord.ui.TextInput(
            label="Hex code or colour name",
            placeholder="#ff8800 or orange",
            default=view.design[slot], max_length=32)
        self.add_item(self.hex_input)

    async def on_submit(self, interaction):
        try:
            self.editor.set_color(self.slot, self.hex_input.value)
        except FlagError as problem:
            await interaction.response.send_message(
                f"❌ {problem}", ephemeral=True)
            return
        await self.editor._rerender(interaction)


class FlagEditorView(AuthorOnlyView):
    """Design state + dropdowns; preview re-renders per change."""

    def __init__(self, author_id, design, apply_design,
                 nation_name="your nation", timeout=300):
        super().__init__(
            author_id, timeout=timeout,
            deny_message="This isn't your flag editor — run "
                         "`.flag editor` to design your own flag.")
        self.design = validate_flag_design(design)
        self.initial_design = dict(self.design)
        self.rng = random.Random()
        self._apply_design = apply_design
        self.nation_name = nation_name
        self.applied = False
        self.cancelled = False

        self.pattern_select = discord.ui.Select(
            placeholder="Pattern…", row=0)
        self.pattern_select.callback = self._on_pattern
        self.add_item(self.pattern_select)
        self.color_selects = {}
        for row, slot in enumerate(_SLOTS, start=1):
            select = discord.ui.Select(
                placeholder=f"{_SLOT_LABELS[slot]} colour…", row=row)
            select.callback = self._make_color_callback(slot)
            self.color_selects[slot] = select
            self.add_item(select)
        self.apply_button = discord.ui.Button(
            label="Save flag", style=discord.ButtonStyle.success,
            emoji="🚩", row=4)
        self.apply_button.callback = self._on_apply
        self.add_item(self.apply_button)
        self.swap_button = discord.ui.Button(
            label="Swap", style=discord.ButtonStyle.primary,
            emoji="🔀", row=4)
        self.swap_button.callback = self._on_swap
        self.add_item(self.swap_button)
        self.random_button = discord.ui.Button(
            label="Random", style=discord.ButtonStyle.primary,
            emoji="🎲", row=4)
        self.random_button.callback = self._on_random
        self.add_item(self.random_button)
        self.reset_button = discord.ui.Button(
            label="Reset", style=discord.ButtonStyle.secondary,
            emoji="↩️", row=4)
        self.reset_button.callback = self._on_reset
        self.add_item(self.reset_button)
        self.cancel_button = discord.ui.Button(
            label="Cancel", style=discord.ButtonStyle.danger,
            row=4)
        self.cancel_button.callback = self._on_cancel
        self.add_item(self.cancel_button)
        self._refresh_options()

    # ---------------------------------------------------------- state
    def _refresh_options(self):
        """Rebuild dropdown options so the current choices show as
        the selected defaults after every change."""
        self.pattern_select.options = [
            discord.SelectOption(
                label=label, value=key,
                default=(key == self.design["pattern"]))
            for key, label in FLAG_PATTERNS.items()]
        for slot, select in self.color_selects.items():
            current = self.design[slot]
            options = [
                discord.SelectOption(
                    label=name, value=value, description=value,
                    default=(value == current))
                for name, value in FLAG_PALETTE]
            options.append(discord.SelectOption(
                label="Custom hex…", value=CUSTOM_HEX_VALUE,
                description="Type any hex code / colour name",
                emoji="🎨"))
            if current not in {value for _n, value in FLAG_PALETTE}:
                # A saved/map colour outside the palette still shows
                # as the current choice instead of vanishing.
                options.insert(0, discord.SelectOption(
                    label=f"Current ({current})", value=current,
                    description=current, default=True))
            select.options = options[:25]

    def set_pattern(self, pattern):
        """Validate + set the pattern; raises FlagError if unknown."""
        self.design = validate_flag_design(
            {**self.design, "pattern": pattern})
        self._refresh_options()
        return self.design

    def set_color(self, slot, value):
        """Validate + set one colour slot; raises FlagError."""
        if slot not in _SLOTS:
            raise FlagError(f"Unknown colour slot {slot!r}.")
        self.design = validate_flag_design(
            {**self.design, slot: value})
        self._refresh_options()
        return self.design

    def swap_colors(self):
        """Rotate primary -> secondary -> accent -> primary."""
        d = self.design
        self.design = validate_flag_design({
            "pattern": d["pattern"], "primary": d["secondary"],
            "secondary": d["accent"], "accent": d["primary"]})
        self._refresh_options()
        return self.design

    def randomize(self):
        """Random pattern + palette colours (primary != secondary)."""
        palette = [value for _name, value in FLAG_PALETTE]
        primary, secondary = self.rng.sample(palette, 2)
        self.design = validate_flag_design({
            "pattern": self.rng.choice(list(FLAG_PATTERNS)),
            "primary": primary, "secondary": secondary,
            "accent": self.rng.choice(palette)})
        self._refresh_options()
        return self.design

    def reset(self):
        """Back to the design the editor opened with."""
        self.design = dict(self.initial_design)
        self._refresh_options()
        return self.design

    # -------------------------------------------------------- preview
    def preview_file(self):
        """Fresh preview PNG (480x320) of the current design."""
        img = render_flag_design(self.design, size=(480, 320))
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        buf.seek(0)
        return discord.File(buf, filename="flag-preview.png")

    def embed(self):
        design = self.design
        embed = discord.Embed(
            title=f"🚩 Flag editor — {self.nation_name}",
            description=(
                f"**Pattern:** {FLAG_PATTERNS[design['pattern']]}\n"
                + "\n".join(
                    f"**{_SLOT_LABELS[slot]}:** "
                    f"{_palette_name(design[slot])} "
                    f"(`{design[slot]}`)" for slot in _SLOTS)
                + "\n\nPick a pattern and colours (or **Custom "
                  "hex…** in a colour menu) — the preview updates "
                  "live. 🔀 Swap rotates colours, 🎲 Random rolls a "
                  "new design, ↩️ Reset restores your starting "
                  "flag. **Save flag** flies it on `.map` (flags "
                  "mode), `.status` and the dashboard."),
            color=int(design["primary"][1:], 16))
        embed.set_image(url="attachment://flag-preview.png")
        return embed

    # ------------------------------------------------------ callbacks
    async def _rerender(self, interaction):
        await interaction.response.edit_message(
            embed=self.embed(), view=self,
            attachments=[self.preview_file()])

    async def _on_pattern(self, interaction):
        try:
            self.set_pattern(interaction.data["values"][0])
        except FlagError as problem:
            await interaction.response.send_message(
                f"❌ {problem}", ephemeral=True)
            return
        await self._rerender(interaction)

    def _make_color_callback(self, slot):
        async def _on_color(interaction):
            if interaction.data["values"][0] == CUSTOM_HEX_VALUE:
                await interaction.response.send_modal(
                    CustomHexModal(self, slot))
                return
            try:
                self.set_color(slot, interaction.data["values"][0])
            except FlagError as problem:
                await interaction.response.send_message(
                    f"❌ {problem}", ephemeral=True)
                return
            await self._rerender(interaction)
        return _on_color

    async def _on_swap(self, interaction):
        self.swap_colors()
        await self._rerender(interaction)

    async def _on_random(self, interaction):
        self.randomize()
        await self._rerender(interaction)

    async def _on_reset(self, interaction):
        self.reset()
        await self._rerender(interaction)

    async def on_timeout(self):
        self.disable_all()
        if self.message is not None and not self.applied \
                and not self.cancelled:
            embed = self.embed()
            embed.title = (f"🚩 Flag editor timed out — "
                           f"{self.nation_name}")
            embed.description = (
                "This editor closed after 5 minutes idle and "
                "nothing was saved. Run `.flag editor` to design "
                "again.")
            try:
                await self.message.edit(embed=embed, view=self)
            except discord.HTTPException:
                pass

    async def apply(self):
        """Persist via the caller's coroutine; True on success.
        Split from the button callback so tests (and any future
        caller) can drive it without a fake interaction."""
        if self.applied or self.cancelled:
            return self.applied
        ok = await self._apply_design(dict(self.design))
        if ok:
            self.applied = True
            self.disable_all()
            self.stop()
        return bool(ok)

    async def _on_apply(self, interaction):
        try:
            ok = await self.apply()
        except Exception:
            logger.exception("Flag editor apply failed")
            ok = False
        if not ok:
            await interaction.response.send_message(
                "❌ Couldn't save that flag — try Save again.",
                ephemeral=True)
            return
        embed = self.embed()
        embed.title = f"🚩 Flag saved — {self.nation_name}"
        embed.description = (
            "Saved! It now flies on `.map` (flags mode), "
            "`.status` and the dashboard. Reopen with "
            "`.flag editor` any time.")
        await interaction.response.edit_message(
            embed=embed, view=self,
            attachments=[self.preview_file()])

    async def _on_cancel(self, interaction):
        self.cancelled = True
        self.disable_all()
        self.stop()
        embed = self.embed()
        embed.title = f"🚩 Flag editor closed — {self.nation_name}"
        embed.description = ("Nothing was changed — your current "
                             "flag stays as it was.")
        await interaction.response.edit_message(
            embed=embed, view=self,
            attachments=[self.preview_file()])
