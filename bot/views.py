"""Reusable discord.ui views (buttons / selects).

All views: only the invoking user may interact (others get an ephemeral
nudge), buttons disable themselves on timeout, and the message is edited
to show the disabled state so dead buttons don't look clickable.
"""
import logging

import discord

logger = logging.getLogger(__name__)


class AuthorOnlyView(discord.ui.View):
    def __init__(self, author_id, timeout=120):
        super().__init__(timeout=timeout)
        self.author_id = int(author_id)
        self.message = None  # set by caller after sending

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                "This isn't your menu — run the command yourself to get one.",
                ephemeral=True,
            )
            return False
        return True

    def disable_all(self):
        for item in self.children:
            item.disabled = True

    async def on_timeout(self):
        self.disable_all()
        if self.message is not None:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                pass


class ConfirmView(AuthorOnlyView):
    """Confirm/Cancel buttons for destructive or expensive actions.

    Usage:
        view = ConfirmView(ctx.author.id)
        msg = await ctx.send(embed=embed, view=view)
        view.message = msg
        await view.wait()
        if view.confirmed: ...
    """

    def __init__(self, author_id, timeout=60, confirm_label="Confirm",
                 cancel_label="Cancel"):
        super().__init__(author_id, timeout=timeout)
        self.confirmed = False
        self.confirm_button.label = confirm_label
        self.cancel_button.label = cancel_label

    @discord.ui.button(label="Confirm", style=discord.ButtonStyle.danger)
    async def confirm_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        self.confirmed = True
        self.disable_all()
        await interaction.response.edit_message(view=self)
        self.stop()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        self.confirmed = False
        self.disable_all()
        await interaction.response.edit_message(view=self)
        self.stop()
