"""Reusable discord.ui views (buttons / selects).

All views: only the invoking user may interact (others get an ephemeral
nudge), buttons disable themselves on timeout, and the message is edited
to show the disabled state so dead buttons don't look clickable.
"""
import logging

import discord

logger = logging.getLogger(__name__)


class AuthorOnlyView(discord.ui.View):
    def __init__(self, author_id, timeout=120, deny_message=None):
        super().__init__(timeout=timeout)
        # Bot-country ids ("bot:british-empire") must never crash a
        # view constructor — they simply never match a Discord user,
        # so the buttons stay unusable by anyone (callers should
        # instant-roll bot decisions instead of building a view).
        self.author_id = (int(author_id)
                          if str(author_id).isdigit() else author_id)
        self.message = None  # set by caller after sending
        self.deny_message = deny_message or (
            "This isn't your menu — run the command yourself to get one.")
        self._busy = False

    async def begin(self, interaction):
        """Double-click guard: True if this click may proceed.

        Call first in spend/action callbacks; pair with end() in a
        finally block. A second click while the first is still
        running gets an ephemeral nudge instead of double-charging.
        """
        if self._busy:
            try:
                await interaction.response.send_message(
                    "⏳ Still working on your last click…",
                    ephemeral=True)
            except Exception:
                pass
            return False
        self._busy = True
        return True

    def end(self):
        self._busy = False

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                self.deny_message, ephemeral=True)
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


class ProposalView(AuthorOnlyView):
    """Accept/Decline buttons for a proposal sent to one recipient.

    on_accept/on_decline: async callables(interaction) -> str result
    message. Buttons disable after either decision (or timeout), so a
    proposal can't be accepted twice from the buttons; the underlying
    accept logic is transactional/idempotent anyway.

    reopen_on_error: for handlers whose ❌/⌛ result means "failed
    cleanly, proposal still answerable" (e.g. can't afford it yet) —
    the buttons re-enable so the recipient can retry before expiry
    instead of being locked out by one failed click. Off by default
    because some handlers use ❌ for a final decline.
    """

    def __init__(self, recipient_id, on_accept, on_decline, timeout=1800,
                 reopen_on_error=False):
        super().__init__(
            recipient_id, timeout=timeout,
            deny_message="This proposal isn't addressed to you.")
        self.on_accept = on_accept
        self.on_decline = on_decline
        self.reopen_on_error = reopen_on_error
        self.decided = False

    async def _decide(self, interaction, handler):
        if self.decided:
            await interaction.response.send_message(
                "Already decided.", ephemeral=True)
            return
        self.decided = True
        self.disable_all()
        await interaction.response.defer()
        try:
            result = await handler(interaction)
        except Exception:
            logger.exception("Proposal handler failed")
            result = "❌ Something went wrong handling that proposal."
        if self.reopen_on_error and isinstance(result, str) and \
                result.startswith(("❌", "⌛")):
            # Clean failure: proposal still open, let them retry.
            self.decided = False
            for item in self.children:
                item.disabled = False
            try:
                await interaction.edit_original_response(
                    content=result, view=self)
            except discord.HTTPException:
                pass
            return
        try:
            await interaction.edit_original_response(
                content=result, view=self)
        except discord.HTTPException:
            pass
        self.stop()

    @discord.ui.button(label="Accept", style=discord.ButtonStyle.success,
                       emoji="✅")
    async def accept_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        await self._decide(interaction, self.on_accept)

    @discord.ui.button(label="Decline", style=discord.ButtonStyle.danger,
                       emoji="❌")
    async def decline_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        await self._decide(interaction, self.on_decline)


class PaginatorView(AuthorOnlyView):
    """Prev/Next buttons over a list of embeds."""

    def __init__(self, author_id, pages, timeout=180):
        super().__init__(author_id, timeout=timeout)
        self.pages = list(pages) or [discord.Embed(description="Nothing here.")]
        self.index = 0
        self._sync_buttons()

    def _sync_buttons(self):
        self.prev_button.disabled = self.index <= 0
        self.next_button.disabled = self.index >= len(self.pages) - 1

    @property
    def current(self):
        return self.pages[self.index]

    async def _show(self, interaction):
        self._sync_buttons()
        await interaction.response.edit_message(
            embed=self.current, view=self)

    @discord.ui.button(label="◀ Prev", style=discord.ButtonStyle.secondary)
    async def prev_button(self, interaction: discord.Interaction,
                          button: discord.ui.Button):
        self.index = max(0, self.index - 1)
        await self._show(interaction)

    @discord.ui.button(label="Next ▶", style=discord.ButtonStyle.secondary)
    async def next_button(self, interaction: discord.Interaction,
                          button: discord.ui.Button):
        self.index = min(len(self.pages) - 1, self.index + 1)
        await self._show(interaction)


class ProfileView(AuthorOnlyView):
    """Buttons under .status: row 1 Map/Quests/Achievements/Leaderboard,
    row 2 Wonders/Market/Auction/Card (8 total, within row limits).

    handlers: {key: async callable(interaction)} supplied by the cog
    that owns the profile embed, so views.py stays logic-free.
    """

    def __init__(self, author_id, handlers, timeout=180):
        super().__init__(author_id, timeout=timeout)
        self.handlers = handlers

    async def _run(self, key, interaction):
        handler = self.handlers.get(key)
        if handler is None:
            await interaction.response.send_message(
                "That panel isn't available right now.", ephemeral=True)
            return
        await handler(interaction)

    @discord.ui.button(label="Map", style=discord.ButtonStyle.primary,
                       emoji="🗺️")
    async def map_button(self, interaction: discord.Interaction,
                         button: discord.ui.Button):
        await self._run("map", interaction)

    @discord.ui.button(label="Quests", style=discord.ButtonStyle.success,
                       emoji="📜")
    async def quests_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        await self._run("quests", interaction)

    @discord.ui.button(label="Achievements",
                       style=discord.ButtonStyle.secondary, emoji="🏆")
    async def achievements_button(self, interaction: discord.Interaction,
                                  button: discord.ui.Button):
        await self._run("achievements", interaction)

    @discord.ui.button(label="Leaderboard",
                       style=discord.ButtonStyle.secondary, emoji="👑")
    async def leaderboard_button(self, interaction: discord.Interaction,
                                 button: discord.ui.Button):
        await self._run("leaderboard", interaction)

    @discord.ui.button(label="Wonders", style=discord.ButtonStyle.secondary,
                       emoji="🏛️", row=1)
    async def wonders_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        await self._run("wonders", interaction)

    @discord.ui.button(label="Market", style=discord.ButtonStyle.secondary,
                       emoji="🛒", row=1)
    async def market_button(self, interaction: discord.Interaction,
                            button: discord.ui.Button):
        await self._run("market", interaction)

    @discord.ui.button(label="Auction", style=discord.ButtonStyle.secondary,
                       emoji="🔨", row=1)
    async def auction_button(self, interaction: discord.Interaction,
                             button: discord.ui.Button):
        await self._run("auction", interaction)

    @discord.ui.button(label="Card", style=discord.ButtonStyle.primary,
                       emoji="🪪", row=1)
    async def card_button(self, interaction: discord.Interaction,
                          button: discord.ui.Button):
        await self._run("card", interaction)
