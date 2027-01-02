"""Discord UI for `.pact discuss`: author-only menus, confirm steps.

Views only collect choices; every decision/effect goes through
bot.pact_discussion via callbacks supplied by DiplomacyCommands.
AuthorOnlyView gives author-only interaction + timeout disabling.
"""
import discord

from bot.views import AuthorOnlyView

TOPIC_BUTTONS = (
    ("war", "⚔️ War", discord.ButtonStyle.danger),
    ("peace", "🕊️ Peace", discord.ButtonStyle.success),
    ("aid", "💰 Aid", discord.ButtonStyle.primary),
    ("counterattack", "🧭 Counterattack",
     discord.ButtonStyle.danger),
    ("trade", "🔁 Trade", discord.ButtonStyle.primary),
)


def _fit_fields(embed, fields, footer=""):
    """Add fields within Discord limits: <=25 fields, name <=256,
    value <=1024, whole embed <6000 chars (description, which
    opens with the leader quote, is never trimmed to fit fields)."""
    budget = (5900 - len(embed.title or "")
              - len(embed.description or "") - len(footer))
    for field in (fields or [])[:25]:
        name = str(field["name"])[:256]
        value = str(field["value"])[:1024]
        room = budget - len(name)
        if room <= 0:
            break
        value = value[:room]
        embed.add_field(name=name, value=value, inline=False)
        budget -= len(name) + len(value)
    return embed


def discussion_embed(discussion, reply_override=None):
    """Result embed: description opens with 💬 **<leader> says:**
    quoted reply + status/verdict line (see discussion_view)."""
    from bot import pact_discussion as _pd
    view = _pd.discussion_view(discussion,
                               reply_override=reply_override)
    embed = discord.Embed(
        title=view["title"][:256],
        description=view["description"][:4096],
        color=discord.Color.teal())
    footer = (f"Discussion {view['id']} · status {view['status']} · "
              "`.pact discuss` reopens the menu")[:2048]
    _fit_fields(embed, view["fields"], footer)
    embed.set_footer(text=footer)
    return embed


def leader_content(discussion, reply_override=None, extra=None):
    """Message content carrying the leader quote + verdict
    alongside the embed, so the reply shows even if the embed is
    collapsed/not rendered.  Capped under Discord's 2000 limit."""
    from bot import pact_discussion as _pd
    view = _pd.discussion_view(discussion,
                               reply_override=reply_override)
    content = f"{view['leader_quote']}\n{view['status_line']}"
    if extra:
        content += f"\n\n{extra}"
    return content[:1900]


def counter_embed(discussion):
    """Counter-propose screen: keeps the leader's words on top
    instead of dropping them for a bare 'adjust the terms'."""
    from bot import pact_discussion as _pd
    view = _pd.discussion_view(discussion)
    description = (
        f"{view['leader_quote']}\n\n{view['status_line']}\n"
        f"📋 Proposal: {view['proposal_summary']}\n\n"
        "↩️ Adjust the terms below — your leader re-evaluates "
        "with the same memory.")[:4096]
    return discord.Embed(
        title="↩️ Counter-propose"[:256],
        description=description,
        color=discord.Color.teal())


def _leader_label(ctx_data):
    leader = (ctx_data or {}).get("leader") or {}
    from bot import bot_countries as _bc
    return (_bc.bot_label(leader) if leader.get("is_bot")
            else leader.get("name") or "Your leader")


def menu_content(ctx_data):
    """Menu message content: the leader's greeting, quoted."""
    from bot import pact_discussion as _pd
    return _pd.leader_quote(
        _leader_label(ctx_data),
        (ctx_data or {}).get("greeting"))[:1900]


def preview_embed(summary, ctx_data=None):
    """Send-proposal preview: shows the leader's greeting words
    (what they said when you opened the menu) above the terms."""
    from bot import pact_discussion as _pd
    lines = []
    if ctx_data and ctx_data.get("greeting"):
        lines.append(_pd.leader_quote(
            _leader_label(ctx_data), ctx_data["greeting"]))
        lines.append("")
    lines.append(summary)
    lines.append(
        "\nYour leader judges it from ideology, relationship, "
        "grievances and promises kept/broken, and replies in "
        "their own words. Nothing executes until you confirm "
        "after acceptance.")
    return discord.Embed(
        title="🗣️ Send this proposal to your leader?",
        description="\n".join(lines)[:4096],
        color=discord.Color.teal())


def menu_embed(ctx_data):
    pact = ctx_data["pact"]
    leader = ctx_data["leader"]
    memory = ctx_data.get("memory") or {}
    personality = memory.get("personality") or {}
    from bot import pact_discussion as _pd
    leader_label = _leader_label(ctx_data)
    lines = [
        _pd.leader_quote(leader_label,
                         ctx_data.get("greeting") or ""),
        "",
        f"**{leader_label}** leads **{pact.get('name')}**.",
        "",
        f"🧠 Relationship **{memory.get('relationship', 0):+d}** · "
        f"accept threshold **{ctx_data.get('threshold')}** · "
        f"{personality.get('ideology') or 'no ideology'}/"
        f"{personality.get('tier')} · aggression "
        f"{personality.get('aggression')} · generosity "
        f"{personality.get('generosity')} · caution "
        f"{personality.get('caution')} · pride "
        f"{personality.get('pride')}",
    ]
    grievances = memory.get("grievances") or []
    if grievances:
        lines.append("💢 Grievances: " + "; ".join(
            g["text"] for g in grievances[-3:]))
    promises = [p for p in memory.get("promises") or []
                if p.get("status") in ("made", "blocked")]
    if promises:
        lines.append("🤞 Open promises: " + "; ".join(
            p["detail"] for p in promises[-3:]))
    pending = ctx_data.get("pending_for_member") or []
    if pending:
        lines.append(f"⏳ {len(pending)} accepted proposal(s) "
                     "awaiting your confirm — tap Pending.")
    lines.append("\nPick a topic. Nothing executes without a "
                 "confirm step.")
    embed = discord.Embed(
        title=f"🗣️ Discuss with your pact leader — "
              f"{pact.get('name')}",
        description="\n".join(lines)[:4096],
        color=discord.Color.teal())
    return embed


class _MessageModal(discord.ui.Modal, title="Message your leader"):
    text = discord.ui.TextInput(
        label="Your message", style=discord.TextStyle.paragraph,
        max_length=500, required=True,
        placeholder="Speak freely — your leader remembers tone.")

    def __init__(self, on_submit):
        super().__init__()
        self._on_submit = on_submit

    async def on_submit(self, interaction):
        await self._on_submit(interaction, str(self.text.value))


class DiscussMenuView(AuthorOnlyView):
    """Topic picker. on_topic(interaction, topic),
    on_message(interaction, text), on_pending(interaction)."""

    def __init__(self, author_id, on_topic, on_message,
                 on_pending=None, has_pending=False):
        super().__init__(author_id, timeout=300,
                         deny_message="Not your discussion menu.")
        self._on_topic = on_topic
        self._on_message = on_message
        for topic, label, style in TOPIC_BUTTONS:
            btn = discord.ui.Button(label=label, style=style, row=0)
            btn.callback = self._make(topic)
            self.add_item(btn)
        msg = discord.ui.Button(label="💬 Message", row=1,
                                style=discord.ButtonStyle.secondary)
        msg.callback = self._message
        self.add_item(msg)
        if has_pending and on_pending is not None:
            pending = discord.ui.Button(
                label="⏳ Pending", row=1,
                style=discord.ButtonStyle.primary)
            pending.callback = lambda i: on_pending(i)
            self.add_item(pending)
        close = discord.ui.Button(label="Close", row=1,
                                  style=discord.ButtonStyle.secondary)
        close.callback = self._close
        self.add_item(close)

    def _make(self, topic):
        async def _cb(interaction):
            await self._on_topic(interaction, topic)
        return _cb

    async def _message(self, interaction):
        await interaction.response.send_modal(
            _MessageModal(self._on_message))

    async def _close(self, interaction):
        self.disable_all()
        await interaction.response.edit_message(
            content="🗣️ Discussion closed.", embed=None, view=self)
        self.stop()


class DiscussTargetView(AuthorOnlyView):
    """Rival pact picker (active alliance-war enemy first)."""

    def __init__(self, author_id, rivals, on_pick, on_back):
        super().__init__(author_id, timeout=300,
                         deny_message="Not your discussion menu.")
        options = []
        for rival in (rivals or [])[:25]:
            label = rival.get("name") or "?"
            if rival.get("at_war"):
                label = f"⚔️ {label} (at war)"
            options.append(discord.SelectOption(
                label=label[:100], value=str(rival.get("name"))[:100],
                description=f"{len(rival.get('members') or [])} "
                            "member(s)"[:100]))
        select = discord.ui.Select(
            placeholder="Pick the enemy pact…", options=options,
            row=0, disabled=not options)
        select.callback = lambda i: on_pick(i, select.values[0])
        self.add_item(select)
        back = discord.ui.Button(label="← Topics", row=1,
                                 style=discord.ButtonStyle.secondary)
        back.callback = lambda i: on_back(i)
        self.add_item(back)


class DiscussAidView(AuthorOnlyView):
    def __init__(self, author_id, on_pick, on_back):
        super().__init__(author_id, timeout=300,
                         deny_message="Not your discussion menu.")
        for label, gold, soldiers, give in (
                ("💰 Ask 500 gold", 500, 0, False),
                ("💰 Ask 1,000 gold", 1000, 0, False),
                ("🤝 Ask 500g + 200🪖", 500, 200, False),
                ("🎁 Give 500 gold", 500, 0, True)):
            btn = discord.ui.Button(
                label=label, row=0,
                style=discord.ButtonStyle.primary)
            btn.callback = self._make(on_pick, gold, soldiers, give)
            self.add_item(btn)
        back = discord.ui.Button(label="← Topics", row=1,
                                 style=discord.ButtonStyle.secondary)
        back.callback = lambda i: on_back(i)
        self.add_item(back)

    @staticmethod
    def _make(on_pick, gold, soldiers, give):
        async def _cb(interaction):
            await on_pick(interaction, gold, soldiers, give)
        return _cb


class DiscussConfirmView(AuthorOnlyView):
    """Confirm before a proposal is sent / executed."""

    def __init__(self, author_id, confirm_label, on_confirm,
                 on_cancel):
        super().__init__(author_id, timeout=300,
                         deny_message="Not your discussion menu.")
        confirm = discord.ui.Button(
            label=confirm_label, row=0,
            style=discord.ButtonStyle.success)
        confirm.callback = lambda i: on_confirm(i)
        self.add_item(confirm)
        cancel = discord.ui.Button(
            label="Cancel", row=0,
            style=discord.ButtonStyle.secondary)
        cancel.callback = lambda i: on_cancel(i)
        self.add_item(cancel)


class DiscussResultView(AuthorOnlyView):
    """Accepted/countered: confirm execute, counter-propose, or
    cancel (broken promise).  Otherwise: discuss again / close."""

    def __init__(self, author_id, discussion, on_confirm,
                 on_counter, on_cancel, on_again):
        super().__init__(author_id, timeout=600,
                         deny_message="Not your discussion menu.")
        status = discussion.get("status")
        if status in ("accepted_pending_confirm", "counter_proposed"):
            confirm = discord.ui.Button(
                label="✅ Confirm execute", row=0,
                style=discord.ButtonStyle.success)
            confirm.callback = lambda i: on_confirm(i)
            self.add_item(confirm)
            counter = discord.ui.Button(
                label="↩️ Counter-propose", row=0,
                style=discord.ButtonStyle.primary)
            counter.callback = lambda i: on_counter(i)
            self.add_item(counter)
            cancel = discord.ui.Button(
                label="💔 Cancel (broken promise)", row=0,
                style=discord.ButtonStyle.danger)
            cancel.callback = lambda i: on_cancel(i)
            self.add_item(cancel)
        else:
            again = discord.ui.Button(
                label="🗣️ Discuss again", row=0,
                style=discord.ButtonStyle.primary)
            again.callback = lambda i: on_again(i)
            self.add_item(again)
            close = discord.ui.Button(
                label="Close", row=0,
                style=discord.ButtonStyle.secondary)
            close.callback = self._close
            self.add_item(close)

    async def _close(self, interaction):
        self.disable_all()
        await interaction.response.edit_message(
            content="🗣️ Discussion closed.", embed=None, view=self)
        self.stop()


class DiscussAdjustView(AuthorOnlyView):
    """Counter-propose adjustments; leader re-evaluates."""

    def __init__(self, author_id, discussion, on_adjust, on_back):
        super().__init__(author_id, timeout=300,
                         deny_message="Not your discussion menu.")
        topic = discussion.get("topic")
        options = []
        if topic == "counterattack":
            options = [("🐢 Lower intensity", {"intensity_delta": -2}),
                       ("🔥 Raise intensity", {"intensity_delta": 2}),
                       ("💰 More aid", {"aid_mult": 2}),
                       ("🪙 Less aid", {"aid_mult": 0.5})]
        elif topic == "aid":
            options = [("🪙 Ask half", {"gold_mult": 0.5}),
                       ("💰 Ask double", {"gold_mult": 2})]
        elif topic == "trade":
            options = [("🪙 Smaller swap", {"gold_mult": 0.5}),
                       ("💰 Bigger swap", {"gold_mult": 2})]
        else:
            options = [("↻ Ask again", {})]
        for label, adjust in options:
            btn = discord.ui.Button(
                label=label, row=0,
                style=discord.ButtonStyle.primary)
            btn.callback = self._make(on_adjust, adjust)
            self.add_item(btn)
        back = discord.ui.Button(label="← Back", row=1,
                                 style=discord.ButtonStyle.secondary)
        back.callback = lambda i: on_back(i)
        self.add_item(back)

    @staticmethod
    def _make(on_adjust, adjust):
        async def _cb(interaction):
            await on_adjust(interaction, adjust)
        return _cb
