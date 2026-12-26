import discord

from bot.commands.basic import HelpView, help_category_embeds, help_overview_embed
from bot.views import ConfirmView

CATEGORIES = {
    "basic": {"name": "🏛️ Basic", "description": "Essentials",
              "commands": {"start": "Start", "status": "Status"}},
    "military": {"name": "⚔️ Military", "description": "War stuff",
                 "commands": {f"cmd{i}": "x" * 90 for i in range(30)}},
}


def test_help_view_has_category_select():
    view = HelpView(author_id=123, categories=CATEGORIES)
    selects = [c for c in view.children if isinstance(c, discord.ui.Select)]
    assert len(selects) == 1
    assert [o.value for o in selects[0].options] == ["basic", "military"]
    assert view.author_id == 123


def test_help_embeds_chunk_long_categories():
    embeds = help_category_embeds(CATEGORIES["military"])
    assert len(embeds) > 1
    for embed in embeds:
        for field in embed.fields:
            assert len(field.value) <= 1024
    overview = help_overview_embed(CATEGORIES)
    assert "Basic" in overview.fields[0].value


def test_confirm_view_defaults_unconfirmed_and_disables():
    view = ConfirmView(author_id=7, confirm_label="Reset my civilization")
    assert view.confirmed is False
    labels = [c.label for c in view.children]
    assert "Reset my civilization" in labels
    view.disable_all()
    assert all(c.disabled for c in view.children)
