""".updates pagination: pages, bounds, buttons, content limits."""
import asyncio

from bot.updates_pages import PAGES, build_embeds
from bot.views import PaginatorView


def test_pages_cover_latest_roadmap_and_how_to_play():
    titles = [p["title"] for p in PAGES]
    assert any("Latest" in t for t in titles)
    assert sum("Roadmap" in t for t in titles) >= 2
    assert any("How To Play" in t for t in titles)
    latest = " ".join(v for _n, v in PAGES[0]["fields"])
    assert ".focus" in latest and ".decisions" in latest
    assert ".bonds" in latest
    assert ".rebels" in latest and ".dynasty" in latest
    assert ".company" in latest
    older = " ".join(v for page in PAGES
                     for _n, v in page["fields"])
    assert ".move" in older and "15,000" in older


def test_embeds_within_discord_limits_and_paged():
    embeds = build_embeds()
    # Logical pages split into physical embeds under Discord's
    # 6000-char embed limit, so embeds >= PAGES.
    assert len(embeds) >= len(PAGES) >= 4
    for i, embed in enumerate(embeds, 1):
        assert embed.footer.text.startswith(
            f"Page {i}/{len(embeds)}")
        assert len(embed.fields) <= 25, embed.title
        for field in embed.fields:
            assert len(field.value) <= 1024, field.name
            assert len(field.name) <= 256


def test_paginator_bounds_and_buttons():
    pages = build_embeds()
    view = PaginatorView(123, pages)
    assert view.index == 0
    assert view.prev_button.disabled is True
    assert view.next_button.disabled is False
    assert view.current is pages[0]

    class _Response:
        async def edit_message(self, **kwargs):
            pass

    class _Interaction:
        user = type("U", (), {"id": 123})()
        response = _Response()

    async def _click(button):
        await button.callback(_Interaction())

    # Walk to the end; Next disables and can't overshoot.
    for _ in range(len(pages) + 2):
        asyncio.run(_click(view.next_button))
    assert view.index == len(pages) - 1
    assert view.next_button.disabled is True
    assert view.prev_button.disabled is False
    # And back to the start; Prev disables, no undershoot.
    for _ in range(len(pages) + 2):
        asyncio.run(_click(view.prev_button))
    assert view.index == 0
    assert view.prev_button.disabled is True


def test_updates_command_is_hybrid():
    from bot.commands.basic import BasicCommands
    cmd = BasicCommands.show_updates
    assert cmd.name == "updates"
    # Hybrid => slash version exists too (.sync after deploy).
    assert type(cmd).__name__ == "HybridCommand"


def _embed_total(embed):
    total = len(embed.title or "") + len(embed.description or "")
    total += len(embed.footer.text or "") if embed.footer else 0
    total += sum(len(f.name) + len(f.value) for f in embed.fields)
    return total


def test_every_embed_within_6000_and_5500_budget():
    # Regression: grown Latest page was 13,652 chars / 25 fields
    # and .updates crashed live with "Embed size exceeds 6000".
    from bot.updates_pages import MAX_EMBED_CHARS
    embeds = build_embeds()
    assert len(embeds) > len(PAGES)  # Latest split into pages
    for embed in embeds:
        assert _embed_total(embed) <= MAX_EMBED_CHARS <= 6000
        assert len(embed.fields) <= 25
        assert len(embed.title) <= 256
        for field in embed.fields:
            assert len(field.name) <= 256
            assert len(field.value) <= 1024
    # No content dropped by splitting.
    rendered = " ".join(f.value for e in embeds for f in e.fields)
    for page in PAGES:
        for _name, value in page["fields"]:
            assert value.split("\n")[0][:60] in rendered
