"""Find your war: .warpreview no-arg defaults, picker sections."""
import asyncio

import discord

from bot import war_preview
from bot.commands.war_depth import WarDepthCog
from test_coalition_warpreview import Member, _run, _world
from test_integration_local import FakeCtx, FakeInteraction, make_civ


def _cog(bot, monkeypatch):
    monkeypatch.setattr(war_preview, "render_war_preview_gif",
                        lambda data, progress=None: b"GIF89a-fake")
    return WarDepthCog(bot)


def _seed_bot_war(client, wid="bw1", score=50):
    make_civ(client, "bot:british-empire", "British Empire", gold=9000,
             soldiers=500, territories=("India",))
    make_civ(client, "bot:ottoman-empire", "Ottoman Empire", gold=9000,
             soldiers=500, territories=("Turkey",))
    client.seed("wars", wid, {
        "attacker_id": "bot:british-empire",
        "defender_id": "bot:ottoman-empire", "result": "ongoing",
        "war_type": "standard", "war_name": "The Bot War",
        "declared_at": "2026-12-21T00:00:00+00:00",
        "war_score": {"points": {"bot:british-empire": score,
                                 "bot:ottoman-empire": 10},
                      "battles_log": [{"winner_id": "bot:british-empire"}]}})


def test_no_arg_jumps_to_your_only_war(monkeypatch):
    client, db, bot = _world()
    _seed_bot_war(client)
    cog = _cog(bot, monkeypatch)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx)
        assert ctx.sent[-1].get("file") is not None
        assert "Testland" in ctx.sent[-1]["content"]

    _run(scenario())


def test_picker_sections_yours_bot_other(monkeypatch):
    client, db, bot = _world()
    _seed_bot_war(client)
    client.seed("wars", "w2", {  # alice's second war -> picker
        "attacker_id": "111", "defender_id": "444",
        "result": "ongoing", "war_type": "declared",
        "declared_at": "2026-12-22T00:00:00+00:00"})
    client.seed("wars", "w3", {  # other players
        "attacker_id": "333", "defender_id": "555",
        "result": "ongoing", "war_type": "declared",
        "declared_at": "2026-12-23T00:00:00+00:00"})
    cog = _cog(bot, monkeypatch)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx)  # multiple -> picker
        view = ctx.sent[-1]["view"]
        select = next(c for c in view.children
                      if isinstance(c, discord.ui.Select))
        labels = [o.label for o in select.options[2:]]
        assert labels[0].startswith("⭐ YOUR WAR")
        assert labels[1].startswith("⭐ YOUR WAR")
        assert labels[2].startswith("🤖 BOT WAR")
        assert "score 50-10" in labels[2]
        assert labels[3].startswith("⚔️ OTHER WAR")
        # Pick the bot war: it renders (recorded snapshot/log).
        bot_opt = select.options[4]
        interaction = FakeInteraction(
            Member(111, "alice"), data={"values": [bot_opt.value]})
        await select.callback(interaction)
        assert ctx.sent[-1].get("file") is not None
        assert "British Empire" in ctx.sent[-1]["content"]

    _run(scenario())


def test_no_own_war_picker_and_named_still_works(monkeypatch):
    client, db, bot = _world(war=False)
    _seed_bot_war(client)
    cog = _cog(bot, monkeypatch)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx)
        embed = ctx.sent[-1]["embed"]
        assert any("BOT WAR" in f.name for f in embed.fields)
        ctx2 = FakeCtx(Member(111, "alice"))
        await cog.warpreview.callback(cog, ctx2, query="British Empire")
        assert ctx2.sent[-1].get("file") is not None

    _run(scenario())


def test_wars_preview_button(monkeypatch):
    client, db, bot = _world()
    cog = _cog(bot, monkeypatch)

    async def scenario():
        ctx = FakeCtx(Member(111, "alice"))
        await cog.wars.callback(cog, ctx)
        view = ctx.sent[-1]["view"]
        btn = next(c for c in view.children
                   if getattr(c, "label", None) == "Preview")
        await btn.callback(FakeInteraction(Member(111, "alice")))
        assert ctx.sent[-1].get("file") is not None

    _run(scenario())
