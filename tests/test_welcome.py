"""Guild-join welcome: channel choice + permission fallback."""
import asyncio
from types import SimpleNamespace

import discord

from bot.welcome import (candidate_channels, send_guild_welcome,
                         welcome_embed)


class FakeChannel:
    def __init__(self, name, position=0, send=True, embed=True,
                 fail=False):
        self.name = name
        self.position = position
        self._send, self._embed, self._fail = send, embed, fail
        self.sent = []

    def permissions_for(self, me):
        return SimpleNamespace(send_messages=self._send,
                               view_channel=True,
                               embed_links=self._embed)

    async def send(self, content=None, embed=None):
        if self._fail:
            raise discord.Forbidden(
                SimpleNamespace(status=403, reason="no"),
                "Missing Permissions")
        self.sent.append((content, embed))


def guild(channels, system=None, name="Test Server"):
    return SimpleNamespace(name=name, me=object(),
                           system_channel=system,
                           text_channels=channels)


def test_embed_mentions_start_tutorial_warhelp():
    embed = welcome_embed("Test Server")
    text = embed.title + embed.description + "".join(
        f.value for f in embed.fields)
    for needle in ("Welcome to NationBot", ".start", ".tutorial",
                   ".warhelp", ".updates", "/war"):
        assert needle in text


def test_system_channel_preferred():
    general = FakeChannel("general", 0)
    system = FakeChannel("system", 5)
    g = guild([general, system], system=system)
    assert candidate_channels(g)[0] is system
    used = asyncio.run(send_guild_welcome(g))
    assert used is system and system.sent[0][1] is not None
    assert not general.sent


def test_falls_back_to_general_then_first_sendable():
    locked = FakeChannel("general", 0, send=False)
    random = FakeChannel("memes", 1)
    welcome = FakeChannel("welcome", 2)
    g = guild([random, locked, welcome],
              system=FakeChannel("sys", 0, send=False))
    assert candidate_channels(g) == [welcome, random]
    used = asyncio.run(send_guild_welcome(g))
    assert used is welcome


def test_forbidden_channel_tries_next_and_never_raises():
    bad = FakeChannel("general", 0, fail=True)
    good = FakeChannel("chat", 1)
    used = asyncio.run(send_guild_welcome(guild([bad, good])))
    assert used is good and good.sent


def test_no_sendable_channel_returns_none():
    g = guild([FakeChannel("general", send=False)])
    assert asyncio.run(send_guild_welcome(g)) is None


def test_no_embed_permission_sends_plain_text():
    plain = FakeChannel("general", embed=False)
    used = asyncio.run(send_guild_welcome(guild([plain])))
    assert used is plain
    content, embed = plain.sent[0]
    assert embed is None and ".start" in content
