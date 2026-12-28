"""Mention chat must not also trigger CommandNotFound.

Regression: "@NationBot check out my nation" got the advisor's
conversational reply PLUS "❌ Command `.Check` not found. Did you
mean: /cheer..." because the prefix is when_mentioned_or('.').
"""
from discord.ext import commands

from bot.utils import conversational_non_command, describe_command_error

BOT_ID = 123456789
NAMES = ["status", "attack", "cheer", "warhelp", "updates", "ach"]


def chat(content):
    return conversational_non_command(content, BOT_ID, NAMES)


def test_mention_sentence_is_conversation():
    assert chat(f"<@{BOT_ID}> check out my nation")
    assert chat(f"<@!{BOT_ID}> how do I declare war?")
    assert chat(f"<@{BOT_ID}> hello")
    assert chat(f"<@{BOT_ID}>")


def test_mention_real_command_still_runs():
    assert not chat(f"<@{BOT_ID}> status")
    assert not chat(f"<@{BOT_ID}> attack British Empire")
    assert not chat(f"<@{BOT_ID}> .status")
    assert not chat(f"<@{BOT_ID}> ACH")  # alias, case-insensitive


def test_mention_other_user_is_not_ours():
    assert not chat("<@999> check out my nation")


def test_dot_sentence_is_conversation():
    assert chat(".check out my nation")
    assert chat(".hello there friend")


def test_dot_typo_still_gets_suggestions():
    # Single-word typo: not conversational, error path suggests.
    assert not chat(".chear")
    assert not chat(".stats")
    # Close typo with args keeps suggestions too.
    assert not chat(".atack british empire")
    msg, unexpected = describe_command_error(
        commands.CommandNotFound("chear"),
        suggestions=["cheer"], invoked_with="chear")
    assert "not found" in msg and ".cheer" in msg
    assert not unexpected


def test_real_dot_command_untouched():
    assert not chat(".attack British Empire 5 flank")
    assert not chat(".status")
    assert not chat("just chatting, no prefix")
    assert not chat("")
