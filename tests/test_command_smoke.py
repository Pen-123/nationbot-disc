"""Every-command smoke test.

Invokes EVERY prefix/hybrid command callback (199 top-level, including
both `status` implementations — BasicCommands' is removed at runtime by
UnionCommands, which replaces it — plus all group subcommands) against
a fresh fake-Firestore world with seeded civilizations and plausible
arguments. Goal: no AttributeError/NameError/TypeError from wiring on
the happy path. This is the test that caught `.policieshelp` calling a
subcommand object as if it were a plain method.

Each command gets a FRESH world so destructive commands (reset,
fullreset, declare, nuke, ...) can't poison later ones. Commands that
wait for a follow-up message get an immediate TimeoutError from the
fake bot, which is the path real users hit when they don't reply.
"""
import asyncio
import importlib
import inspect
import traceback
import typing

import discord
import pytest

from conftest import FakeFirestoreClient
from bot.database import Database
from test_integration_local import FakeBot, FakeChannel, FakeCtx, FakeMessage, \
    FakeUser, make_civ

COG_IMPORTS = [
    ("bot.commands.basic", "BasicCommands"),
    ("bot.commands.economy", "EconomyCommands"),
    ("bot.commands.military", "MilitaryCommands"),
    ("bot.commands.diplomacy", "DiplomacyCommands"),
    ("bot.commands.store", "StoreCommands"),
    ("bot.commands.hyperitems", "HyperItemCommands"),
    ("bot.commands.admin", "AdminCommands"),
    ("bot.commands.industrial", "IndustrialCog"),
    ("bot.commands.territory", "TerritoryCog"),
    ("bot.commands.map_cog", "MapCog"),
    ("bot.commands.countryballs", "CountryballCog"),
    ("bot.commands.unions", "UnionCommands"),
    ("bot.commands.quests", "QuestsCog"),
    ("bot.commands.achievements", "AchievementsCog"),
    ("bot.commands.wonders", "WondersCog"),
    ("bot.commands.espionage", "EspionageCog"),
    ("bot.commands.events_cog", "EventsCog"),
    ("bot.commands.seasons", "SeasonsCog"),
    ("bot.commands.tutorial", "TutorialCog"),
    ("bot.commands.tutorial", "DailyCog"),
    ("bot.commands.living_economy", "LivingEconomyCog"),
    ("bot.commands.roadmap_round", "RoadmapRoundCog"),
    ("bot.commands.war_depth", "WarDepthCog"),
    ("bot.commands.tech", "TechCog"),
    ("bot.commands.prestige", "PrestigeCog"),
    ("bot.commands.ExtraEconomy", "EconomyCog"),
    ("bot.commands.engine", "EngineCog"),
    ("bot.commands.bots", "BotsCog"),
    ("bot.commands.war_goals", "WarGoalsCog"),
    ("bot.commands.round4", "Round4Cog"),
    ("bot.commands.round5", "Round5Cog"),
    ("bot.commands.round6", "Round6Cog"),
    ("bot.commands.loans", "LoansCog"),
    ("bot.commands.bank", "BankCog"),
    ("bot.commands.advisor_agent", "AdvisorAgentCog"),
    ("bot.commands.loop_round1", "LoopRound1Cog"),
    ("bot.commands.loop_round2", "LoopRound2Cog"),
    ("bot.commands.loop_round3", "LoopRound3Cog"),
    ("bot.commands.dropship", "DropshipCog"),
    ("bot.commands.ai_agents_cog", "AIAgentsCog"),
]
COG_CLASSES = [getattr(importlib.import_module(m), n) for m, n in COG_IMPORTS]

# Commands not invoked, with reason. Callback existence/signature is
# still verified for these. (Currently empty: everything is invocable
# against the fake world, including admin/destructive ones, because
# each command gets a fresh throwaway database.)
SKIP = {}

STR_BY_NAME = dict(
    new_name="Newland", category=None, region_name="Europe",
    civ_name="Newland", alliance_name="Test Alliance", alliance_id="x",
    resource="gold", resource_type="gold", offer_resource="gold",
    request_resource="food", message="hello", trade_id="x", offer_id="x",
    target_alliance="x", action=None, card_name="x", country="Italy",
    territory="Italy", ball_name="France", new_country="United Testland",
    request_id="x", query="Other", operation="scout", item=None,
    job_type=None, project="calculator", scope="guild",
    listing_id="x", auction_id="x", policy_name="x", preset_name="x",
    name="x",
)
INT_BY_NAME = dict(amount=10, bet=10, number=10, level=1, percentage=10,
                   hours=1, guild_id=123, price=10, starting_price=10,
                   buyout=0)


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.roles = []
        self.display_avatar = None
        self.guild_permissions = discord.Permissions.all()

    async def send(self, content=None, **kwargs):
        return FakeMessage()

    def __str__(self):
        return self.name


def _fill(param):
    ann = param.annotation
    args = typing.get_args(ann)
    if typing.get_origin(ann) is typing.Literal:
        return args[0]
    if args and type(None) in args:
        inner = [a for a in args if a is not type(None)]
        if inner:
            return _fill(inspect.Parameter(param.name, param.kind,
                                           annotation=inner[0]))
    if ann is discord.Member or param.name in (
            "target", "member", "user1", "user2"):
        return Member(222, "Other")
    if ann is int or param.name in INT_BY_NAME:
        return INT_BY_NAME.get(param.name, 10)
    if ann is float:
        return 1.0
    if ann is bool:
        return False
    if param.name in STR_BY_NAME:
        return STR_BY_NAME[param.name]
    return "test"


def _make_world(tmp_path):
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=100000, wood=10000, stone=10000,
             food=10000, citizens=5000, soldiers=500,
             territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", gold=50000, territories=("Spain",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222")]:
        client.seed("territories", province, {"owner_id": owner})
    bot = FakeBot(db)
    bot.user = Member(999, "NationBot")
    bot.latency = 0.01
    bot.guilds = []

    async def wait_until_ready():
        await asyncio.sleep(3600)

    async def wait_for(*args, **kwargs):
        raise asyncio.TimeoutError()

    async def fetch_channel(channel_id):
        return FakeChannel()

    bot.wait_until_ready = wait_until_ready
    bot.wait_for = wait_for
    bot.fetch_channel = fetch_channel
    bot.get_user = lambda uid: Member(uid)
    bot.get_channel = lambda cid: FakeChannel()
    cogs = []
    for cls in COG_CLASSES:
        if cls.__name__ == "EconomyCog":
            cog = cls(bot, db=db, storage_dir=str(tmp_path))
        else:
            cog = cls(bot)
        cogs.append(bot.add_cog(cog))
    return bot, client, cogs


def _all_commands(cogs):
    """(cog, command, qualified_name) for top-level + group subcommands."""
    out = []
    for cog in cogs:
        for cmd in cog.walk_commands():
            out.append((cog, cmd, cmd.qualified_name))
    return out


def test_every_command_callback_smoke(tmp_path, monkeypatch):
    # .reset blocks on a 60s confirm view; shrink it for the smoke run
    # (timeout path = "keep it", which is what we want here).
    import bot.commands.basic as basic_mod
    real_confirm = basic_mod.ConfirmView

    class FastConfirm(real_confirm):
        # discord.py only starts the view timeout when the gateway
        # registers the view, which never happens with a fake ctx, so
        # wait() would hang forever. Simulate the timeout directly.
        async def wait(self):
            await asyncio.sleep(0.01)
            return True

    monkeypatch.setattr(basic_mod, "ConfirmView", FastConfirm)
    # .buildport confirm button (military cog) — same timeout path.
    import bot.commands.military as military_mod
    monkeypatch.setattr(military_mod, "ConfirmView", FastConfirm)

    bot, _client, cogs = _make_world(tmp_path)
    commands = _all_commands(cogs)
    top_level = [c for c in commands if " " not in c[2]]
    assert len(top_level) == 263, (  # + loop rounds 1-3 (.language)
        f"expected 251 top-level commands, found {len(top_level)}; "
        "update this count deliberately when adding/removing commands")
    assert len(commands) > len(top_level)  # group subcommands included

    async def scenario():
        failures = []
        invoked = 0
        for cog0, _cmd0, qualified in commands:
            cog_name = type(cog0).__name__
            if qualified in SKIP:
                continue
            bot, _client, cogs = _make_world(tmp_path)
            cog = next(c for c in cogs if type(c).__name__ == cog_name)
            cmd = next(c for c in cog.walk_commands()
                       if c.qualified_name == qualified)
            assert callable(cmd.callback)
            ctx = FakeCtx(Member(111, "Tester"))
            ctx.bot = bot
            ctx.guild = type("Guild", (), {
                "id": 123, "name": "Test Guild",
                "members": [Member(111), Member(222)],
                "get_member": lambda self, uid: Member(uid),
            })()
            ctx.channel.id = 456
            ctx.prefix = "."
            ctx.invoked_with = qualified
            params = list(inspect.signature(
                cmd.callback).parameters.values())[2:]  # self, ctx
            kwargs = {p.name: _fill(p) for p in params}
            try:
                await asyncio.wait_for(
                    cmd.callback(cog, ctx, **kwargs), timeout=15)
                invoked += 1
            except Exception:
                failures.append(
                    f"{cog_name}.{qualified} kwargs={kwargs}\n"
                    + traceback.format_exc(limit=4))
            for task in asyncio.all_tasks():
                if task is not asyncio.current_task():
                    task.cancel()
            await asyncio.sleep(0)
        return invoked, failures

    invoked, failures = asyncio.run(scenario())
    assert not failures, "\n\n".join(failures)
    assert invoked == len(commands) - len(SKIP)


def test_skipped_commands_still_exist(tmp_path):
    _bot, _client, cogs = _make_world(tmp_path)
    names = {qualified for _cog, _cmd, qualified in _all_commands(cogs)}
    for name, reason in SKIP.items():
        assert name in names, f"skip-list entry {name!r} no longer exists"
        assert reason, f"skip-list entry {name!r} needs a reason"
