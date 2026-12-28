"""Phase 3 polish guards: warhelp coverage, aliases, status limits,
docs/env/requirements accuracy."""
import ast
import asyncio
import pathlib
import re

from bot.commands.basic import (HELP_CATEGORIES, help_category_embeds,
                                help_overview_embed)
from test_command_smoke import _all_commands, _make_world

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _registered(tmp_path):
    _bot, _client, cogs = _make_world(tmp_path)
    qualified = {q for _cog, _cmd, q in _all_commands(cogs)}
    # `help` is discord.py's default command (on the real Bot, not in
    # any cog); `status` exists in two cogs but registers once.
    return qualified | {"help"}, cogs


def test_warhelp_covers_every_command_exactly_once(tmp_path):
    registered, _cogs = _registered(tmp_path)
    listed = [name for cat in HELP_CATEGORIES.values()
              for name in cat["commands"]]
    assert len(listed) == len(set(listed)), "command listed twice"
    assert set(listed) == registered, (
        f"missing from warhelp: {sorted(registered - set(listed))}; "
        f"listed but not registered: {sorted(set(listed) - registered)}")
    # Top-level (incl. help) + group subcommands; +.rivalry/.rematch.
    assert len(listed) == 267  # +livewar +aiagents 2026-12-28
    for cat in HELP_CATEGORIES.values():
        assert cat["commands"], "empty category"
        for desc in cat["commands"].values():
            assert 10 <= len(desc) <= 110


def test_warhelp_embed_field_limits():
    for embed in [help_overview_embed(HELP_CATEGORIES)] + [
            e for cat in HELP_CATEGORIES.values()
            for e in help_category_embeds(cat)]:
        assert len(embed.fields) <= 25
        for field in embed.fields:
            assert len(field.value) <= 1024
        total = len(embed.title or "") + len(embed.description or "") \
            + sum(len(f.name) + len(f.value) for f in embed.fields)
        assert total <= 6000


def test_aliases_no_collisions(tmp_path):
    _registered_names, cogs = _registered(tmp_path)
    names, aliases = set(), {}
    for cog in cogs:
        for cmd in cog.walk_commands():
            if " " in cmd.qualified_name:
                continue
            names.add(cmd.name)
            for alias in cmd.aliases:
                # status exists in Basic (removed at runtime) and
                # Unions; only Unions' alias registers.
                if cmd.name == "status" and type(cog).__name__ == "BasicCommands":
                    continue
                assert alias not in aliases, f"alias {alias} reused"
                aliases[alias] = cmd.name
    for alias, owner in aliases.items():
        assert alias not in names, f"alias {alias} shadows a command"
    # The clear-win aliases added in this phase.
    assert aliases["lb"] == "leaderboard"
    assert aliases["inv"] == "inventory"
    assert aliases["ach"] == "achievements"
    assert aliases["profile"] == "status"
    assert aliases["commands"] == "warhelp"


def test_status_embed_limits_maxed_civ(tmp_path, monkeypatch):
    """Maxed civ (all wonders, prestige, streak, season) status embed
    stays within Discord limits; buttons within row limits."""
    from test_integration_local import FakeCtx, FakeUser, make_civ
    bot, client, cogs = _make_world(tmp_path)
    make_civ(client, 111, "Maxlandia The Very Long Named Empire",
             gold=999_999_999, wood=888_888, stone=777_777, food=666_666,
             citizens=5_000_000, soldiers=999_999,
             territories=("France", "Germany"))
    civ = client.data["civilizations"]["111"]
    from bot.wonders import WONDERS
    civ["wonders"] = [w["id"] for w in WONDERS]
    client.seed("prestige", "111", {"points": 40, "prestiges": 3})
    client.seed("daily_streaks", "111",
                {"streak": 30, "best_streak": 30, "last_claim": "2026-12-26"})
    from bot.seasons import current_week_id
    client.seed("seasons", f"{current_week_id()}_111",
                {"week_id": current_week_id(), "user_id": "111",
                 "snapshot_power": 1})
    cog = next(c for c in cogs if type(c).__name__ == "UnionCommands")
    ctx = FakeCtx(FakeUser(111))
    ctx.bot = bot
    asyncio.run(cog.status.callback(cog, ctx))
    sent = ctx.sent[-1]
    embed, view = sent["embed"], sent["view"]
    assert len(embed.fields) <= 25
    for field in embed.fields:
        assert len(field.value) <= 1024, field.name
    total = len(embed.title or "") + len(embed.description or "") \
        + sum(len(f.name) + len(f.value) for f in embed.fields) \
        + len(embed.footer.text or "")
    assert total <= 6000
    field_names = [f.name for f in embed.fields]
    assert any("Wonders" in n for n in field_names)
    assert any("Daily" in n for n in field_names)
    assert len(view.children) == 8  # 4 + 4, max 5/row, 25 total
    rows = {}
    for child in view.children:
        rows[child.row] = rows.get(child.row, 0) + 1
    assert all(count <= 5 for count in rows.values())


def test_env_example_and_readme_cover_all_env_vars():
    code = ""
    for path in [ROOT / "main.py", *ROOT.glob("bot/**/*.py"),
                 *ROOT.glob("web/**/*.py")]:
        code += path.read_text()
    used = set(re.findall(r'os\.(?:getenv|environ\.get)\("([A-Z_]+)"', code))
    used |= set(re.findall(r"os\.getenv\('([A-Z_]+)'", code))
    env_example = (ROOT / ".env.example").read_text()
    readme = (ROOT / "README.md").read_text()
    for var in sorted(used):
        assert re.search(rf"^{var}=", env_example, re.M), \
            f"{var} missing from .env.example"
        assert var in readme, f"{var} missing from README"


def test_requirements_cover_third_party_imports():
    stdlib = set(__import__("sys").stdlib_module_names)
    imported = set()
    for path in [ROOT / "main.py", *ROOT.glob("bot/**/*.py"),
                 *ROOT.glob("web/**/*.py")]:
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported |= {a.name.split(".")[0] for a in node.names}
            elif isinstance(node, ast.ImportFrom) and node.module \
                    and node.level == 0:
                imported.add(node.module.split(".")[0])
    third_party = imported - stdlib - {"bot", "web", "__future__"}
    req = (ROOT / "requirements.txt").read_text().lower()
    package_for = {"discord": "discord.py", "flask": "flask",
                   "aiohttp": "aiohttp", "dotenv": "python-dotenv",
                   "firebase_admin": "firebase-admin", "PIL": "pillow",
                   "requests": "requests",
                   "markupsafe": "markupsafe"}
    for module in sorted(third_party):
        assert package_for[module] in req, \
            f"{module} imported but {package_for[module]} not in requirements"
    for heavy in ("geopandas", "matplotlib", "pandas", "shapely"):
        assert heavy not in req


def test_render_yaml_and_readme_badge():
    render = (ROOT / "render.yaml").read_text()
    assert "startCommand: python main.py" in render
    assert "buildCommand: pip install -r requirements.txt" in render
    assert "healthCheckPath: /health" in render
    assert "DISCORD_BOT_TOKEN" in render and "sync: false" in render
    readme = (ROOT / "README.md").read_text()
    assert "incidents.betterstack.com/status-badges" in readme
    assert "python main.py" in readme
