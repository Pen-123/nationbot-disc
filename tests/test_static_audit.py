"""Static audit: the bug class that bit diplomacy peace (calling DB
methods that don't exist) must never come back.

AST-based, no pyflakes dependency:
* every db/adb call resolves to a real Database method/attribute,
  every civ_manager/aciv call to a real CivilizationManager one
  (AsyncFacade proxies attribute access, so the wrapped class is the
  contract). hasattr()-guarded calls are still required to resolve:
  a guard around a missing method is a silently dead feature, which is
  exactly how ExtraEconomy inventory/products never persisted.
* getattr(db/civ, "name") string literals resolve too.
* collection("...") literals and *_COLLECTION constants are in the
  known set (typo guard), and full_reset wipes every known collection
  except config/guild_settings (server config, not game data).
* no bare excepts, no mutable default args, no never-bound names,
  no unused module-level imports in bot/ + main.py.
* no datetime.utcnow() anywhere (deprecated; see bot.utils helpers),
  and no exception text echoed to users via ctx.send/_send.
"""
import ast
import builtins
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BOT_FILES = sorted((ROOT / "bot").rglob("*.py"))
ALL_FILES = BOT_FILES + [ROOT / "main.py"]

KNOWN_COLLECTIONS = {
    "achievements", "active_managers", "airforce", "alliance_invitations",
    "alliance_proposals", "alliances", "auction_sellers", "auctions",
    "borders", "cards", "ceasefires", "choice_events", "config",
    "coalition_calls", "coalitions", "cooldowns", "daily_quest_profiles", "daily_quests", "daily_streaks",
    "espionage", "events", "extra_economy", "industrial_revolutions",
    "market_listings", "market_sellers", "messages", "military_tech",
    "navy", "peace_offers", "player_countryballs", "prestige",
    "season_results", "seasons", "season_meta", "season_archive",
    "ai_agents", "ai_agent_log", "territories", "territory_history",
    "trade_proposals", "trade_requests", "training", "tutorial_progress",
    "unions", "union_requests", "annex_requests", "wars",
    "civilizations", "guild_settings", "province_campaigns",
    "pacts", "pact_invites", "pact_discussions",
    "pact_leader_memory", "pending_investments", "wonder_race",
    "congress", "duels", "duel_records", "tournaments",
    "alliance_wars", "economy_state", "company_listings",
    "map_snapshots", "world_events",
}


def _parse(path):
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _class_members(path, class_name):
    """Methods + class attrs + self.x assigned in __init__."""
    for node in ast.walk(_parse(path)):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            members = set()
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    members.add(item.name)
                elif isinstance(item, ast.Assign):
                    for target in item.targets:
                        if isinstance(target, ast.Name):
                            members.add(target.id)
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == "__init__":
                    for sub in ast.walk(item):
                        if (isinstance(sub, ast.Attribute)
                                and isinstance(sub.value, ast.Name)
                                and sub.value.id == "self"):
                            members.add(sub.attr)
            return members
    raise AssertionError(f"{class_name} not found in {path}")


DB_MEMBERS = _class_members(ROOT / "bot/database.py", "Database")
CIV_MEMBERS = _class_members(ROOT / "bot/civilization.py",
                             "CivilizationManager")
# AsyncFacade exposes .sync plus whatever the wrapped object has.
RECEIVERS = {"db": DB_MEMBERS, "adb": DB_MEMBERS | {"sync"},
             "civ_manager": CIV_MEMBERS, "aciv": CIV_MEMBERS | {"sync"},
             "civilization_manager": CIV_MEMBERS}


def _receiver_name(node):
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return None


def test_db_and_civ_calls_resolve_to_real_methods():
    checked = 0
    missing = []
    for path in ALL_FILES + [ROOT / "web/dashboard.py"]:
        for node in ast.walk(_parse(path)):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Attribute):
                recv = _receiver_name(func.value)
                if recv in RECEIVERS:
                    checked += 1
                    if func.attr not in RECEIVERS[recv]:
                        missing.append(
                            f"{path.relative_to(ROOT)}:{node.lineno} "
                            f"{recv}.{func.attr}() does not exist")
            elif isinstance(func, ast.Name) and func.id == "getattr" \
                    and len(node.args) >= 2:
                recv = _receiver_name(node.args[0])
                if recv in RECEIVERS and isinstance(node.args[1], ast.Constant) \
                        and isinstance(node.args[1].value, str):
                    checked += 1
                    if node.args[1].value not in RECEIVERS[recv]:
                        missing.append(
                            f"{path.relative_to(ROOT)}:{node.lineno} "
                            f"getattr({recv}, {node.args[1].value!r}) "
                            "does not exist")
    assert checked > 500, f"audit only saw {checked} calls — receiver " \
                          "detection broke"
    assert not missing, "\n".join(missing)


def test_collection_names_known_and_full_reset_covers_them():
    used = set()
    for path in ALL_FILES + [ROOT / "web/dashboard.py"]:
        for node in ast.walk(_parse(path)):
            if isinstance(node, ast.Call) \
                    and isinstance(node.func, ast.Attribute) \
                    and node.func.attr == "collection" and node.args \
                    and isinstance(node.args[0], ast.Constant) \
                    and isinstance(node.args[0].value, str):
                used.add(node.args[0].value)
            if isinstance(node, ast.Assign) \
                    and isinstance(node.value, ast.Constant) \
                    and isinstance(node.value.value, str):
                for target in node.targets:
                    if isinstance(target, ast.Name) \
                            and target.id.endswith("COLLECTION"):
                        used.add(node.value.value)
    unknown = used - KNOWN_COLLECTIONS
    assert not unknown, f"unknown collection names (typo?): {unknown}"

    # full_reset must wipe every known collection except config
    # (testing-mode flags) and guild_settings (per-server engine
    # preference) — server config, not game data.
    tree = _parse(ROOT / "bot/database.py")
    reset_list = None
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "full_reset":
            for sub in ast.walk(node):
                if isinstance(sub, ast.Assign) and sub.targets \
                        and getattr(sub.targets[0], "id", "") == "collections":
                    reset_list = {elt.value for elt in sub.value.elts
                                  if isinstance(elt, ast.Constant)}
    assert reset_list is not None
    assert KNOWN_COLLECTIONS - {"config", "guild_settings"} <= reset_list, (
        "full_reset misses: "
        f"{sorted(KNOWN_COLLECTIONS - {'config', 'guild_settings'} - reset_list)}")


def test_no_bare_excepts_or_mutable_defaults():
    problems = []
    for path in ALL_FILES:
        for node in ast.walk(_parse(path)):
            if isinstance(node, ast.ExceptHandler) and node.type is None:
                problems.append(
                    f"{path.relative_to(ROOT)}:{node.lineno} bare except")
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                defaults = list(node.args.defaults) + [
                    d for d in node.args.kw_defaults if d is not None]
                for default in defaults:
                    if isinstance(default, (ast.List, ast.Dict, ast.Set)):
                        problems.append(
                            f"{path.relative_to(ROOT)}:{node.lineno} "
                            f"mutable default in {node.name}()")
    assert not problems, "\n".join(problems)


def _bound_names(tree):
    bound = set(dir(builtins)) | {
        "__file__", "__name__", "__doc__", "__all__", "__package__",
        "__loader__", "__spec__", "__builtins__"}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)):
            bound.add(node.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                bound.add((alias.asname or alias.name).split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name != "*":
                    bound.add(alias.asname or alias.name)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            bound.add(node.id)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            bound.add(node.name)
        elif isinstance(node, ast.arg):
            bound.add(node.arg)
    return bound


def test_no_never_bound_names_or_unused_imports():
    problems = []
    for path in ALL_FILES:
        tree = _parse(path)
        if any(isinstance(n, ast.ImportFrom)
               and any(a.name == "*" for a in n.names)
               for n in ast.walk(tree)):
            continue  # star import: bound set unknowable statically
        bound = _bound_names(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) \
                    and isinstance(node.ctx, ast.Load) \
                    and node.id not in bound:
                problems.append(
                    f"{path.relative_to(ROOT)}:{node.lineno} "
                    f"name {node.id!r} is never bound in this module")
        imported = {}
        for node in tree.body:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported[(alias.asname or alias.name).split(".")[0]] = \
                        node.lineno
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name != "*":
                        imported[alias.asname or alias.name] = node.lineno
        used = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) \
                    and isinstance(node.value, str):
                used |= {name for name in imported if name in node.value}
        for name, lineno in imported.items():
            if name not in used and name != "annotations":
                problems.append(
                    f"{path.relative_to(ROOT)}:{lineno} unused import "
                    f"{name!r}")
    assert not problems, "\n".join(sorted(set(problems)))


def test_no_datetime_utcnow_anywhere():
    offenders = []
    for path in ALL_FILES + [ROOT / "web/dashboard.py"]:
        for node in ast.walk(_parse(path)):
            if isinstance(node, ast.Attribute) and node.attr == "utcnow" \
                    and isinstance(node.value, ast.Name) \
                    and node.value.id == "datetime":
                offenders.append(f"{path.relative_to(ROOT)}:{node.lineno}")
    assert not offenders, (
        "datetime.utcnow() is deprecated; use bot.utils.utcnow()/iso_utc(): "
        + ", ".join(offenders))


def test_no_exception_text_sent_to_users():
    """ctx.send(f"...{e}") leaks internals; log server-side instead."""
    problems = []
    for path in ALL_FILES:
        for node in ast.walk(_parse(path)):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            is_send = (isinstance(func, ast.Attribute)
                       and func.attr in ("send", "send_message")) \
                or (isinstance(func, ast.Name) and func.id == "_send")
            if not is_send:
                continue
            for sub in ast.walk(node):
                if isinstance(sub, ast.FormattedValue) \
                        and isinstance(sub.value, ast.Name) \
                        and sub.value.id in ("e", "exc", "err", "error"):
                    problems.append(
                        f"{path.relative_to(ROOT)}:{node.lineno} "
                        "exception text in user-facing send")
                if isinstance(sub, ast.Call) \
                        and isinstance(sub.func, ast.Name) \
                        and sub.func.id in ("str", "repr") and sub.args \
                        and isinstance(sub.args[0], ast.Name) \
                        and sub.args[0].id in ("e", "exc", "err", "error"):
                    problems.append(
                        f"{path.relative_to(ROOT)}:{node.lineno} "
                        "str(exception) in user-facing send")
    assert not problems, "\n".join(problems)


def test_commands_not_called_as_plain_methods():
    """`await self.policy_list(ctx)` where policy_list is a @command /
    group subcommand raises TypeError at runtime (Command.__call__
    wants a Context as first arg after self is already bound... it
    receives ctx as `self`). Use self.x.callback(self, ctx). Caught
    live in .policieshelp and .corporation list."""
    problems = []
    for path in BOT_FILES:
        tree = _parse(path)
        for cls in ast.walk(tree):
            if not isinstance(cls, ast.ClassDef):
                continue
            command_methods = set()
            for item in cls.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for dec in item.decorator_list:
                        src = ast.dump(dec)
                        if "command" in src and "check" not in src:
                            command_methods.add(item.name)
            if not command_methods:
                continue
            for node in ast.walk(cls):
                if isinstance(node, ast.Call) \
                        and isinstance(node.func, ast.Attribute) \
                        and isinstance(node.func.value, ast.Name) \
                        and node.func.value.id == "self" \
                        and node.func.attr in command_methods:
                    problems.append(
                        f"{path.relative_to(ROOT)}:{node.lineno} "
                        f"self.{node.func.attr}(...) calls a command "
                        "object; use .callback(self, ctx)")
    assert not problems, "\n".join(problems)
