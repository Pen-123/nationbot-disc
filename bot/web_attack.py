"""Website attacking commands for /app (Operation D-T-A).

This is deliberately NOT a second combat engine.  Preview calls the
same ``bot.tactics.plan_offense`` + campaign context as the Discord
``.tactics`` menu, and execution invokes the real Discord command
callbacks (``.justify`` core, ``.declare``, and the tactics launch
router into ``.attack``/``.airattack``/``.navalattack``/
``.navalblockade``) with a capturing context.  Every guard therefore
re-runs server-side exactly as in Discord: union/ally/coalition
friendly-fire, truce + ceasefire, war state, range/border, campaign
direct-strategy gate, costs, fatigue and the 5s attack cooldown.

When the dashboard runs inside the bot process, ``main.py`` registers
the live bot (see ``web.dashboard.register_bot_runtime``) and actions
are scheduled onto the bot's event loop, so the per-user lock and the
military cog's cooldown table are literally shared with Discord.
Standalone dashboard processes fall back to a shim bot over the same
DB; a module-level cog keeps cooldowns across web requests there.
"""
import asyncio
import logging
import re
import threading

from bot.async_db import AsyncDatabase, AsyncFacade, UserLockRegistry
from bot.civilization import CivilizationManager

logger = logging.getLogger(__name__)

DOMAINS = ("land", "sea", "air", "combined")
ACTIONS = ("justify", "declare", "attack")
_MAX_TEXT = 120


class WebAttackError(Exception):
    """Validated-input / lookup failure with an HTTP status."""

    def __init__(self, message, status=400):
        super().__init__(message)
        self.message = message
        self.status = status


# ------------------------------------------------------------------ ctx
class _Author:
    def __init__(self, user_id, username="", display_name=""):
        self.id = int(user_id)
        self.name = username or f"user{user_id}"
        self.display_name = display_name or self.name
        self.bot = False
        self.mention = f"<@{user_id}>"

    async def send(self, content=None, **kwargs):
        return None


class _Message:
    def __init__(self, sink):
        self._sink = sink
        self.channel = None

    async def edit(self, **kwargs):
        self._sink.append(_capture(kwargs))
        return self


class _Channel:
    def __init__(self, sink):
        self._sink = sink
        self.name = "web-app"

    async def send(self, content=None, **kwargs):
        self._sink.append(_capture({"content": content, **kwargs}))
        return _Message(self._sink)


class WebCtx:
    """Minimal Discord ctx: captures every send for the web reply."""

    def __init__(self, author):
        self.author = author
        self.guild = None
        self.interaction = None
        self.command = None
        self.messages = []
        self.channel = _Channel(self.messages)
        self.message = _Message(self.messages)
        self.message.mentions = []

    async def send(self, content=None, **kwargs):
        self.messages.append(_capture({"content": content, **kwargs}))
        return _Message(self.messages)


def _capture(kwargs):
    out = {"content": None, "title": None, "description": None,
           "fields": []}
    content = kwargs.get("content")
    if content:
        out["content"] = str(content)[:4000]
    embed = kwargs.get("embed")
    if embed is not None:
        out["title"] = getattr(embed, "title", None)
        out["description"] = getattr(embed, "description", None)
        for field in getattr(embed, "fields", []) or []:
            out["fields"].append({
                "name": str(getattr(field, "name", ""))[:256],
                "value": str(getattr(field, "value", ""))[:1024]})
    if kwargs.get("file") is not None:
        out["file"] = getattr(kwargs["file"], "filename", "file")
    if kwargs.get("view") is not None:
        out["view"] = True
    return out


def _message_text(messages):
    parts = []
    for msg in messages:
        for key in ("content", "title", "description"):
            if msg.get(key):
                parts.append(str(msg[key]))
        for field in msg.get("fields") or []:
            parts.append(f"{field['name']}: {field['value']}")
    # Discord markup that means nothing on the web.
    text = "\n".join(parts)
    text = re.sub(r"<t:\d+:R>", "soon", text)
    text = re.sub(r"<@!?\d+>", "", text)
    return text.strip()


# ------------------------------------------------------------- shim bot
class _ShimBot:
    """Bot-shaped adapter for a standalone dashboard process."""

    def __init__(self, db, civ_manager=None):
        self.db = db
        self.adb = AsyncDatabase(db)
        self.civ_manager = civ_manager or CivilizationManager(db)
        self.aciv = AsyncFacade(self.civ_manager)
        self.user_locks = UserLockRegistry()
        self._cogs = {}

    def add_cog(self, cog):
        self._cogs[type(cog).__name__] = cog
        return cog

    def get_cog(self, name):
        return self._cogs.get(name)

    def get_user(self, _uid):
        return None


_SHIM_LOCK = threading.Lock()
_SHIMS = {}


def _shim_for(db, civ_manager):
    """One shim (and one military cog => shared web cooldowns)
    per Database instance."""
    key = id(db)
    with _SHIM_LOCK:
        bot = _SHIMS.get(key)
        if bot is None:
            from bot.commands.military import MilitaryCommands
            from bot.commands.war_goals import WarGoalsCog
            bot = _ShimBot(db, civ_manager)
            bot.add_cog(MilitaryCommands(bot))
            bot.add_cog(WarGoalsCog(bot))
            _SHIMS.clear()
            _SHIMS[key] = bot
        return bot


def _cogs(bot, db, civ_manager):
    """(bot, military_cog, war_goals_cog) — live bot preferred."""
    if bot is not None:
        military = bot.get_cog("MilitaryCommands")
        goals = bot.get_cog("WarGoalsCog")
        if military is not None and goals is not None:
            return bot, military, goals
    shim = _shim_for(db, civ_manager)
    return shim, shim.get_cog("MilitaryCommands"), \
        shim.get_cog("WarGoalsCog")


def run_coroutine(coro, bot=None, loop=None, timeout=120):
    """Run on the live bot loop when registered (shared locks /
    cooldowns with Discord), else a fresh loop in this thread."""
    if bot is not None and loop is not None \
            and loop.is_running():
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        return future.result(timeout=timeout)
    return asyncio.run(coro)


# -------------------------------------------------------------- inputs
def _clean_text(value, field):
    if value is None:
        return None
    if not isinstance(value, str):
        raise WebAttackError(f"{field} must be text")
    value = value.strip()
    if len(value) > _MAX_TEXT:
        raise WebAttackError(f"{field} is too long")
    return value or None


def validate_payload(payload):
    if not isinstance(payload, dict):
        raise WebAttackError("JSON object required")
    out = {}
    out["province"] = _clean_text(payload.get("province"),
                                  "province")
    out["target_id"] = _clean_text(
        str(payload["target_id"])
        if payload.get("target_id") is not None else None,
        "target_id")
    if out["target_id"] and not re.fullmatch(
            r"(union:)?[A-Za-z0-9_:\-]{1,80}", out["target_id"]):
        raise WebAttackError("invalid target_id")
    out["target_name"] = _clean_text(payload.get("target_name"),
                                     "target_name")
    domain = _clean_text(payload.get("domain"), "domain")
    if domain is not None and domain not in DOMAINS:
        raise WebAttackError(f"domain must be one of {DOMAINS}")
    out["domain"] = domain
    formation = _clean_text(payload.get("formation"), "formation")
    if formation is not None:
        from bot.tactics import FORMATIONS, FORMATION_ALIASES
        formation = FORMATION_ALIASES.get(formation.lower(),
                                          formation.lower())
        if formation not in FORMATIONS:
            raise WebAttackError("unknown formation")
    out["formation"] = formation
    strategy = _clean_text(payload.get("strategy"), "strategy")
    if strategy is not None:
        from bot.province_campaign import normalize_strategy
        strategy = normalize_strategy(strategy)
        if not strategy:
            raise WebAttackError("unknown campaign strategy")
    out["strategy"] = strategy
    level = payload.get("level")
    if level is not None:
        if isinstance(level, bool) or not isinstance(level, int) \
                or not 1 <= level <= 10:
            raise WebAttackError("level must be an integer 1-10")
    out["level"] = level
    goal = _clean_text(payload.get("goal"), "goal")
    if goal is not None:
        from bot.war_goals import GOALS
        if goal not in GOALS:
            raise WebAttackError(f"goal must be one of {GOALS}")
    out["goal"] = goal or "conquest"
    if not (out["province"] or out["target_id"]
            or out["target_name"]):
        raise WebAttackError(
            "select a province or nation first")
    return out


def resolve_target(db, user_id, spec):
    """(target_id, target_civ) — province owner wins (bot nations
    included), then explicit id (union ids resolve to the member
    owning the province, else first non-self member), then name."""
    target_id = None
    province = spec.get("province")
    if province:
        target_id = db.get_territory_owner(province)
    raw = spec.get("target_id")
    if not target_id and raw:
        if raw.startswith("union:"):
            members = [m for m in raw.split(":")[1:] if m]
            target_id = next(
                (m for m in members if str(m) != str(user_id)),
                members[0] if members else None)
        else:
            target_id = raw
    civ = db.get_civilization(str(target_id)) if target_id else None
    if civ is None and spec.get("target_name"):
        from bot import bot_countries as bc
        target_id, civ = bc.resolve_target(db, spec["target_name"],
                              for_user_id=user_id)
    if not target_id or civ is None:
        raise WebAttackError(
            "That province/nation has no civilization to attack.",
            status=404)
    if str(target_id) == str(user_id):
        raise WebAttackError("You cannot attack yourself.")
    return str(target_id), civ


# -------------------------------------------------------------- preview
def _jsonable(value):
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


async def _build_plan(military, user_id, target_id, civ,
                      target_civ, spec):
    from bot.tactics import plan_offense
    data = await military._tactics_data(
        user_id, target_id, civ, target_civ)
    state = {"domain": spec.get("domain"),
             "formation": spec.get("formation"),
             "level": spec.get("level") or 0,
             "province": spec.get("province"),
             "strategy": spec.get("strategy"),
             "compare": False, "confirming": False,
             "battle_tactic": None}
    plan = plan_offense(
        civ, target_civ, level=state["level"] or None,
        domain=state["domain"], formation=state["formation"],
        **data)
    campaign = {}
    try:
        campaign = military._campaign_context(
            user_id, target_id, civ, target_civ, data, plan, state)
    except Exception:
        logger.exception("web attack campaign context failed")
    plan["campaign"] = campaign
    chosen = plan.get("chosen_formation") or {}
    state.update(domain=chosen.get("domain") or state["domain"],
                 formation=chosen.get("key"),
                 level=plan["level"],
                 province=campaign.get("province")
                 or state["province"],
                 strategy=campaign.get("strategy")
                 or state["strategy"])
    return plan, state, data


def _war_state(db, civ, target_civ, user_id, target_id, at_war):
    from bot import bot_diplomacy, war_goals
    state, entry, left = war_goals.justification_status(
        civ, target_id)
    truce = None
    try:
        truce = bot_diplomacy.truce_active(
            dict(civ or {}, user_id=user_id),
            dict(target_civ or {}, user_id=target_id))
    except Exception:
        logger.exception("web attack truce check failed")
    ceasefire = None
    try:
        ceasefire = db.get_active_ceasefire(user_id, target_id)
    except Exception:
        logger.exception("web attack ceasefire check failed")
    blockers = []
    if truce:
        blockers.append(
            f"Truce in effect until {truce.isoformat()}")
    if ceasefire:
        blockers.append("Ceasefire active — no hostilities")
    if not at_war and state != "ready":
        blockers.append(
            "Justification pending"
            + (f" ({left}s left)" if state == "pending" else
               " — justify first, ready in 1 minute"))
    return {
        "at_war": bool(at_war),
        "justification": state,
        "justification_goal": (entry or {}).get("goal"),
        "justification_seconds_left": left,
        "truce_until": truce.isoformat() if truce else None,
        "ceasefire": bool(ceasefire),
        "blockers": blockers,
        "can_justify": not at_war and state != "ready"
                       and not truce and not ceasefire,
        "can_declare": not at_war and state == "ready"
                       and not truce and not ceasefire,
        "can_attack": bool(at_war) and not truce
                      and not ceasefire,
    }


def preview(db, civ_manager, user, payload, bot=None, loop=None):
    """Tactics preview identical to the Discord .tactics menu."""
    spec = validate_payload(payload)
    user_id = str(user["user_id"])
    civ = db.get_civilization(user_id)
    if not civ:
        raise WebAttackError(
            "You need a civilization first — run .start in "
            "Discord.", status=404)
    target_id, target_civ = resolve_target(db, user_id, spec)
    _bot, military, _goals = _cogs(bot, db, civ_manager)

    async def _go():
        return await _build_plan(
            military, user_id, target_id, civ, target_civ, spec)

    plan, state, data = run_coroutine(_go(), bot=_bot, loop=loop)
    chosen = plan.get("chosen_formation") or {}
    campaign = plan.get("campaign") or {}
    from bot import bot_countries as bc
    return {
        "attacker": {"id": user_id, "name": civ.get("name")},
        "target": {"id": target_id,
                   "name": target_civ.get("name"),
                   "is_bot": bool(bc.is_bot(target_civ)),
                   "bot_tier": (bc.tier_of(target_civ)
                                if bc.is_bot(target_civ)
                                else None)},
        "province": state.get("province"),
        "domain": state.get("domain"),
        "formation": state.get("formation"),
        "strategy": state.get("strategy"),
        "level": plan["level"],
        "recommended_level": plan["recommended_level"],
        "verdict": plan["verdict"],
        "win_probability": chosen.get("probability"),
        "land_win_probability": plan["win_probability"],
        "feasible": bool(chosen.get("feasible")),
        "infeasible_reason": (None if chosen.get("feasible")
                              else chosen.get("reason")),
        "chosen_formation": _jsonable(chosen),
        "recommended_formation": _jsonable(
            plan.get("recommended_formation")),
        "formation_options": _jsonable(
            plan.get("formation_options") or []),
        "routes": _jsonable(plan.get("routes") or []),
        "forces": _jsonable(plan.get("forces") or {}),
        "attacker_strength": _jsonable(
            plan.get("attacker_strength") or {}),
        "defender_strength": _jsonable(
            plan.get("defender_strength") or {}),
        "soldier_cost": plan["soldier_cost"],
        "gold_cost": plan["gold_cost"],
        "affordable": bool(plan["affordable"]),
        "risks": plan.get("risks") or [],
        "build_up": plan.get("build_up") or [],
        "campaign": {
            "province": campaign.get("province"),
            "progress": campaign.get("progress"),
            "meter": campaign.get("meter"),
            "gate_ok": campaign.get("gate_ok"),
            "gate_msg": campaign.get("gate_msg"),
            "provinces": _jsonable(
                campaign.get("provinces") or []),
            "strategies": _jsonable(
                campaign.get("strategies") or []),
        },
        "war": _war_state(db, civ, target_civ, user_id,
                          target_id, data.get("at_war")),
        "cooldown_seconds": military._get_cooldown_remaining(
            user_id, "attack"),
    }


# -------------------------------------------------------------- execute
def execute(db, civ_manager, user, action, payload, bot=None,
            loop=None):
    """Run justify/declare/attack through the real Discord
    callbacks.  Returns captured messages + fresh campaign/war
    state; guard refusals come back as messages, not exceptions."""
    if action not in ACTIONS:
        raise WebAttackError("unknown action")
    spec = validate_payload(payload)
    user_id = str(user["user_id"])
    civ = db.get_civilization(user_id)
    if not civ:
        raise WebAttackError(
            "You need a civilization first — run .start in "
            "Discord.", status=404)
    target_id, target_civ = resolve_target(db, user_id, spec)
    _bot, military, goals = _cogs(bot, db, civ_manager)
    author = _Author(user_id, user.get("username"),
                     user.get("display_name"))
    ctx = WebCtx(author)

    async def _go():
        if action == "justify":
            # Same core the .justify command/button calls.
            msg, seconds = await goals._start_justification(
                user_id, target_id, spec["goal"])
            await ctx.send(msg)
            return {"justify_seconds": seconds}
        if action == "declare":
            await military.declare_war.callback(
                military, ctx, target=target_civ.get("name"))
            return {}
        # attack: rebuild the tactics plan server-side (never
        # trust client odds), refuse infeasible formations like
        # the Discord menu, then the real launch router.
        fresh_civ = await _bot.aciv.get_civilization(user_id)
        fresh_target = await _bot.aciv.get_civilization(target_id)
        if not fresh_civ or not fresh_target:
            await ctx.send("❌ Both sides need a civilization.")
            return {}
        plan, state, _data = await _build_plan(
            military, user_id, target_id, fresh_civ,
            fresh_target, spec)
        chosen = plan.get("chosen_formation") or {}
        if not chosen.get("feasible"):
            await ctx.send(
                f"⛔ Cannot launch: {chosen.get('reason')}")
            return {"feasible": False}
        member = None
        get_user = getattr(_bot, "get_user", None)
        if get_user is not None and target_id.isdigit():
            member = get_user(int(target_id))
        if member is None:
            from bot import bot_countries as bc
            member = bc._BotMember(fresh_target)
        await military._execute_tactics_launch(
            ctx, member, fresh_target, plan, state)
        return {"feasible": True, "province": state.get("province"),
                "strategy": state.get("strategy")}

    extra = run_coroutine(_go(), bot=_bot, loop=loop)
    text = _message_text(ctx.messages)
    blocked = any(marker in text for marker in (
        "❌", "⛔", "🕊️", "🤝", "⏳", "📜 You must justify",
        "📜 Justification", "🎭"))
    # Fresh state for the UI toast/log + map refresh.
    civ_after = db.get_civilization(user_id) or civ
    target_after = db.get_civilization(target_id) or target_civ
    campaign = None
    province = (extra or {}).get("province") or spec.get("province")
    if province:
        try:
            from bot import province_campaign as pc
            camp = pc.load_campaign(db, user_id, target_id,
                                    province)
            campaign = {
                "province": province,
                "progress": float(camp.get("progress") or 0),
                "meter": pc.meter_bar(camp.get("progress") or 0),
                "stage": camp.get("stage"),
                "history": _jsonable(
                    (camp.get("history") or [])[-3:]),
            }
        except Exception:
            logger.exception("web attack campaign reload failed")
    at_war = military._check_war(user_id, target_id)
    result = {
        "action": action,
        "ok": not blocked,
        "blocked": blocked,
        "messages": ctx.messages,
        "text": text,
        "target": {"id": target_id,
                   "name": target_after.get("name")},
        "province": province,
        "campaign": campaign,
        "war": _war_state(db, civ_after, target_after, user_id,
                          target_id, at_war),
        "cooldown_seconds": military._get_cooldown_remaining(
            user_id, "attack"),
        **(extra or {}),
    }
    # Audit trail (events feed): who did what from the website.
    try:
        db.log_event(
            user_id, f"web_{action}",
            f"Website {action}",
            f"{civ_after.get('name')} {action} vs "
            f"{target_after.get('name')}"
            + (f" ({province})" if province else "")
            + f" — {'blocked' if blocked else 'ok'}",
            {"source": "web_app", "target_id": target_id,
             "province": province, "domain": spec.get("domain"),
             "formation": spec.get("formation"),
             "strategy": spec.get("strategy"),
             "level": spec.get("level"), "blocked": blocked})
    except Exception:
        logger.exception("web attack audit log failed")
    return result
