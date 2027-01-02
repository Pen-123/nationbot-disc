"""AI agents: the top-3 bot countries, thinking out loud.

Three bot nations (by power) become persistent AI agents with
personas (aggressive / economic / diplomatic, assigned from their
data). Every tick (default 2 min, AI_AGENTS_INTERVAL_MINUTES)
each agent takes ONE action
through the existing game mechanics — alliance wars, direct
wars on HUMAN nations (justify -> declare -> campaign, truce +
offline shield respected), coalition joins, province
campaigns, recruiting/building, market/bonds, pact diplomacy,
espionage — and publishes its thinking: current
goal + progress, threat assessment, ranked optimal plan (top-3
candidate actions with payoff/risk), chosen action + why, and
next intended moves. The rationale is a concise in-game strategic
summary derived deterministically from game state — never raw
chain-of-thought. An optional LLM (AI_AGENTS_LLM=1, default OFF)
may only rephrase that summary, under a hard timeout/token cap.

Schedule (GST, Asia/Dubai): agents are ACTIVE 13:00-01:00 GST and
SLEEP 01:00-13:00 GST. Outside the window: no actions, no LLM
calls, one sleep/wake log line per transition.

Storage (additive, wiped by Database.full_reset):
  ai_agents/agent_<nation>: {nation_id, nation_name, persona,
    since, actions_count, last_action, last_action_kind,
    last_action_at, status: active|retired, retired_at, reason,
    goal, goal_progress, threat, plan_steps, chosen_action,
    chosen_why, next_moves, rationale, thinking_at}
  ai_agents/_meta: {awake, last_tick_at, next_tick_at,
    pending_announcements[], war_cooldowns{pact_id: iso}}
  ai_agent_log/log: {entries: [{at, nation_id, nation_name,
    persona, kind, text, goal, goal_progress, threat,
    plan_steps, chosen_why, next_moves, rationale}]} capped.

All functions are synchronous; async callers use asyncio.to_thread.
"""
import copy
import hashlib
import json
import logging
import os
import random
import re
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

COLLECTION = "ai_agents"
LOG_COLLECTION = "ai_agent_log"
META_DOC = "_meta"
LOG_DOC = "log"
LOG_CAP = 100
PENDING_CAP = 20
AGENT_COUNT = 3
PERSONAS = ("aggressive", "economic", "diplomatic")
PERSONA_EMOJI = {"aggressive": "🗡️", "economic": "💰",
                 "diplomatic": "🕊️"}
GOALS = ("survive", "attack", "expand", "economy", "alliance",
         "revenge", "become_superpower")
DUBAI = ZoneInfo("Asia/Dubai")
ACTIVE_START_HOUR = 13          # 13:00 GST
ACTIVE_END_HOUR = 1             # 01:00 GST next day
WINDOW_TEXT = "13:00–01:00 GST (Asia/Dubai); sleeps 01:00–13:00 GST"
WAR_COOLDOWN_HOURS = 4  # was 24, then 6: alliance wars common
MAX_RATIO = 2.8                 # never declare into >2.8x power…
RECRUIT_GOLD_CAP = 1800        # per 10 min, scaled by interval
LOCKIN_RECRUIT_GOLD_CAP = 16000  # 800 soldiers/10min outnumbered
DEFAULT_INTERVAL_MINUTES = 2
HUMAN_WAR_COOLDOWN_HOURS = 4   # per agent, after declaring on a human
OFFLINE_SHIELD_HOURS = 0.5     # offline defence from 30min inactive; last province bot-proof (bot/offline_shield.py)
SOLDIER_COST = 20               # .buysoldiers price


# ---- env / schedule ---------------------------------------------------

def agents_enabled():
    return os.getenv("AI_AGENTS_ENABLED", "true").strip().lower() \
        not in ("0", "false", "no", "off")


def interval_minutes():
    """Tick interval: default 2 minutes, env override
    AI_AGENTS_INTERVAL_MINUTES (clamped 1..120)."""
    try:
        value = int(os.getenv(
            "AI_AGENTS_INTERVAL_MINUTES",
            str(DEFAULT_INTERVAL_MINUTES)))
    except ValueError:
        value = DEFAULT_INTERVAL_MINUTES
    return max(1, min(120, value))


def _recruit_gold_cap(lock_in):
    """Per-tick recruit spend cap, scaled so the HOURLY rate is
    unchanged when the tick interval changes (2-min ticks do
    not quintuple agent recruiting)."""
    base = LOCKIN_RECRUIT_GOLD_CAP if lock_in else RECRUIT_GOLD_CAP
    return max(100, int(base * interval_minutes() / 10))


def llm_enabled():
    return os.getenv("AI_AGENTS_LLM", "0").strip() == "1"


def _aware(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None \
        else now.astimezone(timezone.utc)


def is_active(now=None):
    """Active 13:00-01:00 GST (crosses midnight). 12:59 sleep,
    13:00 active, 00:59 active, 01:00 sleep."""
    dubai = _aware(now).astimezone(DUBAI)
    return dubai.hour >= ACTIVE_START_HOUR or \
        dubai.hour < ACTIVE_END_HOUR


def next_active_at(now=None):
    """Next moment the window opens (or now, if already active)."""
    now = _aware(now)
    if is_active(now):
        return now
    dubai = now.astimezone(DUBAI)
    opens = dubai.replace(hour=ACTIVE_START_HOUR, minute=0,
                          second=0, microsecond=0)
    return opens.astimezone(timezone.utc)


def next_tick_at(now=None, interval=None):
    """Next aligned tick boundary; while sleeping, the next
    ACTION tick is the 13:00 GST wake-up."""
    now = _aware(now)
    if not is_active(now):
        return next_active_at(now)
    step = (interval or interval_minutes()) * 60
    epoch = int(now.timestamp())
    candidate = datetime.fromtimestamp(
        epoch - (epoch % step) + step, tz=timezone.utc)
    # A boundary at/after the 01:00 GST close is not an action
    # tick; roll to the 13:00 GST wake-up.
    return candidate if is_active(candidate) \
        else next_active_at(candidate)


def schedule_status(now=None):
    now = _aware(now)
    dubai = now.astimezone(DUBAI)
    return {"active": is_active(now), "window": WINDOW_TEXT,
            "dubai_time": dubai.strftime("%H:%M GST"),
            "next_tick_at": next_tick_at(now).isoformat()}


# ---- power / civ helpers ----------------------------------------------

def civ_power(civ):
    """Big-scale (x35) power via bot.power when available;
    relative ranking works even if that module is mid-flight."""
    try:
        from bot.power import civilization_power
        return int(civilization_power(civ or {}))
    except Exception:
        civ = civ or {}
        res = civ.get("resources") or {}
        mil = civ.get("military") or {}
        pop = civ.get("population") or {}
        terr = civ.get("territory") or {}
        legacy = (sum(_num(v) for v in res.values()) // 25
                  + _num(pop.get("citizens"))
                  + _num(mil.get("soldiers")) * 3
                  + _num(mil.get("spies")) * 5
                  + _num(mil.get("tech_level")) * 50
                  + _num(terr.get("land_size")) // 500)
        return int(legacy) * 35


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _int(value, default=0):
    return int(_num(value, default))


def is_bot_civ(civ):
    return bool((civ or {}).get("is_bot"))


def civ_alive(civ):
    """Dead = gone, landless, annexed/eliminated, or no longer a
    bot country (respawn identity change retires the old agent)."""
    if not civ or not is_bot_civ(civ):
        return False
    if not (civ.get("owned_territories") or []):
        return False
    if civ.get("annexed") or civ.get("eliminated"):
        return False
    if str(civ.get("status") or "").lower() in (
            "annexed", "eliminated", "dead", "wiped"):
        return False
    return True


def _uid(civ):
    return str((civ or {}).get("user_id") or "")


def _gold(civ):
    return _int(((civ or {}).get("resources") or {}).get("gold"))


def _soldiers(civ):
    return _int(((civ or {}).get("military") or {}).get("soldiers"))


def _provinces(civ):
    return len((civ or {}).get("owned_territories") or [])


def top_bot_countries(civs, exclude_ids=(), limit=AGENT_COUNT):
    """Top living bot countries by power (deterministic ties)."""
    exclude = {str(x) for x in exclude_ids or ()}
    bots = [c for c in civs or ()
            if civ_alive(c) and _uid(c) not in exclude]
    bots.sort(key=lambda c: (-civ_power(c), str(c.get("name") or ""),
                             _uid(c)))
    return bots[:limit]


# ---- personas ----------------------------------------------------------

def persona_scores(civ, ally_count=0):
    """Data-driven persona scores for one civ (higher = stronger
    fit). Military ratio -> aggressive, gold/resources per
    province -> economic, allies + happiness -> diplomatic."""
    civ = civ or {}
    mil = civ.get("military") or {}
    pop = civ.get("population") or {}
    res = civ.get("resources") or {}
    soldiers = _num(mil.get("soldiers"))
    citizens = max(1.0, _num(pop.get("citizens")))
    provinces = max(1, _provinces(civ))
    gold = _num(res.get("gold"))
    resources = sum(_num(v) for v in res.values())
    _ideo = str(civ.get("ideology") or "").lower()
    _agg = {"fascism": 1.2, "destruction": 1.6, "terrorism": 1.2,
            "communism": 0.6, "pacifist": -1.6, "democracy": -0.5,
            "capitalism": -0.3}.get(_ideo, 0.0)
    _eco = {"capitalism": 1.2, "democracy": 0.6, "pacifist": 0.6,
            "socialism": 0.5, "communism": 0.4,
            "destruction": -0.8}.get(_ideo, 0.0)
    _dip = {"pacifist": 1.2, "democracy": 0.8, "federalism": 0.9,
            "socialism": 0.5, "fascism": -0.6,
            "destruction": -1.0, "terrorism": -0.8}.get(_ideo, 0.0)
    return {
        "aggressive": (_agg + soldiers / (soldiers + citizens) * 4
                       + _num(mil.get("tech_level"), 1) * 0.15
                       + min(1.0, soldiers / 2000)),
        "economic": (_eco + min(2.0, gold / provinces / 2000)
                     + min(1.0, resources / provinces / 5000)
                     + (0.3 if gold >= 5000 else 0.0)),
        "diplomatic": (_dip + min(2.0, _num(ally_count) * 0.4)
                       + _num(pop.get("happiness"), 50) / 100
                       + (0.3 if civ.get("puppet_of") else 0.0)),
    }


def assign_personas(civs, ally_counts=None):
    """{nation_id: persona} — distinct personas for the trio,
    greedily by strongest relative fit (deterministic)."""
    ally_counts = ally_counts or {}
    remaining = list(civs or ())
    available = list(PERSONAS)
    out = {}
    while remaining and available:
        best = None
        for persona in available:
            for civ in remaining:
                score = persona_scores(
                    civ, ally_counts.get(_uid(civ), 0))[persona]
                key = (score, civ_power(civ),
                       str(civ.get("name") or ""))
                if best is None or key > best[0]:
                    best = (key, persona, civ)
        _key, persona, civ = best
        out[_uid(civ)] = persona
        available.remove(persona)
        remaining.remove(civ)
    for civ in remaining:  # more civs than personas (defensive)
        scores = persona_scores(civ, ally_counts.get(_uid(civ), 0))
        out[_uid(civ)] = max(PERSONAS, key=lambda p: scores[p])
    return out


def best_persona(civ, ally_count=0, available=None):
    scores = persona_scores(civ, ally_count)
    pool = [p for p in (available or PERSONAS) if p in scores] \
        or list(PERSONAS)
    return max(pool, key=lambda p: (scores[p], -PERSONAS.index(p)))


# ---- storage -----------------------------------------------------------

def _agent_doc_id(nation_id):
    return "agent_" + re.sub(r"[^A-Za-z0-9_.-]+", "_",
                             str(nation_id))[:120]


def _read_doc(db, collection, doc_id):
    try:
        snap = db.client.collection(collection).document(
            str(doc_id)).get()
        return (snap.to_dict() or {}) if snap.exists else None
    except Exception:
        logger.exception("ai agent read failed %s/%s",
                         collection, doc_id)
        return None


def _write_doc(db, collection, doc_id, data):
    db.client.collection(collection).document(str(doc_id)).set(data)


def load_agents_with_meta(db):
    """(agents, meta) from ONE stream of the ai_agents collection.

    The _meta doc lives in the same collection, so reading it
    separately (the old load_agents + load_meta pair) paid a
    second DB trip for data already in hand. Live .aiagents was
    7 trips / 1161ms; steady state is now civs + this stream +
    the log doc, and civs usually bulk-cache-hits."""
    out, meta = [], {}
    try:
        for doc in db.client.collection(COLLECTION).stream():
            data = doc.to_dict() or {}
            if doc.id == META_DOC:
                meta = data
                continue
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("ai agent scan failed")
    out.sort(key=lambda a: (a.get("status") != "active",
                            a.get("since") or "",
                            str(a.get("nation_name") or "")))
    return out, meta


def load_agents(db):
    return load_agents_with_meta(db)[0]


def load_meta(db):
    return _read_doc(db, COLLECTION, META_DOC) or {}


def save_meta(db, meta):
    meta = dict(meta or {})
    meta["pending_announcements"] = list(
        meta.get("pending_announcements") or [])[-PENDING_CAP:]
    _write_doc(db, COLLECTION, META_DOC, meta)
    return meta


def load_log(db, limit=None):
    doc = _read_doc(db, LOG_COLLECTION, LOG_DOC) or {}
    entries = list(doc.get("entries") or [])
    return entries[-limit:] if limit else entries


def append_log(db, entries):
    if not entries:
        return load_log(db)
    current = load_log(db)
    current = (current + list(entries))[-LOG_CAP:]
    _write_doc(db, LOG_COLLECTION, LOG_DOC, {"entries": current})
    return current


def _ally_counts(db):
    counts = {}
    for collection in ("alliances", "pacts"):
        try:
            for doc in db.client.collection(collection).stream():
                members = [str(m) for m in
                           (doc.to_dict() or {}).get("members") or []]
                for member in members:
                    counts[member] = counts.get(member, 0) \
                        + max(0, len(members) - 1)
        except Exception:
            logger.exception("ai agent ally scan failed")
    return counts


def ensure_agents(db, civs=None, now=None, agents=None):
    """Retire dead agents, promote the next top bots to keep 3.
    Returns (active_agents, events[list of announcement dicts]).

    `agents` may be preloaded (get_status streams agents+meta in
    one trip and passes them in). Ally counts (two collection
    streams) are only fetched when a promotion actually needs
    persona assignment — steady state pays neither."""
    now = _aware(now)
    civs = civs if civs is not None \
        else (db.get_all_civilizations() or [])
    by_id = {_uid(c): c for c in civs if _uid(c)}
    if agents is None:
        agents = load_agents(db)
    events = []
    active = []
    vacant_personas = []
    for agent in agents:
        if agent.get("status") != "active":
            continue
        civ = by_id.get(str(agent.get("nation_id")))
        if civ_alive(civ):
            agent["nation_name"] = civ.get("name") \
                or agent.get("nation_name")
            active.append(agent)
            continue
        agent["status"] = "retired"
        agent["retired_at"] = now.isoformat()
        agent["reason"] = ("eliminated" if civ is None
                           or not (civ.get("owned_territories")
                                   or [])
                           else "no longer a bot country")
        _write_doc(db, COLLECTION, agent["id"],
                   {k: v for k, v in agent.items() if k != "id"})
        if agent.get("persona") in PERSONAS:
            vacant_personas.append(agent["persona"])
        events.append({
            "kind": "retire", "nation_id": agent.get("nation_id"),
            "text": (f"🕯️ **{agent.get('nation_name')}** has fallen"
                     f" — its {agent.get('persona')} AI agent "
                     "retires. The council seeks a successor…")})
    active_ids = {str(a.get("nation_id")) for a in active}
    used_personas = {a.get("persona") for a in active}
    need = AGENT_COUNT - len(active)
    if need > 0:
        ally_counts = _ally_counts(db)
        promoted = top_bot_countries(civs, exclude_ids=active_ids,
                                     limit=need)
        if not active and len(promoted) > 1:
            personas = assign_personas(promoted, ally_counts)
        else:
            personas = {}
            pool = [p for p in vacant_personas
                    if p not in used_personas] or \
                [p for p in PERSONAS if p not in used_personas]
            for civ in promoted:
                persona = best_persona(
                    civ, ally_counts.get(_uid(civ), 0),
                    available=pool or None)
                personas[_uid(civ)] = persona
                if persona in pool:
                    pool.remove(persona)
        for civ in promoted:
            persona = personas.get(_uid(civ)) or best_persona(
                civ, ally_counts.get(_uid(civ), 0))
            agent = {
                "nation_id": _uid(civ),
                "nation_name": civ.get("name"),
                "persona": persona,
                "ideology": civ.get("ideology"),
                "since": now.isoformat(),
                "actions_count": 0,
                "last_action": None,
                "last_action_kind": None,
                "last_action_at": None,
                "status": "active",
                "retired_at": None,
                "reason": None,
                "goal": None, "goal_progress": 0,
                "threat": None, "plan_steps": [],
                "chosen_action": None, "chosen_why": None,
                "next_moves": [], "rationale": None,
                "thinking_at": None,
            }
            doc_id = _agent_doc_id(_uid(civ))
            # Already streamed above; don't re-read the doc.
            existing = next(
                (a for a in agents if a.get("id") == doc_id), None)
            if existing and existing.get("status") == "retired":
                # Same nation rises again: fresh mandate, keep count.
                agent["actions_count"] = _int(
                    existing.get("actions_count"))
            _write_doc(db, COLLECTION, doc_id, agent)
            agent["id"] = doc_id
            active.append(agent)
            succession = bool(events)
            events.append({
                "kind": "succession" if succession else "appointed",
                "nation_id": _uid(civ),
                "text": (
                    f"{PERSONA_EMOJI.get(persona, '🤖')} "
                    + ("**Succession!** " if succession else "")
                    + f"**{civ.get('name')}** joins the AI council "
                    f"as the **{persona}** agent "
                    f"(power {civ_power(civ):,}). "
                    "`.aiagents` shows its thinking.")})
    active.sort(key=lambda a: -civ_power(
        by_id.get(str(a.get("nation_id"))) or {}))
    return active, events


# ---- thinking: goal / threat / plan ------------------------------------

def _ongoing_wars(db):
    wars = []
    try:
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            wars.append(data)
    except Exception:
        logger.exception("ai agent war scan failed")
    return wars


def _context(db, civs):
    by_id = {_uid(c): c for c in civs if _uid(c)}
    ally_map = {}
    for collection in ("alliances", "pacts"):
        try:
            for doc in db.client.collection(collection).stream():
                members = [str(m) for m in
                           (doc.to_dict() or {}).get("members") or []]
                for member in members:
                    ally_map.setdefault(member, set()).update(
                        m for m in members if m != member)
        except Exception:
            logger.exception("ai agent context scan failed")
    try:
        from bot import pacts as _pacts
        pact_list = _pacts.all_pacts(db)
    except Exception:
        pact_list = []
    coalition_members = {}
    try:
        for doc in db.client.collection("coalitions").stream():
            data = doc.to_dict() or {}
            if data.get("status") == "active":
                coalition_members.setdefault(
                    str(data.get("war_id")), {})[
                    str(data.get("side_principal_id"))] = [
                    str(m) for m in data.get("members") or []]
    except Exception:
        logger.exception("ai agent coalition scan failed")
    # Pact wars: every member vs every enemy member.
    alliance_sides = {}
    wars = _ongoing_wars(db)
    try:
        from bot import alliance_wars as _aw
        ongoing_ids = {str(w.get("id")) for w in wars}
        for doc in db.client.collection(_aw.COLLECTION).stream():
            data = doc.to_dict() or {}
            if data.get("status") != "ongoing" or \
                    str(data.get("war_id")) not in ongoing_ids:
                continue
            data["id"] = doc.id
            s = _aw.sides(db, data)
            alliance_sides[str(data["war_id"])] = {
                str(data.get("attacker_leader_id")): s["attacker"],
                str(data.get("defender_leader_id")): s["defender"]}
    except Exception:
        logger.exception("ai agent alliance war scan failed")
    return {"civs": civs, "by_id": by_id, "ally_map": ally_map,
            "pacts": pact_list, "wars": wars,
            "coalition_members": coalition_members,
            "alliance_sides": alliance_sides}


def _enemy_member_ids(ctx, nation_id):
    """All enemy-pact members this nation is at war with."""
    out = []
    for sides in (ctx.get("alliance_sides") or {}).values():
        for principal, members in sides.items():
            if nation_id in members:
                enemy = next(p for p in sides if p != principal)
                for m in sides[enemy]:
                    if m != nation_id and m not in out:
                        out.append(m)
    return out


def _agent_wars(ctx, nation_id):
    """[(war, enemy_principal_id, is_principal)] for this agent."""
    out = []
    for war in ctx["wars"]:
        atk, dfn = str(war.get("attacker_id")), \
            str(war.get("defender_id"))
        if nation_id == atk:
            out.append((war, dfn, True))
        elif nation_id == dfn:
            out.append((war, atk, True))
        else:
            for principal, members in ctx[
                    "coalition_members"].get(
                        str(war.get("id")), {}).items():
                if nation_id in members:
                    enemy = dfn if principal == atk else atk
                    out.append((war, enemy, False))
                    break
            else:
                # Pact member with no coalition doc: still at war
                # with the whole enemy pact.
                for principal, members in (
                        ctx.get("alliance_sides") or {}).get(
                            str(war.get("id")), {}).items():
                    if nation_id in members:
                        enemy = dfn if principal == atk else atk
                        out.append((war, enemy, False))
                        break
    return out


def _grievance_target(civ, ctx):
    relations = (civ or {}).get("relations") or {}
    worst, worst_points = None, 0
    for other_id, points in relations.items():
        if _num(points) < worst_points \
                and str(other_id) in ctx["by_id"]:
            worst, worst_points = str(other_id), _num(points)
    return (worst, worst_points) if worst_points <= -3 \
        else (None, 0)


def threat_assessment(agent, civ, ctx):
    nation_id = _uid(civ)
    allies = ctx["ally_map"].get(nation_id, set())
    rivals = [c for c in ctx["civs"]
              if _uid(c) not in (nation_id,) and _uid(c) not in allies
              and (c.get("owned_territories") or [])]
    rivals.sort(key=lambda c: -civ_power(c))
    rival = rivals[0] if rivals else None
    my_power = civ_power(civ)
    rival_power = civ_power(rival) if rival else 0
    ratio = rival_power / max(1, my_power)
    wars = _agent_wars(ctx, nation_id)
    if wars:
        risk = "high — at war now"
    elif ratio >= 2.0:
        risk = "high"
    elif ratio >= 1.25:
        risk = "medium"
    else:
        risk = "low"
    my_soldiers = _soldiers(civ)
    rival_soldiers = _soldiers(rival) if rival else 0
    soldier_ratio = rival_soldiers / max(1, my_soldiers)
    lock_in = bool(wars and soldier_ratio > 1.0) or \
        soldier_ratio >= 1.25
    try:
        from bot import bot_countries as _bc_t
        my_ships = sum(_bc_t.bot_navy(civ).values())
        my_planes = sum(_bc_t.bot_airforce(civ).values())
        my_tech = max(_bc_t.bot_military_tech(civ).values())
        rival_ships = sum(_bc_t.bot_navy(rival).values()) if rival else 0
        rival_planes = sum(_bc_t.bot_airforce(rival).values()) if rival else 0
        rival_tech = max(_bc_t.bot_military_tech(rival).values()) if rival else 1
    except Exception:
        my_ships = my_planes = rival_ships = rival_planes = 0
        my_tech = rival_tech = 1
        _bc_t = None
    return {
        "my_soldiers": my_soldiers,
        "rival_soldiers": rival_soldiers,
        "soldier_ratio": round(soldier_ratio, 2),
        "soldier_target": int(rival_soldiers * 1.05),
        "lock_in": lock_in,
        "my_ships": my_ships, "my_planes": my_planes,
        "my_tech": my_tech, "rival_ships": rival_ships,
        "rival_planes": rival_planes, "rival_tech": rival_tech,
        "adaptation": (_bc_t.adaptation_profile(civ, rival)
                       if rival and _bc_t else None),
        "build_behind": bool(my_tech < rival_tech
                             or my_ships < rival_ships
                             or my_planes < rival_planes),
        "strongest_rival": rival.get("name") if rival else None,
        "rival_id": _uid(rival) if rival else None,
        "rival_power": rival_power,
        "my_power": my_power,
        "power_gap": rival_power - my_power,
        "power_ratio": round(ratio, 2),
        "war_risk": risk,
        "wars": len(wars),
    }


def evaluate_goal(agent, civ, ctx, threat):
    """(goal, progress 0-100, goal_text). Deterministic."""
    persona = agent.get("persona")
    provinces = _provinces(civ)
    gold = _gold(civ)
    power = civ_power(civ)
    wars = _agent_wars(ctx, _uid(civ))
    grievance, _points = _grievance_target(civ, ctx)
    allies = len(ctx["ally_map"].get(_uid(civ), set()))
    if provinces <= 2 or (wars and threat["power_ratio"] >= 2.0):
        return ("survive", min(100, provinces * 20),
                "Hold the homeland and outlive the storm")
    if grievance and persona == "aggressive" and not wars:
        target = ctx["by_id"].get(grievance) or {}
        return ("revenge", 25,
                f"Settle the score with {target.get('name')}")
    if power >= 1_750_000:  # Superpower threshold (50k x35)
        return ("become_superpower",
                min(100, int(power / 3_500_000 * 100)),
                "Become a Galactic Empire (3.5M power)")
    if wars:
        war, enemy_id, _principal = wars[0]
        points = ((war.get("war_score") or {}).get("points") or {})
        lead = _int(points.get(_uid(civ))) \
            - _int(points.get(enemy_id))
        enemy = ctx["by_id"].get(enemy_id) or {}
        return ("attack", max(0, min(100, 50 + lead)),
                f"Win the war against {enemy.get('name')}")
    if persona == "diplomatic" and allies < 4:
        return ("alliance", min(100, allies * 25),
                "Build an alliance bloc no one dares test")
    if persona == "economic" or gold < provinces * 500:
        return ("economy",
                min(100, int(gold / max(1, provinces * 2000) * 100)),
                "Fill the treasury and corner the market")
    if provinces < 10:
        return ("expand", min(100, provinces * 10),
                "Grow to 10 provinces")
    if persona == "aggressive":
        return ("attack", 40, "Find a winnable war")
    return ("become_superpower",
            min(100, int(power / 3_500_000 * 100)),
            "Climb toward superpower status")


# ---- alliance-war gate --------------------------------------------------

def evaluate_alliance_war_gate(*, attacker_power, defender_power,
                               persona, grievance=False,
                               justification_state="none",
                               cooldown_until=None, now=None,
                               already_at_war=False):
    """Pure gate for bot-triggered alliance wars. Returns
    {ok, reason, ratio, action: declare|justify|wait|blocked}."""
    now = _aware(now)
    ratio = _num(defender_power) / max(1.0, _num(attacker_power))
    if already_at_war:
        return {"ok": False, "reason": "already_at_war",
                "ratio": round(ratio, 2), "action": "blocked"}
    if cooldown_until is not None:
        until = cooldown_until
        if isinstance(until, str):
            try:
                until = datetime.fromisoformat(
                    until.replace("Z", "+00:00"))
                if until.tzinfo is None:
                    until = until.replace(tzinfo=timezone.utc)
            except ValueError:
                until = None
        if until is not None and until > now:
            return {"ok": False, "reason": "cooldown",
                    "ratio": round(ratio, 2), "action": "wait",
                    "cooldown_until": until.isoformat()}
    if ratio > MAX_RATIO and not (persona == "aggressive"
                                  and grievance):
        return {"ok": False, "reason": "too_strong",
                "ratio": round(ratio, 2), "action": "blocked"}
    if justification_state == "pending":
        return {"ok": False, "reason": "justification_pending",
                "ratio": round(ratio, 2), "action": "wait"}
    if justification_state != "ready":
        return {"ok": True, "reason": "needs_justification",
                "ratio": round(ratio, 2), "action": "justify"}
    return {"ok": True, "reason": "ready",
            "ratio": round(ratio, 2), "action": "declare"}


def _pact_power(pact, ctx):
    return sum(civ_power(ctx["by_id"].get(str(m)) or {})
               for m in pact.get("members") or [])


def _my_pact(ctx, nation_id):
    for pact in ctx["pacts"]:
        if nation_id in [str(m) for m in pact.get("members") or []]:
            return pact
    return None


def _war_opportunity(agent, civ, ctx, meta, now):
    """Best alliance-war move for a pact-leader agent, or None.
    Returns {action, own_pact, rival_pact, gate, grievance}."""
    nation_id = _uid(civ)
    own = _my_pact(ctx, nation_id)
    if not own or str(own.get("leader_id")) != nation_id:
        return None
    persona = agent.get("persona")
    own_power = _pact_power(own, ctx)
    cooldowns = (meta or {}).get("war_cooldowns") or {}
    best = None
    for rival in ctx["pacts"]:
        if str(rival.get("id")) == str(own.get("id")):
            continue
        rival_leader = str(rival.get("leader_id"))
        # Bilateral ally outside both pacts: alliance_wars would
        # refuse the declaration, so don't plan on it. (Pact-mates
        # are in ally_map too, but a rival pact's leader is by
        # definition not in our pact.)
        own_members = {str(m) for m in own.get("members") or []}
        if rival_leader in ctx["ally_map"].get(nation_id, set()) \
                and rival_leader not in own_members:
            continue
        rival_power = _pact_power(rival, ctx)
        ratio = rival_power / max(1, own_power)
        # Persona appetite: who picks which fights.
        appetite = {"aggressive": 2.6, "diplomatic": 1.7,
                    "economic": 1.25}.get(persona, 1.4)
        relations = (civ.get("relations") or {}).get(
            rival_leader, 0)
        grievance = _num(relations) <= -2
        if ratio > appetite and not grievance:
            continue
        if persona != "aggressive" and not grievance \
                and ratio > 1.35:
            continue
        try:
            from bot import war_goals as _wg
            state, _entry, _left = _wg.justification_status(
                civ, rival_leader, now=now)
        except Exception:
            state = "none"
        already = any(
            {str(w.get("attacker_id")), str(w.get("defender_id"))}
            == {nation_id, rival_leader} for w in ctx["wars"])
        gate = evaluate_alliance_war_gate(
            attacker_power=own_power, defender_power=rival_power,
            persona=persona, grievance=grievance,
            justification_state=state,
            cooldown_until=cooldowns.get(str(own.get("id"))),
            now=now, already_at_war=already)
        if not gate["ok"]:
            continue
        score = (2.0 - min(ratio, 2.0)) + (0.5 if grievance else 0) \
            + (0.5 if gate["action"] == "declare" else 0)
        if best is None or score > best["score"]:
            best = {"action": gate["action"], "own_pact": own,
                    "rival_pact": rival, "gate": gate,
                    "grievance": grievance, "score": score}
    return best



def _human_war_opportunity(agent, civ, ctx, meta, now):
    """Best direct war move against a HUMAN nation, or None.

    Agents hunt players, not just other bots/economy: justify
    first (1-min brew, same rule as humans), declare when
    ready, then campaign. Guards: never an ally/puppet/
    overlord, never into a truce, never a one-province human
    (last territory is bot-proof; offline defence buffed), never a second
    front vs the same human, per-agent declare cooldown, and
    persona appetite on the strength ratio (aggressive attacks
    near parity, economic/diplomatic only clear wins). Target
    must be reachable: land border, sea border with navy, or
    any coast via the agent's port."""
    now = _aware(now)
    nation_id = _uid(civ)
    if _soldiers(civ) < 200:
        return None
    cooldowns = (meta or {}).get("human_war_cooldowns") or {}
    until = cooldowns.get(nation_id)
    if until:
        try:
            until_dt = datetime.fromisoformat(
                str(until).replace("Z", "+00:00"))
            if until_dt.tzinfo is None:
                until_dt = until_dt.replace(tzinfo=timezone.utc)
            if until_dt > now:
                return None
        except ValueError:
            pass
    allies = ctx["ally_map"].get(nation_id, set())
    war_enemies = {enemy for _w, enemy, _p
                   in _agent_wars(ctx, nation_id)}
    war_enemies.update(_enemy_member_ids(ctx, nation_id))
    persona = agent.get("persona")
    appetite = {"aggressive": 1.6, "economic": 0.95,
                "diplomatic": 0.8}.get(persona, 1.15)
    try:
        from bot import adjacency as _adj
        from bot import bot_countries as _bc
        from bot import bot_diplomacy as _bd
        from bot import war_goals as _wg
        from bot.utils import parse_iso_utc as _parse
    except Exception:
        return None
    my_land = civ.get("owned_territories") or []
    my_strength = _bc._strength(civ)
    has_navy = sum(_bc.bot_navy(civ).values()) > 0
    has_port = bool(civ.get("has_port"))
    best = None
    for target in ctx["civs"]:
        target_id = _uid(target)
        if not target_id or target_id == nation_id:
            continue
        if is_bot_civ(target):
            continue  # humans only; bots via alliance wars/tick
        if target_id in allies or target_id in war_enemies:
            continue
        if not (target.get("owned_territories") or []):
            continue
        if str(target.get("puppet_of") or "") == nation_id \
                or str(civ.get("puppet_of") or "") == target_id:
            continue
        # Territory shield: a one-province human can never
        # be wiped by AI, so don't start a conquest war on
        # them; multi-province offline humans are harder
        # (defence mult folded into the ratio below).
        from bot import offline_shield as _shield
        _shield_state = _shield.shield_state(civ, target, now)
        if _shield_state["last_territory"]:
            continue
        if _bd.truce_active(civ, target, now):
            continue
        their_land = target.get("owned_territories") or []
        reachable = _adj.land_borders(my_land, their_land) or (
            has_navy and _adj.sea_borders(my_land, their_land)) \
            or has_port
        if not reachable:
            continue
        ratio = (_bc._strength(target)
                 * _shield_state["defence_mult"]
                 / max(1.0, my_strength))
        relations = _num((civ.get("relations") or {}).get(
            target_id, 0))
        grievance = relations <= -2
        if ratio > appetite + (0.5 if grievance else 0):
            continue
        state, _entry, _left = _wg.justification_status(
            civ, target_id, now=now)
        if state == "pending":
            continue  # brewing; declare next tick(s)
        action = "declare" if state == "ready" else "justify"
        score = ((1.3 - min(ratio, 1.3))
                 + _gold(target) / 50000
                 + _provinces(target) * 0.05
                 + (0.5 if grievance else 0)
                 + (0.5 if action == "declare" else 0))
        if best is None or score > best["score"]:
            best = {"action": action, "target": target,
                    "target_id": target_id,
                    "ratio": round(ratio, 2),
                    "grievance": grievance, "score": score}
    return best


# ---- candidate plan -----------------------------------------------------

def candidate_actions(agent, civ, ctx, threat, meta, now):
    """Ranked candidate actions with payoff/risk scores."""
    persona = agent.get("persona")
    nation_id = _uid(civ)
    wars = _agent_wars(ctx, nation_id)
    gold = _gold(civ)
    provinces = _provinces(civ)
    bias = {"aggressive": {"campaign": 25, "alliance_war": 40,
                           "human_war": 35, "human_justify": 30,
                           "join_war": 20, "espionage": 10,
                           "recruit": 10, "economy": -10,
                           "diplomacy": -5, "build": 0},
            "economic": {"economy": 30, "build": 15, "recruit": 5,
                         "diplomacy": 10, "campaign": -10,
                         "alliance_war": -5, "join_war": -10,
                         "human_war": -20, "human_justify": -15,
                         "espionage": 5},
            "diplomatic": {"diplomacy": 30, "join_war": 15,
                           "economy": 10, "recruit": 0, "build": 5,
                           "campaign": -15, "alliance_war": 10,
                           "human_war": -35, "human_justify": -25,
                           "espionage": 5}}.get(persona, {})
    raw = []
    opportunity = _war_opportunity(agent, civ, ctx, meta, now)
    if opportunity:
        kind = "alliance_war" if opportunity["action"] == "declare" \
            else "justify"
        raw.append((kind, 85, 45,
                    f"{opportunity['own_pact'].get('name')} vs "
                    f"{opportunity['rival_pact'].get('name')} at "
                    f"{opportunity['gate']['ratio']}x power"))
    human_opp = _human_war_opportunity(agent, civ, ctx, meta, now)
    if human_opp:
        kind = ("human_war" if human_opp["action"] == "declare"
                else "human_justify")
        raw.append((kind, 120 if kind == "human_war" else 105,
                    35 if kind == "human_war" else 15,
                    f"{'declare on' if kind == 'human_war' else 'justify war on'} "
                    f"HUMAN nation {human_opp['target'].get('name')} "
                    f"at {human_opp['ratio']}x strength "
                    f"({human_opp['target'].get('name')} is online, "
                    "no truce, reachable border)"))
    if wars:
        human_enemy = next(
            (ctx["by_id"].get(enemy) for _w, enemy, _p in wars
             if not is_bot_civ(ctx["by_id"].get(enemy) or {})),
            None)
        if human_enemy:
            raw.append(("campaign", 95, 35,
                        "press the war against HUMAN nation "
                        f"{human_enemy.get('name')} province by "
                        "province"))
        else:
            raw.append(("campaign", 80, 40,
                        "press the ongoing war province by "
                        "province"))
    raw.append(("join_war", 70, 35,
                "honour an ally's war as co-belligerent"))
    if threat.get("lock_in"):
        raw.append(("recruit", 130, 5,
                    f"LOCK-IN: {threat.get('my_soldiers', 0):,} vs "
                    f"{threat.get('rival_soldiers', 0):,} soldiers — "
                    f"recruit to {threat.get('soldier_target', 0):,} "
                    "parity before anything else"))
    else:
        raw.append(("recruit", 55, 5,
                    "turn gold into soldiers before the next crisis"))
    if threat.get("build_behind"):
        raw.append(("build", 95, 10,
                    f"behind on tech/ships/planes "
                    f"({threat.get('my_tech')}/{threat.get('my_ships')}"
                    f"/{threat.get('my_planes')} vs "
                    f"{threat.get('rival_tech')}/"
                    f"{threat.get('rival_ships')}/"
                    f"{threat.get('rival_planes')}) — build to catch up"))
    else:
        raw.append(("build", 50, 10,
                    "tech/ships/planes and port reach"))
    raw.append(("economy", 60, 15,
                "bonds/market: make the treasury work"))
    raw.append(("diplomacy", 60, 5,
                "pact invites and alliance standing"))
    raw.append(("espionage", 55, 30,
                f"spy on {threat.get('strongest_rival') or 'rivals'}"))
    if provinces <= 2:
        raw.append(("recruit", 90, 5, "survival: every soldier counts"))
    seen, candidates = set(), []
    for kind, payoff, risk, why in raw:
        if kind in seen:
            continue
        seen.add(kind)
        score = payoff - risk * 0.5 + bias.get(kind, 0)
        if threat.get("lock_in") and kind != "recruit":
            score -= 25  # lock-in: soldiers first, everything else waits
        if kind == agent.get("last_action_kind") and not (
                threat.get("lock_in") and kind == "recruit"):
            score -= 12  # variety: don't repeat last tick's move
        candidates.append({"action": kind, "payoff": payoff,
                           "risk": risk, "score": round(score, 1),
                           "why": why})
    candidates.sort(key=lambda c: (-c["score"], c["action"]))
    return candidates, opportunity


def build_thinking(agent, civ, ctx, meta, now):
    threat = threat_assessment(agent, civ, ctx)
    goal, progress, goal_text = evaluate_goal(agent, civ, ctx,
                                              threat)
    candidates, opportunity = candidate_actions(
        agent, civ, ctx, threat, meta, now)
    human_opportunity = _human_war_opportunity(
        agent, civ, ctx, meta, now)
    plan = candidates[:3]
    rationale = (
        f"{civ.get('name')} pursues '{goal}' ({progress}%) — "
        f"{goal_text}. Strongest rival "
        f"{threat['strongest_rival'] or 'none'} "
        f"({threat['rival_power']:,} power, "
        f"{threat['power_ratio']}x, war risk "
        f"{threat['war_risk']}). Best move: "
        f"{plan[0]['action'] if plan else 'hold'} "
        f"({plan[0]['why'] if plan else 'no opening'}).")
    return {"goal": goal, "goal_progress": progress,
            "goal_text": goal_text, "threat": threat,
            "candidates": candidates, "plan_steps": plan,
            "opportunity": opportunity,
            "human_opportunity": human_opportunity,
            "rationale": rationale}


# ---- optional LLM rephrase (default OFF) --------------------------------

def _llm_rephrase(rationale, llm_fn=None):
    """Rephrase the deterministic rationale, or return it
    unchanged. Only called when AI_AGENTS_LLM=1. Hard timeout and
    token cap; the model never decides actions and is asked for a
    concise in-game summary, not chain-of-thought."""
    prompt = ("Rephrase this nation-simulation strategic summary "
              "in ONE concise, dramatic in-game sentence (max 40 "
              "words). No reasoning steps, no chain-of-thought, "
              "just the summary:\n" + rationale[:600])
    text = None
    try:
        if llm_fn is not None:
            text = llm_fn(prompt)
        else:
            text = _llm_http(prompt)
    except Exception:
        logger.exception("ai agent LLM rephrase failed; "
                         "using deterministic rationale")
        return rationale
    if not text:
        return rationale
    cleaned = " ".join(str(text).split())[:240]
    return cleaned or rationale


def _llm_http(prompt):
    providers = [
        ("GROQ_API_KEY", "https://api.groq.com/openai/v1/"
         "chat/completions", "qwen/qwen3-32b"),
        ("OPENROUTER", "https://openrouter.ai/api/v1/"
         "chat/completions", "meta-llama/llama-3.3-70b-instruct"),
        ("OPENAI_API_KEY", "https://api.openai.com/v1/"
         "chat/completions", "gpt-4o-mini"),
    ]
    for env_name, url, model in providers:
        key = os.getenv(env_name)
        if not key:
            continue
        body = json.dumps({
            "model": model, "max_tokens": 80, "temperature": 0.7,
            "messages": [{"role": "user", "content": prompt}],
        }).encode("utf-8")
        request = urllib.request.Request(
            url, data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {key}"})
        with urllib.request.urlopen(request, timeout=5) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return payload["choices"][0]["message"]["content"]
    return None


# ---- action handlers -----------------------------------------------------

def _seeded_rng(agent, now):
    seed = hashlib.md5(
        f"{agent.get('nation_id')}|{agent.get('actions_count')}|"
        f"{now.date().isoformat()}".encode()).hexdigest()
    return random.Random(int(seed[:12], 16))


def _try_alliance_war(db, agent, civ, ctx, thinking, meta, now):
    opp = thinking.get("opportunity")
    if not opp:
        return None
    own, rival = opp["own_pact"], opp["rival_pact"]
    nation_id = _uid(civ)
    rival_leader = str(rival.get("leader_id"))
    if opp["action"] == "justify":
        from bot import war_goals as _wg
        goal = "conquest"
        entry = _wg.make_justification(goal, now=now)
        justifications = dict(civ.get("war_justifications") or {})
        justifications[rival_leader] = entry
        if not db.update_civilization(
                nation_id, {"war_justifications": justifications}):
            return None
        return {"kind": "justify",
                "text": (f"📜 **{civ.get('name')}** is justifying "
                         f"war on **{rival.get('name')}** "
                         f"({opp['gate']['ratio']}x power) — the "
                         f"{agent.get('persona')} council smells "
                         "weakness. Declaration may follow next "
                         "tick!")}
    from bot import alliance_wars as _aw
    result = _aw.declare_alliance_war(db, own, rival)
    if result.get("status") != "ok":
        logger.info("ai agent alliance war refused: %s",
                    result.get("reason"))
        return None
    cooldowns = dict((meta or {}).get("war_cooldowns") or {})
    cooldowns[str(own.get("id"))] = (
        now + timedelta(hours=WAR_COOLDOWN_HOURS)).isoformat()
    meta["war_cooldowns"] = cooldowns
    aw = result["alliance_war"]
    # Call human pact members to arms (claim first: anti-spam).
    targets, mentions = [], []
    try:
        from bot import ally_calls as _ac
        for target in _ac.call_to_arms_targets(
                db, aw, joined_ids=result.get("joined") or (),
                declarer_id=nation_id):
            record = _ac.claim_call_to_arms(db, aw["war_id"], target)
            if record:
                targets.append(target)
                mentions.append(f"<@{target['uid']}>")
    except Exception:
        logger.exception("ai agent call-to-arms failed")
    text = (f"🚨⚔️ **THE GREAT {str(own.get('name')).upper()}-"
            f"{str(rival.get('name')).upper()} WAR NEEDS YOU!** "
            f"**{civ.get('name')}** ({agent.get('persona')} agent) "
            f"has declared alliance war: **{own.get('name')}** vs "
            f"**{rival.get('name')}** "
            f"({opp['gate']['ratio']}x power). "
            f"{len(result.get('joined') or [])} nations piled in. "
            "`.livewar` watches it live.")
    if mentions:
        text += (" " + " ".join(mentions[:10])
                 + " — answer the call below: join, send aid, "
                 "or stay neutral.")
    return {"kind": "alliance_war", "text": text,
            "call_to_arms": {"war_id": str(aw["war_id"]),
                             "targets": targets}}



def _try_human_war(db, agent, civ, ctx, thinking, meta, now):
    """Justify / declare a direct war on a human nation.

    Revalidates the opportunity at execution time (truce,
    offline shield, ally, already-at-war, cooldown) so a stale
    plan can never declare into a shield or truce."""
    opp = _human_war_opportunity(agent, civ, ctx, meta, now)
    if not opp:
        return None
    nation_id = _uid(civ)
    target = opp["target"]
    target_id = opp["target_id"]
    if opp["action"] == "justify":
        from bot import war_goals as _wg
        justifications = dict(civ.get("war_justifications") or {})
        justifications[target_id] = _wg.make_justification(
            "conquest", now=now)
        if not db.update_civilization(
                nation_id,
                {"war_justifications": justifications}):
            return None
        return {"kind": "human_justify",
                "text": (f"📜 **{civ.get('name')}** is justifying "
                         f"war on HUMAN nation "
                         f"**{target.get('name')}** "
                         f"(<@{target_id}>) at {opp['ratio']}x "
                         "strength — declaration may follow next "
                         "tick. Recruit or ally up!")}
    war_id = db.declare_war(nation_id, target_id, "declared")
    if not war_id:
        return None
    try:
        db.update_document("wars", war_id,
                           {"war_goal": "conquest"})
    except Exception:
        pass
    # Consume justification (tombstone: dict updates deep-merge).
    justifications = dict(civ.get("war_justifications") or {})
    justifications[target_id] = {
        "goal": "conquest",
        "expires_at": "1970-01-01T00:00:00+00:00"}
    db.update_civilization(
        nation_id, {"war_justifications": justifications})
    db.update_civilization(
        target_id, {"bot_war_warning_at": now.isoformat()})
    cooldowns = dict((meta or {}).get("human_war_cooldowns")
                     or {})
    cooldowns[nation_id] = (
        now + timedelta(
            hours=HUMAN_WAR_COOLDOWN_HOURS)).isoformat()
    meta["human_war_cooldowns"] = cooldowns
    war_doc = {}
    try:
        war_doc = db.get_war(war_id) or {}
    except Exception:
        pass
    war_name = war_doc.get("war_name") or "The War"
    return {"kind": "human_war",
            "text": (f"🚨⚔️ **{war_name.upper()}!** "
                     f"**{civ.get('name')}** ({agent.get('persona')} "
                     f"agent) has declared war on HUMAN nation "
                     f"**{target.get('name')}** (<@{target_id}>) "
                     f"at {opp['ratio']}x strength! "
                     "`.livewar` watches it live — defend your "
                     "provinces!")}


def _try_join_war(db, agent, civ, ctx, thinking, meta, now):
    from bot import coalition as _coal
    joinable = _coal.joinable_wars(db, _uid(civ), civ=civ)
    if not joinable:
        return None
    joinable.sort(key=lambda j: (j["enemy_side_size"]
                                 - j["side_size"]))
    pick = joinable[0]
    result = _coal.join_coalition(
        db, _uid(civ), pick["war"].get("id"), pick["ally_id"])
    if result.get("status") != "ok":
        return None
    ally = ctx["by_id"].get(pick["ally_id"]) or {}
    enemy = ctx["by_id"].get(pick["enemy_id"]) or {}
    return {"kind": "join_war",
            "text": (f"📯 **{civ.get('name')}** honours its "
                     f"alliance and joins **{ally.get('name')}** "
                     f"against **{enemy.get('name')}**! The "
                     f"{agent.get('persona')} agent keeps its "
                     "word — and expects repayment.")}


def _try_campaign(db, agent, civ, ctx, thinking, meta, now):
    wars = _agent_wars(ctx, _uid(civ))
    if not wars:
        return None
    from bot import adjacency
    from bot import province_campaign as _pc
    my_land = civ.get("owned_territories") or []
    # Pact war: campaign against ANY bordering enemy pact member,
    # not only the enemy leader.
    targets = []
    for war, enemy_id, _principal in wars:
        sides = (ctx.get("alliance_sides") or {}).get(
            str(war.get("id")))
        if sides:
            for principal, members in sides.items():
                if _uid(civ) in members:
                    enemy_p = next(p for p in sides
                                   if p != principal)
                    targets.extend(
                        (war, m) for m in sides[enemy_p])
                    break
        else:
            targets.append((war, enemy_id))
    seen = set()
    for war, enemy_id in targets:
        if enemy_id in seen:
            continue
        seen.add(enemy_id)
        enemy = ctx["by_id"].get(enemy_id) or {}
        enemy_land = enemy.get("owned_territories") or []
        # Alliance front: campaign through a pact ally's border
        # too, not only the agent's own land.
        front_land = list(my_land)
        sides = (ctx.get("alliance_sides") or {}).get(
            str(war.get("id")))
        if sides:
            for principal, members in sides.items():
                if _uid(civ) in members:
                    for m in members:
                        front_land.extend(
                            (ctx["by_id"].get(m) or {}).get(
                                "owned_territories") or [])
                    break
        province = next(
            (p for p in enemy_land
             if adjacency.land_borders(front_land, [p])), None)
        if not province:
            continue
        profile = _pc.province_profile(
            province, front_land, enemy_land,
            soldiers=_soldiers(civ),
            defender_soldiers=_soldiers(enemy),
            has_port=bool(civ.get("has_port")))
        strategy = profile.get("recommended")
        if not strategy:
            continue  # no feasible direct strategy: don't fake it
        from bot import offline_shield as _shield
        _shield_state = _shield.shield_state(civ, enemy, now)
        ratio = _soldiers(civ) / max(
            1, _soldiers(enemy)
            * _shield_state["defence_mult"])
        rng = _seeded_rng(agent, now)
        # Exact frontal battle odds for the strength ratio
        # (shared roll_probability; was a made-up 0.5*ratio
        # clamped 0.2..0.85 that let half-strength campaigns
        # "win" a quarter of the time).
        from bot.battle_tactics import roll_probability as _rp
        won = rng.random() < _rp(ratio, 1.0)
        # Real margin (capped 1.3): a decisive agent campaign
        # reaches 100% and captures like any other offensive —
        # the old 1.05 cap stalled alliance campaigns short.
        result = _pc.record_offensive(
            db, _uid(civ), enemy_id, province, won=won,
            margin=min(1.3, max(0.8, ratio)), level=5,
            strategy=strategy,
            strategy_score=(profile["strategies"][strategy]["score"]
                            if strategy in profile["strategies"]
                            else 0.8),
            attacker_name=civ.get("name") or "Agent",
            defender_name=enemy.get("name") or "Enemy",
            meter_cap=_shield_state["meter_cap"],
            gain_mult=_shield_state["meter_gain_mult"],
            shield_note=_shield.shield_note(
                _shield_state, enemy.get("name") or "Enemy"))
        captured = bool(result.get("captured")) and _pc.resolve_capture(
            db, _uid(civ), enemy_id, province)
        losses = max(1, int(_soldiers(civ) * 0.02))

        def _mutate(doc, losses=losses):
            military = dict(doc.get("military") or {})
            military["soldiers"] = max(
                0, _int(military.get("soldiers")) - losses)
            return {"military": military}
        db.mutate_civilization(_uid(civ), _mutate)
        # Score: agent battles/captures feed the shared war
        # score + peace terms like human/bot battles do.
        try:
            from bot import war_score as _ws
            _ws.record_battle(
                db, _uid(civ), enemy_id,
                winner_id=_uid(civ) if won else enemy_id,
                attacker_losses=losses,
                defender_losses=max(
                    1, int(_soldiers(enemy) * 0.02)) if won else 0,
                attacker_name=civ.get("name"),
                defender_name=enemy.get("name"),
                territory=province if captured else None,
                territories_taken=1 if captured else 0,
                battle_kind="Agent Campaign",
                province_captured=province if captured else None)
        except Exception:
            logger.exception("agent campaign score failed")
        return {"kind": "campaign",
                "text": ((f"🏴 **{civ.get('name')} captured "
                          f"{province}!** Campaign 100% complete "
                          f"(lost {losses} soldiers). "
                          f"{result['story']}")
                         if captured else
                         (f"⚔️ **{civ.get('name')}** pushes the "
                          f"campaign in **{province}** "
                          f"({result['meter']}, lost {losses} "
                          f"soldiers). {result['story']}"))}
    return None


def _try_recruit(db, agent, civ, ctx, thinking, meta, now):
    gold = _gold(civ)
    lock_in = bool((thinking.get("threat") or {}).get("lock_in"))
    spend = min(_recruit_gold_cap(lock_in),
                int(gold * (0.40 if lock_in else 0.10)))
    count = spend // SOLDIER_COST
    if count < 5:
        return None
    try:
        from bot import bot_countries as _bc
        _t, cap = _bc.garrison_target(
            _bc.tier_of(civ), _provinces(civ),
            (thinking.get("threat") or {}).get(
                "rival_soldiers", 0), at_war=lock_in)
    except Exception:
        cap = 100000
    if _soldiers(civ) >= cap:
        return None
    count = min(count, cap - _soldiers(civ))
    cost = count * SOLDIER_COST
    outcome = {}

    def _mutate(doc):
        resources = dict(doc.get("resources") or {})
        military = dict(doc.get("military") or {})
        if _int(resources.get("gold")) < cost:
            return None
        resources["gold"] = _int(resources.get("gold")) - cost
        military["soldiers"] = _int(military.get("soldiers")) + count
        outcome["soldiers"] = military["soldiers"]
        return {"resources": resources, "military": military}
    ok, _before, _updates = db.mutate_civilization(_uid(civ),
                                                   _mutate)
    if not ok:
        return None
    return {"kind": "recruit",
            "text": (f"🪖 **{civ.get('name')}** recruits "
                     f"**{count} soldiers** for {cost:,} gold "
                     f"(army now {outcome.get('soldiers', '?'):,}). "
                     f"The {agent.get('persona')} council prepares "
                     "for whatever comes next.")}


def _try_build(db, agent, civ, ctx, thinking, meta, now):
    """Tech/ships/planes via the shared bot build (tier/coastal
    aware, resource-gated), port fallback. Mirrors collections."""
    import copy as _copy
    from bot import bot_countries as _bc
    work = _copy.deepcopy(civ)
    work["build_carry"] = 1.0  # agent chose build: act now
    # Don't let paid mobilization eat the build budget here.
    _soldiers_before = _soldiers(work)
    events, extra = _bc.bot_military_build(
        work, factor=1.0,
        strongest_human=(thinking.get("threat") or {}).get(
            "rival_soldiers", 0),
        at_war=bool((thinking.get("threat") or {}).get("lock_in")),
        rival=ctx["by_id"].get(
            (thinking.get("threat") or {}).get("rival_id")))
    # Undo any paid mobilization: build action = tech/fleet only.
    _gained = _soldiers(work) - _soldiers_before
    if _gained > 0:
        work["military"]["soldiers"] = _soldiers_before
        work["resources"]["gold"] = _int(
            work["resources"].get("gold")) + _gained * SOLDIER_COST
        work["resources"]["food"] = _int(
            work["resources"].get("food")) + _gained * 2
    if events:
        def _mutate(doc):
            return {"resources": work.get("resources"),
                    "military": work.get("military"),
                    "navy": work.get("navy"),
                    "airforce": work.get("airforce"),
                    "military_tech": work.get("military_tech"),
                    "navy_ships": work.get("navy_ships"),
                    "planes": work.get("planes"),
                    "build_turn": work.get("build_turn"),
                    "build_carry": work.get("build_carry")}
        ok, _b, _u = db.mutate_civilization(_uid(civ), _mutate)
        if not ok:
            return None
        for collection, doc_id, data in extra:
            try:
                db.client.collection(collection).document(
                    doc_id).set(data)
            except Exception:
                pass
        return {"kind": "build", "text": events[0]}
    gold = _gold(civ)
    if not civ.get("has_port") and gold >= 8000:
        ok, _b, _u = db.mutate_civilization(
            _uid(civ),
            lambda doc: ({"has_port": True,
                          "resources": {
                              **(doc.get("resources") or {}),
                              "gold": _int((doc.get("resources")
                                            or {}).get("gold"))
                              - 5000}}
                         if _int((doc.get("resources") or {})
                                 .get("gold")) >= 5000 else None))
        if ok:
            return {"kind": "build",
                    "text": (f"⚓ **{civ.get('name')}** builds a "
                             "**port** for 5,000 gold — its fleets "
                             "can now reach any coast on Earth.")}
    return None

def _try_economy(db, agent, civ, ctx, thinking, meta, now):
    from bot import bonds as _bonds
    owed = _bonds.total_owed(civ, now)
    if owed > 0 and _gold(civ) >= 500:
        result = _bonds.repay_bond(
            db, _uid(civ), amount=min(owed, _gold(civ) // 2),
            now=now)
        if result.get("status") == "ok":
            return {"kind": "economy",
                    "text": (f"💸 **{civ.get('name')}** repays "
                             f"**{result['paid']:,} gold** of war "
                             f"bonds ({result['owed']:,} still "
                             "owed). Creditors applaud politely.")}
    if _gold(civ) < 2000 and not _bonds.has_default(civ, now):
        result = _bonds.issue_bond(db, _uid(civ), 1000, now=now)
        if result.get("status") == "ok":
            return {"kind": "economy",
                    "text": (f"💸 **{civ.get('name')}** issues "
                             "**1,000 gold** in war bonds "
                             f"({result['due_amount']:,} due in "
                             "7 days). Future taxpayers, beware.")}
    # Market: list a capped surplus lot.
    resources = civ.get("resources") or {}
    for resource in ("food", "wood", "stone"):
        stock = _int(resources.get(resource))
        if stock >= 1000:
            amount = min(500, stock // 4)
            price = max(10, amount * 2)
            from bot import market as _market
            result = _market.create_listing(
                db, _uid(civ), resource, amount, price, now=now)
            if result.get("status") == "ok":
                return {"kind": "economy",
                        "text": (f"🏪 **{civ.get('name')}** lists "
                                 f"**{amount} {resource}** on the "
                                 f"market for {price:,} gold. "
                                 "`.market` to buy its surplus!")}
            break
    return None


def _try_diplomacy(db, agent, civ, ctx, thinking, meta, now):
    from bot import pacts as _pacts
    nation_id = _uid(civ)
    own = _my_pact(ctx, nation_id)
    if own is None:
        name = f"{civ.get('name')} Bloc"[:40]
        pact = _pacts.create_pact(db, name, nation_id)
        if pact:
            return {"kind": "diplomacy",
                    "text": (f"🛡️ **{civ.get('name')}** founds the "
                             f"**{name}** pact! Strong nations may "
                             f"`.pact join {name}`.")}
        return None
    if str(own.get("leader_id")) == nation_id:
        members = {str(m) for m in own.get("members") or []}
        candidates = [c for c in ctx["civs"]
                      if _uid(c) not in members
                      and _my_pact(ctx, _uid(c)) is None
                      and (c.get("owned_territories") or [])]
        candidates.sort(key=lambda c: -civ_power(c))
        for candidate in candidates[:5]:
            if _pacts.pending_invite_between(
                    db, own["id"], _uid(candidate)):
                continue
            _pacts.save_invite(db, own["id"], nation_id,
                               _uid(candidate))
            ping = (f" <@{_uid(candidate)}>"
                    if _uid(candidate).isdigit() else "")
            return {"kind": "diplomacy",
                    "text": (f"✉️ **{own.get('name')}** invites "
                             f"**{candidate.get('name')}** to join "
                             f"the pact!{ping} `.pact join` to "
                             "accept.")}
        return None
    # Member, not leader: summit with the leader (standing up).
    leader_id = str(own.get("leader_id"))
    leader = ctx["by_id"].get(leader_id) or {}
    try:
        from bot import ally_calls as _ac
        _ac.bump_relation(db, nation_id, leader_id, 1)
    except Exception:
        logger.exception("ai agent diplomacy bump failed")
    return {"kind": "diplomacy",
            "text": (f"🤝 **{civ.get('name')}** holds a summit "
                     f"with **{leader.get('name')}** of "
                     f"**{own.get('name')}** — alliance standing "
                     "rises. The bloc tightens.")}


def _try_espionage(db, agent, civ, ctx, thinking, meta, now):
    rival_id = thinking["threat"].get("rival_id")
    if not rival_id:
        return None
    spies = _int(((civ.get("military") or {}).get("spies")))
    if spies < 1 or _gold(civ) < 100:
        return None
    op = "scout" if spies < 3 else (
        "propaganda" if agent.get("persona") == "diplomatic"
        else "sabotage")
    from bot import espionage as _esp
    result = _esp.execute_operation(
        db, _uid(civ), rival_id, op, now=now,
        rng=_seeded_rng(agent, now))
    if result.get("status") == "error":
        return None
    rival = ctx["by_id"].get(rival_id) or {}
    outcome = ("succeeded in the shadows"
               if result.get("status") == "ok"
               else "was caught red-handed")
    return {"kind": "espionage",
            "text": (f"🕵️ **{civ.get('name')}** ran a **{op}** "
                     f"operation against "
                     f"**{rival.get('name')}** — and {outcome}. "
                     "The council denies everything.")}


_HANDLERS = {
    "alliance_war": _try_alliance_war,
    "justify": _try_alliance_war,
    "human_war": _try_human_war,
    "human_justify": _try_human_war,
    "join_war": _try_join_war,
    "campaign": _try_campaign,
    "recruit": _try_recruit,
    "build": _try_build,
    "economy": _try_economy,
    "diplomacy": _try_diplomacy,
    "espionage": _try_espionage,
}


def _council(agent, civ, thinking):
    return {"kind": "council",
            "text": (f"🏛️ **{civ.get('name')}**'s "
                     f"{agent.get('persona')} council holds "
                     f"session: goal '{thinking['goal']}' "
                     f"({thinking['goal_progress']}%), watching "
                     f"{thinking['threat']['strongest_rival'] or 'the horizon'}. "
                     "No opening worth taking — yet. "
                     "`.aiagents` for the full plan.")}


# ---- tick ----------------------------------------------------------------

def tick(db, now=None, llm_fn=None):
    """One AI-agent tick (see _tick). Always drops the cached
    .aiagents status afterwards so new thinking shows at once."""
    try:
        return _tick(db, now=now, llm_fn=llm_fn)
    finally:
        invalidate_status_cache()


def _tick(db, now=None, llm_fn=None):
    """Sleeping/disabled: no actions, no LLM, at most one
    transition log. Active: exactly one action per agent,
    thinking persisted + logged, announcements returned."""
    now = _aware(now)
    if not agents_enabled():
        return {"status": "disabled", "actions": [],
                "announcements": [], "events": []}
    meta = load_meta(db)
    active = is_active(now)
    if not active:
        announcements = []
        if meta.get("awake"):
            meta["awake"] = False
            meta["next_tick_at"] = next_tick_at(now).isoformat()
            save_meta(db, meta)
            text = ("🌙 The AI council sleeps (01:00–13:00 GST). "
                    "Agents wake at 13:00 GST.")
            append_log(db, [{"at": now.isoformat(), "kind": "sleep",
                             "text": text}])
            announcements.append({"kind": "sleep", "text": text})
            logger.info("ai agents sleeping until 13:00 GST")
        return {"status": "sleeping", "actions": [],
                "announcements": announcements, "events": []}
    announcements = []
    if not meta.get("awake"):
        meta["awake"] = True
        text = ("☀️ The AI council wakes (13:00 GST) — the top-3 "
                "bot empires start plotting. `.aiagents`")
        append_log(db, [{"at": now.isoformat(), "kind": "wake",
                         "text": text}])
        announcements.append({"kind": "wake", "text": text})
    civs = db.get_all_civilizations() or []
    agents, events = ensure_agents(db, civs=civs, now=now)
    announcements.extend(events)
    ctx = _context(db, civs)
    actions, log_entries = [], []
    for agent in agents:
        civ = ctx["by_id"].get(str(agent.get("nation_id"))) or {}
        thinking = build_thinking(agent, civ, ctx, meta, now)
        rationale = thinking["rationale"]
        if llm_enabled():
            rationale = _llm_rephrase(rationale, llm_fn=llm_fn)
        chosen, chosen_why = None, None
        for candidate in thinking["candidates"]:
            handler = _HANDLERS.get(candidate["action"])
            if handler is None:
                continue
            try:
                chosen = handler(db, agent, civ, ctx, thinking,
                                 meta, now)
            except Exception:
                logger.exception("ai agent action %s failed",
                                 candidate["action"])
                chosen = None
            if chosen:
                chosen_why = (
                    f"{candidate['action']} scored "
                    f"{candidate['score']} (payoff "
                    f"{candidate['payoff']}, risk "
                    f"{candidate['risk']}): {candidate['why']}")
                break
        if not chosen:
            chosen = _council(agent, civ, thinking)
            chosen_why = "no feasible opening; holding council"
        next_moves = [c["action"] for c in thinking["candidates"]
                      if c["action"] != chosen["kind"]][:2]
        if thinking["goal"] == "attack" and "campaign" \
                not in next_moves:
            next_moves.append("campaign")
        agent.update({
            "actions_count": _int(agent.get("actions_count")) + 1,
            "last_action": chosen["text"][:500],
            "last_action_kind": chosen["kind"],
            "last_action_at": now.isoformat(),
            "goal": thinking["goal"],
            "goal_progress": thinking["goal_progress"],
            "goal_text": thinking["goal_text"],
            "threat": thinking["threat"],
            "plan_steps": thinking["plan_steps"],
            "chosen_action": chosen["kind"],
            "chosen_why": chosen_why,
            "next_moves": next_moves[:3],
            "rationale": rationale,
            "thinking_at": now.isoformat(),
        })
        _write_doc(db, COLLECTION, agent["id"],
                   {k: v for k, v in agent.items() if k != "id"})
        entry = {"at": now.isoformat(),
                 "nation_id": agent.get("nation_id"),
                 "nation_name": agent.get("nation_name"),
                 "persona": agent.get("persona"),
                 "ideology": agent.get("ideology"),
                 "kind": chosen["kind"], "text": chosen["text"],
                 "goal": thinking["goal"],
                 "goal_progress": thinking["goal_progress"],
                 "threat": thinking["threat"],
                 "plan_steps": thinking["plan_steps"],
                 "chosen_why": chosen_why,
                 "next_moves": next_moves[:3],
                 "rationale": rationale}
        log_entries.append(entry)
        actions.append({**entry,
                        "call_to_arms": chosen.get("call_to_arms")})
        announcements.append(
            {"kind": chosen["kind"], "text": chosen["text"],
             "nation_id": agent.get("nation_id"),
             "call_to_arms": chosen.get("call_to_arms")})
        logger.info("ai agent %s (%s): %s",
                    agent.get("nation_name"), agent.get("persona"),
                    chosen["kind"])
    if log_entries:
        append_log(db, log_entries)
    meta["awake"] = True
    meta["last_tick_at"] = now.isoformat()
    meta["next_tick_at"] = next_tick_at(now).isoformat()
    pending = list(meta.get("pending_announcements") or [])
    pending.extend({"at": now.isoformat(), "kind": a["kind"],
                    "text": a["text"]} for a in announcements)
    meta["pending_announcements"] = pending[-PENDING_CAP:]
    save_meta(db, meta)
    return {"status": "active", "actions": actions,
            "announcements": announcements, "events": events,
            "agents": agents}


# Short status cache: .aiagents opens, menu refreshes and repeat
# opens inside a few seconds used to re-pay every DB trip (live:
# 7 trips / 1161ms). Thread-parallel reads don't help — the DB
# client serializes on one lock — so cut trips instead: one
# agents+meta stream, ally scans only on promotion, and this
# cache. tick() invalidates it, so post-tick thinking is fresh.
# Holds a reference to the db so its id() can never be recycled
# by a different Database while the entry lives.
_STATUS_CACHE = {"db": None, "ts": 0.0, "value": None}
_STATUS_LOCK = threading.Lock()


def _status_ttl():
    try:
        return max(0.0, float(
            os.getenv("AI_AGENTS_STATUS_TTL", "15")))
    except ValueError:
        return 15.0


def invalidate_status_cache():
    with _STATUS_LOCK:
        _STATUS_CACHE.update(db=None, ts=0.0, value=None)


def get_status(db, now=None, ensure=True, force=False):
    """Status for .aiagents: agents enriched with live power,
    schedule, pending announcements and recent log.

    Steady-state trips: civs (bulk-cache hit when warm) + one
    ai_agents stream (agents and _meta together) + log doc.
    Cached for AI_AGENTS_STATUS_TTL seconds (default 15) per db;
    schedule fields are recomputed on every call so the clock
    and next-tick never go stale inside the TTL."""
    now = _aware(now)
    ttl = _status_ttl()
    if ttl > 0 and not force:
        with _STATUS_LOCK:
            if (_STATUS_CACHE["db"] is db
                    and _STATUS_CACHE["value"] is not None
                    and time.monotonic() - _STATUS_CACHE["ts"]
                    < ttl):
                cached = copy.deepcopy(_STATUS_CACHE["value"])
                cached["schedule"] = schedule_status(now)
                return cached
    civs = db.get_all_civilizations() or []
    loaded, meta = load_agents_with_meta(db)
    if ensure and agents_enabled():
        agents, _events = ensure_agents(
            db, civs=civs, now=now, agents=loaded)
    else:
        agents = [a for a in loaded
                  if a.get("status") == "active"]
    by_id = {_uid(c): c for c in civs if _uid(c)}
    enriched = []
    for agent in agents:
        civ = by_id.get(str(agent.get("nation_id"))) or {}
        enriched.append({**agent, "power": civ_power(civ),
                         "provinces": _provinces(civ),
                         "gold": _gold(civ),
                         "soldiers": _soldiers(civ)})
    status = {"enabled": agents_enabled(),
              "schedule": schedule_status(now),
              "agents": enriched,
              "pending_announcements":
                  list(meta.get("pending_announcements") or []),
              "log": load_log(db, limit=30),
              "last_tick_at": meta.get("last_tick_at"),
              "next_tick_at": meta.get("next_tick_at")
              or next_tick_at(now).isoformat()}
    if ttl > 0:
        with _STATUS_LOCK:
            _STATUS_CACHE.update(
                db=db, ts=time.monotonic(),
                value=copy.deepcopy(status))
    return status
