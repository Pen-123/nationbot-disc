"""Real national focus tree + decision missions (Round 5).

HOI4-simple, dot-first: ``.focus`` shows a 3-branch tree
(military / economy / statecraft), ``.focus <id>`` starts a timed
focus (10-120 min, one at a time, switching loses progress),
rewards land lazily when you next check (``.focus``/``.status``)
— no background task, no tick changes. Some focuses are mutually
exclusive (Army Reform vs Naval Doctrine...), the capstone needs
two branches. ``.decisions`` is the HOI4 decisions tab: take one
timed mission (24h, 50 gold), hit the target, claim the reward;
let it lapse and happiness dips.

Storage: civ fields ``focus_state`` {completed, current} and
``decisions_state`` {active, last_done}. Every mutation is one
``transact_documents`` transaction on the civ doc. Player land is
never touched.
"""
from datetime import datetime, timedelta, timezone

# id -> spec. req: list of groups; each group is a list of ids of
# which ANY one must be completed (all groups must pass).
FOCUSES = {
    # --- military ---
    "levy": {"branch": "🪖 Military", "name": "Raise the Levy",
             "minutes": 10, "req": [], "reward": {"soldiers": 150},
             "blurb": "Every village sends its sons."},
    "drill": {"branch": "🪖 Military", "name": "Drill the Army",
              "minutes": 20, "req": [["levy"]],
              "reward": {"soldiers": 250},
              "blurb": "March in step, shoot in volleys."},
    "army_reform": {"branch": "🪖 Military", "name": "Army Reform",
                    "minutes": 45, "req": [["drill"]],
                    "excludes": "naval_doctrine",
                    "reward": {"soldiers": 500, "happiness": 5},
                    "blurb": "A professional standing army."},
    "naval_doctrine": {"branch": "🪖 Military",
                       "name": "Naval Doctrine",
                       "minutes": 45, "req": [["drill"]],
                       "excludes": "army_reform",
                       "reward": {"gold": 800, "soldiers": 150},
                       "blurb": "Rule the waves, tax the trade."},
    "total_war": {"branch": "🪖 Military", "name": "Total War",
                  "minutes": 90,
                  "req": [["army_reform", "naval_doctrine"]],
                  "reward": {"soldiers": 800, "happiness": -5},
                  "blurb": "The whole nation mobilises."},
    # --- economy ---
    "markets": {"branch": "🏭 Economy", "name": "Open the Markets",
                "minutes": 10, "req": [], "reward": {"gold": 600},
                "blurb": "Merchants flock to your ports."},
    "guilds": {"branch": "🏭 Economy", "name": "Charter the Guilds",
               "minutes": 20, "req": [["markets"]],
               "reward": {"gold": 1200},
               "blurb": "Craftsmen organise, quality rises."},
    "industry": {"branch": "🏭 Economy", "name": "Industrialise",
                 "minutes": 45, "req": [["guilds"]],
                 "excludes": "agrarian",
                 "reward": {"gold": 2500, "happiness": -3},
                 "blurb": "Smokestacks over every city."},
    "agrarian": {"branch": "🏭 Economy", "name": "Agrarian Reform",
                 "minutes": 45, "req": [["guilds"]],
                 "excludes": "industry",
                 "reward": {"food": 1500, "happiness": 8},
                 "blurb": "Land to the tiller, full granaries."},
    "golden_age": {"branch": "🏭 Economy", "name": "Golden Age",
                   "minutes": 90, "req": [["industry", "agrarian"]],
                   "reward": {"gold": 4000, "happiness": 10},
                   "blurb": "Poets will sing of this era."},
    # --- statecraft ---
    "census": {"branch": "🏛️ Statecraft", "name": "Take the Census",
               "minutes": 10, "req": [],
               "reward": {"gold": 400, "happiness": 3},
               "blurb": "Count every soul, tax every hearth."},
    "intelligence": {"branch": "🏛️ Statecraft",
                     "name": "Intelligence Service",
                     "minutes": 20, "req": [["census"]],
                     "reward": {"spies": 25},
                     "blurb": "Eyes in every foreign court."},
    "diplomacy": {"branch": "🏛️ Statecraft",
                  "name": "Diplomatic Corps",
                  "minutes": 45, "req": [["intelligence"]],
                  "excludes": "isolation",
                  "reward": {"gold": 1000, "happiness": 5},
                  "blurb": "Ambassadors everywhere, deals daily."},
    "isolation": {"branch": "🏛️ Statecraft",
                  "name": "Splendid Isolation",
                  "minutes": 45, "req": [["intelligence"]],
                  "excludes": "diplomacy",
                  "reward": {"soldiers": 300, "happiness": 5},
                  "blurb": "No entanglements. Fortress nation."},
    "empire": {"branch": "🏛️ Statecraft",
               "name": "Proclaim the Empire",
               "minutes": 120,
               "req": [["diplomacy", "isolation"],
                       ["total_war", "golden_age"]],
               "reward": {"tech": 1, "gold": 1000},
               "blurb": "Crown, sceptre, and a new age."},
}
BRANCHES = ["🪖 Military", "🏭 Economy", "🏛️ Statecraft"]
ALIASES = {"naval": "naval_doctrine", "army": "army_reform",
           "spies": "intelligence", "intel": "intelligence",
           "golden": "golden_age", "total": "total_war",
           "market": "markets", "guild": "guilds"}


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(tzinfo=None).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _now(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def resolve_focus(raw):
    """Fuzzy id: exact, alias, then unique substring of id/name."""
    text = str(raw or "").strip().lower().replace(" ", "_")
    if not text:
        return None
    if text in FOCUSES:
        return text
    if text in ALIASES:
        return ALIASES[text]
    hits = [fid for fid, spec in FOCUSES.items()
            if text in fid or text.replace("_", " ")
            in spec["name"].lower()]
    return hits[0] if len(hits) == 1 else None


def reward_text(reward):
    icons = {"gold": "🪙", "soldiers": "🪖", "spies": "🕵️",
             "food": "🍞", "happiness": "😊", "tech": "🔬"}
    return ", ".join(f"{icons.get(k, '')} {v:+,} {k}"
                     for k, v in (reward or {}).items())


def focus_state(civ):
    state = (civ or {}).get("focus_state") or {}
    return {"completed": list(state.get("completed") or []),
            "current": state.get("current")}


def focus_status(civ, fid):
    """done / current / available / locked / blocked (exclusive)."""
    state = focus_state(civ)
    if fid in state["completed"]:
        return "done"
    current = state["current"] or {}
    if current.get("id") == fid:
        return "current"
    spec = FOCUSES[fid]
    rival = spec.get("excludes")
    if rival and rival in state["completed"]:
        return "blocked"
    for group in spec["req"]:
        if not any(r in state["completed"] for r in group):
            return "locked"
    return "available"


def available_focuses(civ):
    return [fid for fid in FOCUSES
            if focus_status(civ, fid) == "available"]


def _apply_reward(civ, reward):
    """(updates dict) applying reward onto a civ copy's fields."""
    resources = dict(civ.get("resources") or {})
    military = dict(civ.get("military") or {})
    population = dict(civ.get("population") or {})
    for key, amount in (reward or {}).items():
        if key in ("gold", "food"):
            resources[key] = max(0, int(_num(resources.get(key)))
                                 + amount)
        elif key in ("soldiers", "spies"):
            military[key] = max(0, int(_num(military.get(key)))
                                + amount)
        elif key == "tech":
            military["tech_level"] = min(
                10, max(1, int(_num(military.get("tech_level"), 1))
                        + amount))
        elif key == "happiness":
            population["happiness"] = max(
                0, min(100, int(_num(population.get("happiness"), 50))
                       + amount))
    return {"resources": resources, "military": military,
            "population": population}


def _settle_focus(civ, now):
    """If current focus finished, grant it. Returns
    (completed_fid_or_None, updates_or_None). Pure."""
    state = focus_state(civ)
    current = state["current"] or {}
    fid = current.get("id")
    ends = _parse(current.get("ends_at"))
    if not fid or fid not in FOCUSES or ends is None or ends > now:
        return None, None
    completed = state["completed"]
    if fid not in completed:
        completed = completed + [fid]
    updates = _apply_reward(civ, FOCUSES[fid]["reward"])
    updates["focus_state"] = {"completed": completed,
                              "current": None}
    return fid, updates


def settle_focus(db, uid, now=None):
    """Claim a finished focus if any. -> result dict."""
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        fid, updates = _settle_focus(civ, now)
        if fid is None:
            return {"status": "none"}, []
        return ({"status": "ok", "completed": fid,
                 "name": FOCUSES[fid]["name"],
                 "reward": FOCUSES[fid]["reward"]},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def start_focus(db, uid, raw, now=None):
    """Start (or switch to) a focus. Settles a finished one first
    so its reward is never lost by switching."""
    now, uid = _now(now), str(uid)
    fid = resolve_focus(raw)
    if fid is None:
        return {"status": "error", "reason": "unknown",
                "available": None}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        settled, updates = _settle_focus(civ, now)
        if updates:
            civ = {**civ, **updates}
        status = focus_status(civ, fid)
        if status != "available":
            result = {"status": "error", "reason": status,
                      "focus": fid, "settled": settled,
                      "available": available_focuses(civ)}
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return result, writes
        previous = (focus_state(civ)["current"] or {}).get("id")
        spec = FOCUSES[fid]
        ends = now + timedelta(minutes=spec["minutes"])
        state = focus_state(civ)
        state["current"] = {"id": fid, "started_at": _iso(now),
                            "ends_at": _iso(ends)}
        merged = dict(updates or {})
        merged["focus_state"] = state
        return ({"status": "ok", "focus": fid, "name": spec["name"],
                 "minutes": spec["minutes"], "ends_at": _iso(ends),
                 "previous": previous, "settled": settled,
                 "reward": spec["reward"]},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def cancel_focus(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        settled, updates = _settle_focus(civ, now)
        if updates:
            civ = {**civ, **updates}
        state = focus_state(civ)
        current = (state["current"] or {}).get("id")
        if not current:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "none",
                    "settled": settled}, writes
        state["current"] = None
        merged = dict(updates or {})
        merged["focus_state"] = state
        return ({"status": "ok", "cancelled": current,
                 "settled": settled},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def minutes_left(civ, now=None):
    now = _now(now)
    current = focus_state(civ)["current"] or {}
    ends = _parse(current.get("ends_at"))
    if ends is None:
        return None
    return max(0, int((ends - now).total_seconds() // 60))


def focus_line(civ, now=None):
    """One-line .status summary (pure, no settle write)."""
    state = focus_state(civ)
    current = state["current"] or {}
    fid = current.get("id")
    if fid in FOCUSES:
        left = minutes_left(civ, now)
        if left == 0:
            return (f"🎯 **{FOCUSES[fid]['name']}** complete — "
                    "claim with `.focus`")
        return (f"🎯 **{FOCUSES[fid]['name']}** — {left} min left "
                f"({reward_text(FOCUSES[fid]['reward'])})")
    avail = available_focuses(civ)
    if avail:
        return ("🎯 No focus running — next: "
                + ", ".join(f"`.focus {a}`" for a in avail[:3]))
    return "🎯 Focus tree complete — every focus taken!"


def tree_lines(civ, now=None):
    """Branch -> [lines] for the .focus embed."""
    icons = {"done": "✅", "current": "🔄", "available": "⬜",
             "locked": "🔒", "blocked": "❌"}
    out = {}
    for branch in BRANCHES:
        lines = []
        for fid, spec in FOCUSES.items():
            if spec["branch"] != branch:
                continue
            status = focus_status(civ, fid)
            line = (f"{icons[status]} **{spec['name']}** "
                    f"`{fid}` · {spec['minutes']}m · "
                    f"{reward_text(spec['reward'])}")
            if status == "current":
                left = minutes_left(civ, now)
                line += (" · **ready — `.focus` to claim**"
                         if left == 0 else f" · {left} min left")
            elif status == "available":
                line += f" · `.focus {fid}`"
            elif status == "blocked":
                line += (f" · blocked by "
                         f"{FOCUSES[spec['excludes']]['name']}")
            elif status == "locked":
                needs = " + ".join(
                    "/".join(FOCUSES[r]["name"] for r in group)
                    for group in spec["req"]
                    if not any(r in focus_state(civ)["completed"]
                               for r in group))
                line += f" · needs {needs}"
            lines.append(line)
        out[branch] = lines
    return out


# ------------------------------------------------------ decisions
DECISION_COST = 50
DECISION_HOURS = 24
DECISION_COOLDOWN_HOURS = 24
DECISION_FAIL_HAPPINESS = -3

# metric: civ snapshot key; delta: target = baseline + delta
# (floor: absolute minimum target). Reward on claim.
DECISIONS = {
    "expand": {"name": "Expand the Borders", "emoji": "🗺️",
               "metric": "provinces", "delta": 1,
               "blurb": "Gain 1 province (`.expand` / war)",
               "reward": {"gold": 800}},
    "war_chest": {"name": "Fill the War Chest", "emoji": "💰",
                  "metric": "gold", "delta": 2000, "floor": 5000,
                  "blurb": "Hold 5,000+ gold (or +2,000 more)",
                  "reward": {"soldiers": 200, "happiness": 5}},
    "recruit": {"name": "Raise the Regiments", "emoji": "🪖",
                "metric": "soldiers", "delta": 200,
                "blurb": "Grow your army by 200 soldiers",
                "reward": {"gold": 600}},
    "spy_network": {"name": "Weave the Spy Network", "emoji": "🕵️",
                    "metric": "spies", "delta": 10,
                    "blurb": "Grow your spy corps by 10",
                    "reward": {"gold": 500}},
    "happy_people": {"name": "Content the People", "emoji": "😊",
                     "metric": "happiness", "delta": 10,
                     "floor": 85, "cap": 95,
                     "blurb": "Reach 85 happiness (or +10)",
                     "reward": {"gold": 700}},
    "tech_up": {"name": "Leap in Technology", "emoji": "🔬",
                "metric": "tech", "delta": 1,
                "blurb": "Gain 1 tech level (`.buytech`)",
                "reward": {"gold": 1000}},
}
DECISION_ALIASES = {"chest": "war_chest", "happy": "happy_people",
                    "spy": "spy_network", "tech": "tech_up",
                    "army": "recruit", "border": "expand"}


def resolve_decision(raw):
    text = str(raw or "").strip().lower().replace(" ", "_")
    if text in DECISIONS:
        return text
    if text in DECISION_ALIASES:
        return DECISION_ALIASES[text]
    hits = [d for d in DECISIONS if text and text in d]
    return hits[0] if len(hits) == 1 else None


def _metric(civ, metric):
    civ = civ or {}
    if metric == "provinces":
        return len(civ.get("owned_territories") or [])
    if metric == "gold":
        return int(_num((civ.get("resources") or {}).get("gold")))
    if metric == "soldiers":
        return int(_num((civ.get("military") or {}).get("soldiers")))
    if metric == "spies":
        return int(_num((civ.get("military") or {}).get("spies")))
    if metric == "tech":
        return int(_num((civ.get("military") or {})
                        .get("tech_level"), 1))
    if metric == "happiness":
        return int(_num((civ.get("population") or {})
                        .get("happiness"), 50))
    return 0


def _target(spec, baseline):
    target = baseline + spec["delta"]
    if spec.get("floor") is not None:
        target = max(spec["floor"], target) \
            if baseline < spec["floor"] else target
    if spec.get("cap") is not None:
        target = min(spec["cap"], target)
    return target


def decisions_state(civ):
    state = (civ or {}).get("decisions_state") or {}
    return {"active": state.get("active"),
            "last_done": dict(state.get("last_done") or {})}


def decision_progress(civ):
    """(did, current, target, met) for the active mission/None."""
    active = decisions_state(civ)["active"] or {}
    did = active.get("id")
    if did not in DECISIONS:
        return None
    spec = DECISIONS[did]
    current = _metric(civ, spec["metric"])
    target = int(active.get("target") or 0)
    return did, current, target, current >= target


def _expire_decision(civ, now):
    """Lapsed mission -> (did, updates) with happiness dip."""
    state = decisions_state(civ)
    active = state["active"] or {}
    did = active.get("id")
    ends = _parse(active.get("ends_at"))
    if did not in DECISIONS or ends is None or ends > now:
        return None, None
    updates = _apply_reward(
        civ, {"happiness": DECISION_FAIL_HAPPINESS})
    state["active"] = None
    updates["decisions_state"] = state
    return did, updates


def take_decision(db, uid, raw, now=None):
    now, uid = _now(now), str(uid)
    did = resolve_decision(raw)
    if did is None:
        return {"status": "error", "reason": "unknown"}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        expired, updates = _expire_decision(civ, now)
        if updates:
            civ = {**civ, **updates}
        state = decisions_state(civ)
        if state["active"]:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "already_active",
                    "active": state["active"].get("id"),
                    "expired": expired}, writes
        last = _parse(state["last_done"].get(did))
        if last and now < last + timedelta(
                hours=DECISION_COOLDOWN_HOURS):
            ready = last + timedelta(hours=DECISION_COOLDOWN_HOURS)
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "cooldown",
                    "ready_at": _iso(ready), "expired": expired}, writes
        gold = _metric(civ, "gold")
        if gold < DECISION_COST:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "insufficient",
                    "gold": gold, "expired": expired}, writes
        spec = DECISIONS[did]
        baseline = _metric(civ, spec["metric"])
        target = _target(spec, baseline)
        ends = now + timedelta(hours=DECISION_HOURS)
        state["active"] = {"id": did, "baseline": baseline,
                           "target": target,
                           "started_at": _iso(now),
                           "ends_at": _iso(ends)}
        merged = dict(updates or {})
        resources = dict((merged.get("resources")
                          or civ.get("resources") or {}))
        resources["gold"] = gold - DECISION_COST
        merged["resources"] = resources
        merged["decisions_state"] = state
        return ({"status": "ok", "decision": did,
                 "name": spec["name"], "target": target,
                 "baseline": baseline, "ends_at": _iso(ends),
                 "reward": spec["reward"], "expired": expired},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def claim_decision(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        expired, updates = _expire_decision(civ, now)
        if updates:
            civ = {**civ, **updates}
            writes = [("update", "civilizations", uid, updates)]
            return {"status": "error", "reason": "expired",
                    "expired": expired}, writes
        progress = decision_progress(civ)
        if progress is None:
            return {"status": "error", "reason": "none"}, []
        did, current, target, met = progress
        if not met:
            return {"status": "error", "reason": "not_met",
                    "decision": did, "current": current,
                    "target": target}, []
        spec = DECISIONS[did]
        merged = _apply_reward(civ, spec["reward"])
        state = decisions_state(civ)
        state["active"] = None
        state["last_done"][did] = _iso(now)
        merged["decisions_state"] = state
        return ({"status": "ok", "decision": did,
                 "name": spec["name"], "reward": spec["reward"]},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def abandon_decision(db, uid, now=None):
    now, uid = _now(now), str(uid)

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        expired, updates = _expire_decision(civ, now)
        if updates:
            civ = {**civ, **updates}
        state = decisions_state(civ)
        active = (state["active"] or {}).get("id")
        if not active:
            writes = ([("update", "civilizations", uid, updates)]
                      if updates else [])
            return {"status": "error", "reason": "none",
                    "expired": expired}, writes
        state["active"] = None
        merged = dict(updates or {})
        merged["decisions_state"] = state
        return ({"status": "ok", "abandoned": active,
                 "expired": expired},
                [("update", "civilizations", uid, merged)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def decisions_line(civ, now=None):
    progress = decision_progress(civ)
    if progress is None:
        return ("📋 No decision mission — `.decisions` to take "
                "one (24h, reward on completion)")
    did, current, target, met = progress
    spec = DECISIONS[did]
    if met:
        return (f"📋 {spec['emoji']} **{spec['name']}** done — "
                "claim with `.decisions claim`")
    return (f"📋 {spec['emoji']} **{spec['name']}**: "
            f"{current:,}/{target:,} — `.decisions`")
