"""Tech branches (roadmap loop round 1): a real branching tree.

Five branches (military/economy/naval/air/industry), tiers 1-3 in a
line, tier 4 is an exclusive A/B doctrine pick (researching one locks
the other forever). Some tiers have cross-branch prerequisites.

Research points (RP) accrue lazily from population + general tech
level (+ industry RP bonuses), banked to a cap. Starting a tech pays
RP + gold and takes real minutes; completion is settled lazily on
the next read (`.research`, bot tick, battle/tax effect reads use
only already-unlocked techs, so a finished-but-unsettled tech starts
counting from the next settle -- the cog settles on every open).

State lives on the civ doc: civ["tech_branches"] =
{"rp": float, "rp_at": iso, "unlocked": [tech_id...],
 "researching": {"id": tech_id, "done_at": iso} | None}

Effects are percentage points summed by effects(civ) and wired in:
battle_tactics.battle_modifiers (attack/defence, navy on naval
tactic, air on air tactic), economy .tax (income) and .work (work).
Bots research in the bot tick via bot_research_tick (pure dict
mutation, matching the tick's diff-write pattern).
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

RP_CAP = 600.0
TIER_RP = {1: 40, 2: 90, 3: 180, 4: 320}
TIER_GOLD = {1: 500, 2: 1500, 3: 4000, 4: 9000}
TIER_MINUTES = {1: 5, 2: 15, 3: 45, 4: 120}

BRANCHES = {
    "military": {"emoji": "⚔️", "name": "Military"},
    "economy": {"emoji": "💰", "name": "Economy"},
    "naval": {"emoji": "🚢", "name": "Naval"},
    "air": {"emoji": "✈️", "name": "Air"},
    "industry": {"emoji": "🏭", "name": "Industry"},
}

# id, branch, tier, name, effects(pct points), extra prereqs, exclusive grp
_DEFS = [
    ("mil1", "military", 1, "Drill & Discipline", {"attack": 4}, [], None),
    ("mil2", "military", 2, "Fortifications", {"defence": 5}, [], None),
    ("mil3", "military", 3, "Combined Arms",
     {"attack": 6, "defence": 4}, ["ind2"], None),
    ("mil4a", "military", 4, "Blitz Doctrine", {"attack": 12},
     [], "mil4"),
    ("mil4b", "military", 4, "Fortress State", {"defence": 14},
     [], "mil4"),
    ("eco1", "economy", 1, "Markets", {"income": 5}, [], None),
    ("eco2", "economy", 2, "Banking", {"income": 6}, [], None),
    ("eco3", "economy", 3, "Trade Empire", {"income": 8}, [], None),
    ("eco4a", "economy", 4, "Free Trade", {"income": 14}, [], "eco4"),
    ("eco4b", "economy", 4, "State Monopolies",
     {"income": 9, "work": 6}, [], "eco4"),
    ("nav1", "naval", 1, "Ocean Sails", {"navy": 6}, [], None),
    ("nav2", "naval", 2, "Cannon Decks", {"navy": 8}, [], None),
    ("nav3", "naval", 3, "Ironclads", {"navy": 10}, ["ind1"], None),
    ("nav4a", "naval", 4, "Dreadnoughts", {"navy": 18}, [], "nav4"),
    ("nav4b", "naval", 4, "Submarine Fleet",
     {"navy": 12, "attack": 6}, [], "nav4"),
    ("air1", "air", 1, "Recon Aircraft", {"air": 6}, [], None),
    ("air2", "air", 2, "Fighter Wings", {"air": 8}, ["ind1"], None),
    ("air3", "air", 3, "Heavy Bombers", {"air": 10}, [], None),
    ("air4a", "air", 4, "Air Superiority", {"air": 18}, [], "air4"),
    ("air4b", "air", 4, "Strategic Bombing",
     {"air": 12, "attack": 6}, [], "air4"),
    ("ind1", "industry", 1, "Workshops", {"work": 6}, [], None),
    ("ind2", "industry", 2, "Factories", {"work": 8}, [], None),
    ("ind3", "industry", 3, "Assembly Lines",
     {"work": 10, "rp": 10}, [], None),
    ("ind4a", "industry", 4, "Automation", {"work": 16}, [], "ind4"),
    ("ind4b", "industry", 4, "Research State",
     {"rp": 25, "income": 6}, [], "ind4"),
]

TECHS = {}
for _tid, _branch, _tier, _name, _fx, _extra, _excl in _DEFS:
    _prereqs = list(_extra)
    if _tier > 1:
        _prev = [d[0] for d in _DEFS
                 if d[1] == _branch and d[2] == _tier - 1]
        _prereqs = _prev + _prereqs
    TECHS[_tid] = {
        "id": _tid, "branch": _branch, "tier": _tier, "name": _name,
        "effects": dict(_fx), "prereqs": _prereqs, "exclusive": _excl,
        "rp_cost": TIER_RP[_tier], "gold_cost": TIER_GOLD[_tier],
        "minutes": TIER_MINUTES[_tier],
    }

EFFECT_KEYS = ("attack", "defence", "income", "navy", "air", "work",
               "rp")


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


def _parse(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def state_of(civ):
    st = dict((civ or {}).get("tech_branches") or {})
    st["rp"] = float(st.get("rp") or 0)
    st["unlocked"] = [t for t in (st.get("unlocked") or [])
                      if t in TECHS]
    if not isinstance(st.get("researching"), dict):
        st["researching"] = None
    return st


def rp_rate_per_hour(civ):
    """RP/hour: base + general tech + population, scaled by the
    industry RP bonuses already unlocked."""
    civ = civ or {}
    tech_level = ((civ.get("military") or {}).get("tech_level") or 1)
    citizens = ((civ.get("population") or {}).get("citizens") or 0)
    base = 6 + 2 * int(tech_level) + min(20, int(citizens) // 1000)
    return base * (1 + effects(civ)["rp"] / 100.0)


def effects(civ):
    """Summed percentage points per effect key from unlocked techs."""
    out = {k: 0 for k in EFFECT_KEYS}
    for tid in state_of(civ)["unlocked"]:
        for key, val in TECHS[tid]["effects"].items():
            out[key] += val
    return out


def settle(civ, now=None):
    """Mutate civ dict copy: accrue RP, complete due research.
    Returns (state, completed_tech_id_or_None). Caller persists
    civ["tech_branches"] = state if it changed anything."""
    now = _now(now)
    st = state_of(civ)
    last = _parse(st.get("rp_at"))
    if last is None:
        st["rp_at"] = _iso(now)
    else:
        hours = max(0.0, (now - last).total_seconds() / 3600.0)
        if hours:
            st["rp"] = min(RP_CAP,
                           st["rp"] + rp_rate_per_hour(civ) * hours)
            st["rp_at"] = _iso(now)
    completed = None
    researching = st.get("researching")
    if researching:
        done_at = _parse(researching.get("done_at"))
        tid = researching.get("id")
        if tid in TECHS and done_at and done_at <= now:
            if tid not in st["unlocked"]:
                st["unlocked"].append(tid)
            st["researching"] = None
            completed = tid
    civ["tech_branches"] = st
    return st, completed


def tech_status(civ, tech_id):
    """owned | researching | available | locked | excluded."""
    st = state_of(civ)
    tech = TECHS.get(tech_id)
    if tech is None:
        return "unknown"
    if tech_id in st["unlocked"]:
        return "owned"
    if (st.get("researching") or {}).get("id") == tech_id:
        return "researching"
    if tech["exclusive"]:
        for other in st["unlocked"]:
            if TECHS[other]["exclusive"] == tech["exclusive"]:
                return "excluded"
    if all(p in st["unlocked"] for p in tech["prereqs"]):
        return "available"
    return "locked"


def available_techs(civ):
    return [TECHS[t] for t in TECHS
            if tech_status(civ, t) == "available"]


def effect_text(tech):
    labels = {"attack": "attack", "defence": "defence",
              "income": "tax income", "navy": "naval power",
              "air": "air power", "work": "work gold",
              "rp": "research speed"}
    return ", ".join(f"+{v}% {labels[k]}"
                     for k, v in tech["effects"].items())


def _transact_civ(db, uid, mutator):
    ok, result = db.transact_documents(
        [("civilizations", str(uid))],
        lambda docs: mutator(docs[("civilizations", str(uid))]))
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    return result


def start_research(db, uid, tech_id, now=None):
    """Pay RP+gold, start the timer. One research at a time."""
    now = _now(now)
    tech = TECHS.get(tech_id)
    if tech is None:
        return {"status": "error", "reason": "unknown_tech"}

    def mutator(civ):
        if not civ:
            return ({"status": "error", "reason": "no_civilization"},
                    [])
        civ = dict(civ)
        st, completed = settle(civ, now)
        status = tech_status(civ, tech_id)
        if status != "available":
            return ({"status": "error", "reason": status,
                     "completed": completed},
                    [("update", "civilizations", str(uid),
                      {"tech_branches": st})])
        if st.get("researching"):
            return ({"status": "error", "reason": "busy",
                     "researching": st["researching"]["id"],
                     "completed": completed},
                    [("update", "civilizations", str(uid),
                      {"tech_branches": st})])
        if st["rp"] < tech["rp_cost"]:
            return ({"status": "error", "reason": "insufficient_rp",
                     "rp": st["rp"], "completed": completed},
                    [("update", "civilizations", str(uid),
                      {"tech_branches": st})])
        resources = dict(civ.get("resources") or {})
        if (resources.get("gold") or 0) < tech["gold_cost"]:
            return ({"status": "error", "reason": "insufficient_gold",
                     "gold": resources.get("gold") or 0,
                     "completed": completed},
                    [("update", "civilizations", str(uid),
                      {"tech_branches": st})])
        st["rp"] -= tech["rp_cost"]
        done_at = now + timedelta(minutes=tech["minutes"])
        st["researching"] = {"id": tech_id, "done_at": _iso(done_at),
                             "started_at": _iso(now),
                             "token": uuid.uuid4().hex[:8]}
        resources["gold"] -= tech["gold_cost"]
        return ({"status": "ok", "tech": tech, "done_at": _iso(done_at),
                 "rp_left": st["rp"], "gold_left": resources["gold"],
                 "completed": completed},
                [("update", "civilizations", str(uid),
                  {"tech_branches": st, "resources": resources})])

    return _transact_civ(db, uid, mutator)


def cancel_research(db, uid, now=None):
    """Cancel current research: 50% RP back, gold is spent."""
    now = _now(now)

    def mutator(civ):
        if not civ:
            return ({"status": "error", "reason": "no_civilization"},
                    [])
        civ = dict(civ)
        st, completed = settle(civ, now)
        researching = st.get("researching")
        if not researching:
            return ({"status": "error", "reason": "nothing",
                     "completed": completed},
                    [("update", "civilizations", str(uid),
                      {"tech_branches": st})])
        tech = TECHS[researching["id"]]
        refund = tech["rp_cost"] // 2
        st["rp"] = min(RP_CAP, st["rp"] + refund)
        st["researching"] = None
        return ({"status": "ok", "tech": tech, "refund": refund,
                 "completed": completed},
                [("update", "civilizations", str(uid),
                  {"tech_branches": st})])

    return _transact_civ(db, uid, mutator)


def settle_and_persist(db, uid, now=None):
    """Settle RP/completion and persist; returns (civ, completed)."""
    now = _now(now)
    box = {}

    def mutator(civ):
        if not civ:
            return ({"status": "error", "reason": "no_civilization"},
                    [])
        civ = dict(civ)
        st, completed = settle(civ, now)
        box["civ"] = civ
        return ({"status": "ok", "completed": completed},
                [("update", "civilizations", str(uid),
                  {"tech_branches": st})])

    result = _transact_civ(db, uid, mutator)
    return box.get("civ"), result.get("completed")


# Branch preference by bot tier: hard bots go military first.
_BOT_PREF = {
    "hard": ["military", "industry", "naval", "air", "economy"],
    "medium": ["economy", "industry", "military", "naval", "air"],
    "easy": ["economy", "industry", "military", "air", "naval"],
}


def bot_research_tick(bot, tier_key="medium", rng=None, now=None):
    """Pure dict mutation for the bot tick: settle, and if idle and
    able to afford it, start the most-preferred available tech.
    Returns an event line or None. Gold is paid from resources."""
    now = _now(now)
    st, completed = settle(bot, now)
    if completed:
        return (f"🔬 {bot.get('name')} finished researching "
                f"**{TECHS[completed]['name']}**")
    if st.get("researching"):
        return None
    pref = _BOT_PREF.get(tier_key, _BOT_PREF["medium"])
    gold = (bot.get("resources") or {}).get("gold") or 0
    # Keep a war-chest reserve: research never drains a bot
    # below a 12,000-gold war chest (easy bots would starve their army).
    candidates = [t for t in available_techs(bot)
                  if st["rp"] >= t["rp_cost"]
                  and gold >= t["gold_cost"] + 12000]
    if not candidates:
        return None
    candidates.sort(key=lambda t: (pref.index(t["branch"]),
                                   t["tier"]))
    tech = candidates[0]
    st["rp"] -= tech["rp_cost"]
    st["researching"] = {
        "id": tech["id"],
        "done_at": _iso(now + timedelta(minutes=tech["minutes"])),
        "started_at": _iso(now), "token": uuid.uuid4().hex[:8]}
    bot["tech_branches"] = st
    resources = bot.setdefault("resources", {})
    resources["gold"] = (resources.get("gold") or 0) - tech["gold_cost"]
    return (f"🔬 {bot.get('name')} started researching "
            f"**{tech['name']}** ({BRANCHES[tech['branch']]['name']})")
