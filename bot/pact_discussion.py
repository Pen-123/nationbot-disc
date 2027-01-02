"""Pact discussion + AI leader memory (`.pact discuss` / `.pact talk`).

A human pact member opens a discussion with the pact leader (bot or
human) about war, peace, aid, a counterattack, trade, or a free-text
message.  Bot leaders judge deterministically from ideology/tier
personality, the relationship/grievance/promise memory persisted
here, and the game's real numbers (alliance-war verdict, shared
score, ``bot.tactics.plan_offense``); an optional LLM may only
rephrase the finished reply (env-gated, hard time cap, deterministic
fallback — same pattern as dropship).  Human leaders get a real
proposal to accept/decline.

Accepted proposals have real effects through the existing machinery
only: ``alliance_wars`` declare/peace, ``pacts.send_aid``, the
transactional ``Database.execute_trade``, justification seeding via
``war_goals.make_justification`` (never a bypass: the 1-minute timer
still runs), and — for a counterattack — the caller's real ``.attack``
callback, injected as ``attack_fn`` / deferred to the Discord/web
layer so every guard (truce, ceasefire, ally, union, cooldown, cost)
re-runs exactly as in Discord.  Nothing here declares, attacks or
transfers around a guard.

Storage (additive, wiped by Database.full_reset):
  pact_discussions/{id}: {pact_id, pact_name, member_id, leader_id,
    topic, status, proposal{}, plan{}, reply, score, threshold,
    factors[], log[] capped, created_at, expires_at, decided_at}
  pact_leader_memory/{pact_id}__{member_id}: {pact_id, member_id,
    leader_id, relationship (-100..100), grievances[] capped,
    promises[] capped {id, kind, detail, status, at, due_at},
    personality{}, counters{}, recent_log[] capped, updated_at}

All functions are synchronous; async callers use asyncio.to_thread.
"""
import hashlib
import json
import logging
import os
import random
import re
import urllib.request
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "pact_discussions"
MEMORY_COLLECTION = "pact_leader_memory"
TOPICS = ("war", "peace", "aid", "counterattack", "trade", "message")
LOG_CAP = 50
RECENT_LOG_CAP = 30
GRIEVANCE_CAP = 20
PROMISE_CAP = 30
RELATIONSHIP_MIN, RELATIONSHIP_MAX = -100, 100
PROPOSAL_TTL_HOURS = 24
PROMISE_DUE_HOURS = 24
MESSAGE_MAX = 500
AID_GOLD_CAP = 20000
AID_SOLDIER_CAP = 5000
LLM_TIMEOUT_SECONDS = 4
LLM_MAX_TOKENS = 160
LLM_REPLY_CAP = 600

_TOPIC_ALIASES = {
    "war": "war", "declare": "war", "attack": "counterattack",
    "counterattack": "counterattack", "counter": "counterattack",
    "counter-attack": "counterattack", "plan": "counterattack",
    "peace": "peace", "ceasefire": "peace", "truce": "peace",
    "aid": "aid", "help": "aid", "trade": "trade", "deal": "trade",
    "message": "message", "msg": "message", "say": "message",
    "chat": "message",
}

# In-character deterministic voice per ideology: (greeting, accept,
# decline, counter).  {leader} {member} {pact} are filled in.
_VOICE = {
    "fascism": ("Speak. {pact} does not waste words.",
                "Approved. Strength is the only argument I respect.",
                "Denied. Weakness dressed as strategy is still weakness.",
                "Not as asked. Here is what {pact} will do instead:"),
    "democracy": ("Good to see you. {pact} decides together — "
                  "make your case.",
                  "Agreed. A fair proposal, fairly made.",
                  "I'm sorry — I can't support that as it stands.",
                  "Close. I could support this version instead:"),
    "communism": ("Comrade. The collective hears you.",
                  "Approved for the good of {pact}.",
                  "Denied. The collective gains nothing from this.",
                  "The plan is amended by the collective:"),
    "theocracy": ("Peace upon you. Speak, and be judged fairly.",
                  "Granted. May it serve {pact} righteously.",
                  "Denied. This path is not righteous for {pact}.",
                  "A more righteous path exists:"),
    "anarchy": ("Ha! No throne here, friend — but I'm listening.",
                "Sure, why not. Chaos favours the bold.",
                "Nah. Even I have limits, apparently.",
                "Try this instead, it's more fun:"),
    "destruction": ("You interrupt the burning. Make it quick.",
                    "YES. More ruin for our enemies.",
                    "Denied. Not destructive enough to bother.",
                    "More fire, less talk. This instead:"),
    "pacifist": ("Welcome, friend. Let us talk before anyone bleeds.",
                 "Agreed — this keeps our people safe.",
                 "Denied, gently. I won't spend lives on this.",
                 "A gentler version I can accept:"),
    "socialism": ("Welcome. {pact} looks after its own — speak.",
                  "Approved. We share burdens in {pact}.",
                  "Denied. That helps one nation, not {pact}.",
                  "Fairer for everyone, this way:"),
    "terrorism": ("You found me. Few do. Speak quietly.",
                  "Approved. Fear is a weapon too.",
                  "Denied. Too exposed. Too loud.",
                  "Quieter. Sharper. Like this:"),
    "capitalism": ("Time is money, friend. Pitch me.",
                   "Deal. The numbers work for {pact}.",
                   "Denied. Bad return on investment.",
                   "Counter-offer — better margins for both:"),
    "federalism": ("Welcome. {pact} is stronger united — speak.",
                   "Approved. Unity in action.",
                   "Denied. This fractures {pact} more than it helps.",
                   "A version every member can stand behind:"),
    "monarchy": ("You may approach. Speak your petition.",
                 "Granted by my decree. {pact} will act.",
                 "Denied. The crown is not persuaded.",
                 "The crown offers these terms instead:"),
}
_DEFAULT_VOICE = ("Speak. {pact} is listening.",
                  "Approved. {pact} will act on it.",
                  "Denied — not as proposed.",
                  "Not as asked. This version instead:")


def _now(now=None):
    now = now or datetime.now(timezone.utc)
    return now if now.tzinfo else now.replace(tzinfo=timezone.utc)


def _iso(dt=None):
    return _now(dt).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _clamp(value, lo, hi):
    return max(lo, min(hi, value))


def _gold(civ):
    return _int(((civ or {}).get("resources") or {}).get("gold"))


def _soldiers(civ):
    return _int(((civ or {}).get("military") or {}).get("soldiers"))


def _label(civ, fallback="?"):
    if not civ:
        return fallback
    if civ.get("is_bot"):
        from bot import bot_countries as _bc
        return _bc.bot_label(civ)
    return civ.get("name") or fallback


# ---------------------------------------------------------------- parsing
def parse_discussion_args(arg):
    """`.pact discuss <...>` free text -> proposal spec dict.

    Forms: ``war <pact>`` · ``peace`` · ``aid [give] [gold]
    [soldiers]`` · ``counterattack [enemy] [level]`` · ``trade
    [gold]`` · ``message <text>`` · any other text = message.
    ``accept|decline|cancel [id]`` are leader/member answers."""
    text = " ".join(str(arg or "").split())
    spec = {"topic": None, "target": "", "gold": 0, "soldiers": 0,
            "give": False, "intensity": None, "message": "",
            "answer": None, "discussion_id": ""}
    if not text:
        return spec
    words = text.split()
    head = words[0].lower()
    if head in ("accept", "decline", "cancel", "confirm"):
        spec["answer"] = head
        spec["discussion_id"] = words[1] if len(words) > 1 else ""
        return spec
    topic = _TOPIC_ALIASES.get(head)
    rest = words[1:]
    if topic is None:
        spec.update(topic="message", message=text[:MESSAGE_MAX])
        return spec
    spec["topic"] = topic
    if topic == "message":
        spec["message"] = " ".join(rest)[:MESSAGE_MAX]
    elif topic == "aid":
        if rest and rest[0].lower() in ("give", "send", "offer"):
            spec["give"] = True
            rest = rest[1:]
        from bot import pacts as _pacts
        target, gold, soldiers = _pacts.parse_aid_args(" ".join(rest))
        spec.update(target=target, gold=gold, soldiers=soldiers)
    elif topic == "counterattack":
        nums = []
        while rest and rest[-1].isdigit() and len(nums) < 1:
            nums.append(int(rest.pop()))
        spec["target"] = " ".join(rest)
        if nums:
            spec["intensity"] = _clamp(nums[0], 1, 10)
    elif topic == "trade":
        nums = [int(w) for w in rest if w.replace(",", "").isdigit()]
        spec["gold"] = nums[0] if nums else 0
        spec["target"] = " ".join(
            w for w in rest if not w.replace(",", "").isdigit())
    else:  # war / peace
        spec["target"] = " ".join(rest)
    return spec


# ------------------------------------------------------------- personality
def personality_for(leader_civ, pact_id=""):
    """Deterministic traits 0..1 from ideology + tier + seeded id.

    Same leader in the same pact always has the same personality;
    ideology behaviour (aggression/ally) anchors it, the seed only
    jitters within a band so two same-ideology leaders differ."""
    leader_civ = leader_civ or {}
    from bot import bot_countries as _bc
    behaviour = _bc.ideology_behaviour(leader_civ)
    tier = _bc.tier_of(leader_civ) if leader_civ.get("is_bot") \
        else "medium"
    tier_caution = {"easy": 0.35, "medium": 0.55, "hard": 0.75}[tier]
    # Seeded by leader identity only: pact ids are random, and a
    # leader's personality must not change when a pact is recreated.
    seed_src = f"{leader_civ.get('user_id') or ''}:" \
               f"{leader_civ.get('name') or ''}"
    digest = hashlib.sha256(seed_src.encode()).digest()

    def jitter(index, base, spread=0.24):
        return round(_clamp(
            base + (digest[index] / 255.0 - 0.5) * spread, 0.02, 0.98), 3)

    return {
        "aggression": jitter(0, _clamp(behaviour["aggression"] / 2.4,
                                       0.03, 0.97)),
        "generosity": jitter(1, _clamp(behaviour["ally"] / 1.8,
                                       0.05, 0.95)),
        "caution": jitter(2, tier_caution),
        "pride": jitter(3, 0.45 + 0.25 * _clamp(
            behaviour["aggression"] / 2.4, 0, 1)),
        "pragmatism": jitter(4, _clamp(behaviour["income"] / 1.5,
                                       0.05, 0.95)),
        "ideology": str(leader_civ.get("ideology") or "").lower(),
        "tier": tier,
    }


def _voice(leader_civ):
    return _VOICE.get(str((leader_civ or {}).get("ideology") or "")
                      .lower(), _DEFAULT_VOICE)


# ------------------------------------------------------------------ memory
def normalise_memory(raw, pact_id="", member_id="", leader_civ=None):
    """Bound every repeatable value; self-heal old/oversized rows."""
    raw = dict(raw or {})
    grievances = []
    for item in (raw.get("grievances") or [])[-GRIEVANCE_CAP:]:
        if isinstance(item, dict):
            grievances.append({
                "text": str(item.get("text") or "")[:200],
                "points": _clamp(_int(item.get("points")), 0, 50),
                "at": item.get("at") or _iso(),
                "source": str(item.get("source") or "")[:40]})
    promises = []
    for item in (raw.get("promises") or [])[-PROMISE_CAP:]:
        if isinstance(item, dict):
            status = item.get("status")
            promises.append({
                "id": str(item.get("id") or "")[:40],
                "kind": str(item.get("kind") or "")[:40],
                "detail": str(item.get("detail") or "")[:240],
                "status": status if status in (
                    "made", "kept", "broken", "blocked") else "made",
                "at": item.get("at") or _iso(),
                "due_at": item.get("due_at") or _iso(
                    _now() + timedelta(hours=PROMISE_DUE_HOURS))})
    counters = raw.get("counters") or {}
    personality = raw.get("personality")
    if not isinstance(personality, dict) or not personality:
        personality = personality_for(leader_civ, pact_id)
    else:
        fresh = personality_for(leader_civ, pact_id)
        personality = {
            k: (round(_clamp(float(personality.get(k, fresh[k])),
                             0.0, 1.0), 3)
                if k in ("aggression", "generosity", "caution",
                         "pride", "pragmatism")
                else personality.get(k, fresh[k]))
            for k in fresh}
    return {
        "pact_id": str(raw.get("pact_id") or pact_id),
        "member_id": str(raw.get("member_id") or member_id),
        "leader_id": str(raw.get("leader_id") or
                         (leader_civ or {}).get("user_id") or ""),
        "relationship": _clamp(_int(raw.get("relationship")),
                               RELATIONSHIP_MIN, RELATIONSHIP_MAX),
        "grievances": grievances,
        "promises": promises,
        "personality": personality,
        "counters": {k: _clamp(_int(counters.get(k)), 0, 100000)
                     for k in ("discussions", "accepted", "declined",
                               "countered", "executed", "messages")},
        "recent_log": [str(x)[:300] for x in
                       (raw.get("recent_log") or [])[-RECENT_LOG_CAP:]],
        "updated_at": raw.get("updated_at") or _iso(),
    }


def _memory_id(pact_id, member_id):
    return f"{pact_id}__{member_id}"


def load_memory(db, pact, member_id, leader_civ=None):
    pact_id = str((pact or {}).get("id") or "")
    member_id = str(member_id)
    raw = None
    try:
        snap = db.client.collection(MEMORY_COLLECTION).document(
            _memory_id(pact_id, member_id)).get()
        raw = snap.to_dict() if snap.exists else None
    except Exception:
        logger.exception("pact leader memory load failed")
    if leader_civ is None and pact:
        leader_civ = db.get_civilization(
            str(pact.get("leader_id"))) or {}
        leader_civ = dict(leader_civ, user_id=str(pact.get("leader_id")))
    return normalise_memory(raw, pact_id, member_id, leader_civ)


def save_memory(db, memory):
    memory = normalise_memory(
        memory, memory.get("pact_id"), memory.get("member_id"))
    memory["updated_at"] = _iso()
    try:
        db.client.collection(MEMORY_COLLECTION).document(
            _memory_id(memory["pact_id"], memory["member_id"])).set(
                memory)
    except Exception:
        logger.exception("pact leader memory save failed")
    return memory


def _bump_relationship(memory, points):
    memory["relationship"] = _clamp(
        _int(memory.get("relationship")) + _int(points),
        RELATIONSHIP_MIN, RELATIONSHIP_MAX)


def _add_grievance(memory, text, points, source, now=None):
    memory["grievances"] = (list(memory.get("grievances") or []) + [{
        "text": str(text)[:200], "points": _clamp(_int(points), 0, 50),
        "at": _iso(now), "source": str(source)[:40]}])[-GRIEVANCE_CAP:]


def _log_memory(memory, text):
    memory["recent_log"] = (list(memory.get("recent_log") or []) +
                            [str(text)[:300]])[-RECENT_LOG_CAP:]


def _promise_counts(memory):
    kept = sum(1 for p in memory.get("promises") or []
               if p.get("status") == "kept")
    broken = sum(1 for p in memory.get("promises") or []
                 if p.get("status") == "broken")
    return kept, broken


def accept_threshold(memory):
    """Score a proposal must reach.  Memory moves it: a trusted
    member who keeps promises faces a lower bar; grievances and
    broken promises raise it.  Pride raises, pragmatism lowers."""
    kept, broken = _promise_counts(memory)
    grievance_points = sum(_int(g.get("points"))
                           for g in memory.get("grievances") or [])
    personality = memory.get("personality") or {}
    threshold = (55.0
                 - _int(memory.get("relationship")) * 0.15
                 + min(20.0, grievance_points * 0.6)
                 + broken * 6.0 - kept * 2.0
                 + float(personality.get("pride") or 0.5) * 10.0
                 - float(personality.get("pragmatism") or 0.5) * 5.0)
    return round(_clamp(threshold, 5.0, 95.0), 1)


def check_promises(db, pact, member_id, now=None):
    """Overdue unexecuted promises become broken (+grievance).
    Returns the updated memory."""
    now = _now(now)
    memory = load_memory(db, pact, member_id)
    changed = False
    for promise in memory["promises"]:
        if promise.get("status") not in ("made", "blocked"):
            continue
        due = _parse(promise.get("due_at"))
        if due is not None and due <= now:
            promise["status"] = "broken"
            _bump_relationship(memory, -8)
            _add_grievance(
                memory,
                f"Promise broken: {promise.get('detail')}", 8,
                "promise", now)
            _log_memory(memory, f"💔 Promise broken: "
                                f"{promise.get('detail')}")
            changed = True
    if changed:
        memory = save_memory(db, memory)
    return memory


# -------------------------------------------------------------- discussions
def _save_discussion(db, discussion):
    discussion["log"] = list(discussion.get("log") or [])[-LOG_CAP:]
    data = {k: v for k, v in discussion.items() if k != "id"}
    db.client.collection(COLLECTION).document(
        str(discussion["id"])).set(data)
    return discussion


def get_discussion(db, discussion_id):
    try:
        snap = db.client.collection(COLLECTION).document(
            str(discussion_id)).get()
    except Exception:
        logger.exception("pact discussion load failed")
        return None
    if not snap.exists:
        return None
    data = snap.to_dict() or {}
    data["id"] = snap.id
    return data


def _discussions_for(db, field, user_id):
    out = []
    try:
        for doc in db.client.collection(COLLECTION).where(
                field, "==", str(user_id)).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("pact discussion scan failed")
    out.sort(key=lambda d: d.get("created_at") or "")
    return out


def pending_for_leader(db, leader_id):
    now = _now()
    return [d for d in _discussions_for(db, "leader_id", leader_id)
            if d.get("status") == "pending_leader"
            and (_parse(d.get("expires_at")) or now) > now]


def pending_for_member(db, member_id):
    now = _now()
    return [d for d in _discussions_for(db, "member_id", member_id)
            if d.get("status") in ("accepted_pending_confirm",
                                   "counter_proposed")
            and (_parse(d.get("expires_at")) or now) > now]


def _append_log(discussion, who, text, now=None):
    discussion["log"] = (list(discussion.get("log") or []) + [{
        "at": _iso(now), "who": str(who)[:40],
        "text": str(text)[:500]}])[-LOG_CAP:]


def _resolve_nation(db, name):
    """(user_id, civ) by bot name, human nation name, or raw id."""
    name = str(name or "").strip()
    if not name:
        return None, None
    from bot import bot_countries as _bc
    target_id, civ = _bc.resolve_target(db, name)
    if target_id:
        return str(target_id), civ or db.get_civilization(str(target_id))
    wanted = name.lower()
    exact, partial = None, []
    try:
        civs = db.get_all_civilizations()
    except Exception:
        civs = []
    for civ in civs or []:
        civ_name = str(civ.get("name") or "")
        if civ_name.lower() == wanted:
            exact = civ
            break
        if wanted in civ_name.lower():
            partial.append(civ)
    civ = exact or (partial[0] if len(partial) == 1 else None)
    if civ:
        return str(civ.get("user_id")), civ
    return None, None


# ------------------------------------------------- free-text understanding
# A free-text message is not small talk by default: "the soviets own
# nearly everything we have to plan a counter attack ... safe haven
# in north america then rebuild with the atlantic protecting us" is
# a counterattack proposal against the Soviet Union with a regional
# strategy, and the leader must answer THAT — never just repeat the
# greeting.  parse_free_text extracts intent / target / regions /
# strategic tone deterministically; create_proposal routes a clear
# intent into the real topic machinery (counterattack planner etc).
_INTENT_PATTERNS = (
    ("counterattack", (
        r"counter[\s-]?attack", r"counter[\s-]?offensive",
        r"plan\w*\b[^.]{0,40}\b(attack|offensive|invasion|strike)",
        r"\b(attack|invade|strike|offensive|reclaim|retake|"
        r"liberate|push back|fight back)\b",
        r"safe haven", r"\brebuild\b[^.]{0,60}\b(attack|war|fight)",
    )),
    ("war", (r"declare war", r"\bwar (on|against|with)\b",
             r"go to war")),
    ("peace", (r"\bpeace\b", r"cease[\s-]?fire", r"\btruce\b",
               r"end the war", r"stop (the )?war")),
    ("aid", (r"\baid\b", r"send (us )?(gold|soldiers|troops|help)",
             r"need (gold|soldiers|troops|help|reinforcements)",
             r"reinforcements")),
    ("trade", (r"\btrade\b", r"\bswap\b", r"resource deal")),
)
_REGION_NAMES = (
    "North America", "South America", "Central America", "Europe",
    "Asia", "Africa", "Oceania", "Middle East", "Atlantic",
    "Pacific", "Mediterranean", "Arctic", "Indian Ocean",
    "Western North America", "Central North America",
    "Eastern North America", "Western Europe", "Eastern Europe",
    "Northern Europe", "Southern Europe", "East Asia",
    "Southeast Asia", "South Asia", "Central Asia", "West Africa",
    "East Africa", "North Africa", "Southern Africa",
)
# Demonym / shorthand -> name fragment to match against live civs.
_TARGET_ALIASES = {
    "soviets": "soviet", "soviet": "soviet", "ussr": "soviet",
    "russians": "russia", "russian": "russia",
    "british": "britain", "english": "britain",
    "french": "france", "germans": "germany", "german": "germany",
    "ottomans": "ottoman", "turks": "ottoman",
    "americans": "united states", "yankees": "united states",
    "spanish": "spain", "italians": "italy", "italian": "italy",
    "chinese": "china", "japanese": "japan", "indians": "india",
    "mongols": "mongol", "vikings": "norse", "romans": "roman",
    "persians": "persia", "egyptians": "egypt",
    "austrians": "austria", "prussians": "prussia",
    "byzantines": "byzantine", "napoleon": "napoleonic",
}
_STRATEGIC_WORDS = (
    "plan", "strategy", "counter", "attack", "safe haven",
    "rebuild", "protecting", "defend", "front", "flank",
    "everything", "together", "using", "create", "hold",
    "retreat", "regroup", "alliance", "coordinate", "timing",
    "before", "then", "because", "nearly everything",
)
_WARM_WORDS = ("thank", "please", "ally", "friend", "support",
               "help", "together", "loyal", "respect", "we have to",
               "we need", "our")
_COLD_WORDS = ("hate", "stupid", "weak", "coward", "betray",
               "idiot", "useless", "traitor")


def _tone_of(text):
    """(tone, strategic) — a detailed strategic proposal is a
    positive, serious message even with no warm filler words."""
    low = str(text or "").lower()
    warm = sum(low.count(w) for w in _WARM_WORDS)
    cold = sum(low.count(w) for w in _COLD_WORDS)
    strategic = sum(1 for w in _STRATEGIC_WORDS if w in low)
    if len(low.split()) >= 12:
        strategic += 1
    tone = warm - cold + (2 if strategic >= 3 else
                          1 if strategic >= 1 else 0)
    return tone, strategic


def parse_free_text(db, pact, message):
    """Understand a free-text discussion message.

    Returns {intent, target_id, target_name, target_pact_id,
    target_pact_name, regions[], tone, strategic, ambiguous[],
    gold, soldiers}.  intent is a TOPICS entry or "message" when
    no actionable intent is present.  ambiguous lists candidate
    names when an actionable intent has no unique target."""
    from bot import pacts as _pacts
    text = " ".join(str(message or "").split())
    low = text.lower()
    tone, strategic = _tone_of(text)
    out = {"intent": "message", "target_id": None,
           "target_name": "", "target_pact_id": None,
           "target_pact_name": "", "regions": [], "tone": tone,
           "strategic": strategic, "ambiguous": [],
           "gold": 0, "soldiers": 0}
    for region in _REGION_NAMES:
        if region.lower() in low and region not in out["regions"]:
            # "North America" already covers its subregions in the
            # reply; keep the most specific mention only.
            if any(region in kept for kept in out["regions"]):
                continue
            out["regions"] = [r for r in out["regions"]
                              if r not in region]
            out["regions"].append(region)
    intent = "message"
    for name, patterns in _INTENT_PATTERNS:
        if any(re.search(p, low) for p in patterns):
            intent = name
            break
    out["intent"] = intent
    if intent == "message":
        return out
    nums = [int(n.replace(",", "")) for n in
            re.findall(r"\b\d[\d,]*\b", text)]
    if intent == "aid":
        out["gold"] = nums[0] if nums else 500
        out["soldiers"] = nums[1] if len(nums) > 1 else 0
    if intent == "trade":
        out["gold"] = nums[0] if nums else 0
    if intent in ("peace", "aid", "trade"):
        return out
    # war / counterattack need a target: rival pact named in the
    # text first, then a nation (by name, stem, or demonym alias).
    own_members = {str(m) for m in (pact or {}).get("members") or []}
    for rival in _pacts.all_pacts(db):
        name = str(rival.get("name") or "")
        if name and name.lower() in low and \
                str(rival.get("id")) != str((pact or {}).get("id")):
            out.update(target_pact_id=str(rival.get("id")),
                       target_pact_name=name,
                       target_id=str(rival.get("leader_id")),
                       target_name=name)
            return out
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        civs = []
    hits = []
    for civ in civs:
        uid = str(civ.get("user_id"))
        if uid in own_members:
            continue
        name = str(civ.get("name") or "")
        if not name:
            continue
        name_low = name.lower()
        stem = re.sub(r"^(kingdom|empire|republic|union|"
                      r"federation|state) of ", "", name_low)
        stem = re.sub(r" (union|empire|kingdom|republic)$", "",
                      stem)
        matched = (name_low in low or
                   (len(stem) >= 4 and stem in low) or
                   any(alias in low and fragment in name_low
                       for alias, fragment in
                       _TARGET_ALIASES.items()))
        # A region mention is not a target ("safe haven in north
        # america" must not declare war on America).
        if matched and name_low in (
                "united states", "america") and \
                "north america" in low and \
                "americans" not in low:
            matched = False
        if matched:
            hits.append((uid, civ))
    # Prefer the longest name match (Soviet Union over a civ whose
    # stem merely appears inside another word).
    hits.sort(key=lambda item: -len(str(item[1].get("name") or "")))
    if len(hits) > 1 and len(str(hits[0][1].get("name") or "")) == \
            len(str(hits[1][1].get("name") or "")):
        out["ambiguous"] = [str(c.get("name")) for _u, c in hits[:5]]
        return out
    if hits:
        uid, civ = hits[0]
        out.update(target_id=uid,
                   target_name=str(civ.get("name") or uid))
        rival = _pacts.pact_for(db, uid)
        if rival and str(rival.get("id")) != \
                str((pact or {}).get("id")):
            out.update(target_pact_id=str(rival.get("id")),
                       target_pact_name=rival.get("name"))
        return out
    out["ambiguous"] = [p.get("name") for p in
                        active_enemy_pacts(db, pact or {})[:5]
                        if p.get("name")]
    return out


def active_enemy_pacts(db, pact):
    """Enemy pacts from live alliance wars first (counterattack
    picker order), then other pacts by size."""
    from bot import alliance_wars as _aw
    from bot import pacts as _pacts
    out, seen = [], set()
    aw = _aw.alliance_war_for_pact(db, pact.get("id"))
    if aw:
        enemy_id = (aw.get("defender_pact_id")
                    if str(aw.get("attacker_pact_id")) ==
                    str(pact.get("id"))
                    else aw.get("attacker_pact_id"))
        for rival in _pacts.all_pacts(db):
            if str(rival.get("id")) == str(enemy_id):
                out.append(dict(rival, at_war=True))
                seen.add(str(rival.get("id")))
    rivals = [p for p in _pacts.all_pacts(db)
              if str(p.get("id")) != str(pact.get("id"))
              and str(p.get("id")) not in seen]
    rivals.sort(key=lambda p: -len(p.get("members") or []))
    out.extend(dict(p, at_war=False) for p in rivals)
    return out


def open_discussion(db, member_id, now=None):
    """Context for the menu / app panel.  ``error`` set when the
    member cannot discuss (no pact / they lead it)."""
    from bot import pacts as _pacts
    member_id = str(member_id)
    pact = _pacts.pact_for(db, member_id)
    if not pact:
        return {"error": "not_in_pact",
                "text": "❌ You're not in a pact. `.pact create "
                        "<name>` founds one, `.pact list` shows "
                        "factions to join."}
    leader_id = str(pact.get("leader_id"))
    leader = db.get_civilization(leader_id) or {}
    leader = dict(leader, user_id=leader_id)
    member = db.get_civilization(member_id) or {}
    member = dict(member, user_id=member_id)
    if leader_id == member_id:
        return {"error": "is_leader", "pact": pact, "leader": leader,
                "member": member,
                "pending_for_leader": pending_for_leader(db, member_id),
                "text": f"👑 You lead **{pact.get('name')}** — "
                        "members discuss with you via "
                        "`.pact discuss`. Answer proposals with "
                        "the buttons or `.pact discuss accept|"
                        "decline [id]`."}
    memory = check_promises(db, pact, member_id, now=now)
    greeting = _voice(leader)[0].format(
        leader=_label(leader), member=member.get("name") or "?",
        pact=pact.get("name"))
    return {
        "error": None, "pact": pact, "leader": leader,
        "member": member, "memory": memory, "greeting": greeting,
        "threshold": accept_threshold(memory),
        "rivals": active_enemy_pacts(db, pact),
        "pending_for_member": pending_for_member(db, member_id),
        "pending_for_leader": pending_for_leader(db, leader_id),
    }


# --------------------------------------------------------- counterattack
def _tactics_kwargs(db, attacker_id, attacker, defender_id, defender):
    """plan_offense inputs from the real collections (same sources
    as MilitaryCommands._tactics_data, sync form)."""
    from bot import bot_countries as _bc
    from bot import coalition as _coal

    def _side(uid, civ, prefix):
        navy = db.get_navy(uid) or {}
        air = db.get_airforce(uid) or {}
        tech = db.get_military_tech(uid) or {}
        if civ.get("is_bot"):
            if not any(navy.values()):
                navy = _bc.bot_navy(civ)
            if not any(air.values()):
                air = _bc.bot_airforce(civ)
            bot_tech = _bc.bot_military_tech(civ)
            if max(bot_tech.values(), default=1) > max(
                    tech.values(), default=1):
                tech = bot_tech
        return {f"{prefix}_navy": navy, f"{prefix}_air": air,
                f"{prefix}_tech": tech,
                f"{prefix}_training": db.get_training(uid) or {}}

    kwargs = {}
    kwargs.update(_side(str(attacker_id), attacker, "atk"))
    kwargs.update(_side(str(defender_id), defender, "def"))
    kwargs.update({
        "attacker_provinces": attacker.get("owned_territories") or [],
        "defender_provinces": defender.get("owned_territories") or [],
        "at_war": _coal.war_between(
            db, str(attacker_id), str(defender_id)) is not None,
    })
    return kwargs


def build_counterattack_plan(db, pact, member_id, enemy_pact=None,
                             enemy_id=None, intensity=None,
                             aid_gold=None, timing=None):
    """Leader's counterattack plan from real plan_offense sims.

    Members are assigned to enemy fronts strongest-vs-strongest;
    each assignment carries that member's simulated win chance and
    expected losses.  Aid flows from the leader/richest members to
    front members who cannot afford their attack level."""
    from bot import pacts as _pacts
    from bot.tactics import attack_cost, plan_offense
    member_id = str(member_id)
    if enemy_pact:
        enemy_members = [str(m) for m in enemy_pact.get("members") or []]
        enemy_name = enemy_pact.get("name")
        enemy_leader_id = str(enemy_pact.get("leader_id"))
    else:
        enemy_members = [str(enemy_id)]
        enemy_civ = db.get_civilization(str(enemy_id)) or {}
        enemy_name = enemy_civ.get("name") or str(enemy_id)
        enemy_leader_id = str(enemy_id)
    own = []
    for uid in pact.get("members") or []:
        civ = db.get_civilization(str(uid)) or {}
        own.append((str(uid), dict(civ, user_id=str(uid))))
    foes = []
    for uid in enemy_members:
        civ = db.get_civilization(uid) or {}
        if civ:
            foes.append((uid, dict(civ, user_id=uid)))
    if not foes:
        return None
    own.sort(key=lambda item: -_pacts.strength_score(item[1]))
    foes.sort(key=lambda item: -_pacts.strength_score(item[1]))
    level = _clamp(_int(intensity, 5) or 5, 1, 10)
    assignments = []
    for index, (uid, civ) in enumerate(own):
        foe_id, foe = foes[min(index, len(foes) - 1)]
        sim = plan_offense(
            civ, foe, level=level,
            **_tactics_kwargs(db, uid, civ, foe_id, foe))
        chosen = sim.get("chosen_formation") or {}
        prob = chosen.get("probability")
        if prob is None:
            prob = sim.get("win_probability") or 0.0
        geo = sim.get("geography") or {}
        pairs = geo.get("border_pairs") or []
        front = None
        if pairs:
            from bot.regions import PROVINCE_TO_SUBREGION, expand_owned
            own_prov = next((p for p in expand_owned(
                civ.get("owned_territories") or [])
                if PROVINCE_TO_SUBREGION.get(p) == pairs[0][0]), pairs[0][0])
            foe_prov = next((p for p in expand_owned(
                foe.get("owned_territories") or [])
                if PROVINCE_TO_SUBREGION.get(p) == pairs[0][1]), pairs[0][1])
            front = f"{own_prov} → {foe_prov}"
        front = (front if front else
                 "⚓ port expedition" if civ.get("has_port") else
                 "reserve / aid (no border)")
        role = ("attack" if uid == member_id else
                "attack (order)" if pairs or civ.get("has_port")
                else "reserve/aid")
        assignments.append({
            "member_id": uid, "member_name": civ.get("name") or uid,
            "is_leader": uid == str(pact.get("leader_id")),
            "is_requester": uid == member_id,
            "enemy_id": foe_id, "enemy_name": foe.get("name") or foe_id,
            "front": front, "role": role, "level": level,
            "win_probability": round(float(prob), 3),
            "own_losses": chosen.get("own_losses") or "—",
            "enemy_losses": chosen.get("enemy_losses") or "—",
            "formation": sim.get("formation"),
            "soldiers": _soldiers(civ), "gold": _gold(civ),
            "at_war": bool(sim.get("at_war")),
            "shares_border": bool(sim.get("shares_border")),
        })
    requester = next((a for a in assignments if a["is_requester"]),
                     assignments[0] if assignments else None)
    front_probs = [a["win_probability"] for a in assignments
                   if a["role"].startswith("attack")]
    win_probability = (round(sum(front_probs) / len(front_probs), 3)
                       if front_probs else 0.0)
    # Aid: cover the requester's attack gold cost shortfall (plus a
    # war chest), from the leader, capped at 25% of leader gold.
    _s_cost, gold_cost = attack_cost(level)
    leader_civ = db.get_civilization(str(pact.get("leader_id"))) or {}
    shortfall = max(0, gold_cost - _gold(
        db.get_civilization(member_id) or {}))
    default_aid = min(max(shortfall, 250),
                      max(0, _gold(leader_civ) // 4))
    aid = _clamp(_int(aid_gold, default_aid) if aid_gold is not None
                 else default_aid, 0, AID_GOLD_CAP)
    recruit_needed = 0
    member_civ = db.get_civilization(member_id) or {}
    if _soldiers(member_civ) < max(100, _s_cost * 4):
        recruit_needed = max(100, _s_cost * 4) - _soldiers(member_civ)
    if timing not in ("now", "after_recruit"):
        timing = "after_recruit" if recruit_needed > 200 else "now"
    return {
        "enemy_pact_id": str(enemy_pact.get("id")) if enemy_pact else None,
        "enemy_pact_name": enemy_pact.get("name") if enemy_pact else None,
        "enemy_id": enemy_leader_id, "enemy_name": enemy_name,
        "intensity": level, "timing": timing,
        "recruit_needed": recruit_needed,
        "aid_gold": aid, "aid_from": str(pact.get("leader_id")),
        "aid_to": member_id,
        "assignments": assignments,
        "win_probability": win_probability,
        "requester_win_probability":
            requester["win_probability"] if requester else 0.0,
        "requester_enemy_id": requester["enemy_id"] if requester else None,
        "requester_enemy_name":
            requester["enemy_name"] if requester else None,
        "at_war": any(a["at_war"] for a in assignments),
        "gold_cost": gold_cost, "soldier_cost": _s_cost,
    }


# -------------------------------------------------------------- evaluation
def _base_score(memory, factors):
    kept, broken = _promise_counts(memory)
    grievance_points = sum(_int(g.get("points"))
                           for g in memory.get("grievances") or [])
    score = 45.0
    rel = _int(memory.get("relationship"))
    if rel:
        factors.append((f"relationship {rel:+d}", round(rel * 0.3, 1)))
        score += rel * 0.3
    if grievance_points:
        delta = -min(25.0, grievance_points * 0.8)
        factors.append((f"grievances ({grievance_points} pts)", delta))
        score += delta
    if kept:
        delta = min(12.0, kept * 4.0)
        factors.append((f"{kept} promise(s) kept", delta))
        score += delta
    if broken:
        delta = -min(30.0, broken * 10.0)
        factors.append((f"{broken} promise(s) broken", delta))
        score += delta
    return score


def _evaluate(db, pact, member, leader, memory, topic, proposal,
              plan, rng):
    """(score, factors, hard_block_reason|None, counter_terms|None)"""
    from bot import alliance_wars as _aw
    from bot import pacts as _pacts
    personality = memory.get("personality") or {}
    factors = []
    score = _base_score(memory, factors)
    hard_block = None
    counter = None

    def add(label, delta):
        nonlocal score
        factors.append((label, round(float(delta), 1)))
        score += float(delta)

    if topic == "war":
        enemy = proposal.get("_enemy_pact")
        if enemy is None:
            hard_block = "no_target"
        elif leader.get("is_bot"):
            verdict = _aw.bot_leader_war_verdict(
                db, pact, enemy, str(member.get("user_id")))
            proposal["verdict"] = {k: verdict.get(k) for k in (
                "approved", "reason", "own_power", "enemy_power",
                "ratio", "appetite", "hostile_ideology", "grievance",
                "seconds")}
            if not proposal.get("_counter"):
                _aw.stamp_war_request(
                    db, pact, str(member.get("user_id")))
            approved = verdict["approved"] or (
                proposal.get("_counter")
                and verdict["reason"] == "request_cooldown"
                and verdict["ratio"] <= verdict["appetite"])
            proposal["verdict"]["approved"] = approved
            add(f"strength {verdict['own_power']:,} vs "
                f"{verdict['enemy_power']:,} "
                f"({verdict['ratio']}×, appetite "
                f"{verdict['appetite']}×)",
                35 if approved else -25)
            if verdict["hostile_ideology"]:
                add("hostile ideology", 8)
            if verdict["grievance"]:
                add("grievance vs their leader", 8)
            add("leader aggression",
                (personality.get("aggression", 0.5) - 0.5) * 20)
            if verdict["reason"] == "suicidal":
                hard_block = "suicidal"
            elif verdict["reason"] == "war_cooldown":
                hard_block = verdict["reason"]
            elif verdict["reason"] == "request_cooldown" and \
                    not proposal.get("_counter"):
                # Counter-proposing re-judges the same request; the
                # 10-minute anti-spam stamp from the first ask must
                # not auto-decline it (declare cooldown still holds
                # at execution).
                hard_block = verdict["reason"]
        else:
            add("leader aggression",
                (personality.get("aggression", 0.5) - 0.5) * 20)
    elif topic == "peace":
        aw = _aw.alliance_war_for_pact(db, pact.get("id"))
        proposal["alliance_war"] = bool(aw)
        if not aw:
            hard_block = "no_alliance_war"
            add("no alliance war to end", -40)
        else:
            atk, dfn, _war = _aw.shared_score(db, aw)
            side = _aw.side_of(aw, pact.get("id"))
            lead = (atk - dfn) if side == "attacker" else (dfn - atk)
            proposal["shared_lead"] = lead
            add(f"shared score lead {lead:+d}",
                25 if lead <= 0 else -min(20, lead / 5))
            add("leader caution",
                (personality.get("caution", 0.5) - 0.5) * 16)
            add("leader pride",
                -(personality.get("pride", 0.5) - 0.5) * 12)
    elif topic == "aid":
        gold = _int(proposal.get("gold"))
        soldiers = _int(proposal.get("soldiers"))
        if proposal.get("give"):
            add("you offer aid to the leader", 30)
        else:
            leader_gold = max(1, _gold(leader))
            add("leader generosity",
                (personality.get("generosity", 0.5) - 0.5) * 40)
            add(f"asks {gold:,} gold ({gold / leader_gold:.0%} of "
                "leader treasury)",
                -min(40.0, gold / leader_gold * 60))
            if soldiers:
                add(f"asks {soldiers:,} soldiers",
                    -min(20.0, soldiers / max(1, _soldiers(leader))
                         * 40))
            affordable = max(0, _gold(leader) // 4)
            if gold > affordable and affordable >= 100:
                counter = {"gold": affordable,
                           "soldiers": min(soldiers,
                                           max(0, _soldiers(leader) // 10))}
    elif topic == "trade":
        add("leader pragmatism",
            (personality.get("pragmatism", 0.5) - 0.5) * 30)
        terms = proposal.get("terms") or {}
        if terms:
            add(f"swap {terms.get('offer_amount')} "
                f"{terms.get('offer_resource')} ⇄ "
                f"{terms.get('request_amount')} "
                f"{terms.get('request_resource')}", 12)
        else:
            hard_block = "no_trade_terms"
    elif topic == "counterattack":
        if plan is None:
            hard_block = "no_target"
        else:
            prob = float(plan.get("win_probability") or 0)
            add(f"simulated win chance {prob:.0%} "
                "(real tactics sim, all fronts)", prob * 60 - 20)
            add("leader aggression",
                (personality.get("aggression", 0.5) - 0.5) * 16)
            if prob < 0.5:
                add("leader caution at poor odds",
                    -(personality.get("caution", 0.5)) * 16)
                counter = {"intensity": max(1, plan["intensity"] - 2),
                           "timing": "after_recruit",
                           "aid_gold": plan.get("aid_gold") or 0}
            if plan.get("at_war"):
                add("already at war — counterattack, not new war", 8)
    elif topic == "message":
        tone, strategic = _tone_of(proposal.get("message"))
        add("tone of your message", _clamp(tone * 6, -24, 24))
        if strategic:
            add("strategic detail in your plan",
                min(12.0, strategic * 2.0))
        proposal["tone"] = tone
        proposal["strategic"] = strategic
    if topic != "message" and proposal.get("parsed_from_message"):
        tone = _int(proposal.get("tone"))
        strategic = _int(proposal.get("strategic"))
        add("tone of your message", _clamp(tone * 4, -16, 16))
        if strategic:
            add("strategic detail in your plan",
                min(12.0, strategic * 2.0))
        if proposal.get("regions"):
            add("regional strategy ("
                + ", ".join(proposal["regions"][:3]) + ")", 6)
    return round(score, 1), factors, hard_block, counter


def _reply_text(leader, member, pact, topic, status, proposal, plan,
                factors, threshold):
    voice = _voice(leader)
    fmt = {"leader": _label(leader),
           "member": member.get("name") or "?",
           "pact": pact.get("name")}
    # "replied"/clarification must answer the message itself —
    # the greeting is the menu opener, never the reply.
    head = {"accepted_pending_confirm": voice[1],
            "counter_proposed": voice[3],
            "declined": voice[2],
            "pending_leader": "Proposal sent to your leader.",
            "clarification_needed":
                "I hear the plan — but I need the target named "
                "before I commit {pact}.",
            "replied": "I hear you, {member}."}.get(
                status, voice[1]).format(**fmt)
    detail = ""
    if topic == "war" and proposal.get("target_pact_name"):
        detail = f" War on **{proposal['target_pact_name']}**."
        verdict = proposal.get("verdict") or {}
        if verdict:
            detail += (f" Strength {verdict.get('own_power', 0):,} vs "
                       f"{verdict.get('enemy_power', 0):,} "
                       f"({verdict.get('ratio')}×, appetite "
                       f"{verdict.get('appetite')}×).")
    elif topic == "peace":
        detail = (" Coalition peace will be offered, priced from "
                  "the shared score." if status.startswith("accepted")
                  else " The war goes on.")
    elif topic == "aid":
        gold, soldiers = _int(proposal.get("gold")), \
            _int(proposal.get("soldiers"))
        detail = (f" {'You send' if proposal.get('give') else 'Aid of'}"
                  f" {gold:,} gold"
                  + (f" + {soldiers:,} soldiers" if soldiers else "")
                  + (" to the leader." if proposal.get("give")
                     else " from the leader's treasury."))
    elif topic == "trade" and proposal.get("terms"):
        t = proposal["terms"]
        detail = (f" Swap: {t['offer_amount']:,} {t['offer_resource']}"
                  f" ⇄ {t['request_amount']:,} "
                  f"{t['request_resource']}.")
    elif topic == "counterattack" and plan:
        detail = (f" Counterattack vs **{plan['enemy_name']}**: "
                  f"simulated win chance "
                  f"{plan['win_probability']:.0%} across "
                  f"{len(plan['assignments'])} front(s), level "
                  f"{plan['intensity']}, timing "
                  f"{plan['timing'].replace('_', ' ')}, aid "
                  f"{plan['aid_gold']:,} gold.")
        regions = proposal.get("regions") or []
        if regions:
            detail += (" Your regional strategy is in the plan: "
                       + " + ".join(regions[:3])
                       + " — fall back, hold the haven, rebuild "
                         "behind it, then strike back together.")
        fronts = "; ".join(
            f"{a['member_name']} {a['front']} "
            f"({a['win_probability']:.0%})"
            for a in (plan.get("assignments") or [])[:4])
        if fronts:
            detail += f" Fronts: {fronts}."
    elif topic == "message":
        tone = _int(proposal.get("tone"))
        if status == "clarification_needed":
            options = proposal.get("clarification_options") or []
            detail = (" Who exactly do we hit? "
                      + ("Options: " + ", ".join(
                          f"**{o}**" for o in options)
                          + ". Reply `.pact discuss counterattack "
                            "<name>` or tap Discuss again."
                          if options else
                          "Name the enemy pact or nation."))
        elif _int(proposal.get("strategic")) >= 2:
            detail = (" That's a real plan, not talk — noted and "
                      "remembered. Name the enemy with "
                      "`.pact discuss counterattack <name>` and "
                      "I'll judge it on the real odds.")
        else:
            detail = (" Your words are noted — and remembered."
                      if tone >= 0 else
                      " Careful. Insults are remembered too.")
    if status == "clarification_needed" and topic != "message":
        options = proposal.get("clarification_options") or []
        detail += (" Who exactly do we hit? "
                   + ("Options: " + ", ".join(
                       f"**{o}**" for o in options)
                       + ". Reply `.pact discuss "
                       f"{topic} <name>` or tap Discuss again."
                       if options else
                       "Name the enemy pact or nation."))
    return (head + detail)[:1200]


def _trade_terms(db, leader, member, gold_wanted):
    """Fair swap leader -> member (bot_diplomacy plan for bots;
    same shape built from stocks for a human leader)."""
    from bot import bot_diplomacy as _bd
    if leader.get("is_bot"):
        plan = _bd.trade_offer_plan(leader, member)
        if plan:
            return plan
    leader_res = leader.get("resources") or {}
    member_res = member.get("resources") or {}
    offer_resource = max(_bd.RESOURCES,
                         key=lambda r: _int(leader_res.get(r)))
    offer_amount = _clamp(_int(gold_wanted) or 300, 50, 5000)
    offer_amount = min(offer_amount,
                       int(_int(leader_res.get(offer_resource)) * 0.2)
                       // 10 * 10)
    candidates = [r for r in _bd.RESOURCES if r != offer_resource
                  and _int(member_res.get(r)) >= 100]
    if offer_amount < 50 or not candidates:
        return None
    request_resource = min(candidates,
                           key=lambda r: _int(leader_res.get(r)))
    request_amount = min(int(round(offer_amount * 0.9 / 10.0)) * 10,
                         int(_int(member_res.get(request_resource))
                             * 0.5) // 10 * 10)
    if request_amount < 50:
        return None
    return {"offer_resource": offer_resource,
            "offer_amount": offer_amount,
            "request_resource": request_resource,
            "request_amount": request_amount}


def create_proposal(db, member_id, topic, target="", gold=0,
                    soldiers=0, give=False, intensity=None,
                    message="", aid_gold=None, timing=None,
                    rng=None, now=None, _counter=False):
    """Open a discussion topic.  Bot leader judges instantly
    (accepted_pending_confirm / counter_proposed / declined);
    human leader gets pending_leader.  Returns discussion dict
    (``error`` key on a usage failure, nothing persisted)."""
    from bot import pacts as _pacts
    rng = rng or random
    now = _now(now)
    member_id = str(member_id)
    ctx = open_discussion(db, member_id, now=now)
    if ctx.get("error"):
        return {"error": ctx["error"], "text": ctx.get("text"),
                "pending_for_leader": ctx.get("pending_for_leader") or []}
    pact, leader, member = ctx["pact"], ctx["leader"], ctx["member"]
    memory = ctx["memory"]
    topic = _TOPIC_ALIASES.get(str(topic or "").lower(), topic)
    if topic not in TOPICS:
        return {"error": "bad_topic",
                "text": "❌ Topics: war · peace · aid · "
                        "counterattack · trade · message <text>."}
    proposal = {"topic": topic, "target": str(target or "")[:120],
                "_counter": bool(_counter)}
    plan = None
    clarification = False
    if topic == "message" and str(message or "").strip():
        # Free text with a clear intent IS that proposal: route it
        # into the real machinery instead of a greeting reply.
        parsed = parse_free_text(db, pact, message)
        proposal.update(
            message=str(message)[:MESSAGE_MAX],
            original_message=str(message)[:MESSAGE_MAX],
            parsed_from_message=True, intent=parsed["intent"],
            regions=parsed["regions"], tone=parsed["tone"],
            strategic=parsed["strategic"])
        if parsed["intent"] != "message":
            topic = parsed["intent"]
            proposal["topic"] = topic
            if parsed["target_pact_name"]:
                target = parsed["target_pact_name"]
            elif parsed["target_name"]:
                target = parsed["target_name"]
            proposal["target"] = str(target or "")[:120]
            if topic == "aid":
                gold = gold or parsed["gold"]
                soldiers = soldiers or parsed["soldiers"]
            elif topic == "trade":
                gold = gold or parsed["gold"]
            elif topic in ("war", "counterattack") and not target:
                clarification = True
                proposal["clarification_options"] = \
                    parsed["ambiguous"][:5]
            elif topic == "war" and not parsed["target_pact_name"]:
                # War is pact-vs-pact; a lone nation target needs
                # the member to name its pact (or counterattack it).
                clarification = True
                proposal["clarification_options"] = \
                    parsed["ambiguous"] or [parsed["target_name"]]
    if clarification:
        pass  # leader asks who to hit; no plan is built yet
    elif topic == "war":
        enemy, candidates = _pacts.find_pact(db, target)
        if not enemy:
            hint = (" Did you mean: " + ", ".join(
                f"`{c}`" for c in candidates[:5]) if candidates else "")
            return {"error": "no_target",
                    "text": f"❌ No pact matching **{target}**.{hint} "
                            "`.pact list` shows rivals."}
        if str(enemy.get("id")) == str(pact.get("id")):
            return {"error": "own_pact",
                    "text": "❌ That's your own pact."}
        proposal.update(target_pact_id=str(enemy.get("id")),
                        target_pact_name=enemy.get("name"),
                        _enemy_pact=enemy)
    elif topic == "aid":
        gold = _clamp(_int(gold) or (0 if soldiers else 500),
                      0, AID_GOLD_CAP)
        soldiers = _clamp(_int(soldiers), 0, AID_SOLDIER_CAP)
        proposal.update(gold=gold, soldiers=soldiers, give=bool(give))
    elif topic == "trade":
        terms = _trade_terms(db, leader, member, gold)
        proposal["terms"] = terms
    elif topic == "counterattack":
        enemy_pact, enemy_id = None, None
        if target:
            enemy_pact, _cand = _pacts.find_pact(db, target)
            if enemy_pact and str(enemy_pact.get("id")) == \
                    str(pact.get("id")):
                return {"error": "own_pact",
                        "text": "❌ That's your own pact."}
            if not enemy_pact:
                enemy_id, _civ = _resolve_nation(db, target)
                if not enemy_id:
                    return {"error": "no_target",
                            "text": f"❌ No pact or nation matching "
                                    f"**{target}**."}
                if enemy_id in [str(m) for m in pact.get("members")
                                or []]:
                    return {"error": "own_pact",
                            "text": "❌ They're in your own pact."}
        else:
            rivals = ctx["rivals"]
            if not rivals:
                return {"error": "no_target",
                        "text": "❌ No rival pact to counterattack."}
            enemy_pact = rivals[0]
        plan = build_counterattack_plan(
            db, pact, member_id, enemy_pact=enemy_pact,
            enemy_id=enemy_id, intensity=intensity,
            aid_gold=aid_gold, timing=timing)
        if plan is None:
            return {"error": "no_target",
                    "text": "❌ That enemy has no nation to plan "
                            "against."}
        proposal.update(target_pact_id=plan.get("enemy_pact_id"),
                        target_pact_name=plan.get("enemy_pact_name"),
                        enemy_id=plan.get("enemy_id"),
                        enemy_name=plan.get("enemy_name"))
    elif topic == "message":
        proposal["message"] = str(message or "")[:MESSAGE_MAX]
        if not proposal["message"]:
            return {"error": "empty_message",
                    "text": "❌ Usage: `.pact discuss message "
                            "<text>`."}
    elif topic == "peace":
        proposal["target"] = str(target or "")

    threshold = accept_threshold(memory)
    human_leader = not leader.get("is_bot")
    if clarification:
        score, factors, hard_block, _counter = _evaluate(
            db, pact, member, leader, memory, "message",
            proposal, None, rng)
        status = "clarification_needed"
    elif human_leader and topic != "message":
        # Human leader decides; still score it so they see the
        # relationship context, but never auto-decide for them.
        score, factors, hard_block, _counter = _evaluate(
            db, pact, member, leader, memory, topic, proposal, plan,
            rng)
        status = "pending_leader"
        if hard_block in ("no_alliance_war", "no_trade_terms",
                          "no_target"):
            status = "declined"
    elif topic == "message":
        score, factors, hard_block, _counter = _evaluate(
            db, pact, member, leader, memory, topic, proposal, plan,
            rng)
        status = "replied"
    else:
        score, factors, hard_block, counter = _evaluate(
            db, pact, member, leader, memory, topic, proposal, plan,
            rng)
        if hard_block:
            status = "declined"
            proposal["block_reason"] = hard_block
        elif score >= threshold:
            status = "accepted_pending_confirm"
        elif counter and score >= threshold - 18:
            status = "counter_proposed"
            proposal["counter_terms"] = counter
            # Apply counter terms as the live terms the member can
            # confirm (aid amount / counterattack shape).
            if topic == "aid":
                proposal["gold"] = counter.get("gold", proposal["gold"])
                proposal["soldiers"] = counter.get(
                    "soldiers", proposal["soldiers"])
            elif topic == "counterattack" and plan:
                plan = build_counterattack_plan(
                    db, pact, member_id,
                    enemy_pact=_pacts.find_pact(
                        db, plan.get("enemy_pact_name") or "")[0]
                    if plan.get("enemy_pact_id") else None,
                    enemy_id=plan.get("enemy_id"),
                    intensity=counter.get("intensity"),
                    aid_gold=counter.get("aid_gold"),
                    timing=counter.get("timing"))
        else:
            status = "declined"

    proposal.pop("_enemy_pact", None)
    proposal.pop("_counter", None)
    discussion_id = hashlib.sha256(
        f"{pact.get('id')}:{member_id}:{topic}:"
        f"{now.isoformat()}:{rng.random()}".encode()).hexdigest()[:16]
    reply = _reply_text(leader, member, pact, topic, status,
                        proposal, plan, factors, threshold)
    discussion = {
        "id": discussion_id, "pact_id": str(pact.get("id")),
        "pact_name": pact.get("name"), "member_id": member_id,
        "member_name": member.get("name"),
        "leader_id": str(pact.get("leader_id")),
        "leader_name": leader.get("name"),
        "leader_is_bot": bool(leader.get("is_bot")),
        "topic": topic, "status": status, "proposal": proposal,
        "plan": plan, "reply": reply, "score": score,
        "threshold": threshold,
        "factors": [[str(a)[:120], float(b)] for a, b in factors],
        "log": [], "created_at": _iso(now),
        "expires_at": _iso(now + timedelta(hours=PROPOSAL_TTL_HOURS)),
        "decided_at": None, "steps": [],
    }
    _append_log(discussion, member.get("name") or member_id,
                f"Opened {topic} discussion"
                + (f": {proposal.get('message')}"
                   if topic == "message" else ""), now)
    _append_log(discussion, leader.get("name") or "leader", reply, now)

    # Memory: counters, relationship, promise on acceptance.
    memory["counters"]["discussions"] += 1
    if topic == "message":
        memory["counters"]["messages"] += 1
        tone = _int(proposal.get("tone"))
        _bump_relationship(memory, _clamp(tone, -3, 3))
        if tone <= -2:
            _add_grievance(memory, "Insulting message in discussion",
                           4, "message", now)
    elif status == "accepted_pending_confirm":
        memory["counters"]["accepted"] += 1
        _bump_relationship(memory, 2)
        _make_promise(memory, discussion, now)
    elif status == "counter_proposed":
        memory["counters"]["countered"] += 1
        _bump_relationship(memory, 1)
        _make_promise(memory, discussion, now)
    elif status == "declined":
        memory["counters"]["declined"] += 1
        _bump_relationship(memory, -1)
    _log_memory(memory, f"{topic}: {status} — {reply}")
    discussion["memory"] = {
        "relationship": memory["relationship"],
        "threshold": accept_threshold(memory),
        "personality": memory["personality"],
        "grievances": memory["grievances"][-5:],
        "promises": memory["promises"][-5:],
    }
    save_memory(db, memory)
    _save_discussion(db, discussion)
    # Mirror relationship into the shared relations memory.
    try:
        from bot import ally_calls as _ac
        if status.startswith("accepted"):
            _ac.bump_relation(db, str(pact.get("leader_id")),
                              member_id, 1)
    except Exception:
        logger.debug("relation mirror skipped", exc_info=True)
    return discussion


def _make_promise(memory, discussion, now=None):
    now = _now(now)
    topic = discussion["topic"]
    proposal = discussion.get("proposal") or {}
    detail = {
        "war": f"Declare alliance war on "
               f"{proposal.get('target_pact_name')}",
        "peace": "Offer coalition peace",
        "aid": f"Aid {proposal.get('gold', 0):,} gold"
               + (f" + {proposal.get('soldiers', 0):,} soldiers"
                  if proposal.get("soldiers") else ""),
        "trade": "Complete the agreed trade swap",
        "counterattack": f"Execute counterattack vs "
                         f"{proposal.get('enemy_name')}",
    }.get(topic, topic)
    memory["promises"] = (list(memory.get("promises") or []) + [{
        "id": discussion["id"], "kind": topic, "detail": detail,
        "status": "made", "at": _iso(now),
        "due_at": _iso(now + timedelta(hours=PROMISE_DUE_HOURS)),
    }])[-PROMISE_CAP:]


def _set_promise_status(memory, discussion_id, status):
    for promise in memory.get("promises") or []:
        if promise.get("id") == str(discussion_id) and \
                promise.get("status") in ("made", "blocked"):
            promise["status"] = status
            return promise
    return None


# --------------------------------------------------------------- execution
def _step(action, ok, text):
    return {"action": action, "ok": bool(ok),
            "text": str(text)[:600]}


def _hostile_block(db, attacker_id, attacker, defender_id, defender):
    """Truce/ceasefire/ally/union/same-pact pre-checks mirroring
    MilitaryCommands._hostile_guard (the real attack callback
    re-runs them all; this stops a doomed launch early and gives
    the plan report its exact blocker)."""
    from bot import bot_diplomacy as _bd
    from bot import coalition as _coal
    from bot import pacts as _pacts
    if str(attacker_id) == str(defender_id):
        return "cannot attack yourself"
    atk_union = set(((attacker or {}).get("union") or {})
                    .get("members") or [])
    def_union = set(((defender or {}).get("union") or {})
                    .get("members") or [])
    if atk_union & def_union and len(atk_union) >= 2:
        return "union partner — no friendly fire"
    pact = _pacts.pact_for(db, str(attacker_id))
    if pact and str(defender_id) in [str(m) for m in
                                     pact.get("members") or []]:
        return "pact-mate — no friendly fire"
    try:
        if _coal.same_side(db, str(attacker_id), str(defender_id)):
            return "same coalition side — no friendly fire"
        if _coal.are_allies(db, str(attacker_id), str(defender_id),
                            attacker):
            return "bilateral ally — break the alliance first"
    except Exception:
        logger.exception("discussion hostile check failed")
    truce = _bd.truce_active(dict(attacker or {}, user_id=attacker_id),
                             dict(defender or {}, user_id=defender_id))
    if truce:
        return f"truce active until {truce.isoformat()}"
    try:
        if db.get_active_ceasefire(str(attacker_id), str(defender_id)):
            return "ceasefire active — no hostilities"
    except Exception:
        logger.exception("discussion ceasefire check failed")
    return None


def _execute_steps(db, discussion, rng):
    """All non-attack real effects.  Returns (steps, attack_request
    |None).  Every guard failure is a step, never an exception."""
    from bot import alliance_wars as _aw
    from bot import pacts as _pacts
    topic = discussion["topic"]
    proposal = discussion.get("proposal") or {}
    plan = discussion.get("plan") or {}
    member_id = str(discussion["member_id"])
    leader_id = str(discussion["leader_id"])
    pact = _pacts.pact_for(db, member_id)
    steps = []
    attack_request = None
    if not pact or str(pact.get("id")) != str(discussion["pact_id"]):
        return [_step("pact", False,
                      "❌ You're no longer in that pact — nothing "
                      "executed.")], None
    leader = db.get_civilization(leader_id) or {}
    member = db.get_civilization(member_id) or {}

    if topic == "war":
        enemy, _cand = _pacts.find_pact(
            db, proposal.get("target_pact_name") or "")
        if not enemy:
            steps.append(_step("declare", False,
                               "❌ Rival pact no longer exists."))
        elif leader.get("is_bot"):
            result = _aw.bot_declare_alliance_war(db, pact, enemy)
            if result.get("status") == "ok":
                _aw.stamp_alliance_war(db, pact)
                steps.append(_step(
                    "declare", True,
                    f"⚔️ Alliance war declared: {pact.get('name')} "
                    f"vs {enemy.get('name')} "
                    f"({len(result.get('joined') or [])} piled in)."))
            else:
                steps.append(_step(
                    "declare", False,
                    f"❌ Declaration blocked ({result.get('reason')})"
                    " — truce/ally/puppet/cooldown guards hold."))
        else:
            result = _aw.declare_alliance_war(db, pact, enemy)
            if result.get("status") == "ok":
                _aw.stamp_alliance_war(db, pact)
                steps.append(_step(
                    "declare", True,
                    f"⚔️ Alliance war declared: {pact.get('name')} "
                    f"vs {enemy.get('name')}."))
            elif str(result.get("reason") or "").startswith(
                    "justification"):
                steps.append(_step(
                    "justify", False,
                    f"📜 Leader must justify first: `.justify "
                    f"{(db.get_civilization(str(enemy.get('leader_id'))) or {}).get('name')} "
                    "conquest`, wait 1 minute, then `.pact war "
                    f"{enemy.get('name')}`."))
            else:
                steps.append(_step(
                    "declare", False,
                    f"❌ Declaration blocked ({result.get('reason')})."))
    elif topic == "peace":
        result = _aw.offer_alliance_peace(db, pact)
        if result.get("status") != "ok":
            steps.append(_step(
                "peace", False,
                f"❌ Peace offer blocked ({result.get('reason')})."))
        else:
            terms = result.get("terms") or {}
            steps.append(_step(
                "peace", True,
                f"🕊️ Coalition peace offered ({terms.get('kind')}, "
                f"{terms.get('amount', 0):,} gold, shared lead "
                f"{terms.get('lead', 0):+d})."))
            enemy_leader_id = result.get("enemy_leader_id")
            enemy_leader = db.get_civilization(
                str(enemy_leader_id)) or {}
            if enemy_leader.get("is_bot"):
                from bot import ally_calls as _ac
                from bot import bot_reactions as _br
                chance, _factors = _br.peace_accept_chance(
                    enemy_leader, leader,
                    {"gold": terms.get("amount", 0)
                     if terms.get("kind") == "tribute" else 0},
                    "peace",
                    (terms.get("enemy_points", 0),
                     terms.get("offerer_points", 0)))
                accept = rng.random() < chance
                enemy_pact = _pacts.pact_for(db, str(enemy_leader_id))
                decided = _aw.decide_alliance_peace(
                    db, enemy_pact, accept) if enemy_pact else {}
                steps.append(_step(
                    "peace_decision",
                    decided.get("status") == "accepted",
                    f"🤖 {_label(enemy_leader)} "
                    f"{'accepted' if accept else 'rejected'} "
                    f"coalition peace ({chance:.0%} chance)"
                    + (" — war over, truces in effect."
                       if decided.get("status") == "accepted"
                       else " — war goes on.")))
            else:
                steps.append(_step(
                    "peace_decision", True,
                    f"⏳ <@{enemy_leader_id}> answers with "
                    "`.pact peace accept|decline`."))
    elif topic == "aid":
        sender, receiver = ((member_id, leader_id)
                            if proposal.get("give")
                            else (leader_id, member_id))
        ok, text = _pacts.send_aid(
            db, sender, receiver, _int(proposal.get("gold")),
            _int(proposal.get("soldiers")))
        steps.append(_step("aid", ok, text))
    elif topic == "trade":
        terms = proposal.get("terms") or {}
        if not terms:
            steps.append(_step("trade", False,
                               "❌ No trade terms to execute."))
        else:
            trade_id = f"pactdisc-{discussion['id']}"
            db.client.collection("trade_proposals").document(
                trade_id).set({
                    "proposer_id": leader_id, "target_id": member_id,
                    **terms,
                    "expires": _iso(_now() + timedelta(hours=24)),
                    "created_at": _iso(), "pact_discussion": True})
            ok, reason = db.execute_trade(
                trade_id, leader_id, member_id,
                terms["offer_resource"], terms["offer_amount"],
                terms["request_resource"], terms["request_amount"])
            steps.append(_step(
                "trade", ok,
                f"🔁 Trade executed: {terms['offer_amount']:,} "
                f"{terms['offer_resource']} ⇄ "
                f"{terms['request_amount']:,} "
                f"{terms['request_resource']}."
                if ok else
                f"❌ Trade blocked ({reason}) — a side can no "
                "longer afford it; nothing moved."))
    elif topic == "counterattack":
        enemy_pact = None
        if plan.get("enemy_pact_id"):
            enemy_pact, _cand = _pacts.find_pact(
                db, plan.get("enemy_pact_name") or "")
        # 1) Justify (real timer, no bypass) if not at war.
        from bot import coalition as _coal
        from bot import war_goals as _wg
        enemy_leader_id = str(plan.get("enemy_id") or "")
        enemy_leader = db.get_civilization(enemy_leader_id) or {}
        at_war = _coal.war_between(db, member_id,
                                   enemy_leader_id) is not None or \
            bool(plan.get("at_war"))
        if not at_war and enemy_pact:
            if leader.get("is_bot"):
                result = _aw.bot_declare_alliance_war(
                    db, pact, enemy_pact)
                if result.get("status") == "ok":
                    _aw.stamp_alliance_war(db, pact)
                    at_war = True
                    steps.append(_step(
                        "declare", True,
                        f"⚔️ Alliance war declared vs "
                        f"{enemy_pact.get('name')} for the "
                        "counterattack."))
                else:
                    steps.append(_step(
                        "declare", False,
                        f"❌ Declaration blocked "
                        f"({result.get('reason')}) — guards hold, "
                        "no attack launched."))
            else:
                state, _entry, left = _wg.justification_status(
                    leader, enemy_leader_id)
                if state == "ready":
                    result = _aw.declare_alliance_war(
                        db, pact, enemy_pact)
                    if result.get("status") == "ok":
                        _aw.stamp_alliance_war(db, pact)
                        at_war = True
                        steps.append(_step(
                            "declare", True,
                            f"⚔️ Alliance war declared vs "
                            f"{enemy_pact.get('name')}."))
                    else:
                        steps.append(_step(
                            "declare", False,
                            f"❌ Declaration blocked "
                            f"({result.get('reason')})."))
                else:
                    if state != "pending":
                        just = dict(leader.get("war_justifications")
                                    or {})
                        just[enemy_leader_id] = \
                            _wg.make_justification("conquest")
                        db.update_civilization(
                            leader_id, {"war_justifications": just})
                        left = _wg.JUSTIFY_SECONDS
                    steps.append(_step(
                        "justify", True,
                        f"📜 Justification started vs "
                        f"{enemy_leader.get('name')} — ready in "
                        f"{left}s, then `.pact war "
                        f"{enemy_pact.get('name')}`. Attack queued "
                        "as a promise, not launched early."))
        elif not at_war:
            state, _entry, left = _wg.justification_status(
                member, enemy_leader_id)
            if state != "ready":
                if state != "pending":
                    just = dict(member.get("war_justifications") or {})
                    just[enemy_leader_id] = _wg.make_justification(
                        "conquest")
                    db.update_civilization(
                        member_id, {"war_justifications": just})
                    left = _wg.JUSTIFY_SECONDS
                steps.append(_step(
                    "justify", True,
                    f"📜 Justification started vs "
                    f"{enemy_leader.get('name')} — ready in {left}s, "
                    f"then `.declare {enemy_leader.get('name')}`."))
        # 2) Aid from leader to the requester (plan amount).
        if _int(plan.get("aid_gold")) > 0:
            ok, text = _pacts.send_aid(
                db, leader_id, member_id, _int(plan["aid_gold"]), 0)
            steps.append(_step("aid", ok, text))
        # 3) Orders for other members (humans act themselves; bots
        #    follow on their tick) — reported, never forced.
        others = [a for a in plan.get("assignments") or []
                  if not a.get("is_requester")]
        if others:
            steps.append(_step(
                "orders", True,
                "🧭 Orders issued: " + "; ".join(
                    f"{a['member_name']} → {a['enemy_name']} "
                    f"({a['front']}, {a['win_probability']:.0%})"
                    for a in others[:6]) + "."))
        # 4) Requester's own attack, guarded.
        target_id = str(plan.get("requester_enemy_id") or
                        enemy_leader_id)
        target = db.get_civilization(target_id) or {}
        if plan.get("timing") == "after_recruit":
            steps.append(_step(
                "attack", False,
                f"⏳ Timing: after recruit — raise "
                f"{plan.get('recruit_needed', 0):,} more soldiers "
                f"(`.recruit` / `.buysoldiers`), then `.attack "
                f"{target.get('name')} {plan.get('intensity', 5)} "
                "flank`. Promise stays open."))
        else:
            block = _hostile_block(db, member_id, member, target_id,
                                   target)
            if block:
                steps.append(_step(
                    "attack", False,
                    f"🕊️ Attack blocked: {block}. Nothing launched."))
            elif not at_war and _coal.war_between(
                    db, member_id, target_id) is None:
                steps.append(_step(
                    "attack", False,
                    "📜 Not at war yet — attack waits for the "
                    "justification/declaration above. Promise "
                    "stays open."))
            else:
                attack_request = {
                    "member_id": member_id, "target_id": target_id,
                    "target_name": target.get("name"),
                    "level": _int(plan.get("intensity"), 5),
                    "tactic": "flank"}
    return steps, attack_request


def _finalise(db, discussion, steps, attack_text=None,
              attack_ok=None):
    """Persist execution outcome + promise/memory consequences."""
    if attack_text is not None:
        steps = list(steps) + [_step("attack", bool(attack_ok),
                                     attack_text)]
    discussion["steps"] = steps
    executed = any(s["ok"] for s in steps)
    blocked = any(not s["ok"] for s in steps)
    discussion["status"] = ("executed" if executed and not blocked
                            else "executed_partial" if executed
                            else "blocked")
    discussion["decided_at"] = _iso()
    for step in steps:
        _append_log(discussion, "execution", step["text"])
    from bot import pacts as _pacts
    pact = _pacts.pact_for(db, discussion["member_id"]) or {
        "id": discussion["pact_id"], "leader_id": discussion["leader_id"]}
    memory = load_memory(db, pact, discussion["member_id"])
    if executed:
        memory["counters"]["executed"] += 1
        _bump_relationship(memory, 2)
        if not blocked:
            _set_promise_status(memory, discussion["id"], "kept")
        else:
            _set_promise_status(memory, discussion["id"], "blocked")
    else:
        # Guard-blocked is not the member's fault: promise stays
        # open (blocked), no grievance.
        _set_promise_status(memory, discussion["id"], "blocked")
    _log_memory(memory, f"{discussion['topic']} executed: "
                        f"{discussion['status']}")
    save_memory(db, memory)
    discussion["memory"] = {
        "relationship": memory["relationship"],
        "threshold": accept_threshold(memory),
        "personality": memory["personality"],
        "grievances": memory["grievances"][-5:],
        "promises": memory["promises"][-5:],
    }
    _save_discussion(db, discussion)
    return {"discussion": discussion, "steps": steps,
            "status": discussion["status"]}


def _run_execution(db, discussion, attack_fn=None,
                   defer_attack=False, rng=None):
    rng = rng or random
    steps, attack_request = _execute_steps(db, discussion, rng)
    if attack_request and defer_attack:
        discussion["steps"] = steps
        discussion["status"] = "executing"
        _save_discussion(db, discussion)
        return {"discussion": discussion, "steps": steps,
                "status": "executing",
                "attack_request": attack_request}
    if attack_request:
        if attack_fn is None:
            return _finalise(
                db, discussion, steps,
                attack_text=(f"⚔️ Attack ordered: `.attack "
                             f"{attack_request['target_name']} "
                             f"{attack_request['level']} flank` "
                             "(run it to launch — guards re-check "
                             "there)."),
                attack_ok=False)
        try:
            result = attack_fn(attack_request)
        except Exception:
            logger.exception("discussion attack_fn failed")
            result = (False, "❌ Attack launch failed — check "
                             "`.wars` before retrying.")
        if isinstance(result, tuple):
            ok, text = result
        elif isinstance(result, dict):
            ok, text = result.get("ok"), result.get("text") or ""
        else:
            ok, text = True, str(result)
        return _finalise(db, discussion, steps, attack_text=text,
                         attack_ok=ok)
    return _finalise(db, discussion, steps)


def finish_execution(db, discussion_id, attack_text, attack_ok):
    """Discord/web layer reports the real .attack outcome."""
    discussion = get_discussion(db, discussion_id)
    if not discussion:
        return {"error": "not_found", "text": "❌ Discussion gone."}
    return _finalise(db, discussion, discussion.get("steps") or [],
                     attack_text=attack_text, attack_ok=attack_ok)


def confirm_execution(db, discussion_id, member_id, attack_fn=None,
                      defer_attack=False, rng=None):
    """Member confirms an accepted/countered bot-leader proposal."""
    discussion = get_discussion(db, discussion_id)
    if not discussion:
        return {"error": "not_found", "text": "❌ Discussion gone."}
    if str(discussion["member_id"]) != str(member_id):
        return {"error": "not_yours",
                "text": "❌ That discussion isn't yours."}
    if discussion["status"] not in ("accepted_pending_confirm",
                                    "counter_proposed"):
        return {"error": "not_pending",
                "text": f"❌ Nothing to confirm "
                        f"({discussion['status']})."}
    if (_parse(discussion.get("expires_at")) or _now()) <= _now():
        return {"error": "expired",
                "text": "⌛ That proposal expired — discuss again."}
    return _run_execution(db, discussion, attack_fn, defer_attack,
                          rng)


def decide_human(db, discussion_id, leader_id, accept,
                 attack_fn=None, defer_attack=False, rng=None):
    """Human leader accepts (executes) or declines a proposal."""
    discussion = get_discussion(db, discussion_id)
    if not discussion:
        return {"error": "not_found", "text": "❌ Discussion gone."}
    if str(discussion["leader_id"]) != str(leader_id):
        return {"error": "not_leader",
                "text": "❌ Only the pact leader decides this."}
    if discussion["status"] != "pending_leader":
        return {"error": "not_pending",
                "text": f"❌ Already decided ({discussion['status']})."}
    from bot import pacts as _pacts
    pact = _pacts.pact_for(db, discussion["member_id"]) or {
        "id": discussion["pact_id"], "leader_id": leader_id}
    memory = load_memory(db, pact, discussion["member_id"])
    if not accept:
        discussion["status"] = "declined"
        discussion["decided_at"] = _iso()
        discussion["reply"] = (
            f"✖ {_label(db.get_civilization(str(leader_id)) or {})} "
            f"declined your {discussion['topic']} proposal.")
        _append_log(discussion, "leader", discussion["reply"])
        memory["counters"]["declined"] += 1
        _bump_relationship(memory, -2)
        _log_memory(memory, f"{discussion['topic']}: human leader "
                            "declined")
        save_memory(db, memory)
        _save_discussion(db, discussion)
        return {"discussion": discussion, "steps": [],
                "status": "declined"}
    memory["counters"]["accepted"] += 1
    _bump_relationship(memory, 3)
    _make_promise(memory, discussion)
    save_memory(db, memory)
    discussion["reply"] = (
        f"✅ {_label(db.get_civilization(str(leader_id)) or {})} "
        f"accepted your {discussion['topic']} proposal.")
    _append_log(discussion, "leader", discussion["reply"])
    return _run_execution(db, discussion, attack_fn, defer_attack,
                          rng)


def cancel_accepted(db, discussion_id, member_id):
    """Member walks away from an accepted proposal: promise broken,
    grievance recorded — the leader remembers."""
    discussion = get_discussion(db, discussion_id)
    if not discussion:
        return {"error": "not_found", "text": "❌ Discussion gone."}
    if str(discussion["member_id"]) != str(member_id):
        return {"error": "not_yours",
                "text": "❌ That discussion isn't yours."}
    if discussion["status"] not in ("accepted_pending_confirm",
                                    "counter_proposed"):
        return {"error": "not_pending",
                "text": f"❌ Nothing to cancel "
                        f"({discussion['status']})."}
    discussion["status"] = "cancelled"
    discussion["decided_at"] = _iso()
    _append_log(discussion, "member",
                "Cancelled after acceptance — promise broken.")
    from bot import pacts as _pacts
    pact = _pacts.pact_for(db, member_id) or {
        "id": discussion["pact_id"],
        "leader_id": discussion["leader_id"]}
    memory = load_memory(db, pact, member_id)
    _set_promise_status(memory, discussion_id, "broken")
    _bump_relationship(memory, -8)
    _add_grievance(memory,
                   f"Accepted {discussion['topic']} proposal then "
                   "did not execute it", 8, "promise")
    _log_memory(memory, f"{discussion['topic']}: cancelled after "
                        "acceptance (promise broken)")
    save_memory(db, memory)
    _save_discussion(db, discussion)
    return {"discussion": discussion, "steps": [],
            "status": "cancelled",
            "text": "💔 Cancelled. Your leader remembers broken "
                    "promises — relationship and future thresholds "
                    "suffer."}


def counter_propose(db, discussion_id, member_id, intensity=None,
                    aid_gold=None, target="", gold=None, rng=None,
                    now=None):
    """Member adjusts intensity/target/aid; leader re-evaluates as
    a fresh discussion (old one superseded)."""
    old = get_discussion(db, discussion_id)
    if not old:
        return {"error": "not_found", "text": "❌ Discussion gone."}
    if str(old["member_id"]) != str(member_id):
        return {"error": "not_yours",
                "text": "❌ That discussion isn't yours."}
    proposal = old.get("proposal") or {}
    plan = old.get("plan") or {}
    new = create_proposal(
        db, member_id, old["topic"],
        target=target or proposal.get("target_pact_name")
        or proposal.get("enemy_name") or proposal.get("target") or "",
        gold=_int(gold) if gold is not None
        else _int(proposal.get("gold")),
        soldiers=_int(proposal.get("soldiers")),
        give=bool(proposal.get("give")),
        intensity=intensity if intensity is not None
        else plan.get("intensity"),
        message=proposal.get("message") or "",
        aid_gold=aid_gold if aid_gold is not None
        else plan.get("aid_gold"),
        timing=plan.get("timing"), rng=rng, now=now, _counter=True)
    if not new.get("error"):
        old["status"] = "superseded"
        _append_log(old, "member",
                    f"Counter-proposed as discussion {new['id']}.")
        _save_discussion(db, old)
        new["supersedes"] = old["id"]
    return new


# ------------------------------------------------------------------- LLM
def llm_rephrase(reply, context="", llm_fn=None):
    """Optional in-character rephrase of the deterministic reply.
    Env-gated (PACT_DISCUSS_LLM=0 disables), provider pattern and
    hard timeout mirror dropship; any failure returns the original
    reply unchanged.  The LLM never decides or moves numbers."""
    if os.getenv("PACT_DISCUSS_LLM", "1").strip() == "0" \
            and not llm_fn:
        return reply
    prompt = (
        "Rephrase this pact leader's reply in character in at most "
        "2 sentences. Keep every number, name and decision exactly "
        "as written; invent nothing.\n"
        f"Context: {str(context)[:300]}\nReply: {reply}")
    text = None
    try:
        if llm_fn is not None:
            text = llm_fn(prompt)
        else:
            for env, url, model in (
                    ("GROQ_API_KEY",
                     "https://api.groq.com/openai/v1/chat/completions",
                     "qwen/qwen3-32b"),
                    ("OPENROUTER",
                     "https://openrouter.ai/api/v1/chat/completions",
                     "meta-llama/llama-3.3-70b-instruct"),
                    ("OPENAI_API_KEY",
                     "https://api.openai.com/v1/chat/completions",
                     "gpt-4o-mini")):
                key = os.getenv(env)
                if not key:
                    continue
                body = json.dumps({
                    "model": model, "max_tokens": LLM_MAX_TOKENS,
                    "temperature": 0.7,
                    "messages": [{"role": "user",
                                  "content": prompt}]}).encode()
                req = urllib.request.Request(
                    url, data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "Authorization": f"Bearer {key}"})
                with urllib.request.urlopen(
                        req, timeout=LLM_TIMEOUT_SECONDS) as resp:
                    text = json.loads(resp.read().decode())[
                        "choices"][0]["message"]["content"]
                break
    except Exception:
        logger.exception("pact discussion LLM failed; deterministic")
        return reply
    text = " ".join(str(text or "").split())[:LLM_REPLY_CAP]
    # Guard: numbers from the original must survive the rephrase.
    original_numbers = set(re.findall(r"\d[\d,]*%?", reply))
    if not text or not original_numbers.issubset(
            set(re.findall(r"\d[\d,]*%?", text))):
        return reply
    return text


# ------------------------------------------------------------- presentation
_STATUS_VERDICTS = {
    "accepted_pending_confirm":
        "✅ **Accepted** — confirm to execute it.",
    "counter_proposed":
        "↩️ **Counter-proposed** — confirm these terms, or "
        "counter-propose again.",
    "declined": "❌ **Declined** by your leader.",
    "replied": "💬 **Replied** — your leader heard you.",
    "clarification_needed":
        "❓ **Needs the target** — name who to hit and the "
        "leader will judge the real plan.",
    "pending_leader":
        "⏳ **Waiting** for your leader to accept or decline.",
    "executed": "✅ **Executed**.",
    "cancelled":
        "💔 **Cancelled** after acceptance — broken promise.",
    "superseded": "↻ **Superseded** by a counter-proposal.",
    "blocked": "⛔ **Blocked** by a guard — see Execution below.",
}


def leader_quote(leader_name, reply, status=None, max_chars=1400):
    """The leader's own words, quoted so they can't be missed:
    ``💬 **<leader> says:**`` + blockquoted reply.  Used as the
    embed-description opener AND as message content alongside the
    embed (visible even if the embed is collapsed)."""
    name = str(leader_name or "Your leader").strip()[:80] \
        or "Your leader"
    text = str(reply or "").strip()
    if status == "pending_leader":
        # Human leader hasn't spoken yet — don't put the system
        # "proposal sent" line in their mouth.
        head = f"⏳ **{name}** hasn't answered yet."
        return (head + (f"\n> {text}" if text else ""))[:max_chars]
    if not text:
        text = "(no reply recorded)"
    quoted = "\n> ".join(text.splitlines())
    return f"💬 **{name} says:**\n> {quoted}"[:max_chars]


def status_verdict_line(discussion):
    """One-line verdict under the leader quote."""
    status = discussion.get("status")
    line = _STATUS_VERDICTS.get(
        status, f"Status: **{status or 'unknown'}**")
    score, threshold = (discussion.get("score"),
                        discussion.get("threshold"))
    if score is not None and threshold is not None:
        line += f" (score {score} vs threshold {threshold})"
    return line


def proposal_summary(discussion):
    """Short human summary of what was proposed (bounded)."""
    proposal = discussion.get("proposal") or {}
    plan = discussion.get("plan") or {}
    topic = discussion.get("topic") or proposal.get("topic")
    target = (proposal.get("target_pact_name")
              or proposal.get("enemy_name")
              or proposal.get("target") or "")
    if topic == "war":
        summary = f"Declare alliance war on **{target or '?'}**"
    elif topic == "peace":
        summary = "Offer coalition peace"
    elif topic == "aid":
        gold, soldiers = (_int(proposal.get("gold")),
                          _int(proposal.get("soldiers")))
        summary = (f"{'Give' if proposal.get('give') else 'Ask for'} "
                   f"**{gold:,} gold**"
                   + (f" + **{soldiers:,} soldiers**"
                      if soldiers else "")
                   + (" to the leader." if proposal.get("give")
                      else " from the leader."))
    elif topic == "trade":
        terms = proposal.get("terms") or {}
        summary = (
            f"Swap **{terms['offer_amount']:,} "
            f"{terms['offer_resource']}** ⇄ "
            f"**{terms['request_amount']:,} "
            f"{terms['request_resource']}**"
            if terms.get("offer_amount") else
            "Fair resource swap with the leader")
    elif topic == "counterattack":
        enemy = plan.get("enemy_name") or target or "?"
        summary = f"Counterattack plan vs **{enemy}**"
        if plan:
            summary += (f" — level {plan.get('intensity')}, "
                        f"aid {_int(plan.get('aid_gold')):,} gold, "
                        f"win chance "
                        f"{plan.get('win_probability', 0):.0%}")
        if proposal.get("regions"):
            summary += (" · haven/strategy: "
                        + " + ".join(proposal["regions"][:3]))
        if proposal.get("clarification_options"):
            summary += (" · target? "
                        + "/".join(
                            proposal["clarification_options"][:5]))
    elif topic == "message":
        summary = f"Message: “{str(proposal.get('message') or '')[:200]}”"
    else:
        summary = f"{topic or 'discussion'} proposal"
    if proposal.get("block_reason"):
        summary += f" (blocked: {proposal['block_reason']})"
    return summary[:400]


def discussion_view(discussion, reply_override=None):
    """JSON/embed-safe view: bounded title/description/fields.

    The description OPENS with the leader's quoted reply
    (``💬 **<leader> says:**``) followed by the status/verdict
    line and the proposal summary, so what the AI leader said is
    the first thing read — never buried in a field."""
    proposal = discussion.get("proposal") or {}
    plan = discussion.get("plan") or {}
    title = (f"🗣️ {discussion.get('pact_name')} discussion — "
             f"{discussion.get('topic')}")[:256]
    reply = (reply_override if reply_override is not None
             else discussion.get("reply"))
    quote = leader_quote(discussion.get("leader_name"), reply,
                         status=discussion.get("status"))
    verdict = status_verdict_line(discussion)
    summary = proposal_summary(discussion)
    description = (f"{quote}\n\n{verdict}\n"
                   f"📋 Proposal: {summary}")[:3500]
    fields = []
    factors = discussion.get("factors") or []
    if factors:
        fields.append({
            "name": f"Leader judgement (score "
                    f"{discussion.get('score')} vs threshold "
                    f"{discussion.get('threshold')})",
            "value": "\n".join(
                f"• {name}: {delta:+g}" for name, delta in factors
            )[:1000]})
    if plan:
        lines = [
            f"Win chance **{plan.get('win_probability', 0):.0%}** · "
            f"level {plan.get('intensity')} · timing "
            f"{str(plan.get('timing')).replace('_', ' ')} · aid "
            f"{_int(plan.get('aid_gold')):,} gold"
            + (f" · recruit {plan.get('recruit_needed'):,} first"
               if plan.get("recruit_needed") else "")]
        for a in (plan.get("assignments") or [])[:8]:
            lines.append(
                f"• {a['member_name']} → {a['enemy_name']} "
                f"({a['front']}) {a['win_probability']:.0%} · "
                f"losses {a['own_losses']} / {a['enemy_losses']}")
        fields.append({"name": f"🧭 Counterattack plan vs "
                               f"{plan.get('enemy_name')}",
                       "value": "\n".join(lines)[:1000]})
    memory = discussion.get("memory") or {}
    if memory:
        personality = memory.get("personality") or {}
        fields.append({
            "name": "🧠 Leader memory",
            "value": (f"Relationship {memory.get('relationship', 0):+d}"
                      f" · next threshold "
                      f"{memory.get('threshold')} · "
                      f"{personality.get('ideology') or 'no ideology'}"
                      f"/{personality.get('tier')} · aggression "
                      f"{personality.get('aggression')} generosity "
                      f"{personality.get('generosity')} caution "
                      f"{personality.get('caution')}")[:1000]})
    steps = discussion.get("steps") or []
    if steps:
        fields.append({
            "name": "Execution",
            "value": "\n".join(s["text"] for s in steps)[:1000]})
    log = [{"at": entry.get("at"),
            "who": str(entry.get("who") or "")[:40],
            "text": str(entry.get("text") or "")[:500]}
           for entry in (discussion.get("log") or [])[-10:]
           if isinstance(entry, dict)]
    return {"id": discussion.get("id"), "title": title,
            "description": description, "fields": fields[:10],
            "status": discussion.get("status"),
            "topic": discussion.get("topic"),
            "reply": reply,
            "leader_quote": quote,
            "status_line": verdict,
            "proposal_summary": summary,
            "leader_name": discussion.get("leader_name"),
            "member_name": discussion.get("member_name"),
            "pact_name": discussion.get("pact_name"),
            "log": log,
            "score": discussion.get("score"),
            "threshold": discussion.get("threshold"),
            "proposal": {k: v for k, v in proposal.items()
                         if not k.startswith("_")},
            "plan": plan or None, "steps": steps,
            "member_id": discussion.get("member_id"),
            "leader_id": discussion.get("leader_id"),
            "leader_is_bot": discussion.get("leader_is_bot")}
