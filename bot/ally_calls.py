"""Bot alliance odds + call-to-war (.coalition call) odds.

Pure-ish helpers: every function takes civ dicts (+ db for scans) and
returns (probability, [(factor_label, delta), ...]) so the command
layer can SHOW why a bot said yes/no instead of a bare coin flip.

Relationship memory lives on civ docs:
  civ["relations"] = {other_uid: points}   (+trade, +ally, +coalition)
  civ["betrayals"] = {other_uid: iso}      (they broke an alliance)
  civ["ally_reject_cooldowns"] = {bot_uid: iso_until}
  civ["call_reject_cooldowns"] = {"<ally_uid>:<war_id>":
                                  {"until": iso, "score": int}}
"""
import logging
import math
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

ALLY_REJECT_COOLDOWN_HOURS = 6
CALL_REJECT_COOLDOWN_HOURS = 6
CALL_SCORE_SHIFT_RETRY = 10  # war-score swing that reopens a call


def strength(civ):
    mil = (civ or {}).get("military") or {}
    return max(1.0, (mil.get("soldiers", 0) or 0)
               * (1 + 0.25 * ((mil.get("tech_level", 1) or 1) - 1))
               + 15 * len((civ or {}).get("owned_territories") or []))


def _clamp(p, lo=0.02, hi=0.97):
    return max(lo, min(hi, p))


def relation_points(civ, other_id):
    return ((civ or {}).get("relations") or {}).get(str(other_id), 0) or 0


def bump_relation(db, uid, other_id, points):
    """Best-effort relationship memory on both civ docs."""
    for a, b in ((uid, other_id), (other_id, uid)):
        try:
            civ = db.get_civilization(str(a)) or {}
            rel = dict(civ.get("relations") or {})
            rel[str(b)] = (rel.get(str(b), 0) or 0) + points
            db.client.collection("civilizations").document(
                str(a)).update({"relations": rel})
        except Exception:
            logger.exception("relation bump failed %s/%s", a, b)


def _recent_war(db, a_id, b_id, days=14):
    try:
        for doc in db.client.collection("wars").stream():
            w = doc.to_dict() or {}
            if {str(w.get("attacker_id")), str(w.get("defender_id"))} \
                    != {str(a_id), str(b_id)}:
                continue
            if w.get("result") == "ongoing":
                return True
            ended = parse_iso_utc(w.get("ended_at") or "")
            if ended and utcnow() - ended < timedelta(days=days):
                return True
    except Exception:
        logger.exception("recent war scan failed")
    return False


def ally_accept_chance(db, proposer_id, proposer_civ, bot_id, bot_civ):
    """Odds a bot accepts .ally. Returns (p, factors)."""
    from bot import bot_countries as bc
    from bot import coalition as coal
    tier = bc.tier_of(bot_civ)
    base = bc.TIERS[tier]["ally_accept"]
    factors = [(f"{tier.upper()} bot base", base)]
    p = base
    _ideo = bc.ideology_behaviour(bot_civ)["ally"]
    if _ideo != 1.0:
        delta = base * (_ideo - 1.0)
        factors.append(
            (f"{bc.ideology_label(bot_civ)} ideology", delta))
        p += delta
    _shared = str((proposer_civ or {}).get("ideology") or "")
    if _shared and _shared == str(
            (bot_civ or {}).get("ideology") or ""):
        factors.append(("shared ideology", 0.12))
        p += 0.12
    ratio = strength(proposer_civ) / strength(bot_civ)
    delta = max(-0.20, min(0.20, 0.12 * math.log2(max(ratio, 0.05))))
    if abs(delta) >= 0.01:
        factors.append((f"your strength vs theirs ({ratio:.1f}×)", delta))
        p += delta
    existing = len(coal.alliance_member_ids(db, bot_id))
    if existing:
        delta = -0.10 * existing
        factors.append((f"already has {existing} ally/allies", delta))
        p += delta
    rel = relation_points(bot_civ, proposer_id)
    if rel:
        delta = max(-0.15, min(0.20, 0.03 * rel))
        factors.append((f"past dealings ({rel:+d})", delta))
        p += delta
    betrayed = parse_iso_utc(
        ((bot_civ or {}).get("betrayals") or {}).get(str(proposer_id))
        or "")
    if betrayed and utcnow() - betrayed < timedelta(days=30):
        factors.append(("you broke an alliance with them before", -0.30))
        p -= 0.30
    elif _recent_war(db, proposer_id, bot_id):
        factors.append(("you fought them recently", -0.25))
        p -= 0.25
    # Shared enemy = natural allies.
    try:
        my_enemies = set()
        their_enemies = set()
        for doc in db.client.collection("wars").where(
                "result", "==", "ongoing").stream():
            w = doc.to_dict() or {}
            pair = {str(w.get("attacker_id")), str(w.get("defender_id"))}
            if str(proposer_id) in pair:
                my_enemies |= pair - {str(proposer_id)}
            if str(bot_id) in pair:
                their_enemies |= pair - {str(bot_id)}
        if my_enemies & their_enemies:
            factors.append(("you share an enemy", 0.15))
            p += 0.15
    except Exception:
        logger.exception("shared enemy scan failed")
    return _clamp(p), factors


def call_accept_chance(db, caller_id, caller_civ, ally_id, ally_civ,
                       war, enemy_id, enemy_civ, side_civs=(),
                       enemy_side_civs=(), ongoing_wars=None):
    """Odds a bot ally answers .coalition call. Returns (p, factors).

    side_civs / enemy_side_civs: civ dicts already fighting each side
    (principals + coalition), used for combined-strength odds.
    ongoing_wars: caller-held ongoing war dicts (bot tick) so the
    busy-elsewhere check doesn't rescan the wars collection per
    ally — each coalition write invalidates that scan cache."""
    from bot import adjacency, bot_countries as bc
    tier = bc.tier_of(ally_civ)
    loyalty = {"easy": 0.75, "medium": 0.60, "hard": 0.45}[tier]
    factors = [(f"{tier.upper()} loyalty", loyalty)]
    p = loyalty
    defensive = str(war.get("defender_id")) == str(
        war.get("_caller_principal", caller_id))
    if defensive:
        factors.append(("defensive war — you were attacked", 0.20))
        p += 0.20
    ours = strength(ally_civ) + sum(strength(c) for c in side_civs)
    theirs = sum(strength(c) for c in enemy_side_civs) \
        or strength(enemy_civ)
    ratio = ours / max(1.0, theirs)
    delta = max(-0.35, min(0.25, 0.18 * math.log2(max(ratio, 0.05))))
    factors.append((f"combined strength vs enemy ({ratio:.1f}×)", delta))
    p += delta
    ally_land = ally_civ.get("owned_territories") or []
    enemy_land = (enemy_civ or {}).get("owned_territories") or []
    if adjacency.land_borders(ally_land, enemy_land):
        factors.append(("borders the enemy", 0.10))
        p += 0.10
    elif adjacency.sea_borders(ally_land, enemy_land) \
            and (ally_civ.get("navy_ships") or 0) > 0:
        factors.append(("can reach them by sea (has a navy)", 0.05))
        p += 0.05
    else:
        factors.append(("no border/naval reach to the enemy", -0.25))
        p -= 0.25
    # Ally busy in another war?
    try:
        busy = 0
        if ongoing_wars is None:
            ongoing_wars = [
                dict(doc.to_dict() or {}, id=doc.id)
                for doc in db.client.collection("wars").where(
                    "result", "==", "ongoing").stream()]
        for w in ongoing_wars:
            if str(w.get("id")) == str(war.get("id")):
                continue
            if str(ally_id) in (str(w.get("attacker_id")),
                                str(w.get("defender_id"))):
                busy += 1
        if busy:
            delta = -0.15 * busy
            factors.append((f"already fighting {busy} other war(s)",
                            delta))
            p += delta
    except Exception:
        logger.exception("ally busy scan failed")
    rel = relation_points(ally_civ, caller_id)
    if rel:
        delta = max(-0.10, min(0.15, 0.02 * rel))
        factors.append((f"past dealings ({rel:+d})", delta))
        p += delta
    # War score: joining a losing side is less attractive (unless
    # defensive desperation, already counted above).
    points = ((war.get("war_score") or {}).get("points") or {})
    principal = str(war.get("_caller_principal", caller_id))
    diff = (points.get(principal, 0) or 0) \
        - (points.get(str(enemy_id), 0) or 0)
    if diff <= -20:
        factors.append((f"your side is losing ({diff:+d})", -0.10))
        p -= 0.10
    elif diff >= 20:
        factors.append((f"your side is winning ({diff:+d})", 0.05))
        p += 0.05
    return _clamp(p, 0.03, 0.97), factors


def format_factors(factors):
    lines = []
    for i, (label, delta) in enumerate(factors):
        if i == 0:
            lines.append(f"• {label}: {delta:.0%}")
        else:
            lines.append(f"• {label}: {delta:+.0%}")
    return "\n".join(lines)


# ---- cooldowns -----------------------------------------------------------

def ally_cooldown_left(caller_civ, bot_id):
    until = parse_iso_utc(
        ((caller_civ or {}).get("ally_reject_cooldowns") or {})
        .get(str(bot_id)) or "")
    if until and until > utcnow():
        return until - utcnow()
    return None


def set_ally_cooldown(db, caller_id, bot_id):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("ally_reject_cooldowns") or {})
        cds[str(bot_id)] = iso_utc(
            utcnow() + timedelta(hours=ALLY_REJECT_COOLDOWN_HOURS))
        db.client.collection("civilizations").document(
            str(caller_id)).update({"ally_reject_cooldowns": cds})
    except Exception:
        logger.exception("ally cooldown write failed")


PEACE_REJECT_COOLDOWN_HOURS = 1


def peace_cooldown_left(caller_civ, bot_id):
    """Shared bot-peace rejection cooldown across .peace /
    .simplepeace / .ceasefire / .peacedraft / .wars buttons —
    instant rolls used to be rerollable by spamming."""
    until = parse_iso_utc(
        ((caller_civ or {}).get("peace_reject_cooldowns") or {})
        .get(str(bot_id)) or "")
    if until and until > utcnow():
        return until - utcnow()
    return None


def set_peace_cooldown(db, caller_id, bot_id):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("peace_reject_cooldowns") or {})
        cds[str(bot_id)] = iso_utc(
            utcnow() + timedelta(hours=PEACE_REJECT_COOLDOWN_HOURS))
        db.client.collection("civilizations").document(
            str(caller_id)).update({"peace_reject_cooldowns": cds})
    except Exception:
        logger.exception("peace cooldown write failed")


def call_cooldown_left(caller_civ, ally_id, war):
    entry = ((caller_civ or {}).get("call_reject_cooldowns") or {}) \
        .get(f"{ally_id}:{war.get('id')}") or {}
    until = parse_iso_utc(entry.get("until") or "")
    if not until or until <= utcnow():
        return None
    points = ((war.get("war_score") or {}).get("points") or {})
    now_score = sum(points.values())
    if abs(now_score - (entry.get("score") or 0)) \
            >= CALL_SCORE_SHIFT_RETRY:
        return None  # war shifted enough: they will reconsider
    return until - utcnow()


def set_call_cooldown(db, caller_id, ally_id, war):
    try:
        civ = db.get_civilization(str(caller_id)) or {}
        cds = dict(civ.get("call_reject_cooldowns") or {})
        points = ((war.get("war_score") or {}).get("points") or {})
        cds[f"{ally_id}:{war.get('id')}"] = {
            "until": iso_utc(utcnow() + timedelta(
                hours=CALL_REJECT_COOLDOWN_HOURS)),
            "score": sum(points.values()),
        }
        db.client.collection("civilizations").document(
            str(caller_id)).update({"call_reject_cooldowns": cds})
    except Exception:
        logger.exception("call cooldown write failed")


# ---- alliance-war call to arms -------------------------------------------
# When an alliance war is declared (.pact war; also the entry point a
# bot-led pact war would use), every PLAYER member of both pacts
# except the two leaders gets one dramatic call with buttons:
# Join war / Send aid / Stay neutral. Members the auto-join already
# piled in get Rally / Send aid instead (never a duplicate join).
# Anti-spam: one record per war+member on the alliance_wars doc
# (call_to_arms[uid]); a second call inside the cooldown is refused
# by claim_call_to_arms, and a decision is final (idempotent — a
# double-click can never send aid twice). Aid is the member's own
# gold to their pact leader, capped; rewards are happiness +
# relationship standing only (no minted gold, no prestige points —
# prestige is earned by resetting, not granted). Neutral costs a
# little happiness/standing, never ruin.

CALL_TO_ARMS_COOLDOWN_HOURS = 12
CALL_TO_ARMS_EXPIRY_HOURS = 24
CALL_TO_ARMS_MAX_PINGS = 25
AID_CAP_GOLD = 1000
AID_MIN_GOLD = 100
AID_FRACTION = 0.10          # of the member's gold, capped above
AID_HAPPINESS = 3
JOIN_HAPPINESS = 2
NEUTRAL_HAPPINESS = -3


def call_to_arms_targets(db, aw, joined_ids=(), declarer_id=None):
    """Player members to call: [{uid, side, leader_id, nation,
    already_joined}]. Bots and both leaders are never called (the
    leaders are already principals; bots auto-join or don't)."""
    joined = {str(u) for u in joined_ids or []}
    targets = []
    for side in ("attacker", "defender"):
        leader = str(aw.get(f"{side}_leader_id"))
        for uid in aw.get(f"{side}_members") or []:
            uid = str(uid)
            if uid == leader or uid == str(declarer_id or ""):
                continue
            if not uid.isdigit():
                continue  # bot-country id, not a Discord player
            civ = db.get_civilization(uid) or {}
            if not civ or civ.get("is_bot"):
                continue
            targets.append({
                "uid": uid, "side": side, "leader_id": leader,
                "nation": civ.get("name") or uid,
                "already_joined": uid in joined,
            })
    return targets[:CALL_TO_ARMS_MAX_PINGS]


def claim_call_to_arms(db, war_id, target):
    """Record the call (anti-spam) before pinging. Returns the
    record, or None when this member was already called/decided
    inside the cooldown (or the alliance war doc is gone)."""
    uid = str(target["uid"])
    now = utcnow()

    def mutator(docs):
        doc = docs.get(("alliance_wars", str(war_id)))
        if not doc or doc.get("status") != "ongoing":
            return {"status": "missing"}, []
        calls = dict(doc.get("call_to_arms") or {})
        existing = calls.get(uid) or {}
        called_at = parse_iso_utc(existing.get("called_at") or "")
        if existing.get("status") in ("joined", "rally", "aid",
                                      "neutral"):
            return {"status": "decided"}, []
        if called_at and now - called_at < timedelta(
                hours=CALL_TO_ARMS_COOLDOWN_HOURS):
            return {"status": "cooldown"}, []
        record = {"side": target["side"],
                  "leader_id": target["leader_id"],
                  "status": "called",
                  "already_joined": bool(target.get("already_joined")),
                  "called_at": iso_utc(now), "decided_at": None,
                  "aid_gold": 0}
        calls[uid] = record
        return {"status": "ok", "record": record}, [
            ("update", "alliance_wars", str(war_id),
             {"call_to_arms": calls})]

    ok, result = db.transact_documents(
        [("alliance_wars", str(war_id))], mutator)
    if ok and result and result.get("status") == "ok":
        return result["record"]
    return None


def _call_context(db, war_id, uid):
    """(aw, side, leader_id, record) or (None, reason, None, None)."""
    from bot import alliance_wars as _aw
    aw = _aw._doc(db, war_id)
    if not aw:
        return None, "no_alliance_war", None, None
    if aw.get("status") != "ongoing":
        return None, "war_over", None, None
    uid = str(uid)
    for side in ("attacker", "defender"):
        if uid in [str(m) for m in aw.get(f"{side}_members") or []]:
            if uid == str(aw.get(f"{side}_leader_id")):
                return None, "leader", None, None
            record = (aw.get("call_to_arms") or {}).get(uid) or {}
            return aw, side, str(aw.get(f"{side}_leader_id")), record
    return None, "not_member", None, None


def _mark_decision(db, war_id, uid, status, aid_gold=0):
    def mutator(docs):
        doc = docs.get(("alliance_wars", str(war_id)))
        if not doc:
            return {"status": "missing"}, []
        calls = dict(doc.get("call_to_arms") or {})
        record = dict(calls.get(str(uid)) or {})
        if record.get("status") in ("joined", "rally", "aid",
                                    "neutral"):
            return {"status": "already_decided",
                    "record": record}, []
        record.update(status=status, decided_at=iso_utc(utcnow()),
                      aid_gold=int(aid_gold or 0))
        calls[str(uid)] = record
        return {"status": "ok", "record": record}, [
            ("update", "alliance_wars", str(war_id),
             {"call_to_arms": calls})]
    ok, result = db.transact_documents(
        [("alliance_wars", str(war_id))], mutator)
    return result if ok and result else {"status": "error"}


def _bump_happiness(db, uid, delta):
    try:
        civ = db.get_civilization(str(uid)) or {}
        pop = dict(civ.get("population") or {})
        pop["happiness"] = max(0, min(100, int(
            pop.get("happiness", 50) or 50) + delta))
        db.client.collection("civilizations").document(
            str(uid)).update({"population": pop})
    except Exception:
        logger.exception("call-to-arms happiness bump failed")


def _same_union(civ_a, civ_b):
    a = {str(m) for m in ((civ_a or {}).get("union") or {})
         .get("members") or []}
    b = {str(m) for m in ((civ_b or {}).get("union") or {})
         .get("members") or []}
    return len(a) >= 2 and bool(a & b)


def resolve_call_to_arms(db, war_id, uid, choice):
    """Apply a member's button choice: join|rally|aid|neutral.

    Returns {status: ok|error, reason, text, headline, ...}. A
    failed join/aid does NOT burn the decision — the member can
    still pick another button. A successful decision is final.
    """
    from bot import alliance_wars as _aw
    from bot import war_theatre as _theatre
    uid, choice = str(uid), str(choice or "").lower()
    aw, side, leader_id, record = _call_context(db, war_id, uid)
    if aw is None:
        return {"status": "error", "reason": side}
    if record.get("status") in ("joined", "rally", "aid", "neutral"):
        return {"status": "error", "reason": "already_decided",
                "record": record}
    called_at = parse_iso_utc(record.get("called_at") or "")
    if called_at and utcnow() - called_at > timedelta(
            hours=CALL_TO_ARMS_EXPIRY_HOURS):
        _mark_decision(db, war_id, uid, "expired")
        return {"status": "error", "reason": "expired"}
    civ = db.get_civilization(uid) or {}
    nation = civ.get("name") or uid
    leader_civ = db.get_civilization(leader_id) or {}
    atk_name = aw.get("attacker_pact_name")
    dfn_name = aw.get("defender_pact_name")

    def finish(status, event, amount=0, text=""):
        marked = _mark_decision(db, war_id, uid, status,
                                aid_gold=amount)
        if marked.get("status") != "ok":
            return {"status": "error",
                    "reason": marked.get("status") or "failed",
                    "record": marked.get("record")}
        head = _theatre.headline(
            event, atk=atk_name, dfn=dfn_name, nation=nation,
            amount=amount, seed=f"{event}:{war_id}:{uid}")
        _aw.append_war_log(db, war_id, event, head, actor_id=uid)
        return {"status": "ok", "choice": status, "amount": amount,
                "headline": head, "text": text}

    if choice in ("join", "rally"):
        from bot import coalition as _coal
        coalitions = _coal.active_coalitions(db, war_id)
        already = _coal.side_principal(
            {"id": str(war_id),
             "attacker_id": aw.get("attacker_leader_id"),
             "defender_id": aw.get("defender_leader_id")},
            coalitions, uid) == leader_id
        if already:
            _bump_happiness(db, uid, JOIN_HAPPINESS)
            bump_relation(db, uid, leader_id, 1)
            return finish(
                "rally", "rally",
                text=f"📣 **{nation}** rallies! You're already in "
                     f"the fight — +{JOIN_HAPPINESS} happiness, "
                     "alliance standing up. `.livewar` watches it "
                     "live.")
        result = _coal.join_coalition(db, uid, war_id, leader_id)
        if result.get("status") != "ok":
            return {"status": "error",
                    "reason": result.get("reason") or "join_failed"}
        _bump_happiness(db, uid, JOIN_HAPPINESS)
        bump_relation(db, uid, leader_id, 2)
        return finish(
            "joined", "join",
            text=f"⚔️ **{nation}** joins the war as a "
                 f"co-belligerent! +{JOIN_HAPPINESS} happiness. "
                 "Fight: `.attack <enemy nation> 5 flank` · "
                 "`.livewar` for the live score.")

    if choice == "aid":
        if _same_union(civ, leader_civ):
            return {"status": "error", "reason": "same_union"}
        gold = int((civ.get("resources") or {}).get("gold") or 0)
        amount = min(AID_CAP_GOLD, int(gold * AID_FRACTION))
        if amount < AID_MIN_GOLD:
            return {"status": "error", "reason": "insufficient_gold",
                    "gold": gold, "needed": AID_MIN_GOLD}

        def mutator(docs):
            doc = docs.get(("alliance_wars", str(war_id)))
            mine = docs.get(("civilizations", uid))
            leader = docs.get(("civilizations", leader_id))
            if not doc or not mine or not leader:
                return {"status": "missing"}, []
            calls = dict(doc.get("call_to_arms") or {})
            rec = dict(calls.get(uid) or {})
            if rec.get("status") in ("joined", "rally", "aid",
                                     "neutral"):
                return {"status": "already_decided"}, []
            my_res = dict(mine.get("resources") or {})
            if int(my_res.get("gold") or 0) < amount:
                return {"status": "insufficient_gold"}, []
            my_res["gold"] = int(my_res.get("gold") or 0) - amount
            lead_res = dict(leader.get("resources") or {})
            lead_res["gold"] = int(lead_res.get("gold") or 0) + amount
            pop = dict(mine.get("population") or {})
            pop["happiness"] = max(0, min(100, int(
                pop.get("happiness", 50) or 50) + AID_HAPPINESS))
            rec.update(status="aid", decided_at=iso_utc(utcnow()),
                       aid_gold=amount)
            calls[uid] = rec
            return {"status": "ok", "amount": amount}, [
                ("update", "civilizations", uid,
                 {"resources": my_res, "population": pop}),
                ("update", "civilizations", leader_id,
                 {"resources": lead_res}),
                ("update", "alliance_wars", str(war_id),
                 {"call_to_arms": calls})]

        ok, result = db.transact_documents(
            [("alliance_wars", str(war_id)),
             ("civilizations", uid), ("civilizations", leader_id)],
            mutator)
        if not ok or not result or result.get("status") != "ok":
            return {"status": "error",
                    "reason": (result or {}).get("status") or "failed"}
        bump_relation(db, uid, leader_id, 2)
        head = _theatre.headline(
            "aid", atk=atk_name, dfn=dfn_name, nation=nation,
            amount=amount, seed=f"aid:{war_id}:{uid}")
        _aw.append_war_log(db, war_id, "aid", head, actor_id=uid)
        return {"status": "ok", "choice": "aid", "amount": amount,
                "headline": head,
                "text": f"💰 **{nation}** sends **{amount:,} gold** "
                        f"to **{leader_civ.get('name') or 'the leader'}**"
                        f" — +{AID_HAPPINESS} happiness, alliance "
                        "standing up. The war chest thanks you."}

    if choice == "neutral":
        _bump_happiness(db, uid, NEUTRAL_HAPPINESS)
        bump_relation(db, uid, leader_id, -2)
        return finish(
            "neutral", "neutral",
            text=f"🕊️ **{nation}** stays neutral "
                 f"({NEUTRAL_HAPPINESS} happiness, alliance standing "
                 "down a notch — no ruin, but they noticed). "
                 "`.livewar` still lets you watch.")
    return {"status": "error", "reason": "bad_choice"}


def build_call_to_arms(db, aw, member_id, claim=True):
    """Build one member's call-to-arms, reusable outside any ctx.

    This is the entry point for bot-triggered alliance wars
    (bot.ai_agents): after declare_alliance_war /
    bot_declare_alliance_war, call this per player member and send
    ``text`` with ``view_factory()`` to whatever channel the agent
    announces in. Returns None when the member isn't a callable
    player target (leader/bot/non-member) or — with claim=True,
    the default — was already called/decided (anti-spam record on
    the alliance_wars doc). claim=False is a pure preview.

    Returns {uid, side, leader_id, nation, already_joined, text,
    view_factory} where view_factory() -> CallToArmsView (fresh
    author-only buttons; imported lazily so this module stays
    Discord-free for pure-logic callers/tests)."""
    from bot import war_theatre as _theatre
    member_id = str(member_id)
    targets = call_to_arms_targets(db, aw)
    target = next((t for t in targets if t["uid"] == member_id),
                  None)
    if target is None:
        return None
    if not target["already_joined"]:
        # No joined list passed (bot-agent path): ask the coalition
        # machinery whether auto-join already piled them in, so
        # they get Rally/aid, never a duplicate Join.
        try:
            from bot import coalition as _coal
            target["already_joined"] = _coal.side_principal(
                {"id": str(aw["war_id"]),
                 "attacker_id": aw.get("attacker_leader_id"),
                 "defender_id": aw.get("defender_leader_id")},
                _coal.active_coalitions(db, aw["war_id"]),
                member_id) == target["leader_id"]
        except Exception:
            logger.exception("call-to-arms joined check failed")
    if claim and not claim_call_to_arms(db, aw["war_id"], target):
        return None
    atk, dfn = aw.get("attacker_pact_name"), \
        aw.get("defender_pact_name")
    if target["already_joined"]:
        ask = ("You're already in the fight — **Rally** for "
               "standing, or **Send aid** (10% of your gold, "
               f"cap {AID_CAP_GOLD:,}) to your leader.")
    else:
        ask = ("**Join war** as a co-belligerent, **Send aid** "
               f"(10% of your gold, cap {AID_CAP_GOLD:,}) to your "
               "leader, or **Stay neutral** (small standing hit).")
    text = (f"<@{target['uid']}> ⚔️ **THE GREAT {atk}–{dfn} WAR "
            f"NEEDS YOU, {target['nation']}!**\n{ask}\n"
            + _theatre.headline(
                "declaration", atk=atk, dfn=dfn,
                seed=f"cta:{aw['war_id']}:{target['uid']}")
            + "\n📺 Watch it live: `.livewar`")

    def view_factory():
        from bot.commands.war_depth import CallToArmsView
        return CallToArmsView(db, target["uid"], aw["war_id"],
                              target["already_joined"])

    return {**target, "text": text, "view_factory": view_factory}
