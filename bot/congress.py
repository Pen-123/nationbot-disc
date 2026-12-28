"""World Congress (roadmap Next, Round 4 2026-12-28).

UN-style, HOI4-simple: one resolution at a time, weighted votes
(1 + provinces//10, cap 5; bots vote 1 each), bot nations vote
immediately by interest (war enemies vote yes on punishment,
pact-mates vote no, the rest lean by resolution type), players
vote with ``.congress vote yes|no``. A resolution passes at
yes-weight >= 8 with yes > no, fails at no-weight >= 8 with
no >= yes, or is decided by majority after 24h (checked lazily
on any .congress use — no background task needed).

Resolutions:
  * sanctions — target fined 5% of gold (cap 2,000) into the
    Congress fund + happiness −10
  * embargo   — every yes-voter embargoes the target (free,
    congress-mandated; blocks trade routes/deals as usual)
  * aid       — target receives up to 1,000 gold from the fund
  * condemn   — target happiness −5, proposer +3

Storage: ``congress/current`` (proposal + votes) and
``congress/fund`` ({gold}). No civ shape change beyond the
existing embargoes list / resources / population fields.
"""
import hashlib
from datetime import datetime, timedelta, timezone

PROPOSE_COST = 100
PROPOSE_COOLDOWN_HOURS = 24
RESOLUTION_HOURS = 24
PASS_WEIGHT = 8
SANCTIONS_PCT = 0.05
SANCTIONS_CAP = 2000
AID_MAX = 1000

RESOLUTIONS = {
    "sanctions": {"emoji": "🚫", "label": "Sanctions",
                  "blurb": "fine 5% of their gold (cap 2,000, "
                           "into the Congress fund), happiness −10"},
    "embargo": {"emoji": "⛔", "label": "Embargo",
                "blurb": "every yes-voter embargoes them "
                         "(trade blocked, free)"},
    "aid": {"emoji": "🕊️", "label": "Aid package",
            "blurb": "up to 1,000 gold from the Congress fund"},
    "condemn": {"emoji": "📢", "label": "Condemnation",
                "blurb": "their happiness −5, proposer's +3"},
}
ALIASES = {"sanction": "sanctions", "embargoes": "embargo",
           "help": "aid", "condemnation": "condemn"}


def normalize_resolution(raw):
    raw = str(raw or "").strip().lower()
    raw = ALIASES.get(raw, raw)
    return raw if raw in RESOLUTIONS else None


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


def vote_weight(civ):
    """Bigger nations, bigger voice: 1 + provinces//10, cap 5.
    Bots always weigh 1 so players decide close votes."""
    civ = civ or {}
    if civ.get("is_bot"):
        return 1
    return min(5, 1 + len(civ.get("owned_territories") or []) // 10)


def tally(proposal):
    votes = (proposal or {}).get("votes") or {}
    yes = sum(int(v.get("weight", 1)) for v in votes.values()
              if v.get("vote") == "yes")
    no = sum(int(v.get("weight", 1)) for v in votes.values()
             if v.get("vote") == "no")
    return yes, no


def _doc(db, doc_id):
    try:
        snap = db.client.collection("congress").document(doc_id).get()
        return (snap.to_dict() or {}) if snap.exists else {}
    except Exception:
        return {}


def fund_gold(db):
    return int(_num(_doc(db, "fund").get("gold")))


def current(db):
    doc = _doc(db, "current")
    return doc if doc.get("status") == "open" else None


def _bot_vote(bot_civ, resolution, target_id, war_enemies,
              pact_mates, proposal_seed):
    """Deterministic bot interest vote: 'yes' / 'no' / None."""
    uid = str(bot_civ.get("user_id"))
    if uid == str(target_id):
        return "no"
    if resolution in ("sanctions", "embargo", "condemn"):
        if uid in war_enemies:
            return "yes"
        if uid in pact_mates:
            return "no"
        lean = 0.35 if resolution == "condemn" else 0.25
    else:  # aid: bots like helping the small / war-torn
        if uid in pact_mates:
            return "yes"
        lean = 0.45
    digest = hashlib.sha256(
        f"{proposal_seed}:{uid}:{resolution}".encode()).digest()
    roll = int.from_bytes(digest[:4], "big") / 2**32
    if roll < lean:
        return "yes"
    if roll > 0.85:
        return "no"
    return None


def _relations(db, target_id):
    """(war_enemy_ids, pact_mate_ids) for bot voting."""
    enemies, mates = set(), set()
    try:
        for war in db.get_wars(status="ongoing",
                               resolve_names=False) or []:
            a, d = str(war.get("attacker_id")), \
                str(war.get("defender_id"))
            if a == str(target_id):
                enemies.add(d)
            elif d == str(target_id):
                enemies.add(a)
    except Exception:
        pass
    try:
        from bot import pacts as _pacts
        pact = _pacts.pact_for(db, target_id)
        if pact:
            mates = {str(m) for m in pact.get("members") or []}
    except Exception:
        pass
    return enemies, mates


def propose(db, proposer_id, resolution, target_id, now=None):
    """Open a resolution. Proposer pays PROPOSE_COST and auto-votes
    yes; bots vote immediately. May pass/fail on the spot."""
    now = _now(now)
    proposer_id, target_id = str(proposer_id), str(target_id)
    resolution = normalize_resolution(resolution)
    if resolution is None:
        return {"status": "error", "reason": "bad_resolution"}
    if proposer_id == target_id and resolution != "aid":
        return {"status": "error", "reason": "self_target"}
    settle_expired(db, now=now)
    if current(db):
        return {"status": "error", "reason": "already_open"}
    proposer = db.get_civilization(proposer_id)
    target = db.get_civilization(target_id)
    if not proposer or not target:
        return {"status": "error", "reason": "no_civ"}
    last = _parse(proposer.get("congress_last_proposal_at"))
    if last and now - last < timedelta(hours=PROPOSE_COOLDOWN_HOURS):
        return {"status": "error", "reason": "cooldown",
                "ready_at": _iso(last + timedelta(
                    hours=PROPOSE_COOLDOWN_HOURS))}
    if resolution == "aid" and fund_gold(db) < 100:
        return {"status": "error", "reason": "empty_fund",
                "fund": fund_gold(db)}
    seed = f"{proposer_id}:{target_id}:{_iso(now)}"
    votes = {proposer_id: {"vote": "yes",
                           "weight": vote_weight(proposer),
                           "name": proposer.get("name")}}
    enemies, mates = _relations(db, target_id)
    for civ in db.get_all_civilizations() or []:
        if not civ.get("is_bot"):
            continue
        uid = str(civ.get("user_id"))
        if uid in votes:
            continue
        vote = _bot_vote(civ, resolution, target_id, enemies,
                         mates, seed)
        if vote:
            votes[uid] = {"vote": vote, "weight": 1,
                          "name": civ.get("name")}
    proposal = {
        "status": "open", "resolution": resolution,
        "proposer_id": proposer_id,
        "proposer_name": proposer.get("name"),
        "target_id": target_id, "target_name": target.get("name"),
        "votes": votes, "created_at": _iso(now),
        "expires_at": _iso(now + timedelta(hours=RESOLUTION_HOURS)),
    }
    # One transaction: re-check no open resolution / cooldown /
    # funds, charge the proposer, stamp cooldown, open proposal —
    # two simultaneous proposers can't both pay for one slot.
    def _open(docs):
        live = docs[("congress", "current")] or {}
        if live.get("status") == "open":
            return {"status": "error", "reason": "already_open"}, []
        civ = docs[("civilizations", proposer_id)] or {}
        last_at = _parse(civ.get("congress_last_proposal_at"))
        if last_at and now - last_at < timedelta(
                hours=PROPOSE_COOLDOWN_HOURS):
            return {"status": "error", "reason": "cooldown",
                    "ready_at": _iso(last_at + timedelta(
                        hours=PROPOSE_COOLDOWN_HOURS))}, []
        resources = dict(civ.get("resources") or {})
        gold = int(_num(resources.get("gold")))
        if gold < PROPOSE_COST:
            return {"status": "error", "reason": "insufficient",
                    "gold": gold}, []
        resources["gold"] = gold - PROPOSE_COST
        return {"status": "ok"}, [
            ("update", "civilizations", proposer_id,
             {"resources": resources,
              "congress_last_proposal_at": _iso(now)}),
            ("set", "congress", "current", proposal)]

    ok, opened = db.transact_documents(
        [("civilizations", proposer_id), ("congress", "current")],
        _open)
    if not ok or not opened or opened.get("status") != "ok":
        return opened or {"status": "error", "reason": "failed"}
    outcome = _maybe_decide(db, now=now)
    return {"status": "ok", "proposal": current(db) or proposal,
            "outcome": outcome, "yes": tally(proposal)[0],
            "no": tally(proposal)[1]}


def vote(db, user_id, choice, now=None):
    now = _now(now)
    user_id = str(user_id)
    choice = str(choice or "").strip().lower()
    if choice not in ("yes", "no"):
        return {"status": "error", "reason": "bad_vote"}
    settle_expired(db, now=now)
    proposal = current(db)
    if not proposal:
        return {"status": "error", "reason": "none_open"}
    civ = db.get_civilization(user_id)
    if not civ:
        return {"status": "error", "reason": "no_civ"}
    votes = dict(proposal.get("votes") or {})
    votes[user_id] = {"vote": choice, "weight": vote_weight(civ),
                      "name": civ.get("name")}
    proposal["votes"] = votes
    db.client.collection("congress").document("current") \
        .set(proposal)
    outcome = _maybe_decide(db, now=now)
    yes, no = tally(proposal)
    return {"status": "ok", "choice": choice, "yes": yes, "no": no,
            "outcome": outcome, "proposal": proposal}


def _maybe_decide(db, now=None, force=False):
    """Pass/fail check. Returns outcome dict or None if still open.
    force=True (expiry): majority of cast weight decides, ties fail."""
    now = _now(now)
    proposal = current(db)
    if not proposal:
        return None
    yes, no = tally(proposal)
    if force:
        passed = yes > no and yes + no >= 3
    elif yes >= PASS_WEIGHT and yes > no:
        passed = True
    elif no >= PASS_WEIGHT and no >= yes:
        passed = False
    else:
        return None
    effect = _apply_effect(db, proposal) if passed else ""
    closed = {**proposal, "status": "passed" if passed else "failed",
              "closed_at": _iso(now), "effect": effect,
              "yes_weight": yes, "no_weight": no}
    db.client.collection("congress").document("current").set(closed)
    db.invalidate_bulk_cache("civilizations")
    return {"passed": passed, "yes": yes, "no": no,
            "effect": effect, "proposal": closed}


def settle_expired(db, now=None):
    now = _now(now)
    proposal = current(db)
    if not proposal:
        return None
    expires = _parse(proposal.get("expires_at"))
    if expires and expires <= now:
        return _maybe_decide(db, now=now, force=True)
    return None


def _adjust_civ(db, uid, gold_delta=0, happiness_delta=0):
    civ = db.get_civilization(str(uid))
    if not civ:
        return 0
    updates = {}
    moved = 0
    if gold_delta:
        resources = dict(civ.get("resources") or {})
        before = int(_num(resources.get("gold")))
        resources["gold"] = max(0, before + gold_delta)
        moved = resources["gold"] - before
        updates["resources"] = resources
    if happiness_delta:
        population = dict(civ.get("population") or {})
        population["happiness"] = max(-100, min(100, int(_num(
            population.get("happiness"), 50)) + happiness_delta))
        updates["population"] = population
    if updates:
        db.update_civilization(str(uid), updates)
    return moved


def _apply_effect(db, proposal):
    resolution = proposal["resolution"]
    target_id = str(proposal["target_id"])
    target_name = proposal.get("target_name") or "the target"
    if resolution == "sanctions":
        target = db.get_civilization(target_id) or {}
        gold = int(_num((target.get("resources") or {}).get("gold")))
        fine = min(SANCTIONS_CAP, int(gold * SANCTIONS_PCT))
        moved = _adjust_civ(db, target_id, gold_delta=-fine,
                            happiness_delta=-10)
        fund = fund_gold(db) - moved  # moved is negative
        db.client.collection("congress").document("fund") \
            .set({"gold": fund})
        return (f"🚫 **Sanctions on {target_name}:** fined "
                f"**{-moved:,} gold** into the Congress fund "
                f"(now {fund:,}), happiness −10.")
    if resolution == "embargo":
        from bot import trade_routes as _tr
        imposed = []
        for uid, entry in (proposal.get("votes") or {}).items():
            if entry.get("vote") != "yes" or uid == target_id:
                continue
            civ = db.get_civilization(uid)
            if not civ:
                continue
            embargoes = _tr.embargoes_of(civ)
            if target_id in embargoes \
                    or len(embargoes) >= _tr.MAX_EMBARGOES:
                continue
            embargoes[target_id] = {
                "since": _iso(_now(None)),
                "last_upkeep_at": _iso(_now(None)),
                "congress": True}
            db.update_civilization(
                uid, {"embargoes": _tr._embargo_list(embargoes)})
            imposed.append(civ.get("name"))
        return (f"⛔ **Congress embargo on {target_name}:** "
                f"{len(imposed)} nation(s) now embargo them "
                f"({', '.join(imposed[:6])}"
                f"{'…' if len(imposed) > 6 else ''}). "
                "Trade routes/deals with them are blocked.")
    if resolution == "aid":
        amount = min(AID_MAX, fund_gold(db))
        if amount <= 0:
            return "🕊️ Aid passed but the Congress fund is empty."
        _adjust_civ(db, target_id, gold_delta=amount,
                    happiness_delta=5)
        db.client.collection("congress").document("fund") \
            .set({"gold": fund_gold(db) - amount})
        return (f"🕊️ **Aid to {target_name}:** +**{amount:,} "
                "gold** from the Congress fund, happiness +5.")
    if resolution == "condemn":
        _adjust_civ(db, target_id, happiness_delta=-5)
        _adjust_civ(db, proposal["proposer_id"], happiness_delta=3)
        return (f"📢 **{target_name} condemned** by the World "
                "Congress — happiness −5.")
    return ""


def status_text(db, now=None):
    """HOI4-style congress screen lines for .congress."""
    settle_expired(db, now=now)
    lines = [f"🏛️ **World Congress** · fund **{fund_gold(db):,} "
             "gold** (sanctions fill it, aid spends it)"]
    proposal = current(db)
    if not proposal:
        last = _doc(db, "current")
        if last.get("status") in ("passed", "failed"):
            spec = RESOLUTIONS.get(last.get("resolution"), {})
            lines.append(
                f"Last: {spec.get('emoji', '')} "
                f"{spec.get('label', '')} vs "
                f"**{last.get('target_name')}** — "
                f"**{last['status']}** "
                f"({last.get('yes_weight', 0)}–"
                f"{last.get('no_weight', 0)}).")
            if last.get("effect"):
                lines.append(last["effect"])
        lines.append(
            "No resolution open. Propose one (100 gold): "
            "`.congress propose sanctions <nation>` · "
            "`embargo` · `aid` · `condemn`")
        return lines
    spec = RESOLUTIONS[proposal["resolution"]]
    yes, no = tally(proposal)
    total = max(1, yes + no)
    bar = "🟩" * round(14 * yes / total) \
        + "🟥" * (14 - round(14 * yes / total))
    lines.append(
        f"{spec['emoji']} **{spec['label']}** vs "
        f"**{proposal['target_name']}** "
        f"(proposed by {proposal.get('proposer_name')})\n"
        f"Effect if passed: {spec['blurb']}\n"
        f"🗳️ Yes **{yes}** {bar} No **{no}** "
        f"(passes at {PASS_WEIGHT}+ yes-weight, "
        f"closes {proposal.get('expires_at')} UTC)")
    lines.append("Vote: `.congress vote yes` / `.congress vote no` "
                 "(weight = 1 + provinces/10, cap 5; bots already "
                 "voted by interest).")
    return lines
