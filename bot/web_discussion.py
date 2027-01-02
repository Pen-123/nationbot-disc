"""Authenticated /app pact-discussion endpoint logic.

Same core as Discord (bot.pact_discussion): open, topic proposals,
bot-leader judgement, human-leader accept/decline, counterattack
plan view/accept/counter-propose.  The dashboard route enforces
login + CSRF + same-origin + rate limit (web/dashboard.py
_attack_gate); this module validates the payload and never trusts
client odds/terms — plans and proposals are rebuilt server-side.
A member confirming their own counterattack launches the real
`.attack` through bot.web_commands (all guards/cooldown rerun);
a leader accepting someone else's plan executes the non-attack
steps and leaves the attack as an order for the member.
"""
import logging

logger = logging.getLogger(__name__)

ACTIONS = ("open", "create", "confirm", "cancel", "counter",
           "decide")
_MAX_TEXT = 500


class WebDiscussionError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.message = message
        self.status = status


def _int(value, default=0, lo=None, hi=None):
    try:
        out = int(value)
    except (TypeError, ValueError):
        out = default
    if lo is not None:
        out = max(lo, out)
    if hi is not None:
        out = min(hi, out)
    return out


def _open_payload(db, user_id):
    from bot import pact_discussion as _pd
    data = _pd.open_discussion(db, user_id)
    if data.get("error"):
        return {"ok": False, "error": data["error"],
                "text": data.get("text"),
                "pending_for_leader": [
                    _pd.discussion_view(d) for d in
                    data.get("pending_for_leader") or []]}
    memory = data.get("memory") or {}
    leader = data.get("leader") or {}
    return {
        "ok": True,
        "pact": {"id": str(data["pact"].get("id")),
                 "name": data["pact"].get("name"),
                 "leader_id": str(data["pact"].get("leader_id")),
                 "members": [str(m) for m in
                             data["pact"].get("members") or []]},
        "leader": {"id": str(leader.get("user_id")),
                   "name": leader.get("name"),
                   "is_bot": bool(leader.get("is_bot")),
                   "ideology": leader.get("ideology"),
                   "bot_tier": leader.get("bot_tier")},
        "member": {"id": user_id,
                   "name": (data.get("member") or {}).get("name")},
        "greeting": data.get("greeting"),
        "threshold": data.get("threshold"),
        "memory": {
            "relationship": memory.get("relationship"),
            "personality": memory.get("personality"),
            "grievances": (memory.get("grievances") or [])[-5:],
            "promises": (memory.get("promises") or [])[-5:],
            "counters": memory.get("counters"),
            "recent_log": (memory.get("recent_log") or [])[-5:],
        },
        "rivals": [{"name": r.get("name"),
                    "at_war": bool(r.get("at_war")),
                    "members": len(r.get("members") or [])}
                   for r in (data.get("rivals") or [])[:25]],
        "pending_for_member": [
            _pd.discussion_view(d) for d in
            data.get("pending_for_member") or []],
        "pending_for_leader": [
            _pd.discussion_view(d) for d in
            data.get("pending_for_leader") or []],
    }


def _result_payload(result):
    from bot import pact_discussion as _pd
    if result.get("error"):
        raise WebDiscussionError(
            result.get("text") or "Discussion failed.",
            status=404 if result["error"] == "not_found" else 400)
    discussion = result.get("discussion") or result
    return {"ok": True, "status": result.get("status")
            or discussion.get("status"),
            "text": result.get("text"),
            "steps": result.get("steps") or discussion.get("steps")
            or [],
            "discussion": _pd.discussion_view(discussion)}


def handle(db, civ_manager, user, payload, bot=None, loop=None):
    """One discussion action for the logged-in web user."""
    from bot import pact_discussion as _pd
    if not isinstance(payload, dict):
        raise WebDiscussionError("JSON object required")
    action = str(payload.get("action") or "open").lower()
    if action not in ACTIONS:
        raise WebDiscussionError(
            f"action must be one of {', '.join(ACTIONS)}")
    user_id = str(user["user_id"])
    if not db.get_civilization(user_id):
        raise WebDiscussionError(
            "You need a civilization first — run .start in "
            "Discord.", status=404)

    if action == "open":
        return _open_payload(db, user_id)

    if action == "create":
        topic = str(payload.get("topic") or "").lower()
        if topic not in _pd.TOPICS:
            raise WebDiscussionError(
                f"topic must be one of {', '.join(_pd.TOPICS)}")
        discussion = _pd.create_proposal(
            db, user_id, topic,
            target=str(payload.get("target") or "")[:120],
            gold=_int(payload.get("gold"), 0, 0, _pd.AID_GOLD_CAP),
            soldiers=_int(payload.get("soldiers"), 0, 0,
                          _pd.AID_SOLDIER_CAP),
            give=bool(payload.get("give")),
            intensity=(_int(payload.get("intensity"), 5, 1, 10)
                       if payload.get("intensity") is not None
                       else None),
            message=str(payload.get("message") or "")[:_MAX_TEXT],
            aid_gold=(_int(payload.get("aid_gold"), 0, 0,
                           _pd.AID_GOLD_CAP)
                      if payload.get("aid_gold") is not None else None),
            timing=(payload.get("timing")
                    if payload.get("timing") in ("now",
                                                  "after_recruit")
                    else None))
        if discussion.get("error"):
            raise WebDiscussionError(
                discussion.get("text") or "Discussion failed.")
        # Optional LLM rephrase (env-gated, hard-capped in core).
        if discussion.get("leader_is_bot"):
            discussion = dict(discussion)
            discussion["reply"] = _pd.llm_rephrase(
                discussion.get("reply") or "",
                f"{discussion.get('pact_name')} {topic} discussion")
        return _result_payload(discussion)

    discussion_id = str(payload.get("discussion_id") or "")[:64]
    if not discussion_id:
        raise WebDiscussionError("discussion_id required")

    def _attack_fn(request):
        """Member's own real .attack via the web command centre."""
        from bot import web_commands
        result = web_commands.run(
            db, civ_manager, user, "attack",
            f"{request['target_name']} {request['level']} "
            f"{request.get('tactic') or 'flank'}",
            bot=bot, loop=loop)
        text = result.get("text") or ""
        blocked = any(marker in text for marker in (
            "❌", "⛔", "🕊️", "🤝", "⏳", "🎭"))
        return (not blocked and bool(result.get("ok"))), \
            text[:900] or "⚔️ Attack launched."

    if action == "confirm":
        return _result_payload(_pd.confirm_execution(
            db, discussion_id, user_id, attack_fn=_attack_fn))
    if action == "cancel":
        return _result_payload(_pd.cancel_accepted(
            db, discussion_id, user_id))
    if action == "counter":
        discussion = _pd.get_discussion(db, discussion_id)
        if not discussion:
            raise WebDiscussionError("Discussion gone.", status=404)
        plan = discussion.get("plan") or {}
        proposal = discussion.get("proposal") or {}
        intensity = plan.get("intensity")
        if payload.get("intensity_delta") is not None and intensity:
            intensity = max(1, min(10, intensity + _int(
                payload.get("intensity_delta"), 0, -9, 9)))
        aid_gold = plan.get("aid_gold")
        if payload.get("aid_mult") is not None and aid_gold is not None:
            try:
                aid_gold = int(aid_gold * float(payload["aid_mult"]))
            except (TypeError, ValueError):
                pass
        gold = proposal.get("gold")
        if payload.get("gold_mult") is not None and gold:
            try:
                gold = int(gold * float(payload["gold_mult"]))
            except (TypeError, ValueError):
                pass
        new = _pd.counter_propose(
            db, discussion_id, user_id, intensity=intensity,
            aid_gold=aid_gold,
            target=str(payload.get("target") or "")[:120],
            gold=gold)
        if new.get("error"):
            raise WebDiscussionError(
                new.get("text") or "Counter-propose failed.")
        return _result_payload(new)
    # decide: human leader accept/decline.  Attack step is the
    # member's to launch, so no attack_fn here (ordered step).
    accept = bool(payload.get("accept"))
    return _result_payload(_pd.decide_human(
        db, discussion_id, user_id, accept))
