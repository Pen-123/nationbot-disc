"""Public pact-leader roster for GET /leaders + /api/leaders.

Read-only view over the same data `.pact discuss` uses: every pact
and its leader (bot or human), the deterministic personality from
bot.pact_discussion.personality_for, the leader's greeting voice,
member count, the latest discussion log entries per pact
(pact_discussions) and aggregate leader-memory counters /
relationship (pact_leader_memory).  Memory is aggregated across
members — member (and leader) ids are never exposed.  Every scan
is bounded; quota errors propagate so the dashboard can serve its
quota notice instead of a fake-empty roster.
"""
import logging

logger = logging.getLogger(__name__)

PACT_CAP = 200            # pacts listed at most
DISCUSSION_SCAN_CAP = 500  # newest pact_discussions scanned
MEMORY_SCAN_CAP = 500      # newest pact_leader_memory scanned
RECENT_PER_PACT = 3        # latest discussions kept per pact
LOG_PER_DISCUSSION = 5     # log entries kept per discussion
LOG_FLAT_CAP = 8           # flattened discussion_log entries

_COUNTER_KEYS = ("discussions", "accepted", "declined",
                 "countered", "executed", "messages")
_TRAIT_KEYS = ("aggression", "generosity", "caution", "pride",
               "pragmatism")


def _str(value, default=""):
    return value.strip() if isinstance(value, str) and value.strip() \
        else default


def _int(value, default=0):
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _scan(db, collection, cap, order_field=None):
    """(docs, ok): bounded collection scan, newest first when an
    order field is given.  Quota errors re-raise (dashboard quota
    notice); other failures degrade to ([], False)."""
    from bot.quota import is_quota_error
    try:
        query = db.client.collection(collection)
        if order_field:
            try:
                query = query.order_by(
                    order_field, direction="DESCENDING").limit(cap)
            except Exception:
                query = db.client.collection(collection)
        docs = []
        for doc in query.stream():
            data = doc.to_dict()
            if not isinstance(data, dict):
                continue
            data = dict(data)
            data["id"] = str(doc.id)
            docs.append(data)
            if len(docs) >= cap:
                break
        return docs, True
    except Exception as exc:
        if is_quota_error(exc):
            raise
        logger.exception("leaders %s scan failed", collection)
        return [], False


def _ts(value):
    return value.strip() if isinstance(value, str) else ""


def _who(entry, discussion):
    """Log author label with ids scrubbed: the core falls back to
    the raw member id when a nation name is missing."""
    who = _str((entry or {}).get("who"), "leader")
    ids = {str(discussion.get("member_id") or ""),
           str(discussion.get("leader_id") or "")}
    if who in ids or who.isdigit() or who.startswith("bot:"):
        return "member" if who == str(
            discussion.get("member_id") or "") else "leader"
    return who[:80]


def _discussion_view(discussion):
    log = []
    for entry in (discussion.get("log") or [])[-LOG_PER_DISCUSSION:]:
        if isinstance(entry, dict):
            log.append({
                "at": _ts(entry.get("at")),
                "who": _who(entry, discussion),
                "text": _str(entry.get("text"))[:500],
            })
        elif isinstance(entry, str) and entry.strip():
            log.append({"at": "", "who": "leader",
                        "text": entry.strip()[:500]})
    return {
        "topic": _str(discussion.get("topic"), "message"),
        "status": _str(discussion.get("status")),
        "reply": _str(discussion.get("reply"))[:600],
        "created_at": _ts(discussion.get("created_at")),
        "log": log,
    }


def _memory_aggregate(rows):
    counters = {key: 0 for key in _COUNTER_KEYS}
    relationships = []
    grievances = 0
    promises = {"made": 0, "kept": 0, "broken": 0, "blocked": 0}
    for row in rows:
        stored = row.get("counters")
        if isinstance(stored, dict):
            for key in _COUNTER_KEYS:
                counters[key] += max(0, _int(stored.get(key)))
        if isinstance(row.get("relationship"), (int, float)) \
                and not isinstance(row.get("relationship"), bool):
            relationships.append(max(-100, min(
                100, _int(row.get("relationship")))))
        if isinstance(row.get("grievances"), list):
            grievances += len(row["grievances"])
        if isinstance(row.get("promises"), list):
            for promise in row["promises"]:
                if isinstance(promise, dict) \
                        and promise.get("status") in promises:
                    promises[promise["status"]] += 1
    return {
        "records": len(rows),
        "counters": counters,
        "relationship": {
            "average": (round(sum(relationships)
                              / len(relationships), 1)
                        if relationships else None),
            "min": min(relationships) if relationships else None,
            "max": max(relationships) if relationships else None,
            "samples": len(relationships),
        },
        "grievances": grievances,
        "promises": promises,
    }


def _greeting(leader_civ, pact_name):
    """The leader's in-character greeting voice (same table the
    discussion core opens with), addressed to a visiting member."""
    from bot import pact_discussion as _pd
    voice = getattr(_pd, "_voice", None)
    template = "Speak. {pact} is listening."
    if voice is not None:
        try:
            template = voice(leader_civ)[0]
        except Exception:
            logger.exception("leader greeting voice failed")
    try:
        return template.format(
            leader=_str(leader_civ.get("name"), "leader"),
            member="friend", pact=pact_name)
    except (KeyError, IndexError, ValueError):
        return template


def empty_payload(database_available=False):
    return {"leaders": [], "count": 0, "bot_count": 0,
            "human_count": 0,
            "database_available": bool(database_available)}


def build(db):
    """{leaders, count, bot_count, human_count,
    database_available} — one entry per pact, AI leaders first,
    then biggest pacts.  Never raises except on quota."""
    if db is None:
        return empty_payload(False)
    from bot import pact_discussion as _pd
    from bot import pacts as _pacts

    pact_rows, pacts_ok = _scan(db, _pacts.COLLECTION, PACT_CAP)
    if not pacts_ok:
        return empty_payload(False)
    discussion_rows, _disc_ok = _scan(
        db, _pd.COLLECTION, DISCUSSION_SCAN_CAP,
        order_field="created_at")
    memory_rows, _mem_ok = _scan(
        db, _pd.MEMORY_COLLECTION, MEMORY_SCAN_CAP,
        order_field="updated_at")

    civs_by_id = {}
    try:
        for civ in db.get_all_civilizations() or []:
            if isinstance(civ, dict) and civ.get("user_id"):
                civs_by_id[str(civ["user_id"])] = civ
    except Exception as exc:
        from bot.quota import is_quota_error
        if is_quota_error(exc):
            raise
        logger.exception("leaders civ lookup failed")

    # Latest discussions per pact (scan is newest-first; sort
    # defensively in case the order_by fallback streamed unordered).
    discussion_rows.sort(
        key=lambda d: _ts(d.get("created_at")), reverse=True)
    discussions_by_pact = {}
    for row in discussion_rows:
        bucket = discussions_by_pact.setdefault(
            str(row.get("pact_id") or ""), [])
        if len(bucket) < RECENT_PER_PACT:
            bucket.append(_discussion_view(row))

    memory_by_pact = {}
    for row in memory_rows:
        memory_by_pact.setdefault(
            str(row.get("pact_id") or ""), []).append(row)

    leaders = []
    for pact in pact_rows:
        pact_id = str(pact.get("id") or "")
        pact_name = _str(pact.get("name"), "Unnamed pact")[:120]
        leader_id = str(pact.get("leader_id") or "")
        leader_civ = dict(civs_by_id.get(leader_id) or {})
        if not leader_civ and leader_id:
            # Leader missing from the bulk snapshot (deleted civ /
            # stale cache): one bounded doc read before giving up.
            try:
                leader_civ = dict(
                    db.get_civilization(leader_id) or {})
            except Exception as exc:
                from bot.quota import is_quota_error
                if is_quota_error(exc):
                    raise
                leader_civ = {}
        leader_civ["user_id"] = leader_id
        is_bot = bool(leader_civ.get("is_bot"))
        leader_name = _str(leader_civ.get("name"),
                           "Unknown leader")[:120]
        personality = _pd.personality_for(leader_civ, pact_id)
        tier = personality.get("tier") if is_bot else None
        ideology = _str(leader_civ.get("ideology")).lower() or None
        members = pact.get("members")
        member_count = len(members) if isinstance(members, list) \
            else 0
        recent = discussions_by_pact.get(pact_id, [])
        flat_log = []
        for discussion in recent:
            for entry in discussion["log"]:
                flat_log.append({**entry,
                                 "topic": discussion["topic"],
                                 "status": discussion["status"]})
        leaders.append({
            "pact_id": pact_id,
            "pact_name": pact_name,
            "member_count": member_count,
            "leader": {
                "name": leader_name,
                "is_bot": is_bot,
                "kind": "bot" if is_bot else "human",
                "tier": tier,
                "ideology": ideology,
            },
            "personality": personality,
            "traits": [{
                "name": key,
                "value": personality.get(key),
                "pct": int(round(
                    float(personality.get(key) or 0) * 100)),
            } for key in _TRAIT_KEYS],
            "greeting": _greeting(leader_civ, pact_name),
            "recent_discussions": recent,
            "discussion_log": flat_log[-LOG_FLAT_CAP:],
            "memory": _memory_aggregate(
                memory_by_pact.get(pact_id, [])),
        })

    leaders.sort(key=lambda row: (
        not row["leader"]["is_bot"], -row["member_count"],
        row["pact_name"].casefold()))
    return {
        "leaders": leaders,
        "count": len(leaders),
        "bot_count": sum(1 for row in leaders
                         if row["leader"]["is_bot"]),
        "human_count": sum(1 for row in leaders
                           if not row["leader"]["is_bot"]),
        "database_available": True,
    }
