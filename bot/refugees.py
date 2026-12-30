"""Refugees (roadmap loop round 1).

War / unrest (happiness < 35) / disaster (active era crisis) drives
a flow of citizens out of a nation to a land neighbour. The host
decides: accept (citizens join, short-term happiness strain, then a
settled workforce bonus to tax/work) or reject (relations hit with
the origin, the flow tries the next neighbour). When the origin is
at peace again, hosted refugees can return home (relations bonus).

State on each civ doc: civ["refugees"] =
{"pending":  [{id, origin_id, origin_name, count, reason,
               created_at, expires_at}],
 "hosted":   [{origin_id, origin_name, count, since, settled}],
 "last_spawn_at": iso | None}
Origin citizens are deducted when the flow spawns and restored on
return; a rejected-everywhere flow dissipates (half make it home).

Triggers: bot tick (bots at war / in crisis), `.refugees` lazy
check for the caller, era-crisis choices flagged `refugees`.
Bots decide in the tick (pure dict mutation, tick diff-write safe).
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

SPAWN_COOLDOWN_HOURS = 12
PENDING_EXPIRY_HOURS = 48
SETTLE_HOURS = 24
MAX_PENDING = 5
UNREST_HAPPINESS = 35
WORKFORCE_CAP = 0.15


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
    st = dict((civ or {}).get("refugees") or {})
    st["pending"] = [p for p in (st.get("pending") or [])
                     if isinstance(p, dict)]
    st["hosted"] = [h for h in (st.get("hosted") or [])
                    if isinstance(h, dict)]
    return st


def neighbours_of(civ, civs):
    """Civs owning a land-adjacent province to civ's territory.
    Falls back to any other civ (island nations) so flows still go
    somewhere. Sorted by name for determinism."""
    from bot import adjacency
    owned = set((civ or {}).get("owned_territories") or [])
    bordering = set()
    for province in owned:
        bordering.update(adjacency.neighbors(province, sea=False))
    bordering -= owned
    uid = str((civ or {}).get("user_id"))
    neighbours, others = [], []
    for other in civs or []:
        oid = str(other.get("user_id"))
        if oid == uid or not other.get("user_id"):
            continue
        if bordering.intersection(other.get("owned_territories")
                                  or []):
            neighbours.append(other)
        elif other.get("owned_territories"):
            others.append(other)
    neighbours.sort(key=lambda c: c.get("name") or "")
    others.sort(key=lambda c: c.get("name") or "")
    return neighbours or others[:3]


def at_war(db, uid):
    try:
        for doc in db.client.collection("wars").stream():
            war = doc.to_dict() or {}
            if war.get("result") != "ongoing":
                continue
            if str(uid) in (str(war.get("attacker_id")),
                            str(war.get("defender_id"))):
                return True
    except Exception:
        logger.exception("refugees at_war scan failed")
    return False


def spawn_reason(db, civ):
    """'war' | 'unrest' | 'disaster' | None for this civ right now."""
    if not civ:
        return None
    if (civ.get("crisis") or {}).get("id"):
        return "disaster"
    happiness = ((civ.get("population") or {}).get("happiness")
                 or 0)
    if happiness < UNREST_HAPPINESS:
        return "unrest"
    if at_war(db, civ.get("user_id")):
        return "war"
    return None


def flow_count(civ, rng):
    citizens = ((civ or {}).get("population") or {}).get(
        "citizens") or 0
    if citizens < 100:
        return 0
    count = int(citizens * rng.uniform(0.02, 0.08))
    return max(10, min(count, citizens - 50))


def spawn_flow(db, origin_id, reason, rng, now=None, civs=None,
               exclude_host_ids=()):
    """Move citizens out of origin into a neighbour's pending list.
    Returns {status, host_id, host_name, count} or an error dict."""
    now = _now(now)
    origin_id = str(origin_id)
    if civs is None:
        civs = db.get_all_civilizations() or []
    origin = next((c for c in civs
                   if str(c.get("user_id")) == origin_id), None)
    if not origin:
        return {"status": "error", "reason": "no_civilization"}
    st = state_of(origin)
    last = _parse(st.get("last_spawn_at"))
    if last and now - last < timedelta(hours=SPAWN_COOLDOWN_HOURS):
        return {"status": "error", "reason": "cooldown"}
    count = flow_count(origin, rng)
    if count <= 0:
        return {"status": "error", "reason": "too_small"}
    hosts = [h for h in neighbours_of(origin, civs)
             if str(h.get("user_id")) not in exclude_host_ids
             and len(state_of(h)["pending"]) < MAX_PENDING]
    if not hosts:
        return {"status": "error", "reason": "no_host"}
    host = hosts[rng.randrange(len(hosts))] \
        if hasattr(rng, "randrange") else hosts[0]
    host_id = str(host["user_id"])
    flow = {"id": uuid.uuid4().hex[:10], "origin_id": origin_id,
            "origin_name": origin.get("name") or "Unknown",
            "count": count, "reason": reason,
            "created_at": _iso(now),
            "expires_at": _iso(now + timedelta(
                hours=PENDING_EXPIRY_HOURS))}

    def mutator(docs):
        origin_doc = docs[("civilizations", origin_id)]
        host_doc = docs[("civilizations", host_id)]
        if not origin_doc or not host_doc:
            return ({"status": "error", "reason": "gone"}, [])
        o_st = state_of(origin_doc)
        last2 = _parse(o_st.get("last_spawn_at"))
        if last2 and now - last2 < timedelta(
                hours=SPAWN_COOLDOWN_HOURS):
            return ({"status": "error", "reason": "cooldown"}, [])
        population = dict(origin_doc.get("population") or {})
        citizens = population.get("citizens") or 0
        real_count = max(0, min(count, citizens - 50))
        if real_count <= 0:
            return ({"status": "error", "reason": "too_small"}, [])
        population["citizens"] = citizens - real_count
        o_st["last_spawn_at"] = _iso(now)
        h_st = state_of(host_doc)
        flow["count"] = real_count
        h_st["pending"] = (h_st["pending"] + [flow])[-MAX_PENDING:]
        return ({"status": "ok", "host_id": host_id,
                 "host_name": host_doc.get("name"),
                 "count": real_count, "flow": flow},
                [("update", "civilizations", origin_id,
                  {"population": population, "refugees": o_st}),
                 ("update", "civilizations", host_id,
                  {"refugees": h_st})])

    ok, result = db.transact_documents(
        [("civilizations", origin_id), ("civilizations", host_id)],
        mutator)
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    return result


def _bump_relations(civ, other_id, points):
    relations = dict(civ.get("relations") or {})
    relations[str(other_id)] = (relations.get(str(other_id)) or 0) \
        + points
    civ["relations"] = relations
    return relations


def decide(db, host_id, flow_id, accept, now=None, civs=None,
           rng=None):
    """Host accepts/rejects a pending flow. Reject chains the flow
    to another neighbour of the origin when one exists."""
    now = _now(now)
    host_id = str(host_id)
    host = db.get_civilization(host_id)
    if not host:
        return {"status": "error", "reason": "no_civilization"}
    flow = next((p for p in state_of(host)["pending"]
                 if p.get("id") == flow_id), None)
    if flow is None:
        return {"status": "error", "reason": "no_flow"}
    origin_id = str(flow["origin_id"])
    next_host = None
    if not accept:
        if civs is None:
            civs = db.get_all_civilizations() or []
        origin = next((c for c in civs
                       if str(c.get("user_id")) == origin_id), None)
        if origin:
            candidates = [
                h for h in neighbours_of(origin, civs)
                if str(h.get("user_id")) not in (host_id, origin_id)
                and len(state_of(h)["pending"]) < MAX_PENDING]
            if candidates:
                next_host = candidates[0]
    specs = [("civilizations", host_id),
             ("civilizations", origin_id)]
    if next_host is not None:
        specs.append(("civilizations", str(next_host["user_id"])))

    def mutator(docs):
        host_doc = docs[("civilizations", host_id)]
        origin_doc = docs[("civilizations", origin_id)]
        if not host_doc:
            return ({"status": "error", "reason": "gone"}, [])
        h_st = state_of(host_doc)
        real = next((p for p in h_st["pending"]
                     if p.get("id") == flow_id), None)
        if real is None:  # double-click / already decided
            return ({"status": "error", "reason": "no_flow"}, [])
        h_st["pending"] = [p for p in h_st["pending"]
                           if p.get("id") != flow_id]
        count = int(real.get("count") or 0)
        writes = []
        host_updates = {"refugees": h_st}
        result = {"status": "ok", "count": count,
                  "origin_name": real.get("origin_name"),
                  "accepted": bool(accept)}
        if accept:
            population = dict(host_doc.get("population") or {})
            citizens = population.get("citizens") or 0
            strain = min(10, 2 + int(50 * count
                                     / max(1, citizens + count)))
            population["citizens"] = citizens + count
            population["happiness"] = max(
                0, (population.get("happiness") or 0) - strain)
            host_updates["population"] = population
            h_st["hosted"].append({
                "origin_id": origin_id,
                "origin_name": real.get("origin_name"),
                "count": count, "since": _iso(now),
                "settled": False})
            host_updates["relations"] = _bump_relations(
                host_doc, origin_id, 5)
            result["strain"] = strain
            if origin_doc:
                writes.append(("update", "civilizations", origin_id,
                               {"relations": _bump_relations(
                                   origin_doc, host_id, 5)}))
        else:
            host_updates["relations"] = _bump_relations(
                host_doc, origin_id, -10)
            if origin_doc:
                origin_updates = {"relations": _bump_relations(
                    origin_doc, host_id, -10)}
                chained = False
                if next_host is not None:
                    nh_id = str(next_host["user_id"])
                    nh_doc = docs[("civilizations", nh_id)]
                    if nh_doc:
                        nh_st = state_of(nh_doc)
                        if len(nh_st["pending"]) < MAX_PENDING:
                            nh_st["pending"].append(dict(
                                real, id=uuid.uuid4().hex[:10],
                                expires_at=_iso(now + timedelta(
                                    hours=PENDING_EXPIRY_HOURS))))
                            writes.append((
                                "update", "civilizations", nh_id,
                                {"refugees": nh_st}))
                            chained = True
                            result["chained_to"] = nh_doc.get("name")
                if not chained:
                    # Half make it home, the rest scatter.
                    population = dict(
                        origin_doc.get("population") or {})
                    population["citizens"] = (
                        population.get("citizens") or 0) + count // 2
                    origin_updates["population"] = population
                    result["returned_half"] = count // 2
                writes.append(("update", "civilizations", origin_id,
                               origin_updates))
        writes.append(("update", "civilizations", host_id,
                       host_updates))
        return result, writes

    ok, result = db.transact_documents(specs, mutator)
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    return result


def hosted_total(civ):
    return sum(int(h.get("count") or 0)
               for h in state_of(civ)["hosted"])


def workforce_bonus(civ, now=None):
    """0..WORKFORCE_CAP tax/work bonus from hosted refugees.
    Unsettled (<24h) count half; settled count full."""
    now = _now(now)
    citizens = ((civ or {}).get("population") or {}).get(
        "citizens") or 0
    if citizens <= 0:
        return 0.0
    effective = 0.0
    for entry in state_of(civ)["hosted"]:
        since = _parse(entry.get("since"))
        settled = entry.get("settled") or (
            since and now - since >= timedelta(hours=SETTLE_HOURS))
        effective += int(entry.get("count") or 0) * (
            1.0 if settled else 0.5)
    return min(WORKFORCE_CAP, effective / citizens)


def settle_hosted(db, uid, now=None):
    """Mark hosted entries settled after 24h (+2 happiness each,
    once) and expire stale pending flows. Returns event lines."""
    now = _now(now)
    uid = str(uid)
    events = []

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return ({"status": "error"}, [])
        st = state_of(civ)
        changed = False
        population = dict(civ.get("population") or {})
        for entry in st["hosted"]:
            since = _parse(entry.get("since"))
            if not entry.get("settled") and since and \
                    now - since >= timedelta(hours=SETTLE_HOURS):
                entry["settled"] = True
                population["happiness"] = min(
                    100, (population.get("happiness") or 0) + 2)
                changed = True
                events.append(
                    f"🏠 {entry.get('count')} refugees from "
                    f"**{entry.get('origin_name')}** have settled "
                    f"in (+2 happiness, full workforce bonus).")
        fresh = []
        for flow in st["pending"]:
            expires = _parse(flow.get("expires_at"))
            if expires and expires <= now:
                changed = True
                events.append(
                    f"🚶 A refugee flow from "
                    f"**{flow.get('origin_name')}** moved on "
                    f"unanswered.")
            else:
                fresh.append(flow)
        st["pending"] = fresh
        if not changed:
            return ({"status": "ok", "events": []}, [])
        return ({"status": "ok", "events": events},
                [("update", "civilizations", uid,
                  {"refugees": st, "population": population})])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    if not ok or not result:
        return []
    return result.get("events") or []


def return_home(db, host_id, origin_id, now=None):
    """Send hosted refugees back once the origin is at peace."""
    now = _now(now)
    host_id, origin_id = str(host_id), str(origin_id)
    if at_war(db, origin_id):
        return {"status": "error", "reason": "origin_at_war"}

    def mutator(docs):
        host_doc = docs[("civilizations", host_id)]
        origin_doc = docs[("civilizations", origin_id)]
        if not host_doc or not origin_doc:
            return ({"status": "error", "reason": "gone"}, [])
        h_st = state_of(host_doc)
        returning = [h for h in h_st["hosted"]
                     if str(h.get("origin_id")) == origin_id]
        if not returning:
            return ({"status": "error", "reason": "none_hosted"}, [])
        count = sum(int(h.get("count") or 0) for h in returning)
        h_st["hosted"] = [h for h in h_st["hosted"]
                          if str(h.get("origin_id")) != origin_id]
        host_pop = dict(host_doc.get("population") or {})
        # Only citizens the host actually has can go home: the
        # 50-citizen floor must not mint the difference.
        count = min(count, max(
            0, (host_pop.get("citizens") or 0) - 50))
        host_pop["citizens"] = max(
            50, (host_pop.get("citizens") or 0) - count)
        origin_pop = dict(origin_doc.get("population") or {})
        origin_pop["citizens"] = (origin_pop.get("citizens") or 0) \
            + count
        origin_pop["happiness"] = min(
            100, (origin_pop.get("happiness") or 0) + 3)
        return ({"status": "ok", "count": count,
                 "origin_name": origin_doc.get("name")},
                [("update", "civilizations", host_id,
                  {"refugees": h_st, "population": host_pop,
                   "relations": _bump_relations(
                       host_doc, origin_id, 5)}),
                 ("update", "civilizations", origin_id,
                  {"population": origin_pop,
                   "relations": _bump_relations(
                       origin_doc, host_id, 5)})])

    ok, result = db.transact_documents(
        [("civilizations", host_id), ("civilizations", origin_id)],
        mutator)
    if not ok or result is None:
        return {"status": "error", "reason": "failed"}
    return result


def bot_decide_tick(bot, rng, now=None):
    """Pure dict mutation: a bot answers its oldest pending flow.
    Happy bots usually accept; strained bots reject. Relations are
    recorded on the bot side only (tick diff-write pattern)."""
    now = _now(now)
    st = state_of(bot)
    if not st["pending"]:
        return None
    flow = st["pending"][0]
    happiness = ((bot.get("population") or {}).get("happiness")
                 or 0)
    # Hash gate, not rng: bot-tick rng stream must not reshuffle.
    import hashlib
    _h = int(hashlib.md5(
        f"decide:{bot.get('user_id')}:{flow.get('id')}".encode()
    ).hexdigest(), 16) % 100
    accept = happiness >= 55 or _h < 35
    st["pending"] = st["pending"][1:]
    count = int(flow.get("count") or 0)
    population = bot.setdefault("population", {})
    if accept:
        citizens = population.get("citizens") or 0
        strain = min(10, 2 + int(50 * count
                                 / max(1, citizens + count)))
        population["citizens"] = citizens + count
        population["happiness"] = max(
            0, (population.get("happiness") or 0) - strain)
        st["hosted"].append({
            "origin_id": flow.get("origin_id"),
            "origin_name": flow.get("origin_name"), "count": count,
            "since": _iso(now), "settled": False})
        _bump_relations(bot, flow.get("origin_id"), 5)
        bot["refugees"] = st
        return (f"🏠 {bot.get('name')} took in {count} refugees "
                f"from {flow.get('origin_name')}")
    _bump_relations(bot, flow.get("origin_id"), -10)
    bot["refugees"] = st
    return (f"🚫 {bot.get('name')} turned away {count} refugees "
            f"from {flow.get('origin_name')}")
