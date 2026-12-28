"""Tournaments & duels (roadmap Next, Round 4 2026-12-28).

HOI4-simple, dot-first, NO land ever changes hands — duels are
wagered exhibition battles between armies, tournaments are a
single-elimination bracket for a gold prize pool + champion title.

Storage (new collections only, no civ shape change):
  * ``duels/{target}__{challenger}`` — pending player challenge,
    challenger's wager escrowed at challenge time (refund on
    decline/expiry, so it can never be double-spent).
  * ``duel_records/{uid}`` — W/L, streak, tournament titles.
  * ``tournaments/current`` — the one open bracket (entrants,
    entry escrow in the doc's prize pool, last champion/bracket).

Vs bot nations a duel resolves instantly (bots don't click
buttons); vs players it is a challenge they accept/decline.
Every gold movement is one ``transact_documents`` transaction.
"""
import math
import random as _random
from datetime import datetime, timedelta, timezone

DUEL_DEFAULT_WAGER = 100
DUEL_MIN_WAGER = 10
DUEL_MAX_WAGER = 1000
CHALLENGE_HOURS = 24
TOURNAMENT_ENTRY = 100
TOURNAMENT_SPONSOR = 500
TOURNAMENT_MIN = 4
TOURNAMENT_MAX = 8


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


def strength(civ):
    """Exhibition-battle strength: soldiers scaled by tech, plus
    spies and province count. Pure — shown to players pre-duel."""
    civ = civ or {}
    mil = civ.get("military") or {}
    soldiers = _num(mil.get("soldiers"))
    tech = max(1.0, _num(mil.get("tech_level"), 1))
    spies = _num(mil.get("spies"))
    provinces = len(civ.get("owned_territories") or [])
    return soldiers * (1 + 0.15 * (tech - 1)) + spies * 5 \
        + provinces * 20


def win_chance(civ_a, civ_b):
    """Logistic on log strength ratio, clamped [0.05, 0.95] —
    upsets happen, stomps are never certain."""
    a, b = strength(civ_a) + 10, strength(civ_b) + 10
    chance = 1 / (1 + math.exp(-1.6 * math.log(a / b)))
    return max(0.05, min(0.95, chance))


def _gold(civ):
    return int(_num((civ or {}).get("resources", {}).get("gold")))


def _with_gold(civ, gold):
    resources = dict((civ or {}).get("resources") or {})
    resources["gold"] = max(0, int(gold))
    return {"resources": resources}


def _record_write(rec, won, name):
    rec = dict(rec or {})
    rec["name"] = name
    rec["wins"] = int(rec.get("wins", 0)) + (1 if won else 0)
    rec["losses"] = int(rec.get("losses", 0)) + (0 if won else 1)
    rec["streak"] = int(rec.get("streak", 0)) + 1 if won else 0
    rec["best_streak"] = max(int(rec.get("best_streak", 0)),
                             rec["streak"])
    return rec


def _settle(winner_id, loser_id, docs, wager, escrowed_winner=False,
            escrowed_loser=False):
    """Writes for a settled duel. Escrowed side already paid."""
    writes = []
    for uid, won, escrowed in ((winner_id, True, escrowed_winner),
                               (loser_id, False, escrowed_loser)):
        civ = docs[("civilizations", uid)] or {}
        gold = _gold(civ)
        if won:
            gold += wager if escrowed else wager
            # escrowed winner: stake back + loser's wager = +2w
            # was already deducted, so credit 2w total:
            if escrowed:
                gold += wager
        elif not escrowed:
            gold -= wager
        writes.append(("update", "civilizations", uid,
                       _with_gold(civ, gold)))
        writes.append(("set", "duel_records", uid, _record_write(
            docs.get(("duel_records", uid)), won, civ.get("name"))))
    return writes


def duel_specs(a_id, b_id):
    return [("civilizations", a_id), ("civilizations", b_id),
            ("duel_records", a_id), ("duel_records", b_id)]


def _duel_result(docs, a_id, b_id, wager, rng, escrowed_a=False):
    """(result, writes) or (error_result, []) inside a transaction."""
    a = docs[("civilizations", a_id)]
    b = docs[("civilizations", b_id)]
    if not a or not b:
        return {"status": "error", "reason": "no_civ"}, []
    if not escrowed_a and _gold(a) < wager:
        return {"status": "error", "reason": "insufficient",
                "who": a.get("name"), "gold": _gold(a),
                "wager": wager}, []
    if _gold(b) < wager:
        return {"status": "error", "reason": "insufficient",
                "who": b.get("name"), "gold": _gold(b),
                "wager": wager}, []
    chance = win_chance(a, b)
    a_wins = rng.random() < chance
    winner, loser = (a_id, b_id) if a_wins else (b_id, a_id)
    writes = _settle(winner, loser, docs, wager,
                     escrowed_winner=escrowed_a and a_wins,
                     escrowed_loser=escrowed_a and not a_wins)
    return {"status": "ok", "winner_id": winner, "loser_id": loser,
            "winner_name": (a if a_wins else b).get("name"),
            "loser_name": (b if a_wins else a).get("name"),
            "a_name": a.get("name"), "b_name": b.get("name"),
            "chance_a": chance, "wager": wager,
            "strength_a": int(strength(a)),
            "strength_b": int(strength(b))}, writes


def instant_duel(db, a_id, b_id, wager=DUEL_DEFAULT_WAGER, rng=None):
    """Duel vs a bot nation: both stakes settled in one txn."""
    rng = rng or _random
    a_id, b_id = str(a_id), str(b_id)
    wager = max(DUEL_MIN_WAGER, min(DUEL_MAX_WAGER, int(wager)))

    def mutator(docs):
        return _duel_result(docs, a_id, b_id, wager, rng)

    ok, result = db.transact_documents(duel_specs(a_id, b_id), mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def challenge_id(challenger_id, target_id):
    return f"{target_id}__{challenger_id}".replace(":", "-")


def create_challenge(db, challenger_id, target_id,
                     wager=DUEL_DEFAULT_WAGER, now=None):
    """Escrow the challenger's wager into a pending challenge."""
    now = _now(now)
    challenger_id, target_id = str(challenger_id), str(target_id)
    wager = max(DUEL_MIN_WAGER, min(DUEL_MAX_WAGER, int(wager)))
    cid = challenge_id(challenger_id, target_id)
    specs = [("civilizations", challenger_id),
             ("civilizations", target_id), ("duels", cid)]

    def mutator(docs):
        a = docs[("civilizations", challenger_id)]
        b = docs[("civilizations", target_id)]
        if not a or not b:
            return {"status": "error", "reason": "no_civ"}, []
        existing = docs[("duels", cid)]
        if existing and _parse(existing.get("expires_at")) \
                and _parse(existing["expires_at"]) > now:
            return {"status": "error", "reason": "already_pending",
                    "wager": existing.get("wager")}, []
        if _gold(a) < wager:
            return {"status": "error", "reason": "insufficient",
                    "who": a.get("name"), "gold": _gold(a),
                    "wager": wager}, []
        writes = [("update", "civilizations", challenger_id,
                   _with_gold(a, _gold(a) - wager))]
        if existing:  # expired challenge: refund its escrow first
            writes[0] = ("update", "civilizations", challenger_id,
                         _with_gold(a, _gold(a)
                                    + int(existing.get("wager", 0))
                                    - wager))
        writes.append(("set", "duels", cid, {
            "challenger_id": challenger_id, "target_id": target_id,
            "challenger_name": a.get("name"),
            "target_name": b.get("name"), "wager": wager,
            "created_at": _iso(now),
            "expires_at": _iso(now + timedelta(hours=CHALLENGE_HOURS)),
        }))
        return {"status": "ok", "wager": wager,
                "challenger_name": a.get("name"),
                "target_name": b.get("name"),
                "expires_at": _iso(now + timedelta(
                    hours=CHALLENGE_HOURS))}, writes

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def pending_for(db, target_id):
    """Live challenges aimed at target_id (expired ones skipped;
    their escrow refunds on the next create/accept/decline)."""
    now = datetime.now(timezone.utc)
    out = []
    try:
        for doc in db.client.collection("duels").stream():
            data = doc.to_dict() or {}
            if str(data.get("target_id")) != str(target_id):
                continue
            expires = _parse(data.get("expires_at"))
            if expires and expires > now:
                out.append(data)
    except Exception:
        pass
    return out


def respond_challenge(db, target_id, challenger_id, accept,
                      rng=None, now=None):
    """Accept (fight, escrow settles) or decline (refund)."""
    rng = rng or _random
    now = _now(now)
    target_id, challenger_id = str(target_id), str(challenger_id)
    cid = challenge_id(challenger_id, target_id)
    specs = duel_specs(challenger_id, target_id) + [("duels", cid)]

    def mutator(docs):
        challenge = docs[("duels", cid)]
        if not challenge:
            return {"status": "error", "reason": "no_challenge"}, []
        wager = int(challenge.get("wager", DUEL_DEFAULT_WAGER))
        challenger = docs[("civilizations", challenger_id)] or {}
        expires = _parse(challenge.get("expires_at"))
        if expires and expires <= now:
            return {"status": "error", "reason": "expired",
                    "wager": wager}, [
                ("update", "civilizations", challenger_id,
                 _with_gold(challenger, _gold(challenger) + wager)),
                ("delete", "duels", cid, None)]
        if not accept:
            return {"status": "declined", "wager": wager,
                    "challenger_name":
                        challenge.get("challenger_name")}, [
                ("update", "civilizations", challenger_id,
                 _with_gold(challenger, _gold(challenger) + wager)),
                ("delete", "duels", cid, None)]
        result, writes = _duel_result(
            docs, challenger_id, target_id, wager, rng,
            escrowed_a=True)
        if result["status"] != "ok":
            return result, []  # challenge stays pending
        return result, writes + [("delete", "duels", cid, None)]

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def get_record(db, user_id):
    try:
        doc = db.client.collection("duel_records") \
            .document(str(user_id)).get()
        return (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        return {}


def record_line(record, name):
    record = record or {}
    titles = int(record.get("tournament_titles", 0))
    streak = int(record.get("streak", 0))
    line = (f"🥊 **{name}** duels: **{int(record.get('wins', 0))}W–"
            f"{int(record.get('losses', 0))}L**")
    if streak >= 2:
        line += f" · 🔥 {streak}-win streak"
    if titles:
        line += f" · 🏆 {titles} tournament title(s)"
    return line


# ------------------------------------------------------------------
# Tournament bracket (one open at a time, global)
# ------------------------------------------------------------------

def _tournament_doc(db):
    try:
        doc = db.client.collection("tournaments") \
            .document("current").get()
        return (doc.to_dict() or {}) if doc.exists else {}
    except Exception:
        return {}


def tournament_state(db):
    doc = _tournament_doc(db)
    entrants = doc.get("entrants") or []
    return {"status": doc.get("status", "none"),
            "entrants": entrants,
            "prize": sum(int(e.get("entry", 0)) for e in entrants)
            + (TOURNAMENT_SPONSOR if entrants else 0),
            "last_champion": doc.get("last_champion"),
            "last_bracket": doc.get("last_bracket") or []}


def join_tournament(db, user_id, now=None):
    now = _now(now)
    user_id = str(user_id)
    specs = [("civilizations", user_id), ("tournaments", "current")]

    def mutator(docs):
        civ = docs[("civilizations", user_id)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        doc = docs[("tournaments", "current")] or {}
        entrants = list(doc.get("entrants") or []) \
            if doc.get("status") == "open" else []
        if any(str(e.get("uid")) == user_id for e in entrants):
            return {"status": "error", "reason": "already_in",
                    "entrants": len(entrants)}, []
        if len(entrants) >= TOURNAMENT_MAX:
            return {"status": "error", "reason": "full"}, []
        if _gold(civ) < TOURNAMENT_ENTRY:
            return {"status": "error", "reason": "insufficient",
                    "gold": _gold(civ)}, []
        entrants.append({"uid": user_id, "name": civ.get("name"),
                         "entry": TOURNAMENT_ENTRY,
                         "is_bot": bool(civ.get("is_bot"))})
        new_doc = {"status": "open", "entrants": entrants,
                   "opened_at": doc.get("opened_at") or _iso(now),
                   "last_champion": doc.get("last_champion"),
                   "last_bracket": doc.get("last_bracket") or []}
        return {"status": "ok", "entrants": len(entrants),
                "name": civ.get("name")}, [
            ("update", "civilizations", user_id,
             _with_gold(civ, _gold(civ) - TOURNAMENT_ENTRY)),
            ("set", "tournaments", "current", new_doc)]

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def leave_tournament(db, user_id):
    user_id = str(user_id)
    specs = [("civilizations", user_id), ("tournaments", "current")]

    def mutator(docs):
        civ = docs[("civilizations", user_id)] or {}
        doc = docs[("tournaments", "current")] or {}
        entrants = list(doc.get("entrants") or []) \
            if doc.get("status") == "open" else []
        mine = [e for e in entrants if str(e.get("uid")) == user_id]
        if not mine:
            return {"status": "error", "reason": "not_in"}, []
        refund = int(mine[0].get("entry", 0))
        entrants = [e for e in entrants
                    if str(e.get("uid")) != user_id]
        doc = {**doc, "entrants": entrants,
               "status": "open" if entrants else "none"}
        return {"status": "ok", "refund": refund,
                "entrants": len(entrants)}, [
            ("update", "civilizations", user_id,
             _with_gold(civ, _gold(civ) + refund)),
            ("set", "tournaments", "current", doc)]

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}


def fill_with_bots(db, max_bots=None):
    """Pad the bracket with the strongest bot nations (sponsor
    pays their entry — prize pool only grows by real entries)."""
    state = tournament_state(db)
    entrants = list(state["entrants"]) \
        if state["status"] == "open" else []
    entered = {str(e.get("uid")) for e in entrants}
    bots = [c for c in (db.get_all_civilizations() or [])
            if c.get("is_bot") and str(c.get("user_id")) not in entered]
    bots.sort(key=strength, reverse=True)
    room = TOURNAMENT_MAX - len(entrants)
    if max_bots is not None:
        room = min(room, int(max_bots))
    added = []
    for bot in bots[:max(0, room)]:
        entrants.append({"uid": str(bot.get("user_id")),
                         "name": bot.get("name"), "entry": 0,
                         "is_bot": True})
        added.append(bot.get("name"))
    if not added:
        return {"status": "error", "reason": "no_bots",
                "entrants": len(entrants)}
    doc = _tournament_doc(db)
    doc.update({"status": "open", "entrants": entrants})
    db.client.collection("tournaments").document("current").set(doc)
    db.invalidate_bulk_cache("civilizations")
    return {"status": "ok", "added": added,
            "entrants": len(entrants)}


def bracket_rounds(seeded):
    """Pair seed i vs seed n-1-i; odd counts give the top seed a
    bye. Pure pairing helper (names/uids opaque)."""
    pairs, byes = [], []
    pool = list(seeded)
    if len(pool) % 2:
        byes.append(pool.pop(0))
    while pool:
        pairs.append((pool.pop(0), pool.pop()))
    return pairs, byes


def start_tournament(db, starter_id, rng=None, now=None,
                     force=False):
    """Run the whole bracket now: seed by strength, simulate each
    duel, winner takes entries + sponsor prize and a title."""
    rng = rng or _random
    now = _now(now)
    state = tournament_state(db)
    entrants = state["entrants"] if state["status"] == "open" else []
    if len(entrants) < TOURNAMENT_MIN:
        return {"status": "error", "reason": "not_enough",
                "entrants": len(entrants)}
    if not force and str(starter_id) not in {
            str(e.get("uid")) for e in entrants}:
        return {"status": "error", "reason": "not_entered"}
    uids = [str(e.get("uid")) for e in entrants]
    specs = [("tournaments", "current")] \
        + [("civilizations", u) for u in uids] \
        + [("duel_records", u) for u in uids]

    def mutator(docs):
        doc = docs[("tournaments", "current")] or {}
        live = doc.get("entrants") or []
        if doc.get("status") != "open" \
                or {str(e.get("uid")) for e in live} != set(uids):
            return {"status": "error", "reason": "changed"}, []
        civs = {u: docs[("civilizations", u)] or {} for u in uids}
        seeded = sorted(uids, key=lambda u: strength(civs[u]),
                        reverse=True)
        prize = sum(int(e.get("entry", 0)) for e in live) \
            + TOURNAMENT_SPONSOR
        lines, alive, round_no = [], seeded, 1
        while len(alive) > 1:
            pairs, byes = bracket_rounds(alive)
            winners = list(byes)
            for uid in byes:
                lines.append(f"R{round_no}: "
                             f"**{civs[uid].get('name')}** bye")
            for a_id, b_id in pairs:
                chance = win_chance(civs[a_id], civs[b_id])
                winner = a_id if rng.random() < chance else b_id
                loser = b_id if winner == a_id else a_id
                winners.append(winner)
                lines.append(
                    f"R{round_no}: **{civs[winner].get('name')}** "
                    f"def. {civs[loser].get('name')} "
                    f"({round(100 * (chance if winner == a_id else 1 - chance))}%)")
            # Re-seed survivors by strength each round.
            alive = sorted(winners,
                           key=lambda u: strength(civs[u]),
                           reverse=True)
            round_no += 1
        champion = alive[0]
        champ_civ = civs[champion]
        record = dict(docs.get(("duel_records", champion)) or {})
        record["name"] = champ_civ.get("name")
        record["tournament_titles"] = \
            int(record.get("tournament_titles", 0)) + 1
        new_doc = {"status": "finished", "entrants": [],
                   "last_champion": champ_civ.get("name"),
                   "last_bracket": lines,
                   "finished_at": _iso(now)}
        return {"status": "ok", "champion_id": champion,
                "champion_name": champ_civ.get("name"),
                "prize": prize, "bracket": lines,
                "titles": record["tournament_titles"]}, [
            ("update", "civilizations", champion,
             _with_gold(champ_civ, _gold(champ_civ) + prize)),
            ("set", "duel_records", champion, record),
            ("set", "tournaments", "current", new_doc)]

    ok, result = db.transact_documents(specs, mutator)
    return result if ok and result else {
        "status": "error", "reason": "failed"}
