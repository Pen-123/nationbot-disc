"""Pacts: HOI4-style factions.

A pact is a named faction with a leader, ONE per nation (unlike
bilateral alliances, which are unlimited). Members count as allies
for coalition calls / defensive auto-join (coalition.ally_ids
unions them in). The pact has one colour + flag: `.map pact`
paints every member in the pact colour with the pact name across
their combined land, flags mode uses the pact flag, and warpreview
shades pact-mates in the pact colour family. A pact can be turned
into a union by unanimous vote (existing union machinery).

Storage (additive, wiped by Database.full_reset):
  pacts/{id}: {name, leader_id, members[], color, flag_image_b64,
               created_at, union_vote: {proposer_id, accepts[],
               expires} | None}
  pact_invites/{id}: {pact_id, inviter_id, target_id, expires,
                      created_at}

All functions are synchronous; async callers use asyncio.to_thread.
"""
import logging
import random
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

COLLECTION = "pacts"
INVITES = "pact_invites"
INVITE_TTL_HOURS = 24
UNION_VOTE_TTL_HOURS = 24


def _now():
    return datetime.now(timezone.utc)


def _iso(dt=None):
    return (dt or _now()).isoformat()


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def all_pacts(db):
    out = []
    try:
        for doc in db.client.collection(COLLECTION).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            data["members"] = [str(m) for m in data.get("members") or []]
            out.append(data)
    except Exception:
        logger.exception("pact scan failed")
    return out


def pact_for(db, user_id):
    """The pact user_id belongs to, or None (one pact per nation)."""
    user_id = str(user_id)
    try:
        for doc in db.client.collection(COLLECTION).where(
                "members", "array_contains", user_id).stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            data["members"] = [str(m) for m in data.get("members") or []]
            return data
    except Exception:
        logger.exception("pact lookup failed for %s", user_id)
    return None


def pact_by_name(db, name):
    wanted = str(name or "").strip().lower()
    for pact in all_pacts(db):
        if str(pact.get("name") or "").lower() == wanted:
            return pact
    return None


def find_pact(db, name):
    """Fuzzy pact lookup (QoL): exact, then unique prefix, then
    unique substring — `.pact info warsaw` just works. Returns
    (pact|None, candidate_names): candidates are the did-you-mean
    list when the match is ambiguous or missing."""
    wanted = str(name or "").strip().lower()
    pacts = all_pacts(db)
    if not wanted:
        return None, [p.get("name") for p in pacts]
    for pact in pacts:
        if str(pact.get("name") or "").lower() == wanted:
            return pact, []
    for tier in ("prefix", "substring", "word"):
        hits = []
        for pact in pacts:
            low = str(pact.get("name") or "").lower()
            if tier == "prefix" and low.startswith(wanted):
                hits.append(pact)
            elif tier == "substring" and wanted in low:
                hits.append(pact)
            elif tier == "word" and any(
                    word.startswith(wanted)
                    for word in low.replace("-", " ").split()):
                hits.append(pact)
        if len(hits) == 1:
            return hits[0], []
        if len(hits) > 1:
            return None, [p.get("name") for p in hits]
    return None, [p.get("name") for p in pacts]


def pact_member_ids(db, user_id):
    pact = pact_for(db, user_id)
    if not pact:
        return set()
    return {m for m in pact["members"] if m != str(user_id)}


def pact_info_by_member(db):
    """{member_id: {name, color, flag_image_b64, leader_id}} for
    map/dashboard rendering."""
    out = {}
    for pact in all_pacts(db):
        info = {"name": pact.get("name"), "color": pact.get("color"),
                "flag_image_b64": pact.get("flag_image_b64"),
                "leader_id": str(pact.get("leader_id") or "")}
        for member in pact["members"]:
            out[member] = info
    return out


def create_pact(db, name, leader_id, color=None, flag_image_b64=None):
    """Create a pact led by leader_id. Returns pact dict or None
    (name taken / leader already in a pact)."""
    leader_id = str(leader_id)
    if pact_by_name(db, name) or pact_for(db, leader_id):
        return None
    pact_id = str(random.randint(100000, 999999))
    existing = {p["id"] for p in all_pacts(db)}
    while pact_id in existing:
        pact_id = str(random.randint(100000, 999999))
    data = {"name": name, "leader_id": leader_id,
            "members": [leader_id], "color": color,
            "flag_image_b64": flag_image_b64,
            "created_at": _iso(), "union_vote": None}
    try:
        db.client.collection(COLLECTION).document(pact_id).set(data)
    except Exception:
        logger.exception("pact create failed")
        return None
    return dict(data, id=pact_id)


def _save(db, pact):
    data = {k: v for k, v in pact.items() if k != "id"}
    db.client.collection(COLLECTION).document(pact["id"]).set(data)


def add_member(db, pact, user_id):
    user_id = str(user_id)
    if user_id in pact["members"] or pact_for(db, user_id):
        return False
    pact["members"].append(user_id)
    _save(db, pact)
    return True


def remove_member(db, pact, user_id):
    """Remove a member. Leader leaving passes leadership to the
    oldest remaining member; a pact under 2 members dissolves.
    Returns (removed, dissolved, new_leader_id|None)."""
    user_id = str(user_id)
    if user_id not in pact["members"]:
        return False, False, None
    pact["members"] = [m for m in pact["members"] if m != user_id]
    if len(pact["members"]) < 2:
        try:
            db.client.collection(COLLECTION).document(
                pact["id"]).delete()
        except Exception:
            logger.exception("pact dissolve failed")
        return True, True, None
    new_leader = None
    if str(pact.get("leader_id")) == user_id:
        pact["leader_id"] = pact["members"][0]
        new_leader = pact["leader_id"]
    # A pending union vote no longer matches the member list.
    pact["union_vote"] = None
    _save(db, pact)
    return True, False, new_leader


def update_pact(db, pact, **fields):
    pact.update(fields)
    _save(db, pact)
    return pact


# ---- invites -----------------------------------------------------------

def save_invite(db, pact_id, inviter_id, target_id):
    invite_id = str(random.randint(100000, 999999))
    data = {"pact_id": str(pact_id), "inviter_id": str(inviter_id),
            "target_id": str(target_id),
            "expires": _iso(_now() + timedelta(hours=INVITE_TTL_HOURS)),
            "created_at": _iso()}
    db.client.collection(INVITES).document(invite_id).set(data)
    return dict(data, id=invite_id)


def pending_invites_for(db, target_id):
    out = []
    try:
        for doc in db.client.collection(INVITES).where(
                "target_id", "==", str(target_id)).stream():
            data = doc.to_dict() or {}
            exp = _parse(data.get("expires"))
            if exp is not None and exp <= _now():
                continue
            data["id"] = doc.id
            out.append(data)
    except Exception:
        logger.exception("pact invite scan failed")
    return out


def pending_invite_between(db, pact_id, target_id):
    for invite in pending_invites_for(db, target_id):
        if str(invite.get("pact_id")) == str(pact_id):
            return invite
    return None


def delete_invite(db, invite_id):
    try:
        db.client.collection(INVITES).document(str(invite_id)).delete()
    except Exception:
        logger.exception("pact invite delete failed")


# ---- historic pacts (Aahil 2026-12-28, WW1/WW2 mixed timeline) --
# Real members only; puppets of a member auto-join the overlord's
# pact (Warsaw = Soviet + all its republic puppets). One pact per
# nation, so overlapping blocs (Entente/Axis) are not seeded —
# their members already sit in NATO/Central Powers/Warsaw.
HISTORIC_PACTS = {
    "Warsaw Pact": {
        "leader": "Soviet Union", "color": "#C23B2E",
        "members": ["Soviet Union", "Ukraine", "Belarus",
                    "Kazakhstan", "Lithuania", "Latvia", "Estonia",
                    "Georgia", "Armenia", "Azerbaijan", "Uzbekistan",
                    "Turkmenistan", "Kyrgyzstan", "Tajikistan",
                    "Moldova"]},
    "NATO": {
        "leader": "British Empire", "color": "#27436E",
        "members": ["British Empire", "Napoleonic France",
                    "Canada", "Netherlands", "Belgium",
                    "Kingdom of Italy"]},
    "Central Powers": {
        "leader": "German Empire", "color": "#565D66",
        "members": ["German Empire", "Austrian Empire",
                    "Ottoman Empire", "Bulgaria"]},
}
# Player joining a historic pact: strength score =
# provinces*100 + soldiers/10 + gold/100.
JOIN_SCORE = 1200        # apply with .pact join <name>
INVITE_SCORE = 2500      # pact invites you unprompted
INVITE_COOLDOWN_DAYS = 7


def strength_score(civ):
    civ = civ or {}
    provinces = len(civ.get("owned_territories") or [])
    soldiers = int((civ.get("military") or {}).get("soldiers") or 0)
    gold = int((civ.get("resources") or {}).get("gold") or 0)
    return provinces * 100 + soldiers // 10 + gold // 100


def application_decision(applicant, member_civs, war_pairs=()):
    """Bot members vote on a .pact join application.

    Returns (accepted, reason). Needs JOIN_SCORE, no war with a
    member, and a majority of bot members not hostile
    (relations > -5)."""
    score = strength_score(applicant)
    if score < JOIN_SCORE:
        return False, (f"strength score {score:,} < {JOIN_SCORE:,} "
                       f"(provinces×100 + soldiers/10 + gold/100) "
                       f"— grow richer/stronger first")
    aid = str(applicant.get("user_id"))
    for pair in war_pairs or ():
        if aid in pair and pair & {str(c.get("user_id"))
                                   for c in member_civs}:
            return False, "you're at war with a pact member"
    bots = [c for c in member_civs if c.get("is_bot")]
    if not bots:
        return False, "no bot members to vote — ask the leader"
    yes = sum(1 for c in bots
              if ((c.get("relations") or {}).get(aid, 0) or 0) > -5)
    if yes * 2 <= len(bots):
        return False, f"bot members voted no ({yes}/{len(bots)} yes)"
    return True, f"strength {score:,}, bot vote {yes}/{len(bots)} yes"


def ensure_historic_pacts(db, civs, events=None, touch=None,
                          war_pairs=(), now=None, existing=None):
    """Seed Warsaw/NATO/Central Powers from bot civs; puppets
    auto-join their overlord's pact; strong/rich players get an
    invite offer (max 1/tick, 7-day cooldown). Never forces a
    player nation or steals a bot from another pact. Idempotent.
    ONE pact scan; saves only pacts that changed (tick DB budget).
    Returns list of created pact names."""
    now = now or _now()
    events = events if events is not None else []
    bots_by_name = {c.get("name"): c for c in civs if c.get("is_bot")}
    existing = existing if existing is not None else all_pacts(db)
    by_name = {str(p.get("name") or "").lower(): p for p in existing}
    member_of = {}
    for pact in existing:
        for m in pact["members"]:
            member_of[m] = pact
    dirty = []

    def _add(pact, user_id):
        user_id = str(user_id)
        if user_id in pact["members"] or user_id in member_of:
            return
        pact["members"].append(user_id)
        member_of[user_id] = pact
        if pact not in dirty:
            dirty.append(pact)

    created = []
    for name, spec in HISTORIC_PACTS.items():
        pact = by_name.get(name.lower())
        if pact is None:
            leader = bots_by_name.get(spec["leader"])
            if leader is None or str(leader["user_id"]) in member_of:
                continue
            pact_id = str(random.randint(100000, 999999))
            while any(p["id"] == pact_id for p in existing):
                pact_id = str(random.randint(100000, 999999))
            pact = {"id": pact_id, "name": name,
                    "leader_id": str(leader["user_id"]),
                    "members": [str(leader["user_id"])],
                    "color": spec["color"], "flag_image_b64": None,
                    "created_at": _iso(now), "union_vote": None,
                    "historic": True}
            existing.append(pact)
            by_name[name.lower()] = pact
            member_of[str(leader["user_id"])] = pact
            dirty.append(pact)
            created.append(name)
            events.append(
                f"🛡️ **{name}** formed — led by "
                f"**{spec['leader']}**. `.pact info {name}` · "
                f"strong nations may `.pact join {name}`.")
        for member_name in spec["members"]:
            civ = bots_by_name.get(member_name)
            if civ is not None:
                _add(pact, civ["user_id"])
    # Puppets follow their overlord into their pact.
    for civ in civs:
        overlord_id = civ.get("puppet_of")
        if not overlord_id or not civ.get("is_bot"):
            continue
        pact = member_of.get(str(overlord_id))
        if pact:
            _add(pact, civ["user_id"])
    for pact in dirty:
        _save(db, pact)
    # Invite offers to strong/rich players (not spammy).
    for civ in civs:
        if civ.get("is_bot") or not civ.get("user_id"):
            continue
        if strength_score(civ) < INVITE_SCORE:
            continue
        if str(civ["user_id"]) in member_of:
            continue
        until = _parse(civ.get("pact_invite_cooldown_until"))
        if until and until > now:
            continue
        if pending_invites_for(db, civ["user_id"]):
            continue
        for name in HISTORIC_PACTS:
            pact = by_name.get(name.lower())
            if not pact:
                continue
            member_ids = set(pact["members"])
            if any(str(civ["user_id"]) in pair and pair & member_ids
                   for pair in war_pairs or ()):
                continue
            save_invite(db, pact["id"], pact["leader_id"],
                        civ["user_id"])
            civ["pact_invite_cooldown_until"] = _iso(
                now + timedelta(days=INVITE_COOLDOWN_DAYS))
            if touch:
                touch(civ)
            events.append(
                f"🛡️ **{name}** invites **{civ.get('name')}** to "
                f"join (strength {strength_score(civ):,}) — "
                f"`.pact join` to accept, `.pact decline` to refuse.")
            return created
    return created


# ---- bot alliances: proactive, ideology-aligned -------------------
BOT_ALLIANCE_JOIN_CHANCE = 0.30   # per due unaffiliated bot/tick
BOT_ALLIANCE_MAX_PER_TICK = 3
IDEOLOGY_PACT_NAMES = {
    "fascism": "Iron Pact", "democracy": "Free Nations Pact",
    "communism": "Crimson Concord", "theocracy": "Holy League",
    "anarchy": "Freebooter Compact",
    "destruction": "Ashen Covenant", "pacifist": "Peace League",
    "socialism": "Workers' Alliance",
    "terrorism": "Shadow Network", "capitalism": "Golden Cartel",
    "federalism": "Federal Union", "monarchy": "Crown Alliance",
}
_HOSTILE_IDEOLOGIES = {
    frozenset(("fascism", "communism")),
    frozenset(("fascism", "democracy")),
    frozenset(("communism", "capitalism")),
    frozenset(("pacifist", "destruction")),
    frozenset(("pacifist", "terrorism")),
    frozenset(("democracy", "terrorism")),
    frozenset(("theocracy", "anarchy")),
}


def pact_ideology(pact, by_id):
    if pact.get("ideology"):
        return pact["ideology"]
    counts = {}
    for member in pact.get("members") or []:
        ideology = str((by_id.get(str(member)) or {})
                       .get("ideology") or "")
        if ideology:
            counts[ideology] = counts.get(ideology, 0) + 1
    return max(counts, key=counts.get) if counts else None


def alliance_affinity(bot, pact, by_id):
    """Join score: shared ideology big +, hostile pair blocked."""
    mine = str(bot.get("ideology") or "")
    theirs = pact_ideology(pact, by_id)
    if mine and theirs and frozenset((mine, theirs)) in \
            _HOSTILE_IDEOLOGIES:
        return -1.0
    score = 1.0
    if mine and mine == theirs:
        score += 2.0
    members = pact.get("members") or []
    shared = sum(1 for m in members
                 if str((by_id.get(str(m)) or {})
                        .get("ideology") or "") == mine and mine)
    score += 0.5 * shared
    score += min(1.0, len(members) * 0.1)
    return score


def bot_alliance_pass(db, civs, existing=None, events=None,
                      war_pairs=(), now=None, rng=None,
                      due_ids=None):
    """Unaffiliated bots proactively join an ideology-aligned
    pact or form a new ideology pact with a like-minded partner.
    Max BOT_ALLIANCE_MAX_PER_TICK actions; never joins a pact it
    is at war with; puppets follow overlords (historic pass).
    Returns actions taken."""
    rng = rng or random
    events = events if events is not None else []
    existing = existing if existing is not None else all_pacts(db)
    by_id = {str(c["user_id"]): c for c in civs if c.get("user_id")}
    member_of = {}
    for pact in existing:
        for m in pact.get("members") or []:
            member_of[str(m)] = pact
    unaffiliated = [c for c in civs if c.get("is_bot")
                    and str(c.get("user_id")) not in member_of
                    and (c.get("owned_territories") or [])
                    and not c.get("puppet_of")
                    and (due_ids is None
                         or str(c["user_id"]) in due_ids)]
    rng.shuffle(unaffiliated)
    from bot.bot_countries import ideology_behaviour
    actions = 0
    dirty = []
    for bot in unaffiliated:
        if actions >= BOT_ALLIANCE_MAX_PER_TICK:
            break
        if str(bot["user_id"]) in member_of:
            continue
        chance = BOT_ALLIANCE_JOIN_CHANCE * \
            ideology_behaviour(bot)["ally"]
        if rng.random() >= min(0.85, chance):
            continue
        candidates = []
        for pact in existing:
            member_ids = {str(m) for m in pact.get("members") or []}
            if any(str(bot["user_id"]) in pair
                   and pair & member_ids for pair in war_pairs or ()):
                continue
            score = alliance_affinity(bot, pact, by_id)
            if score > 0:
                candidates.append((score, pact))
        candidates.sort(key=lambda item: -item[0])
        if candidates and (candidates[0][0] >= 2.0
                           or rng.random() < 0.6):
            pact = candidates[0][1]
            pact["members"].append(str(bot["user_id"]))
            member_of[str(bot["user_id"])] = pact
            if pact not in dirty:
                dirty.append(pact)
            events.append(
                f"🛡️ **{bot.get('name')}** "
                f"({str(bot.get('ideology') or '').capitalize()}) "
                f"joined **{pact.get('name')}**!")
            actions += 1
            continue
        # Form a new ideology pact with a like-minded partner.
        partners = [c for c in unaffiliated
                    if c is not bot
                    and str(c["user_id"]) not in member_of
                    and str(c.get("ideology") or "")
                    == str(bot.get("ideology") or "")
                    and bot.get("ideology")]
        if not partners:
            continue
        partner = partners[0]
        base = IDEOLOGY_PACT_NAMES.get(
            str(bot.get("ideology")), "New Alliance")
        name, suffix = base, 2
        taken = {str(p.get("name") or "").lower() for p in existing}
        while name.lower() in taken:
            name = f"{base} {suffix}"
            suffix += 1
        pact_id = str(rng.randint(100000, 999999))
        while any(p["id"] == pact_id for p in existing):
            pact_id = str(rng.randint(100000, 999999))
        pact = {"id": pact_id, "name": name,
                "leader_id": str(bot["user_id"]),
                "members": [str(bot["user_id"]),
                            str(partner["user_id"])],
                "color": bot.get("map_color"),
                "flag_image_b64": None,
                "ideology": bot.get("ideology"),
                "created_at": _iso(now), "union_vote": None}
        existing.append(pact)
        dirty.append(pact)
        member_of[str(bot["user_id"])] = pact
        member_of[str(partner["user_id"])] = pact
        events.append(
            f"🛡️ **{name}** formed — **{bot.get('name')}** and "
            f"**{partner.get('name')}** "
            f"({str(bot.get('ideology')).capitalize()}) ally up!")
        actions += 1
    for pact in dirty:
        _save(db, pact)
    return actions


BOT_ALLIANCE_WAR_CHANCE = 0.10    # per due bot pact leader/tick
BOT_ALLIANCE_WAR_COOLDOWN_H = 12  # per pact (was agents-only 24h)
BOT_ALLIANCE_WAR_MAX_RATIO = 1.8  # never suicidal


def bot_alliance_war_pass(db, civs, existing=None, events=None,
                          war_pairs=(), now=None, rng=None,
                          due_ids=None):
    """Bot pact leaders declare alliance wars proactively.
    Ideology aggression scales chance + appetite; ratio guard,
    per-pact cooldown, no war vs allied/hostile-blocked pacts.
    Human members are called to arms (claimed, anti-spam) and
    mentioned in the event. Max 1 declaration per tick."""
    rng = rng or random
    now = now or _now()
    events = events if events is not None else []
    existing = existing if existing is not None else all_pacts(db)
    by_id = {str(c["user_id"]): c for c in civs if c.get("user_id")}
    from bot.bot_countries import ideology_behaviour
    leaders = []
    for pact in existing:
        leader = by_id.get(str(pact.get("leader_id")))
        if not leader or not leader.get("is_bot"):
            continue
        if due_ids is not None and str(leader["user_id"]) not in due_ids:
            continue
        if len(pact.get("members") or []) < 2:
            continue
        last = _parse(pact.get("last_alliance_war_at"))
        if last and now - last < timedelta(
                hours=BOT_ALLIANCE_WAR_COOLDOWN_H):
            continue
        leaders.append((pact, leader))
    rng.shuffle(leaders)
    for pact, leader in leaders:
        aggression = ideology_behaviour(leader)["aggression"]
        if rng.random() >= min(0.6, BOT_ALLIANCE_WAR_CHANCE
                               * aggression):
            continue
        own_power = sum(strength_score(by_id.get(str(m)) or {})
                        for m in pact.get("members") or [])
        rivals = []
        for rival in existing:
            if rival["id"] == pact["id"]:
                continue
            if len(rival.get("members") or []) < 2:
                continue
            rival_power = sum(
                strength_score(by_id.get(str(m)) or {})
                for m in rival.get("members") or [])
            ratio = rival_power / max(1, own_power)
            appetite = BOT_ALLIANCE_WAR_MAX_RATIO * min(
                1.3, aggression)
            if ratio > appetite:
                continue
            # Ideology enemies first.
            hostile = frozenset((
                str(leader.get("ideology") or ""),
                str(pact_ideology(rival, by_id) or ""))) in \
                _HOSTILE_IDEOLOGIES
            rivals.append(((0 if hostile else 1), ratio, rival))
        if not rivals:
            continue
        rivals.sort(key=lambda item: (item[0], item[1]))
        rival = rivals[0][2]
        from bot import alliance_wars as _aw
        result = _aw.bot_declare_alliance_war(db, pact, rival)
        if result.get("status") != "ok":
            continue
        pact["last_alliance_war_at"] = _iso(now)
        _save(db, pact)
        aw = result["alliance_war"]
        mentions = []
        try:
            from bot import ally_calls as _ac
            for target in _ac.call_to_arms_targets(
                    db, aw, joined_ids=result.get("joined") or (),
                    declarer_id=str(leader["user_id"])):
                if _ac.claim_call_to_arms(db, aw["war_id"], target):
                    mentions.append(f"<@{target['uid']}>")
        except Exception:
            logger.exception("bot alliance war call-to-arms failed")
        text = (f"🚨⚔️ **THE GREAT {str(pact.get('name')).upper()}-"
                f"{str(rival.get('name')).upper()} WAR NEEDS YOU!** "
                f"**{leader.get('name')}** declared alliance war: "
                f"**{pact.get('name')}** vs **{rival.get('name')}**. "
                f"`.livewar` watches it live.")
        if mentions:
            text += " " + " ".join(mentions[:10])
        events.append(text)
        return 1
    return 0


def combined_stats(db, pact):
    """Members + combined provinces/soldiers/gold/population."""
    rows = []
    totals = {"provinces": 0, "soldiers": 0, "gold": 0, "citizens": 0}
    for member in pact["members"]:
        civ = db.get_civilization(member) or {}
        provinces = len(civ.get("owned_territories") or [])
        soldiers = int((civ.get("military") or {}).get("soldiers") or 0)
        gold = int((civ.get("resources") or {}).get("gold") or 0)
        citizens = int((civ.get("population") or {}).get("citizens") or 0)
        rows.append({"id": member, "civ": civ, "provinces": provinces,
                     "soldiers": soldiers, "gold": gold,
                     "citizens": citizens,
                     "leader": member == str(pact.get("leader_id"))})
        totals["provinces"] += provinces
        totals["soldiers"] += soldiers
        totals["gold"] += gold
        totals["citizens"] += citizens
    return rows, totals


# ---- leadership seizure + aid (2026-12-31 mega-fix) -------------------
def seize_leadership(db, killer_id, defeated_id):
    """Kill/wipe a pact leader -> killer steals their place.

    If defeated_id leads a pact and killer is someone else: killer
    leaves any pact they were in (leadership there passes on /
    dissolves per remove_member), joins the defeated leader's pact
    as its new leader, defeated leader is removed from members.
    Works human or bot killer/leader. Returns announcement text
    or None when defeated led no pact."""
    killer_id, defeated_id = str(killer_id), str(defeated_id)
    if killer_id == defeated_id:
        return None
    pact = pact_for(db, defeated_id)
    if not pact or str(pact.get("leader_id")) != defeated_id:
        return None
    old = pact_for(db, killer_id)
    if old and old["id"] != pact["id"]:
        remove_member(db, old, killer_id)
    members = [m for m in pact["members"] if m != defeated_id]
    if killer_id not in members:
        members.insert(0, killer_id)
    else:
        members.remove(killer_id)
        members.insert(0, killer_id)
    pact["members"] = members
    pact["leader_id"] = killer_id
    pact["union_vote"] = None
    pact["leader_seized_from"] = defeated_id
    pact["leader_seized_at"] = _iso()
    _save(db, pact)
    killer = db.get_civilization(killer_id) or {}
    defeated = db.get_civilization(defeated_id) or {}
    return (f"👑 **{killer.get('name') or killer_id}** killed the "
            f"leader of **{pact.get('name')}** "
            f"({defeated.get('name') or defeated_id}) and seized "
            f"leadership of the pact!")


def parse_aid_args(arg):
    """'.pact aid <nation/pact> [gold] [soldiers]' trailing numbers.

    Also accepts gold=500 soldiers=100. Returns (target, gold,
    soldiers)."""
    tokens = str(arg or "").split()
    gold = soldiers = 0
    rest = []
    for tok in tokens:
        low = tok.lower()
        if low.startswith("gold=") and low[5:].isdigit():
            gold = int(low[5:])
        elif low.startswith(("soldiers=", "troops=")):
            val = low.split("=", 1)[1]
            if val.isdigit():
                soldiers = int(val)
        else:
            rest.append(tok)
    nums = []
    while rest and rest[-1].replace(",", "").isdigit() and len(nums) < 2:
        nums.insert(0, int(rest.pop().replace(",", "")))
    if nums and not gold:
        gold = nums[0]
    if len(nums) > 1 and not soldiers:
        soldiers = nums[1]
    return " ".join(rest), gold, soldiers


def send_aid(db, sender_id, target_id, gold=0, soldiers=0):
    """Transfer gold/soldiers sender -> target pact-mate/ally.

    Validates both civs, positive amounts, sufficient balances;
    debits then credits with rollback on credit failure.
    Returns (ok, text)."""
    sender_id, target_id = str(sender_id), str(target_id)
    gold, soldiers = max(0, int(gold or 0)), max(0, int(soldiers or 0))
    if sender_id == target_id:
        return False, "❌ You can't send aid to yourself."
    if not gold and not soldiers:
        return False, ("Usage: `.pact aid <nation> <gold> "
                       "[soldiers]` — e.g. `.pact aid NATO 1000 200` "
                       "or `.pact aid <member nation> 500`")
    sender = db.get_civilization(sender_id)
    target = db.get_civilization(target_id)
    if not sender or not target:
        return False, "❌ Sender or target nation not found."
    s_gold = int((sender.get("resources") or {}).get("gold") or 0)
    s_sol = int((sender.get("military") or {}).get("soldiers") or 0)
    if gold > s_gold:
        return False, f"❌ You have {s_gold:,} gold, not {gold:,}."
    if soldiers > s_sol:
        return False, (f"❌ You have {s_sol:,} soldiers, "
                       f"not {soldiers:,}.")
    # Debit.
    s_res = dict(sender.get("resources") or {})
    s_mil = dict(sender.get("military") or {})
    s_res["gold"] = s_gold - gold
    s_mil["soldiers"] = s_sol - soldiers
    db.client.collection("civilizations").document(
        sender_id).update({"resources": s_res, "military": s_mil})
    try:
        t_res = dict(target.get("resources") or {})
        t_mil = dict(target.get("military") or {})
        t_res["gold"] = int(t_res.get("gold") or 0) + gold
        t_mil["soldiers"] = int(t_mil.get("soldiers") or 0) + soldiers
        db.client.collection("civilizations").document(
            target_id).update({"resources": t_res,
                               "military": t_mil})
    except Exception:
        logger.exception("pact aid credit failed, rolling back")
        db.client.collection("civilizations").document(
            sender_id).update({"resources": sender.get("resources"),
                               "military": sender.get("military")})
        return False, "❌ Aid failed — you were not charged."
    db.invalidate_bulk_cache("civilizations")
    parts = []
    if gold:
        parts.append(f"{gold:,} gold")
    if soldiers:
        parts.append(f"{soldiers:,} soldiers")
    return True, (f"🤝 **{sender.get('name')}** sent "
                  f"{' + '.join(parts)} aid to "
                  f"**{target.get('name')}**.")
