"""Dynasties & heirs (Round 6, deck item).

Every nation gets a ruling house: a named ruler (title follows
ideology — King/Queen, President, Chairman, Caudillo...), an heir,
and a trait. Time is HOI4-simple: **1 real day = 1 ruler year**,
settled lazily when you check ``.dynasty`` (no background task).
Rulers die of old age somewhere in their late 60s–80s; the heir
succeeds (adult heir: stability bonus; child heir: regency crisis;
no heir: succession crisis). The new ruler's trait pays a small
one-time bonus on succession.

``.dynasty marry <nation>`` proposes a marriage alliance: players
accept/decline with ``.dynasty accept``; bot empires roll on the
spot (dowry 500 gold). Both houses gain happiness and the marriage
is recorded. ``.dynasty abdicate`` hands power to the heir early.

Storage: civ field ``dynasty`` {house, generation, ruler {...},
heir {...}|None, past [...], marriages [...], proposal {...}}.
Founding is deterministic per nation (seeded by uid+name) so a
re-founded dynasty is the same house; later generations roll
fresh. Player land is never touched by succession.
"""
import random
from datetime import datetime, timezone

DAYS_PER_YEAR = 1.0
MARRY_DOWRY_BOT = 500
MARRY_HAPPINESS = 10
MARRY_COOLDOWN_DAYS = 30
BOT_ACCEPT_CHANCE = 0.6
ADULT_HEIR_AGE = 16

TITLES = {
    "monarchy": ("King", "Queen"),
    "democracy": ("President", "President"),
    "republic": ("President", "President"),
    "communism": ("Chairman", "Chairwoman"),
    "socialism": ("Premier", "Premier"),
    "fascism": ("Caudillo", "Caudilla"),
    "theocracy": ("High Priest", "High Priestess"),
    "capitalism": ("Chief Executive", "Chief Executive"),
    "anarchy": ("First Speaker", "First Speaker"),
    "terrorism": ("Warlord", "Warlord"),
}
DEFAULT_TITLES = ("Ruler", "Ruler")

FIRST_NAMES = [
    "Alexander", "Catherine", "Frederick", "Isabella", "Napoleon",
    "Victoria", "Augustus", "Eleanor", "Charles", "Maria",
    "Henry", "Anne", "Louis", "Sophia", "Ivan", "Olga",
    "Wilhelm", "Elisabeth", "Otto", "Margaret", "Philip",
    "Joanna", "Stefan", "Amina", "Tariq", "Layla", "Kenji",
    "Yuki", "Arjun", "Priya", "Mateo", "Lucia", "Bjorn",
    "Freya", "Vladislav", "Milena", "Casimir", "Hedwig",
]
HOUSE_NAMES = [
    "Valois", "Habsburg", "Romanov", "Bourbon", "Tudor",
    "Hohenzollern", "Savoy", "Medici", "Osman", "Qing",
    "Tokugawa", "Mughal", "Capet", "Plantagenet", "Vasa",
    "Oldenburg", "Braganza", "Sforza", "Rurik", "Piast",
    "Arpad", "Kara", "Solano", "Brandt", "Moreau", "Kowalski",
]
# trait -> (blurb, succession effect dict)
TRAITS = {
    "Administrator": ("the tax rolls finally add up",
                      {"gold": 500}),
    "General": ("the army drills at dawn now",
                {"soldiers": 100}),
    "Beloved": ("the people genuinely cheer",
                {"happiness": 10}),
    "Diplomat": ("every embassy sends gifts",
                 {"gold": 300, "happiness": 5}),
    "Reformer": ("old laws, new broom",
                 {"happiness": 5, "gold": 200}),
    "Tyrant": ("order, at a price",
               {"soldiers": 200, "happiness": -10}),
    "Scholar": ("the court library doubles",
                {"gold": 200}),
    "Merchant": ("caravans queue at the gates",
                 {"gold": 800}),
}


def _num(value, default=0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _iso(dt):
    return dt.astimezone(timezone.utc).replace(
        tzinfo=None).isoformat()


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
    return (now.replace(tzinfo=timezone.utc)
            if now.tzinfo is None else now)


def _person(rng, age):
    female = rng.random() < 0.5
    return {"name": rng.choice(FIRST_NAMES), "female": female,
            "age_at": int(age), "trait": rng.choice(list(TRAITS))}


def age_of(person, now=None):
    """Current age: age_at + 1 year per real day since stamped."""
    if not person:
        return None
    now = _now(now)
    stamped = _parse(person.get("stamped_at"))
    years = 0
    if stamped:
        years = int((now - stamped).total_seconds()
                    // (86400 * DAYS_PER_YEAR))
    return int(_num(person.get("age_at"))) + max(0, years)


def title_of(civ, person):
    titles = TITLES.get(str((civ or {}).get("ideology") or "")
                        .lower(), DEFAULT_TITLES)
    return titles[1] if (person or {}).get("female") else titles[0]


def ruler_label(civ, dynasty, now=None):
    ruler = (dynasty or {}).get("ruler") or {}
    return (f"{title_of(civ, ruler)} {ruler.get('name')} "
            f"of House {(dynasty or {}).get('house')} "
            f"(age {age_of(ruler, now)})")


def found_dynasty(civ, now=None, rng=None):
    """Deterministic founding house for a civ (pure)."""
    now = _now(now)
    if rng is None:
        seed = f"{(civ or {}).get('user_id')}:{(civ or {}).get('name')}"
        rng = random.Random(seed)
    ruler = _person(rng, rng.randint(28, 55))
    ruler["stamped_at"] = _iso(now)
    ruler["lifespan"] = rng.randint(66, 86)
    ruler["since"] = _iso(now)
    heir = None
    if rng.random() < 0.8:
        heir = _person(rng, rng.randint(4, 26))
        heir["stamped_at"] = _iso(now)
    return {"house": rng.choice(HOUSE_NAMES), "generation": 1,
            "ruler": ruler, "heir": heir, "past": [],
            "marriages": [], "proposal": None,
            "last_marriage_at": None, "founded_at": _iso(now)}


def dynasty_of(civ):
    dynasty = (civ or {}).get("dynasty")
    return dynasty if isinstance(dynasty, dict) \
        and dynasty.get("ruler") else None


def _apply_effect(civ, effect):
    updates = {}
    if effect.get("gold"):
        resources = dict(civ.get("resources") or {})
        resources["gold"] = int(_num(resources.get("gold"))) \
            + effect["gold"]
        updates["resources"] = resources
    if effect.get("soldiers"):
        military = dict(civ.get("military") or {})
        military["soldiers"] = int(_num(military.get("soldiers"))) \
            + effect["soldiers"]
        updates["military"] = military
    if effect.get("happiness"):
        population = dict(civ.get("population") or {})
        population["happiness"] = max(
            0, min(100, int(_num(population.get("happiness"), 50))
                   + effect["happiness"]))
        updates["population"] = population
    return updates


def _happiness_update(civ, delta):
    population = dict(civ.get("population") or {})
    population["happiness"] = max(
        0, min(100, int(_num(population.get("happiness"), 50))
               + delta))
    return population


def _succeed(civ, dynasty, now, rng, reason):
    """Mutate a dynasty dict copy through a succession.
    Returns (dynasty, event dict, civ updates)."""
    old = dynasty["ruler"]
    heir = dynasty.get("heir")
    past = list(dynasty.get("past") or [])
    past.append({"name": old.get("name"),
                 "age": age_of(old, now), "reason": reason})
    dynasty["past"] = past[-5:]
    dynasty["generation"] = int(_num(dynasty.get("generation"),
                                     1)) + 1
    crisis = None
    happiness = 0
    if heir:
        heir_age = age_of(heir, now)
        new_ruler = dict(heir)
        new_ruler["age_at"] = heir_age
        if heir_age < ADULT_HEIR_AGE:
            crisis = "regency"
            happiness = -10
        else:
            happiness = 5
    else:
        crisis = "no_heir"
        happiness = -15
        new_ruler = _person(rng, rng.randint(30, 50))
    new_ruler["stamped_at"] = _iso(now)
    new_ruler["since"] = _iso(now)
    new_ruler["lifespan"] = rng.randint(66, 86)
    dynasty["ruler"] = new_ruler
    new_heir = None
    if rng.random() < 0.85:
        new_heir = _person(rng, rng.randint(2, 24))
        new_heir["stamped_at"] = _iso(now)
    dynasty["heir"] = new_heir
    trait = new_ruler.get("trait")
    _blurb, effect = TRAITS.get(trait, ("", {}))
    updates = _apply_effect(civ, effect)
    if happiness:
        base = dict(civ)
        if "population" in updates:
            base["population"] = updates["population"]
        updates["population"] = _happiness_update(base, happiness)
    event = {"old_name": old.get("name"),
             "old_age": age_of(old, now), "reason": reason,
             "new_name": new_ruler.get("name"),
             "new_age": age_of(new_ruler, now),
             "trait": trait, "crisis": crisis,
             "happiness": happiness, "effect": effect,
             "generation": dynasty["generation"]}
    return dynasty, event, updates


def settle_dynasty(db, uid, now=None, rng=None):
    """Found the dynasty if missing; run a succession if the
    ruler has died of old age. Returns {status, dynasty, event?}."""
    now, uid = _now(now), str(uid)
    rng = rng or random

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        dynasty = dynasty_of(civ)
        if not dynasty:
            dynasty = found_dynasty({**civ, "user_id": uid}, now)
            return ({"status": "ok", "founded": True,
                     "dynasty": dynasty},
                    [("update", "civilizations", uid,
                      {"dynasty": dynasty})])
        ruler = dynasty["ruler"]
        lifespan = int(_num(ruler.get("lifespan"), 75))
        if age_of(ruler, now) < lifespan:
            return {"status": "ok", "dynasty": dynasty}, []
        dynasty = {**dynasty, "ruler": dict(ruler)}
        dynasty, event, updates = _succeed(
            civ, dynasty, now, rng, "died")
        updates["dynasty"] = dynasty
        return ({"status": "ok", "dynasty": dynasty,
                 "event": event},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def abdicate(db, uid, now=None, rng=None):
    now, uid = _now(now), str(uid)
    rng = rng or random
    settled = settle_dynasty(db, uid, now=now, rng=rng)
    if settled.get("status") != "ok":
        return settled
    if settled.get("event"):
        return {"status": "error", "reason": "just_succeeded",
                "event": settled["event"]}

    def mutator(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        dynasty = dynasty_of(civ)
        if not dynasty:
            return {"status": "error", "reason": "no_dynasty"}, []
        if not dynasty.get("heir"):
            return {"status": "error", "reason": "no_heir"}, []
        dynasty = {**dynasty, "ruler": dict(dynasty["ruler"])}
        dynasty, event, updates = _succeed(
            civ, dynasty, now, rng, "abdicated")
        base = dict(civ)
        if "population" in updates:
            base["population"] = updates["population"]
        updates["population"] = _happiness_update(base, -5)
        updates["dynasty"] = dynasty
        return ({"status": "ok", "dynasty": dynasty,
                 "event": event},
                [("update", "civilizations", uid, updates)])

    ok, result = db.transact_documents(
        [("civilizations", uid)], mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def _marry_writes(docs, a_id, b_id, now):
    """Both houses record the marriage + happiness. Caller ensures
    both dynasties exist in docs (founding inline if needed)."""
    writes, labels = [], {}
    for uid, other_id in ((a_id, b_id), (b_id, a_id)):
        civ = docs[("civilizations", uid)]
        other = docs[("civilizations", other_id)]
        dynasty = dynasty_of(civ) or found_dynasty(
            {**civ, "user_id": uid}, now)
        dynasty = {**dynasty}
        marriages = list(dynasty.get("marriages") or [])
        marriages.append({
            "with_id": other_id,
            "with_name": (other or {}).get("name"),
            "with_house": (dynasty_of(other) or {}).get("house"),
            "at": _iso(now)})
        dynasty["marriages"] = marriages[-10:]
        dynasty["proposal"] = None
        dynasty["last_marriage_at"] = _iso(now)
        labels[uid] = ruler_label(civ, dynasty, now)
        writes.append(("update", "civilizations", uid, {
            "dynasty": dynasty,
            "population": _happiness_update(civ, MARRY_HAPPINESS)}))
    return writes, labels


def _marriage_cooldown(dynasty, now):
    last = _parse((dynasty or {}).get("last_marriage_at"))
    if last and (now - last).days < MARRY_COOLDOWN_DAYS:
        return MARRY_COOLDOWN_DAYS - (now - last).days
    return 0


def propose_marriage(db, uid, target_id, now=None, rng=None):
    """Player target: store a proposal they accept/decline.
    Bot target: rolls on the spot, dowry paid on accept."""
    now, uid, target_id = _now(now), str(uid), str(target_id)
    rng = rng or random
    if uid == target_id:
        return {"status": "error", "reason": "self"}
    settle_dynasty(db, uid, now=now, rng=rng)

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        target = docs[("civilizations", target_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        if not target:
            return {"status": "error", "reason": "no_target"}, []
        my_dynasty = dynasty_of(mine) or found_dynasty(
            {**mine, "user_id": uid}, now)
        wait = _marriage_cooldown(my_dynasty, now)
        if wait:
            return ({"status": "error", "reason": "cooldown",
                     "wait_days": wait}, [])
        if target.get("is_bot"):
            gold = int(_num((mine.get("resources") or {})
                            .get("gold")))
            if gold < MARRY_DOWRY_BOT:
                return ({"status": "error",
                         "reason": "insufficient",
                         "dowry": MARRY_DOWRY_BOT, "gold": gold}, [])
            if rng.random() >= BOT_ACCEPT_CHANCE:
                return ({"status": "ok", "accepted": False,
                         "target_name": target.get("name")}, [])
            writes, labels = _marry_writes(docs, uid, target_id, now)
            merged = []
            for action, coll, doc_id, data in writes:
                if doc_id == uid:
                    data = dict(data)
                    resources = dict(mine.get("resources") or {})
                    resources["gold"] = gold - MARRY_DOWRY_BOT
                    data["resources"] = resources
                merged.append((action, coll, doc_id, data))
            return ({"status": "ok", "accepted": True,
                     "target_name": target.get("name"),
                     "dowry": MARRY_DOWRY_BOT,
                     "labels": labels}, merged)
        target_dynasty = dynasty_of(target) or found_dynasty(
            {**target, "user_id": target_id}, now)
        if (target_dynasty.get("proposal") or {}).get("from_id"):
            return ({"status": "error",
                     "reason": "proposal_pending",
                     "target_name": target.get("name")}, [])
        target_dynasty = {**target_dynasty, "proposal": {
            "from_id": uid, "from_name": mine.get("name"),
            "from_house": my_dynasty.get("house"),
            "at": _iso(now)}}
        writes = [("update", "civilizations", target_id,
                   {"dynasty": target_dynasty})]
        if not dynasty_of(mine):
            writes.append(("update", "civilizations", uid,
                           {"dynasty": my_dynasty}))
        return ({"status": "ok", "accepted": None,
                 "target_name": target.get("name")}, writes)

    ok, result = db.transact_documents(
        [("civilizations", uid), ("civilizations", target_id)],
        mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def decide_marriage(db, uid, accept=True, now=None, rng=None):
    now, uid = _now(now), str(uid)
    rng = rng or random
    civ = db.get_civilization(uid) or {}
    proposal = (dynasty_of(civ) or {}).get("proposal") or {}
    from_id = proposal.get("from_id")
    if not from_id:
        return {"status": "error", "reason": "no_proposal"}
    from_id = str(from_id)

    def mutator(docs):
        mine = docs[("civilizations", uid)]
        proposer = docs[("civilizations", from_id)]
        if not mine:
            return {"status": "error", "reason": "no_civ"}, []
        dynasty = dynasty_of(mine) or {}
        proposal_now = dynasty.get("proposal") or {}
        if str(proposal_now.get("from_id")) != from_id:
            return {"status": "error", "reason": "no_proposal"}, []
        if not accept or not proposer:
            dynasty = {**dynasty, "proposal": None}
            return ({"status": "ok", "accepted": False,
                     "from_name": proposal_now.get("from_name")},
                    [("update", "civilizations", uid,
                      {"dynasty": dynasty})])
        writes, labels = _marry_writes(docs, from_id, uid, now)
        return ({"status": "ok", "accepted": True,
                 "from_name": proposer.get("name"),
                 "labels": labels}, writes)

    ok, result = db.transact_documents(
        [("civilizations", uid), ("civilizations", from_id)],
        mutator)
    return result if ok and result else {"status": "error",
                                         "reason": "failed"}


def dynasty_line(civ, now=None):
    dynasty = dynasty_of(civ)
    if not dynasty:
        return "👑 No dynasty yet — `.dynasty` founds your house"
    now = _now(now)
    ruler = dynasty["ruler"]
    heir = dynasty.get("heir")
    line = f"👑 {ruler_label(civ, dynasty, now)}"
    if age_of(ruler, now) >= int(_num(ruler.get("lifespan"), 75)):
        line += " — succession due, check `.dynasty`"
    elif heir:
        line += (f" · heir {heir.get('name')} "
                 f"(age {age_of(heir, now)})")
    else:
        line += " · **no heir** — succession crisis brewing"
    proposal = dynasty.get("proposal") or {}
    if proposal.get("from_id"):
        line += (f" · 💍 proposal from {proposal.get('from_name')}"
                 " (`.dynasty accept`)")
    return line
