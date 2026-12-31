"""War naming: every war gets a proper name.

Rules:
  * Two nations only -> "The {ShortA}-{ShortB} War"
    (Concrete Republic vs Napoleonic France -> The Concrete-French
    War). A repeat war between the same pair gets an ordinal:
    "The Second Concrete-French War".
  * Coalition war (3+ nations) or a huge war (8+ provinces involved)
    -> grand regional style: "The First European War", ordinal
    counted per region across war history. Region = majority
    continent of the involved provinces.
  * Names are stored on the war doc at declaration
    (war_name / war_name_kind / war_region / war_name_auto).
    Older docs without a name are backfilled deterministically
    (oldest first) on read/list and persisted.
  * When a coalition joins a pair war, an auto-generated name is
    upgraded to the regional style. Custom names (.warname) are
    never overwritten (war_name_auto=False).
"""
import logging
import re
from collections import Counter

logger = logging.getLogger(__name__)

GENERIC_TOKENS = {
    "the", "republic", "empire", "kingdom", "federation", "union",
    "state", "states", "principality", "sultanate", "emirate",
    "commonwealth", "confederation", "democratic", "people's",
    "peoples", "grand", "united", "federal", "imperial", "royal",
    "reich", "of", "and", "new",
}

DEMONYMS = {
    "france": "French", "germany": "German", "spain": "Spanish",
    "italy": "Italian", "britain": "British", "england": "English",
    "scotland": "Scottish", "wales": "Welsh", "ireland": "Irish",
    "russia": "Russian", "china": "Chinese", "japan": "Japanese",
    "america": "American", "poland": "Polish", "turkey": "Turkish",
    "persia": "Persian", "iran": "Iranian", "egypt": "Egyptian",
    "greece": "Greek", "rome": "Roman", "netherlands": "Dutch",
    "holland": "Dutch", "portugal": "Portuguese", "sweden": "Swedish",
    "norway": "Norwegian", "denmark": "Danish", "austria": "Austrian",
    "hungary": "Hungarian", "ukraine": "Ukrainian", "korea": "Korean",
    "india": "Indian", "brazil": "Brazilian", "mexico": "Mexican",
    "canada": "Canadian", "australia": "Australian",
    "arabia": "Arabian", "mongolia": "Mongolian",
    "vietnam": "Vietnamese", "thailand": "Thai",
    "indonesia": "Indonesian", "philippines": "Philippine",
    "pakistan": "Pakistani", "iraq": "Iraqi", "syria": "Syrian",
    "israel": "Israeli", "finland": "Finnish", "belgium": "Belgian",
    "switzerland": "Swiss", "czechia": "Czech", "slovakia": "Slovak",
    "romania": "Romanian", "bulgaria": "Bulgarian",
    "serbia": "Serbian", "croatia": "Croatian", "albania": "Albanian",
    "lithuania": "Lithuanian", "latvia": "Latvian",
    "estonia": "Estonian", "iceland": "Icelandic",
    "argentina": "Argentine", "chile": "Chilean", "peru": "Peruvian",
    "colombia": "Colombian", "venezuela": "Venezuelan",
    "nigeria": "Nigerian", "ethiopia": "Ethiopian", "kenya": "Kenyan",
    "morocco": "Moroccan", "algeria": "Algerian",
    "tunisia": "Tunisian", "libya": "Libyan", "sudan": "Sudanese",
    "afghanistan": "Afghan", "kazakhstan": "Kazakh",
    "uzbekistan": "Uzbek", "azerbaijan": "Azerbaijani",
    "georgia": "Georgian", "armenia": "Armenian", "nepal": "Nepali",
    "bangladesh": "Bangladeshi", "myanmar": "Burmese",
    "cambodia": "Cambodian", "laos": "Lao", "malaysia": "Malaysian",
    "singapore": "Singaporean", "taiwan": "Taiwanese", "cuba": "Cuban",
    "jamaica": "Jamaican", "haiti": "Haitian", "panama": "Panamanian",
    "guatemala": "Guatemalan", "honduras": "Honduran",
    "nicaragua": "Nicaraguan", "ecuador": "Ecuadorian",
    "bolivia": "Bolivian", "paraguay": "Paraguayan",
    "uruguay": "Uruguayan", "angola": "Angolan", "zambia": "Zambian",
    "zimbabwe": "Zimbabwean", "mozambique": "Mozambican",
    "madagascar": "Malagasy", "somalia": "Somali", "yemen": "Yemeni",
    "oman": "Omani", "qatar": "Qatari", "kuwait": "Kuwaiti",
    "jordan": "Jordanian", "lebanon": "Lebanese", "cyprus": "Cypriot",
    "malta": "Maltese", "luxembourg": "Luxembourgish",
    "monaco": "Monegasque", "andorra": "Andorran",
    "montenegro": "Montenegrin", "macedonia": "Macedonian",
    "slovenia": "Slovenian", "bosnia": "Bosnian", "kosovo": "Kosovar",
    "moldova": "Moldovan", "belarus": "Belarusian",
}

REGION_ADJECTIVES = {
    "Europe": "European", "Asia": "Asian", "Africa": "African",
    "North America": "North American",
    "South America": "South American", "Oceania": "Oceanian",
    "Antarctica": "Antarctic",
}

ORDINALS = ["First", "Second", "Third", "Fourth", "Fifth", "Sixth",
            "Seventh", "Eighth", "Ninth", "Tenth", "Eleventh",
            "Twelfth", "Thirteenth", "Fourteenth", "Fifteenth",
            "Sixteenth", "Seventeenth", "Eighteenth", "Nineteenth",
            "Twentieth"]


def ordinal(n):
    n = max(1, int(n))
    if n <= len(ORDINALS):
        return ORDINALS[n - 1]
    suffix = ("th" if 10 <= n % 100 <= 20 else
              {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th"))
    return f"{n}{suffix}"


def short_name(name):
    """Nation name -> war-name component (demonym-ish, recognizable)."""
    tokens = re.findall(r"[A-Za-zÀ-ÿ']+", str(name or ""))
    kept = [t for t in tokens if t.casefold() not in GENERIC_TOKENS]
    if not kept:
        kept = tokens or ["Unknown"]
    for token in reversed(kept):
        demonym = DEMONYMS.get(token.casefold())
        if demonym:
            return demonym
    short = " ".join(kept)
    if len(short) > 24:
        short = short[:24].rstrip()
    return short


from bot.regions import expand_owned


def region_for_provinces(provinces):
    """Majority continent of involved provinces, or None."""
    from bot.regions import expand_owned
    provinces = expand_owned(list(provinces or []))
    try:
        from bot.regions import (PROVINCE_TO_SUBREGION,
                                 SUBREGION_TO_CONTINENT)
    except Exception:
        return None
    counts = Counter()
    for province in provinces or []:
        sub = PROVINCE_TO_SUBREGION.get(province)
        continent = SUBREGION_TO_CONTINENT.get(sub) if sub else None
        if continent:
            counts[continent] += 1
    if not counts:
        return None
    return counts.most_common(1)[0][0]


def _pair_key(a, b):
    return tuple(sorted([str(a), str(b)]))


def _country_count(provinces):
    """Distinct parent countries involved (states count once)."""
    from bot.regions import expand_owned, parent_of
    return len({parent_of(p) or p
                for p in expand_owned(list(provinces or ()))})


def generate_war_name(attacker_name, defender_name, *,
                      attacker_id=None, defender_id=None,
                      participant_count=2, provinces=(),
                      prior_wars=()):
    """(war_name, kind, region) for a new/backfilled war.

    prior_wars: earlier war docs (with war_name_kind/war_region and
    attacker/defender ids) used for ordinal counting."""
    region = region_for_provinces(provinces)
    grand = region and (participant_count >= 3
                        or _country_count(provinces) >= 8)
    if grand:
        n = 1 + sum(1 for w in prior_wars
                    if w.get("war_name_kind") == "regional"
                    and w.get("war_region") == region)
        return (f"The {ordinal(n)} {REGION_ADJECTIVES[region]} War",
                "regional", region)
    pair = _pair_key(attacker_id, defender_id)
    n = 1 + sum(1 for w in prior_wars
                if attacker_id is not None
                and _pair_key(w.get("attacker_id"),
                              w.get("defender_id")) == pair)
    base = f"{short_name(attacker_name)}-{short_name(defender_name)}"
    if n > 1:
        return f"The {ordinal(n)} {base} War", "pair", region
    return f"The {base} War", "pair", region


# ---- db-backed helpers ---------------------------------------------------

def _all_wars(db):
    wars = []
    try:
        for doc in db.client.collection("wars").stream():
            data = doc.to_dict() or {}
            data["id"] = doc.id
            wars.append(data)
    except Exception:
        logger.exception("war scan for naming failed")
    wars.sort(key=lambda w: (str(w.get("declared_at") or ""),
                             str(w.get("id") or "")))
    return wars


def _civ_name(db, uid, cache):
    uid = str(uid)
    if uid not in cache:
        civ = db.get_civilization(uid) or {}
        cache[uid] = civ.get("name") or "Unknown"
    return cache[uid]


def _provinces_by_owner(db):
    out = {}
    try:
        territories = db.get_all_territories() or {}
    except Exception:
        territories = {}
    for province, info in territories.items():
        owner = str((info or {}).get("owner_id") or "")
        if owner:
            out.setdefault(owner, []).append(province)
    return out


def _participant_count(db, war, coalitions=None):
    if coalitions is None:
        try:
            from bot import coalition as coal
            coalitions = coal._all_coalitions(db)
        except Exception:
            coalitions = []
    members = set()
    for coal_doc in coalitions:
        if str(coal_doc.get("war_id")) == str(war.get("id")):
            members.update(str(m) for m in
                           coal_doc.get("members") or [])
    members.discard(str(war.get("attacker_id")))
    members.discard(str(war.get("defender_id")))
    return 2 + len(members)


def _name_fields(db, war, prior_wars, name_cache, provinces_by_owner,
                 coalitions=None):
    attacker_id = str(war.get("attacker_id"))
    if war.get("war_type") == "civil" or war.get("type") == "civil" \
            or str(war.get("defender_id") or "").startswith(
                "rebels:"):
        from bot.civil_war import civil_war_name
        nation = (war.get("civil") or {}).get("nation_name") \
            or _civ_name(db, attacker_id, name_cache)
        prior = sum(1 for w in prior_wars
                    if (w.get("war_type") == "civil"
                        or str(w.get("defender_id") or "")
                        .startswith("rebels:"))
                    and str(w.get("attacker_id")) == attacker_id)
        return {"war_name": civil_war_name(nation, prior),
                "war_name_kind": "civil", "war_region": None,
                "war_name_auto": True}
    defender_id = str(war.get("defender_id"))
    provinces = (provinces_by_owner.get(attacker_id, [])
                 + provinces_by_owner.get(defender_id, []))
    name, kind, region = generate_war_name(
        _civ_name(db, attacker_id, name_cache),
        _civ_name(db, defender_id, name_cache),
        attacker_id=attacker_id, defender_id=defender_id,
        participant_count=_participant_count(db, war, coalitions),
        provinces=provinces, prior_wars=prior_wars)
    return {"war_name": name, "war_name_kind": kind,
            "war_region": region, "war_name_auto": True}


def name_new_war(db, attacker_id, defender_id, prior_wars=None,
                 provinces_by_owner=None, name_cache=None):
    """Name fields for a war about to be declared. Callers that
    already hold wars/ownership in memory (bot tick) pass them
    to avoid re-reading territories/wars from the DB."""
    war = {"id": None, "attacker_id": str(attacker_id),
           "defender_id": str(defender_id)}
    return _name_fields(
        db, war,
        _all_wars(db) if prior_wars is None else prior_wars,
        {} if name_cache is None else name_cache,
        _provinces_by_owner(db) if provinces_by_owner is None
        else provinces_by_owner, coalitions=[])


def ensure_war_names(db, wars=None, read_only=False):
    """Backfill war_name on docs missing it (oldest first, so
    ordinals are deterministic), persist, return wars with names."""
    if wars is not None and all(w.get("war_name") for w in wars):
        return wars
    all_wars = _all_wars(db)
    by_id = {str(w.get("id")): w for w in all_wars}
    name_cache = {}
    provinces_by_owner = None
    coalitions = None
    prior = []
    for war in all_wars:
        if not war.get("war_name"):
            if provinces_by_owner is None:
                provinces_by_owner = _provinces_by_owner(db)
                try:
                    from bot import coalition as coal
                    coalitions = coal._all_coalitions(db)
                except Exception:
                    coalitions = []
            fields = _name_fields(db, war, prior, name_cache,
                                  provinces_by_owner, coalitions)
            war.update(fields)
            if not read_only:
                try:
                    db.client.collection("wars").document(
                        str(war.get("id"))).update(fields)
                except Exception:
                    logger.exception("war name backfill persist failed")
        prior.append(war)
    if wars is None:
        return all_wars
    for war in wars:
        named = by_id.get(str(war.get("id")))
        if named:
            for key in ("war_name", "war_name_kind", "war_region",
                        "war_name_auto"):
                if named.get(key) is not None:
                    war[key] = named[key]
    return wars


def war_display_name(db, war):
    if war.get("war_name"):
        return war["war_name"]
    ensure_war_names(db, [war])
    return war.get("war_name") or "The War"


def maybe_upgrade_many(db, war_ids):
    """maybe_upgrade_for_coalition for several wars in one pass.

    One wars scan, one coalitions scan, one territories read and
    one batched write for every upgrade — the per-join version
    rescanned all three per ally because each name write
    invalidated the wars scan cache. Returns {war_id: name}."""
    wanted = [str(w) for w in dict.fromkeys(war_ids)]
    wars = ensure_war_names(db)
    by_id = {str(w.get("id")): w for w in wars}
    names = {wid: (by_id.get(wid) or {}).get("war_name")
             for wid in wanted}
    todo = [by_id[wid] for wid in wanted
            if wid in by_id
            and by_id[wid].get("war_name_auto", True)
            and by_id[wid].get("war_name_kind")
            not in ("civil", "regional")]
    if not todo:
        return names
    try:
        from bot import coalition as coal
        coalitions = coal._all_coalitions(db)
    except Exception:
        coalitions = []
    provinces_by_owner = _provinces_by_owner(db)
    name_cache = {}
    batch = db.client.batch()
    upgraded = 0
    for war in todo:
        prior = [w for w in wars
                 if str(w.get("id")) != str(war.get("id"))]
        fields = _name_fields(db, war, prior, name_cache,
                              provinces_by_owner, coalitions)
        if fields["war_name_kind"] != "regional":
            continue
        batch.update(db.client.collection("wars").document(
            str(war.get("id"))), fields)
        war.update(fields)
        names[str(war.get("id"))] = war["war_name"]
        upgraded += 1
    if upgraded:
        try:
            batch.commit()
        except Exception:
            logger.exception("war name upgrade persist failed")
    return names


def maybe_upgrade_for_coalition(db, war_id):
    """Coalition joined: upgrade an auto pair name to the grand
    regional style. Returns the (possibly new) war name."""
    return maybe_upgrade_many(db, [war_id]).get(str(war_id))
