"""Capital fall / winner-takes-all + successor states.

Aahil (2026-12-28): every country has a capital; if an enemy
captures it the nation crumbles. Small/medium nations collapse
entirely — remaining provinces go to the conqueror. Super-big
empires break into historically/culturally real successor states
(Soviet Union -> Free Russia + its republic puppets go free,
German Empire -> The German Reich, Canada -> Quebec +
Newfoundland, India -> Pakistan + Bangladesh, ...). Puppets of a
crumbled overlord go independent. A PLAYER whose capital falls
continues as a remnant: keeps up to 3 remaining provinces, half
the army, all gold/stats, renamed "Free <name>" — progress is
never deleted; with 0 provinces left the starter-land rescue
(.start/.expand/.move) applies as before.

The German Reich flag is the black-white-red imperial tricolour
variant — never a swastika flag.

``apply_crumble`` works in-memory (bot tick: civs/by_id/
by_province/dirty_territories/touch/events, one batched write).
``crumble_db`` is the sync DB wrapper for player attacks.
"""
import logging

logger = logging.getLogger(__name__)

BIG_REMAINING = 5       # remaining provinces => successor split
# (Canada/India are 6 provinces: capital falls, 5 remain.)
PLAYER_REMNANT = 3      # provinces a fallen player keeps
CAPITAL_DEFENCE_BONUS = 0.25

# defender name -> [(successor, tier, colour, [land entries], basis)]
# Land entries expand via regions.states_of like HISTORIC_LAND.
# Only provinces the defender still holds at crumble time move;
# unmatched remaining provinces go to the conqueror.
SUCCESSORS = {
    "Soviet Union": [
        ("Free Russia", "medium", "#3B5B8C", ["Russia"],
         "post-Soviet Russia (white-blue-red flag); the 14 "
         "republic puppets go independent separately"),
        ("Ukraine", "medium", "#3B6EA5", ["Ukraine"],
         "Soviet republic independence 1991"),
        ("Belarus", "easy", "#4A7A4A", ["Belarus"],
         "Soviet republic independence 1991"),
        ("Kazakhstan", "medium", "#2E8C9E", ["Kazakhstan"],
         "Soviet republic independence 1991"),
        ("Lithuania", "easy", "#C9A227", ["Lithuania"],
         "Baltic independence 1990-91"),
        ("Latvia", "easy", "#8E2A3C", ["Latvia"],
         "Baltic independence 1990-91"),
        ("Estonia", "easy", "#2B2F36", ["Estonia"],
         "Baltic independence 1990-91"),
        ("Georgia", "easy", "#B03030", ["Georgia"],
         "Soviet republic independence 1991"),
        ("Armenia", "easy", "#C46A2B", ["Armenia"],
         "Soviet republic independence 1991"),
        ("Azerbaijan", "easy", "#2E7A76", ["Azerbaijan"],
         "Soviet republic independence 1991"),
    ],
    "German Empire": [
        ("The German Reich", "medium", "#3A3A3A", ["Germany"],
         "Weimar/Reich successor state; black-white-red "
         "imperial tricolour variant, no swastika"),
        ("Poland", "medium", "#B03030",
         ["Pomerania (Poland)", "Silesia (Poland)",
          "East Prussia (Poland)"],
         "Polish lands restored after WW1/WW2"),
    ],
    "Kingdom of Prussia": [
        ("The German Reich", "medium", "#3A3A3A", ["Germany"],
         "Prussia absorbed into the German Reich"),
        ("Poland", "medium", "#B03030",
         ["Greater Poland (Poland)", "East Prussia (Poland)"],
         "Polish lands restored after WW1"),
    ],
    "British Empire": [
        ("England", "medium", "#C9C9C9",
         ["Northern England (United Kingdom)"],
         "England after the Union breaks"),
        ("Scotland", "easy", "#2B4A8C",
         ["Scotland (United Kingdom)"], "Scottish independence"),
        ("Wales", "easy", "#2E7A4A", ["Wales (United Kingdom)"],
         "Welsh independence"),
        ("Ireland", "easy", "#2E7A4A", ["Ireland"],
         "Irish independence 1922"),
        ("Australia", "medium", "#1F3A66", ["Australia"],
         "Dominion independence"),
        ("New Zealand", "easy", "#2B2F36", ["New Zealand"],
         "Dominion independence"),
        ("Pakistan", "medium", "#2E6B3A", ["Pakistan"],
         "Partition of British India 1947"),
        ("Bangladesh", "easy", "#2E7A5E", ["Bangladesh"],
         "East Bengal / Bangladesh 1971"),
        ("Sri Lanka", "easy", "#8E5A2A", ["Sri Lanka"],
         "Ceylon independence 1948"),
        ("Myanmar", "easy", "#C9A227", ["Myanmar"],
         "Burma independence 1948"),
        ("Malaysia", "easy", "#27436E", ["Malaysia", "Singapore"],
         "Malaya independence 1957"),
        ("South Africa", "medium", "#2E7A5E", ["South Africa"],
         "Union/Republic of South Africa"),
        ("Nigeria", "medium", "#2E7A4A", ["Nigeria"],
         "Nigeria independence 1960"),
        ("Kenya", "easy", "#8E2A2A", ["Kenya"],
         "Kenya independence 1963"),
        ("Ghana", "easy", "#C9A227", ["Ghana"],
         "Gold Coast/Ghana independence 1957"),
        ("Jordan", "easy", "#2B2F36", ["Jordan", "Palestine"],
         "Transjordan independence 1946"),
        ("Yemen", "easy", "#A63A3A", ["Yemen"],
         "Aden/South Yemen independence 1967"),
    ],
    "Canada": [
        ("Quebec", "easy", "#2B4A8C", ["Quebec (Canada)"],
         "Quebec sovereignty movement"),
        ("Newfoundland", "easy", "#2E7A5E",
         ["Atlantic Canada (Canada)"],
         "Dominion of Newfoundland (pre-1949)"),
        ("Dominion of Canada", "medium", "#B03030",
         ["Ontario (Canada)", "Prairies (Canada)",
          "British Columbia (Canada)",
          "Northern Canada (Canada)"],
         "Canadian remnant state"),
    ],
    "India": [
        ("Pakistan", "medium", "#2E6B3A", ["West India (India)"],
         "Partition 1947"),
        ("Bangladesh", "easy", "#2E7A5E",
         ["East India (India)", "Northeast India (India)"],
         "East Bengal / Bangladesh"),
        ("Republic of India", "medium", "#C46A2B",
         ["North India (India)", "Central India (India)",
          "South India (India)"],
         "Indian remnant state"),
    ],
    "Ottoman Empire": [
        ("Turkey", "medium", "#A62B2B", ["Turkey"],
         "Republic of Turkey 1923"),
        ("Iraq", "easy", "#2E7A4A", ["Iraq"],
         "Kingdom of Iraq after WW1"),
        ("Syria", "easy", "#2E7A5E", ["Syria", "Lebanon"],
         "French Mandate Syria/Lebanon"),
        ("Jordan", "easy", "#2B2F36", ["Jordan", "Palestine"],
         "Transjordan after WW1"),
        ("Yemen", "easy", "#A63A3A", ["Yemen"],
         "Mutawakkilite Yemen independence 1918"),
    ],
    "Napoleonic France": [
        ("Free France", "medium", "#27436E", ["France"],
         "Free France / French Republic remnant"),
        ("Italy", "medium", "#2E7A5E",
         ["Piedmont (Italy)", "Liguria (Italy)",
          "Central Italy (Italy)"],
         "Italian unification"),
        ("Spain", "medium", "#A85B38", ["Catalonia (Spain)"],
         "Catalonia returns to Spain"),
    ],
    "Austrian Empire": [
        ("Austria", "easy", "#B03030", ["Austria"],
         "Republic of Austria 1918"),
        ("Hungary", "easy", "#2E7A4A", ["Hungary"],
         "Hungarian independence 1918"),
        ("Czechoslovakia", "easy", "#2B4A8C",
         ["Czechia", "Slovakia"], "Czechoslovakia 1918"),
        ("Yugoslavia", "easy", "#27436E",
         ["Croatia", "Slovenia", "Bosnia and Herzegovina"],
         "Kingdom of Yugoslavia 1918"),
    ],
    "Polish-Lithuanian Commonwealth": [
        ("Poland", "medium", "#B03030", ["Poland"],
         "Polish partitions / restoration"),
        ("Lithuania", "easy", "#C9A227", ["Lithuania"],
         "Lithuanian independence"),
        ("Ukraine", "medium", "#3B6EA5", ["Ukraine"],
         "Ukrainian lands split from Commonwealth"),
        ("Belarus", "easy", "#4A7A4A", ["Belarus", "Latvia"],
         "Belarusian/Latvian lands split off"),
    ],
    "Kingdom of Italy": [
        ("Republic of Italy", "medium", "#2E7A5E", ["Italy"],
         "Italian Republic 1946"),
        ("Libya", "easy", "#2E7A4A", ["Libya"],
         "Libyan independence 1951"),
    ],
    "Kingdom of Castile": [
        ("Spain", "medium", "#A85B38", ["Spain"],
         "Spanish remnant state"),
    ],
    "Mamluk Sultanate": [
        ("Syria", "easy", "#2E7A5E", ["Syria", "Lebanon"],
         "Levant successor states"),
        ("Jordan", "easy", "#2B2F36", ["Jordan", "Palestine"],
         "Transjordan/Palestine successors"),
        ("Hejaz", "easy", "#2F6B4F", ["Hejaz (Saudi Arabia)"],
         "Hashemite Hejaz"),
    ],
    "Qajar Persia": [
        ("Persia", "medium", "#35908A", ["Iran"],
         "Pahlavi Persia/Iran remnant"),
    ],
    "Roman Empire": [
        ("Byzantine Empire", "medium", "#6B2A5E",
         ["Greece", "Turkey"], "Eastern Roman/Byzantine Empire"),
        ("Western Roman Empire", "medium", "#8E2434",
         ["Italy", "France", "Spain"],
         "Western Roman Empire 395"),
    ],
}


def _expand(entries):
    from bot.regions import ALL_PROVINCES, states_of, \
        translate_province
    out = []
    for entry in entries or []:
        out.extend(states_of(entry) or [translate_province(entry)])
    return [p for p in dict.fromkeys(out) if p in ALL_PROVINCES]


def successor_specs(name):
    return SUCCESSORS.get(name) or []


def plan_crumble(defender_name, remaining, is_player=False):
    """Pure plan: {province: ('conqueror', None) |
    ('successor', spec) | ('remnant', None)}.

    Player: keeps up to PLAYER_REMNANT provinces (last ones —
    farthest from the fallen capital in list order), rest to
    conqueror. Bot: big + successor table => successors take
    their matched provinces, rest to conqueror. Small => all
    to conqueror (winner takes it all)."""
    remaining = list(remaining or [])
    plan = {}
    if is_player:
        # Contiguous remnant: BFS from the last province over
        # land adjacency, so the 3 kept provinces form one
        # defensible country, not scattered exclaves.
        keep = []
        if remaining:
            try:
                from bot import adjacency
                pool = set(remaining)
                # Try seeds last-first; keep the first cluster
                # that reaches PLAYER_REMNANT contiguously
                # (a lone exclave seed must not scatter it).
                for seed in reversed(remaining):
                    cluster, frontier = [], [seed]
                    while frontier and \
                            len(cluster) < PLAYER_REMNANT:
                        prov = frontier.pop(0)
                        if prov in cluster:
                            continue
                        cluster.append(prov)
                        frontier.extend(
                            n for n in adjacency.neighbors(
                                prov, sea=False)
                            if n in pool and n not in cluster)
                    if len(cluster) > len(keep):
                        keep = cluster
                    if len(keep) >= PLAYER_REMNANT:
                        break
            except Exception:
                keep = []
            for prov in reversed(remaining):
                if len(keep) >= PLAYER_REMNANT:
                    break
                if prov not in keep:
                    keep.append(prov)
        for prov in remaining:
            plan[prov] = ("remnant", None) if prov in keep \
                else ("conqueror", None)
        return plan
    specs = successor_specs(defender_name)
    if len(remaining) >= BIG_REMAINING and specs:
        claimed = set()
        for spec in specs:
            for prov in _expand(spec[3]):
                if prov in remaining and prov not in claimed:
                    plan[prov] = ("successor", spec)
                    claimed.add(prov)
    for prov in remaining:
        plan.setdefault(prov, ("conqueror", None))
    return plan


def apply_crumble(civs, by_id, by_province, dirty_territories,
                  touch, events, conqueror, defender, now=None):
    """In-memory crumble after defender's capital was captured.

    Defender's remaining land is redistributed per plan_crumble;
    puppets of the defender go independent; defender (bot) is
    wiped/respawn-eligible, player continues as remnant.
    Returns summary dict or None if nothing to crumble."""
    from bot import bot_countries as bc
    from bot import war_goals as wg
    from bot.utils import iso_utc, utcnow
    now = now or utcnow()
    remaining = list(defender.get("owned_territories") or [])
    is_player = not bc.is_bot(defender)
    plan = plan_crumble(defender.get("name"), remaining,
                        is_player=is_player)
    successors = {}
    to_conqueror = []
    remnant = []
    for prov, (kind, spec) in plan.items():
        if kind == "successor":
            successors.setdefault(spec[0], (spec, []))[1].append(prov)
        elif kind == "remnant":
            remnant.append(prov)
        else:
            to_conqueror.append(prov)

    def _move(prov, owner):
        owner.setdefault("owned_territories", [])
        if prov not in owner["owned_territories"]:
            owner["owned_territories"].append(prov)
        by_province[prov] = owner
        dirty_territories[prov] = {
            "owner_id": str(owner["user_id"]),
            "conquered_at": iso_utc(now),
            "previous_owner": str(defender["user_id"])}
        touch(owner)

    for prov in to_conqueror:
        _move(prov, conqueror)
    spawned = []
    for name, (spec, provinces) in successors.items():
        _n, tier, color, _entries, _basis = spec
        existing = next((c for c in civs
                         if c.get("name") == name), None)
        if existing is not None and bc.is_bot(existing):
            doc = existing
            doc["bot_wiped_at"] = None
            doc["puppet_of"] = None
        elif existing is not None:
            # A player already uses this name — land to conqueror
            # rather than hijacking their nation.
            for prov in provinces:
                _move(prov, conqueror)
                to_conqueror.append(prov)
            continue
        else:
            doc = bc._bot_doc(name, tier, color, provinces,
                              iso_utc(now))
            doc["user_id"] = bc.bot_id(name)
            doc["successor_of"] = defender.get("name")
            civs.append(doc)
            by_id[doc["user_id"]] = doc
        doc["owned_territories"] = list(dict.fromkeys(
            [p for p in (doc.get("owned_territories") or [])
             if p not in provinces]))
        for prov in provinces:
            _move(prov, doc)
        doc["capital_province"] = bc.capital_for(
            name, doc["owned_territories"])
        touch(doc)
        spawned.append(name)

    # Puppets of the crumbled overlord go independent (and stay
    # free: puppet_freed_at stops historic re-puppeting).
    freed = []
    for civ in civs:
        if str(civ.get("puppet_of") or "") == \
                str(defender["user_id"]):
            wg.free_puppet(civ, defender)
            civ["puppet_freed_at"] = iso_utc(now)
            touch(civ)
            freed.append(civ.get("name"))
    # Defender itself may be a puppet: that ends too.
    if defender.get("puppet_of"):
        overlord = by_id.get(str(defender["puppet_of"]))
        wg.free_puppet(defender, overlord)
        defender["puppet_freed_at"] = iso_utc(now)
        if overlord is not None:
            touch(overlord)
    defender["puppets"] = []
    defender["war_morale"] = 0
    defender["crumbled_at"] = iso_utc(now)
    defender["capital_fallen_to"] = str(conqueror["user_id"])
    if is_player:
        defender["owned_territories"] = remnant
        defender["capital_province"] = remnant[0] if remnant \
            else None
        mil = defender.setdefault("military", {})
        mil["soldiers"] = int((mil.get("soldiers", 0) or 0) // 2)
        # Rename only when land actually went to the conqueror:
        # keeping every remaining province is not a "Free"
        # remnant, the country just lost its capital.
        if remnant and to_conqueror and not str(
                defender.get("name") or "").startswith("Free "):
            defender["former_name"] = defender.get("name")
            defender["name"] = f"Free {defender.get('name')}"
    else:
        defender["owned_territories"] = []
        defender["capital_province"] = None
        defender["bot_wiped_at"] = iso_utc(now)
    touch(defender)
    touch(conqueror)
    _ping = (f" <@{defender['user_id']}>" if is_player else "")
    msg = (f"🏛️💥 **CAPITAL FALLEN!**{_ping} "
           f"{defender.get('name')} "
           f"crumbles to {conqueror.get('name')} — "
           f"{len(to_conqueror)} province(s) annexed outright")
    if spawned:
        msg += (f"; successor states rise: "
                f"**{', '.join(spawned)}**")
    if freed:
        msg += f"; puppets freed: **{', '.join(freed)}**"
    if is_player and remnant:
        msg += (f"; {defender.get('name')} fights on as a "
                f"remnant ({len(remnant)} provinces)")
    events.append(msg + ".")
    return {"to_conqueror": to_conqueror, "successors": spawned,
            "freed_puppets": freed, "remnant": remnant,
            "message": msg + "."}


def crumble_db(db, conqueror_id, defender_id, now=None):
    """Sync DB wrapper (player attack path). Loads all civs,
    applies in-memory, persists changed civs + territories,
    ends the pair's war. Returns summary or None."""
    civs = db.get_all_civilizations() or []
    by_id = {str(c["user_id"]): c for c in civs
             if c.get("user_id")}
    conqueror = by_id.get(str(conqueror_id))
    defender = by_id.get(str(defender_id))
    if not conqueror or not defender:
        return None
    # Legitimate-war guard: no crumble without an ongoing war
    # between exactly this pair (capital captured in battle).
    try:
        _wars = [dict(d.to_dict() or {}, id=d.id) for d in
                 db.client.collection("wars").stream()]
    except Exception:
        _wars = []
    _pair = {str(conqueror_id), str(defender_id)}
    _legit = any(w.get("result") == "ongoing" and
                 {str(w.get("attacker_id")),
                  str(w.get("defender_id"))} == _pair
                 for w in _wars)
    if not _legit:
        # Pact/coalition member capturing an enemy member's
        # capital is a legitimate belligerent too.
        try:
            from bot import coalition as _coal
            _legit = _coal.war_between(
                db, conqueror_id, defender_id) is not None
        except Exception:
            _legit = False
    if not _legit:
        logger.warning("capital crumble refused: no ongoing "
                       "war %s vs %s", conqueror_id, defender_id)
        return None
    by_province = {}
    for civ in civs:
        for prov in civ.get("owned_territories") or []:
            by_province[prov] = civ
    dirty_territories, events, touched = {}, [], {}

    def touch(civ):
        touched[str(civ["user_id"])] = civ

    summary = apply_crumble(
        civs, by_id, by_province, dirty_territories, touch,
        events, conqueror, defender, now=now)
    # Persist: new successor docs via batch set, changed via
    # update_civilization (whole changed fields only is not
    # available here; update_civilization merges fields).
    try:
        batch = db.client.batch()
        for uid, civ in touched.items():
            ref = db.client.collection(
                "civilizations").document(uid)
            batch.set(ref, {k: v for k, v in civ.items()
                            if k != "user_id"}, merge=True)
        for prov, data in dirty_territories.items():
            batch.set(db.client.collection(
                "territories").document(prov), data)
        batch.commit()
        db.invalidate_bulk_cache("civilizations", "territories")
        db._notify_civ_write(None)
    except Exception:
        logger.exception("capital crumble persist failed")
        # Fallback: per-civ updates + conquer_territory moves.
        for uid, civ in touched.items():
            db.update_civilization(uid, {
                k: v for k, v in civ.items() if k != "user_id"})
    # Pact leadership seizure: killing a pact leader steals
    # their place (human or bot).
    try:
        from bot import pacts as _pacts
        _seized = _pacts.seize_leadership(
            db, str(conqueror_id), str(defender_id))
        if _seized and summary is not None:
            summary["pact_seizure"] = _seized
            summary["message"] = (
                (summary.get("message") or "") + "\n" + _seized)
    except Exception:
        logger.exception("pact leadership seizure failed")
    try:
        db.end_war(str(conqueror_id), str(defender_id),
                   "capital_fall")
        from bot import bot_diplomacy as bd
        bd.record_truce(db, str(conqueror_id), str(defender_id))
    except Exception:
        logger.exception("capital crumble war end failed")
    return summary
