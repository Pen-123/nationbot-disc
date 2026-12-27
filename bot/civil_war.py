"""Civil wars as first-class wars.

The civil-war mechanic itself lives in bot/civilization.py
(check_civil_war_risk / trigger_civil_war / fight_civil_war_battle /
end_civil_war): low happiness can split a nation, state on the civ
doc as civ["civil_war"] = {active, started_at, loyalist_territories,
rebel_territories, rebel_strength, player_wins, rebel_wins}.

This module mirrors that state into the ``wars`` collection so civil
wars show up everywhere foreign wars do (.warpreview picker, .wars,
war naming/history) without changing the mechanic:

    {attacker_id: <uid>, defender_id: "rebels:<uid>",
     war_type: "civil", type: "civil",
     declared_at, ended_at, result: "ongoing"|"attacker"|"defender",
     war_name: "The {Nation} Civil War" (ordinal on repeats),
     war_name_kind: "civil", war_name_auto: True,
     civil: {nation_name, rebel_name, rebel_color,
             initial_loyalist_territories,
             initial_rebel_territories,
             loyalist_territories, rebel_territories,
             rebel_strength, player_wins, rebel_wins},
     battles_log: [{attacker_id, defender_id, outcome, at}]}

attacker = government, defender = rebel faction (pseudo-civ, no civ
doc). All mirror writes are best-effort: a mirror failure must never
break the underlying mechanic. Civil wars are excluded from
coalition joining (bot/coalition.py) — nobody piles into someone
else's civil war.
"""
import colorsys
import logging

from bot.utils import iso_utc

logger = logging.getLogger(__name__)

REBEL_PREFIX = "rebels:"
REBEL_CRIMSON = "#c0392b"


def rebel_id(user_id):
    return f"{REBEL_PREFIX}{user_id}"


def is_civil_war(war):
    if not war:
        return False
    return (war.get("war_type") == "civil"
            or war.get("type") == "civil"
            or str(war.get("defender_id") or "").startswith(
                REBEL_PREFIX))


def rebel_name(nation_name):
    from bot.war_names import short_name
    return f"Free {short_name(nation_name)} Rebels"


def rebel_color(gov_color):
    """Crimson unless the government already wears (near) crimson,
    in which case rotate the hue so the sides stay distinct."""
    try:
        text = str(gov_color or "").lstrip("#")
        if len(text) == 3:
            text = "".join(ch * 2 for ch in text)
        r, g, b = (int(text[i:i + 2], 16) / 255 for i in (0, 2, 4))
    except Exception:
        return REBEL_CRIMSON
    hue, _light, sat = colorsys.rgb_to_hls(r, g, b)
    crimson_hue = colorsys.rgb_to_hls(0xC0 / 255, 0x39 / 255,
                                       0x2B / 255)[0]
    diff = min(abs(hue - crimson_hue), 1 - abs(hue - crimson_hue))
    if sat > 0.25 and diff < 0.06:
        # Government is red: rebels go teal instead.
        return "#0e7c86"
    return REBEL_CRIMSON


def civil_war_name(nation_name, prior_count=0):
    """'The {Nation} Civil War', ordinal from the second on."""
    from bot.war_names import ordinal, short_name
    short = short_name(nation_name)
    n = int(prior_count or 0) + 1
    if n > 1:
        return f"The {ordinal(n)} {short} Civil War"
    return f"The {short} Civil War"


def _snapshot(civ, cw, prior=None):
    prior = prior or {}
    nation = civ.get("name") or prior.get("nation_name") or "Unknown"
    return {
        "nation_name": nation,
        "rebel_name": prior.get("rebel_name") or rebel_name(nation),
        "rebel_color": prior.get("rebel_color")
        or rebel_color(civ.get("map_color")),
        "initial_loyalist_territories":
            prior.get("initial_loyalist_territories")
            or list(cw.get("loyalist_territories") or []),
        "initial_rebel_territories":
            prior.get("initial_rebel_territories")
            or list(cw.get("rebel_territories") or []),
        "loyalist_territories":
            list(cw.get("loyalist_territories") or []),
        "rebel_territories":
            list(cw.get("rebel_territories") or []),
        "rebel_strength": int(cw.get("rebel_strength") or 0),
        "player_wins": int(cw.get("player_wins") or 0),
        "rebel_wins": int(cw.get("rebel_wins") or 0),
    }


def _civil_wars_for(db, user_id):
    wars = []
    for doc in db.client.collection("wars").stream():
        data = doc.to_dict() or {}
        if is_civil_war(data) and \
                str(data.get("attacker_id")) == str(user_id):
            data["id"] = doc.id
            wars.append(data)
    wars.sort(key=lambda w: str(w.get("declared_at") or ""))
    return wars


def start_mirror(db, user_id, civ, cw):
    """Create the wars doc for a just-triggered civil war.
    Returns war_id or None. Idempotent-ish: reuses an existing
    ongoing civil mirror for the player."""
    try:
        user_id = str(user_id)
        existing = [w for w in _civil_wars_for(db, user_id)
                    if w.get("result") == "ongoing"]
        if existing:
            return existing[-1]["id"]
        prior = _civil_wars_for(db, user_id)
        nation = (civ or {}).get("name") or "Unknown"
        doc_ref = db.client.collection("wars").document()
        doc_ref.set({
            "attacker_id": user_id,
            "defender_id": rebel_id(user_id),
            "war_type": "civil",
            "type": "civil",
            "declared_at": cw.get("started_at") or iso_utc(),
            "ended_at": None,
            "result": "ongoing",
            "war_name": civil_war_name(nation, len(prior)),
            "war_name_kind": "civil",
            "war_name_auto": True,
            "civil": _snapshot(civ or {}, cw),
            "battles_log": [],
        })
        return doc_ref.id
    except Exception:
        logger.exception("civil war mirror start failed")
        return None


def _mirror_ref(db, user_id, cw):
    war_id = (cw or {}).get("war_id")
    if war_id:
        ref = db.client.collection("wars").document(str(war_id))
        snap = ref.get()
        if snap.exists:
            return ref, snap.to_dict() or {}
    ongoing = [w for w in _civil_wars_for(db, user_id)
               if w.get("result") == "ongoing"]
    if ongoing:
        war = ongoing[-1]
        return (db.client.collection("wars").document(war["id"]),
                war)
    return None, None


def update_mirror(db, user_id, civ, cw, battle_outcome=None):
    """Sync the mirror after a civil-war battle. battle_outcome:
    'attacker' (government won the battle) / 'defender' (rebels)."""
    try:
        ref, war = _mirror_ref(db, user_id, cw)
        if ref is None:
            war_id = start_mirror(db, user_id, civ, cw)
            if not war_id:
                return None
            ref, war = _mirror_ref(db, user_id,
                                   dict(cw, war_id=war_id))
            if ref is None:
                return war_id
        updates = {"civil": _snapshot(civ or {}, cw,
                                      war.get("civil") or {})}
        if battle_outcome in ("attacker", "defender"):
            log = list(war.get("battles_log") or [])
            log.append({
                "attacker_id": str(user_id),
                "defender_id": rebel_id(user_id),
                "outcome": battle_outcome,
                "at": iso_utc(),
            })
            updates["battles_log"] = log[-50:]
        ref.update(updates)
        return ref.id
    except Exception:
        logger.exception("civil war mirror update failed")
        return None


def end_mirror(db, user_id, civ, cw, victory):
    """Close the mirror: government win = 'attacker', rebel win =
    'defender'. Keeps the initial split so the preview can still
    animate the whole arc."""
    try:
        ref, war = _mirror_ref(db, user_id, cw)
        if ref is None:
            war_id = start_mirror(db, user_id, civ, cw)
            if not war_id:
                return None
            ref, war = _mirror_ref(db, user_id,
                                   dict(cw, war_id=war_id))
            if ref is None:
                return war_id
        ref.update({
            "result": "attacker" if victory else "defender",
            "ended_at": iso_utc(),
            "civil": _snapshot(civ or {}, cw,
                               war.get("civil") or {}),
        })
        return ref.id
    except Exception:
        logger.exception("civil war mirror end failed")
        return None


def ensure_civil_mirrors(db):
    """Backfill mirrors for civil wars already active on civ docs
    (started before mirroring existed). Returns war ids created.
    Called from war listing; best-effort, never raises."""
    created = []
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        logger.exception("civil mirror backfill civ scan failed")
        return created
    for civ in civs:
        try:
            cw = civ.get("civil_war") or {}
            if not cw.get("active"):
                continue
            user_id = str(civ.get("user_id") or "")
            if not user_id:
                continue
            if cw.get("war_id"):
                continue
            ongoing = [w for w in _civil_wars_for(db, user_id)
                       if w.get("result") == "ongoing"]
            if ongoing:
                continue
            war_id = start_mirror(db, user_id, civ, cw)
            if war_id:
                created.append(war_id)
        except Exception:
            logger.exception("civil mirror backfill failed for %s",
                             civ.get("user_id"))
    return created
