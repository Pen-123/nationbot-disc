"""Live migration: state provinces -> big regions (2026-12-27).

Aahil chose "merge states into big regions" over cluster
capture: 745 provinces (599 states) became 292 (146 regions).
This module translates a live world in place — no fullreset:

- civ ``owned_territories`` / ``capital_province`` / civil-war
  territory lists, the ``territories`` collection, civil-war
  mirror fields on war docs, and ``province_campaigns`` docs
  (re-keyed) all move from old state names to region names.
  ``battles_log`` history is left as historical text.
- Conflict rule per region: a PLAYER holding any member state
  beats bots (player land is never taken by migration);
  multiple players -> majority of member states wins, losers
  are compensated 500 gold per lost member state and get a
  ``region_migration_note`` on their civ doc (also logged and
  returned as announcement events); bot-vs-bot -> majority,
  tie -> the bot whose core land the region is.
- Idempotent + versioned: a ``config/region_migration`` marker
  plus absence of old state names makes re-runs a no-op, so
  compensation can never pay twice. A per-process flag avoids
  re-scanning on every bot tick.

Called at startup (bots cog, before seeding) and at the start
of every bot tick (cheap no-op after the first run).
"""
import logging

from bot.regions import (ALL_PROVINCES, OLD_STATE_TO_REGION,
                         PARENT_STATES, REGION_MEMBERS,
                         translate_province)
from bot.utils import iso_utc

logger = logging.getLogger(__name__)

MIGRATION_VERSION = 1
COMPENSATION_PER_STATE = 500
_DONE = False


def _is_old(name):
    # Single-state regions keep their name (Bavaria -> Bavaria);
    # identity mappings are already migrated.
    return OLD_STATE_TO_REGION.get(name, name) != name


def _claims(civs, territories):
    """region -> {owner_id: set(member states claimed)}."""
    claims = {}
    for civ in civs:
        uid = str(civ.get("user_id"))
        for prov in civ.get("owned_territories") or []:
            if _is_old(prov):
                claims.setdefault(
                    OLD_STATE_TO_REGION[prov], {}
                ).setdefault(uid, set()).add(prov)
            elif prov in REGION_MEMBERS:
                claims.setdefault(prov, {}).setdefault(
                    uid, set()).update(REGION_MEMBERS[prov])
            elif prov in PARENT_STATES:
                # Legacy country ownership: all its regions.
                for region in PARENT_STATES[prov]:
                    claims.setdefault(region, {}).setdefault(
                        uid, set()).update(
                            REGION_MEMBERS.get(region) or [])
    for prov, doc in (territories or {}).items():
        owner = (doc or {}).get("owner_id")
        if not owner:
            continue
        owner = str(owner)
        if _is_old(prov):
            claims.setdefault(
                OLD_STATE_TO_REGION[prov], {}
            ).setdefault(owner, set()).add(prov)
        elif prov in REGION_MEMBERS:
            claims.setdefault(prov, {}).setdefault(
                owner, set()).update(REGION_MEMBERS[prov])
    return claims


def _winner(region, claimants, civ_by_id, core_owner):
    """(winner_id, {loser_id: member_count}) for one region."""
    def is_bot(uid):
        return bool((civ_by_id.get(uid) or {}).get("is_bot"))

    players = {u: m for u, m in claimants.items()
               if not is_bot(u)}
    pool = players or claimants
    capital_members = set()
    # Tie-break: holder of the region's namesake/capital member
    # (first member is the grouping's lead state), then core
    # owner for bots, then smallest id for determinism.
    members = REGION_MEMBERS.get(region) or []
    if members:
        capital_members = {members[0]}

    def rank(item):
        uid, held = item
        return (-len(held),
                0 if core_owner.get(region) == uid else 1,
                0 if held & capital_members else 1,
                uid)

    winner = sorted(pool.items(), key=rank)[0][0]
    losers = {u: len(m) for u, m in claimants.items()
              if u != winner}
    return winner, losers


def _translate_list(names):
    out = []
    for name in names or []:
        if name in PARENT_STATES:
            out.extend(PARENT_STATES[name])
        else:
            out.append(translate_province(name))
    return list(dict.fromkeys(out))


def migrate_regions(db, civs=None, territories=None, force=False):
    """Translate live ownership to regions. Returns summary
    {migrated: bool, events: [str], compensated: {uid: gold}}."""
    global _DONE
    if civs is None:
        civs = db.get_all_civilizations() or []
    if _DONE and not force:
        # Cheap re-check: legacy names can reappear (tests,
        # restored backups); only skip when civs are clean.
        dirty = any(
            _is_old(p) or p in PARENT_STATES
            for civ in civs
            for p in (civ.get("owned_territories") or []))
        if not dirty:
            return {"migrated": False, "events": [],
                    "compensated": {}}
    if territories is None:
        try:
            territories = db.get_all_territories() or {}
        except Exception:
            territories = {}
    needs = any(
        _is_old(p) or p in PARENT_STATES
        for civ in civs
        for p in (civ.get("owned_territories") or []))
    needs = needs or any(_is_old(p) for p in territories)
    needs = needs or any(
        _is_old(civ.get("capital_province") or "")
        for civ in civs)
    if not needs:
        _DONE = True
        return {"migrated": False, "events": [],
                "compensated": {}}

    civ_by_id = {str(c["user_id"]): c for c in civs
                 if c.get("user_id")}
    # Core owner per region (bot-vs-bot tie-break), lazy import
    # to avoid a cycle with bot_countries.
    core_owner = {}
    try:
        from bot import bot_countries as _bc
        for civ in civs:
            if civ.get("is_bot"):
                for region in _bc.core_provinces(
                        civ.get("name")):
                    core_owner[region] = str(civ["user_id"])
    except Exception:
        logger.exception("region migration: core map failed")

    claims = _claims(civs, territories)
    winners = {}
    compensated = {}
    notes = {}
    for region, claimants in claims.items():
        winner, losers = _winner(region, claimants, civ_by_id,
                                 core_owner)
        winners[region] = winner
        for loser, count in losers.items():
            civ = civ_by_id.get(loser)
            if civ is None or civ.get("is_bot"):
                continue
            gold = COMPENSATION_PER_STATE * count
            compensated[loser] = compensated.get(loser, 0) + gold
            notes.setdefault(loser, []).append(
                f"{region} went to "
                f"{(civ_by_id.get(winner) or {}).get('name', winner)}"
                f" (+{gold:,} gold for {count} state(s))")

    now = iso_utc()
    batch = db.client.batch()
    dirty = 0
    for civ in civs:
        uid = str(civ.get("user_id"))
        owned = civ.get("owned_territories") or []
        new_owned = [p for p in owned
                     if p in ALL_PROVINCES
                     and p not in REGION_MEMBERS]
        for region, winner in winners.items():
            if winner == uid and region not in new_owned:
                new_owned.append(region)
        changed = new_owned != owned
        capital = civ.get("capital_province")
        if capital:
            new_capital = translate_province(capital)
            if new_capital != capital:
                civ["capital_province"] = new_capital
                changed = True
            if civ["capital_province"] not in new_owned:
                civ["capital_province"] = (
                    new_owned[0] if new_owned else None)
                changed = True
        cw = civ.get("civil_war")
        if isinstance(cw, dict):
            for key in ("loyalist_territories",
                        "rebel_territories"):
                if cw.get(key):
                    translated = _translate_list(cw[key])
                    if translated != cw[key]:
                        cw[key] = translated
                        changed = True
        if uid in compensated:
            resources = civ.setdefault("resources", {})
            resources["gold"] = (resources.get("gold", 0) or 0) \
                + compensated[uid]
            civ["region_migration_note"] = (
                "🗺️ Provinces merged into big regions: "
                + "; ".join(notes.get(uid) or []))
            changed = True
        if changed:
            civ["owned_territories"] = new_owned
            civ["region_migration_version"] = MIGRATION_VERSION
            batch.set(db.client.collection("civilizations")
                      .document(uid), civ)
            dirty += 1
    # Territories collection: drop old state docs, set regions.
    for prov in territories:
        if _is_old(prov):
            batch.delete(db.client.collection("territories")
                         .document(prov))
            dirty += 1
    for region, winner in winners.items():
        batch.set(db.client.collection("territories")
                  .document(region),
                  {"owner_id": winner, "conquered_at": now,
                   "previous_owner": None})
        dirty += 1
    # Civil-war mirror fields on war docs (battles_log untouched).
    try:
        for snap in db.client.collection("wars").stream():
            war = snap.to_dict() or {}
            changed = False
            for key in ("initial_loyalist_territories",
                        "initial_rebel_territories",
                        "loyalist_territories",
                        "rebel_territories"):
                if war.get(key):
                    translated = _translate_list(war[key])
                    if translated != war[key]:
                        war[key] = translated
                        changed = True
            start_provinces = war.get("start_provinces")
            if isinstance(start_provinces, dict):
                translated_sp = {
                    uid: _translate_list(provs or [])
                    for uid, provs in start_provinces.items()}
                if translated_sp != start_provinces:
                    war["start_provinces"] = translated_sp
                    changed = True
            civil = war.get("civil")
            if isinstance(civil, dict):
                for key in ("loyalist_territories",
                            "rebel_territories"):
                    if civil.get(key):
                        translated = _translate_list(civil[key])
                        if translated != civil[key]:
                            civil[key] = translated
                            changed = True
            if changed:
                batch.set(db.client.collection("wars")
                          .document(snap.id), war)
                dirty += 1
    except Exception:
        logger.exception("region migration: wars scan failed")
    # Province campaigns: translate + re-key, merge collisions
    # by keeping the furthest-progressed meter.
    try:
        from bot.province_campaign import campaign_id
        merged = {}
        for snap in db.client.collection(
                "province_campaigns").stream():
            camp = snap.to_dict() or {}
            prov = camp.get("province")
            if not _is_old(prov or ""):
                continue
            camp["province"] = translate_province(prov)
            key = campaign_id(camp.get("attacker_id"),
                              camp.get("defender_id"),
                              camp["province"])
            prior = merged.get(key)
            if prior is None or (camp.get("progress") or 0) \
                    > (prior.get("progress") or 0):
                merged[key] = camp
            batch.delete(db.client.collection(
                "province_campaigns").document(snap.id))
            dirty += 1
        for key, camp in merged.items():
            batch.set(db.client.collection("province_campaigns")
                      .document(key), camp)
            dirty += 1
    except Exception:
        logger.exception(
            "region migration: campaigns scan failed")
    batch.set(db.client.collection("config")
              .document("region_migration"),
              {"version": MIGRATION_VERSION, "at": now,
               "regions": len(winners),
               "compensated": compensated})
    batch.commit()
    try:
        db.invalidate_bulk_cache("civilizations", "territories")
        db._notify_civ_write(None)
    except Exception:
        pass
    _DONE = True
    events = ["🗺️ Provinces merged into big regions "
              f"({len(ALL_PROVINCES)} total) — your land was "
              "translated, no reset needed."]
    for uid, gold in compensated.items():
        name = (civ_by_id.get(uid) or {}).get("name", uid)
        events.append(f"🗺️ {name}: +{gold:,} gold compensation "
                      "for states absorbed into a neighbour's "
                      "region.")
        logger.info("region migration: compensated %s +%s gold",
                    uid, gold)
    logger.info("region migration v%s done: %s regions owned, "
                "%s writes", MIGRATION_VERSION, len(winners),
                dirty)
    return {"migrated": True, "events": events,
            "compensated": compensated, "winners": winners}
