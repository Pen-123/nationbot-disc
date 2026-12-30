"""War justification, annexation settlement, puppets, independence.

Aahil (2026-12-28): no instant declare. `.justify <target>` picks a
war goal (conquest / liberation / puppet), takes 1 minute, then
`.declare` works (justification consumed, expires 30 min unused).
At settlement `.annex` keeps captured provinces for 50 gold each
(whole country capped 1,000), `.puppet` costs 500 — bots accept
only when losing — and a puppet pays its overlord tribute every
15 minutes, scaled DOWN as the overlord gets richer (1,000 when
the overlord holds <=10k gold, 500 at 50k, 250 at 100k, floor 100
at 250k+) so a rich empire with many puppets can't print money.
Unrest gain scales with the amount actually squeezed. Runs until
unrest/rebels or an independence war frees the puppet.

State lives on civ docs (no migration): `war_justifications`
{target_id: {goal, created_at, ready_at, expires_at}} on the
justifier; `puppet_of`, `puppet_unrest`, `puppet_since`,
`last_tribute_at`, `independence_cooldown_until` on the puppet;
`puppets` list on the overlord. War docs gain `war_goal`.
Live wars declared before this system are untouched.
"""
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

GOALS = ("conquest", "liberation", "puppet")
GOAL_LABELS = {
    "conquest": "🏴 Conquest — take their land",
    "liberation": "🕊️ Liberation — free countries they took",
    "puppet": "🎭 Puppet — make them pay you tribute",
}
JUSTIFY_SECONDS = 60
JUSTIFY_EXPIRY_MINUTES = 30
ANNEX_PER_PROVINCE = 50
ANNEX_WHOLE_CAP = 1000
PUPPET_COST = 500
TRIBUTE_GOLD = 1000  # base, when the overlord is poor
TRIBUTE_MINUTES = 15
TRIBUTE_FLOOR = 100
# (overlord gold, tribute due) anchors, linearly interpolated.
TRIBUTE_SCALE = ((10_000, 1000), (50_000, 500),
                 (100_000, 250), (250_000, TRIBUTE_FLOOR))
# Bot accepts puppeting only when clearly losing: down to <=50% of
# war-start land (or <=2 provinces) AND behind on war score.
PUPPET_LOSING_FRACTION = 0.5
INDEPENDENCE_COOLDOWN_DAYS = 3
CIVIL_WAR_UNREST = 70       # bot puppet auto-rises at this unrest
CIVIL_WAR_SHORTFALL_UNREST = 50
REBEL_UNREST = 100


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _parse(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _owned(civ):
    return [str(p) for p in ((civ or {}).get("owned_territories") or [])]


def annex_price(count, whole=False):
    count = max(0, int(count))
    if whole or count * ANNEX_PER_PROVINCE >= ANNEX_WHOLE_CAP:
        return ANNEX_WHOLE_CAP if count else 0
    return count * ANNEX_PER_PROVINCE


def make_justification(goal, now=None):
    now = _now(now)
    return {
        "goal": goal if goal in GOALS else "conquest",
        "created_at": now.isoformat(),
        "ready_at": (now + timedelta(seconds=JUSTIFY_SECONDS)).isoformat(),
        "expires_at": (now + timedelta(
            minutes=JUSTIFY_EXPIRY_MINUTES)).isoformat(),
    }


def justification_status(civ, target_id, now=None):
    """(state, entry, seconds_left): state none|pending|ready|expired."""
    now = _now(now)
    entry = ((civ or {}).get("war_justifications") or {}).get(
        str(target_id))
    if not entry:
        return "none", None, 0
    expires = _parse(entry.get("expires_at"))
    if expires and now > expires:
        return "expired", entry, 0
    ready = _parse(entry.get("ready_at"))
    if ready and now < ready:
        return "pending", entry, int((ready - now).total_seconds()) + 1
    return "ready", entry, 0


def captured_provinces(war, winner_id, loser_id, winner_civ):
    """Loser's war-start provinces the winner currently holds."""
    start = ((war or {}).get("start_provinces") or {}).get(
        str(loser_id)) or []
    held = set(_owned(winner_civ))
    return [p for p in start if p in held]


def bot_accepts_puppet(war, bot_id, bot_civ, score_lead_against=0):
    """Bots accept puppeting ONLY when losing (Aahil's rule)."""
    left = len(_owned(bot_civ))
    start = len(((war or {}).get("start_provinces") or {}).get(
        str(bot_id)) or [])
    if left == 0:
        return True
    if start and left <= max(2, start * PUPPET_LOSING_FRACTION) \
            and score_lead_against > 0:
        return True
    return left <= 2 and score_lead_against >= 30


def scaled_tribute(overlord_gold):
    """Tribute due per puppet, scaled down as overlord gets rich.

    Full 1,000 at <=10k overlord gold, 500 at 50k, 250 at 100k,
    floor 100 at 250k+ (linear between anchors)."""
    gold = max(0, int(overlord_gold or 0))
    if gold <= TRIBUTE_SCALE[0][0]:
        return TRIBUTE_GOLD
    for (g0, t0), (g1, t1) in zip(TRIBUTE_SCALE, TRIBUTE_SCALE[1:]):
        if gold <= g1:
            frac = (gold - g0) / (g1 - g0)
            return max(TRIBUTE_FLOOR, int(t0 + (t1 - t0) * frac + 0.5))
    return TRIBUTE_FLOOR


def tribute_due(puppet_civ, now=None):
    now = _now(now)
    last = _parse((puppet_civ or {}).get("last_tribute_at")) \
        or _parse((puppet_civ or {}).get("puppet_since"))
    if last is None:
        return True
    return now - last >= timedelta(minutes=TRIBUTE_MINUTES)


def rebel_volunteers(civ):
    """Soldiers who rise with a puppet declaring civil war."""
    unrest = max(0, min(100, int(civ.get("puppet_unrest", 0) or 0)))
    return min(1000, unrest * 10)


def process_puppets(civs, by_id, touch, events, wars=(), now=None,
                    new_wars=None):
    """Tick pass: tribute, unrest, rebels, independence wins.

    Mutates civ dicts in place (bot tick diff-writes them)."""
    now = _now(now)
    for civ in civs:
        overlord_id = civ.get("puppet_of")
        if not overlord_id:
            continue
        overlord = by_id.get(str(overlord_id))
        if overlord is None:
            civ["puppet_of"] = None
            touch(civ)
            continue
        # Independence war won: score lead >=30 or overlord wiped.
        for war in wars or ():
            if war.get("war_type") != "independence" \
                    or war.get("result") != "ongoing":
                continue
            pair = {str(war.get("attacker_id")),
                    str(war.get("defender_id"))}
            if pair != {str(civ.get("user_id")), str(overlord_id)}:
                continue
            scores = (war.get("war_score") or {}).get("points") or {}
            lead = int(scores.get(str(civ.get("user_id")), 0)) - int(
                scores.get(str(overlord_id), 0))
            if lead <= -30:
                # Overlord crushed the revolt: tighter control,
                # 7-day independence cooldown.
                war["result"] = "independence_failed"
                war["ended_at"] = now.isoformat()
                civ["independence_cooldown_until"] = (
                    now + timedelta(
                        days=INDEPENDENCE_COOLDOWN_DAYS)).isoformat()
                civ["puppet_unrest"] = 0
                touch(civ)
                events.append(
                    f"⛓️ **{overlord.get('name')}** crushed "
                    f"**{civ.get('name')}**'s independence war — "
                    f"no retry for {INDEPENDENCE_COOLDOWN_DAYS} days.")
            elif lead >= 30 or not _owned(overlord):
                # Freedom loot: overlord pays reparations.
                _loot = min(2000, int((overlord.get("resources")
                                       or {}).get("gold", 0) or 0))
                if _loot:
                    overlord["resources"]["gold"] -= _loot
                    civ.setdefault("resources", {})["gold"] = \
                        int(civ["resources"].get("gold", 0) or 0) \
                        + _loot
                free_puppet(civ, overlord)
                war["result"] = "independence"
                war["ended_at"] = now.isoformat()
                touch(civ); touch(overlord)
                events.append(
                    f"🕊️ **{civ.get('name')}** won its war of "
                    f"independence from **{overlord.get('name')}**!")
            break
        if not civ.get("puppet_of"):
            continue
        if not tribute_due(civ, now):
            continue
        res = civ.setdefault("resources", {})
        ores = overlord.setdefault("resources", {})
        gold = int(res.get("gold", 0) or 0)
        # Rich overlord squeezes less (also within one tick: gold
        # gained from earlier puppets lowers later puppets' dues).
        due = scaled_tribute(ores.get("gold", 0))
        paid = min(due, max(0, gold))
        res["gold"] = gold - paid
        ores["gold"] = int(ores.get("gold", 0) or 0) + paid
        civ["last_tribute_at"] = now.isoformat()
        unrest = int(civ.get("puppet_unrest", 0) or 0)
        # Resentment scales with the squeeze: full payment breeds
        # it slowly (4 at full 1,000), shortfall fast (25), both
        # proportionally less when a rich overlord takes less.
        base = 4 if paid >= due else 25
        unrest = min(100, unrest + max(
            1, int(base * due / TRIBUTE_GOLD + 0.5)))
        civ["puppet_unrest"] = unrest
        touch(civ); touch(overlord)
        if paid < due:
            events.append(
                f"🎭 **{civ.get('name')}** could only pay "
                f"{paid:,}/{due:,} tribute to "
                f"**{overlord.get('name')}** — unrest rising "
                f"({unrest}%).")
        # Civil war vs puppeteer: high unrest (or tribute
        # shortfall at moderate unrest) -> puppet rises.
        _cooldown = _parse(civ.get("independence_cooldown_until"))
        _pair_war = any(
            {str(w.get("attacker_id")), str(w.get("defender_id"))}
            == {str(civ.get("user_id")), str(overlord_id)}
            and w.get("result") == "ongoing" for w in wars or ())
        if (unrest >= CIVIL_WAR_UNREST
                or (paid < due
                    and unrest >= CIVIL_WAR_SHORTFALL_UNREST)) \
                and not _pair_war \
                and not (_cooldown and now < _cooldown) \
                and new_wars is not None:
            _vol = rebel_volunteers(civ)
            _mil = civ.setdefault("military", {})
            _mil["soldiers"] = int(_mil.get("soldiers", 0) or 0) + _vol
            _wid = (f"civil-{civ.get('user_id')}-{overlord_id}-"
                    f"{int(now.timestamp())}")
            new_wars.append({
                "id": _wid, "attacker_id": str(civ.get("user_id")),
                "defender_id": str(overlord_id),
                "war_type": "independence", "civil_war": True,
                "war_goal": "independence",
                "war_name": f"{civ.get('name')} Civil War",
                "declared_at": now.isoformat(), "ended_at": None,
                "result": "ongoing",
                "war_score": {"points": {}, "battles": 0}})
            events.append(
                f"🔥 **CIVIL WAR!** Puppet **{civ.get('name')}** "
                f"rises against puppeteer "
                f"**{overlord.get('name')}** (unrest {unrest}%, "
                f"+{_vol:,} rebel volunteers)! Win by +30 score "
                f"to break free; overlord wins by crushing it "
                f"(-30).")
            touch(civ)
        elif unrest >= REBEL_UNREST:
            land = _owned(civ)
            capital = civ.get("capital_province")
            rebels = [p for p in land if p != capital] or land
            if rebels:
                prov = rebels[-1]
                civ["owned_territories"] = [
                    p for p in land if p != prov]
                civ["puppet_unrest"] = unrest - 60
                events.append(
                    f"🔥 Rebels seized **{prov}** from puppet "
                    f"**{civ.get('name')}**! Unrest "
                    f"{civ['puppet_unrest']}%.")
                touch(civ)


def free_puppet(puppet, overlord):
    puppet["puppet_of"] = None
    puppet["puppet_unrest"] = 0
    from datetime import datetime, timezone
    puppet["puppet_freed_at"] = datetime.now(
        timezone.utc).isoformat()
    if overlord is not None:
        overlord["puppets"] = [
            p for p in (overlord.get("puppets") or [])
            if str(p) != str(puppet.get("user_id"))]


def set_puppet(puppet, overlord, now=None):
    now = _now(now)
    puppet["puppet_of"] = str(overlord.get("user_id"))
    puppet["puppet_freed_at"] = None
    puppet["puppet_since"] = now.isoformat()
    puppet["last_tribute_at"] = now.isoformat()
    puppet["puppet_unrest"] = max(0, min(
        100, int(puppet.get("puppet_unrest", 0) or 0)))
    puppets = [str(p) for p in (overlord.get("puppets") or [])]
    if str(puppet.get("user_id")) not in puppets:
        puppets.append(str(puppet.get("user_id")))
    overlord["puppets"] = puppets
