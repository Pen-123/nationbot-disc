"""War justification, annexation settlement, puppets, independence.

Aahil (2026-12-28): no instant declare. `.justify <target>` picks a
war goal (conquest / liberation / puppet), takes 1 minute, then
`.declare` works (justification consumed, expires 30 min unused).
At settlement `.annex` keeps captured provinces for 50 gold each
(whole country capped 1,000), `.puppet` costs 500 — bots accept
only when losing — and a puppet pays its overlord 1,000 gold every
15 minutes until unrest/rebels or an independence war frees it.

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
TRIBUTE_GOLD = 1000
TRIBUTE_MINUTES = 15
# Bot accepts puppeting only when clearly losing: down to <=50% of
# war-start land (or <=2 provinces) AND behind on war score.
PUPPET_LOSING_FRACTION = 0.5
INDEPENDENCE_COOLDOWN_DAYS = 7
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


def tribute_due(puppet_civ, now=None):
    now = _now(now)
    last = _parse((puppet_civ or {}).get("last_tribute_at")) \
        or _parse((puppet_civ or {}).get("puppet_since"))
    if last is None:
        return True
    return now - last >= timedelta(minutes=TRIBUTE_MINUTES)


def process_puppets(civs, by_id, touch, events, wars=(), now=None):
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
        paid = min(TRIBUTE_GOLD, max(0, gold))
        res["gold"] = gold - paid
        ores["gold"] = int(ores.get("gold", 0) or 0) + paid
        civ["last_tribute_at"] = now.isoformat()
        unrest = int(civ.get("puppet_unrest", 0) or 0)
        # Full payment still breeds resentment slowly; shortfall fast.
        unrest += 4 if paid >= TRIBUTE_GOLD else 25
        civ["puppet_unrest"] = unrest
        touch(civ); touch(overlord)
        if paid < TRIBUTE_GOLD:
            events.append(
                f"🎭 **{civ.get('name')}** could only pay "
                f"{paid:,}/{TRIBUTE_GOLD:,} tribute to "
                f"**{overlord.get('name')}** — unrest rising "
                f"({unrest}%).")
        if unrest >= REBEL_UNREST:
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
    if overlord is not None:
        overlord["puppets"] = [
            p for p in (overlord.get("puppets") or [])
            if str(p) != str(puppet.get("user_id"))]


def set_puppet(puppet, overlord, now=None):
    now = _now(now)
    puppet["puppet_of"] = str(overlord.get("user_id"))
    puppet["puppet_since"] = now.isoformat()
    puppet["last_tribute_at"] = now.isoformat()
    puppet["puppet_unrest"] = int(puppet.get("puppet_unrest", 0) or 0)
    puppets = [str(p) for p in (overlord.get("puppets") or [])]
    if str(puppet.get("user_id")) not in puppets:
        puppets.append(str(puppet.get("user_id")))
    overlord["puppets"] = puppets
