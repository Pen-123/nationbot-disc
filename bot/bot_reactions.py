"""Bots as actual players: target resolution, provocation/grudges,
anti-farm diminishing returns, bot peace decisions.

Provocation lives on the bot civ doc:
  civ["provocations"] = {attacker_uid: {"count": n, "last": iso,
                                         "kinds": [..]}}
  civ["grudge_target"] = attacker_uid   (tick may declare war)
  civ["farmed"] = {"<attacker>:<kind>": {"count": n, "day": iso}}
"""
import logging
import math
import random
import re
from datetime import timedelta

from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)


class ResolvedTarget:
    """Member-shaped wrapper so existing code using target.id /
    target.mention works for bot countries (id 'bot:<slug>')."""

    def __init__(self, target_id, civ=None):
        self.id = target_id
        self.civ = civ
        self.bot = False  # not a Discord bot account
        if str(target_id).isdigit():
            self.mention = f"<@{target_id}>"
        else:
            name = (civ or {}).get("name") or str(target_id)
            self.mention = f"**{name}**"


def resolve_target_arg(db, target):
    """Member / mention / raw id / nation name -> ResolvedTarget
    or None. Sync; call via asyncio.to_thread."""
    if target is None:
        return None
    if hasattr(target, "id") and not isinstance(target, str):
        return ResolvedTarget(str(target.id))
    text = str(target).strip()
    if not text:
        return None
    mention = re.search(r"<@!?(\d+)>", text)
    if mention:
        return ResolvedTarget(mention.group(1))
    from bot import bot_countries as bc
    target_id, civ = bc.resolve_target(db, text)
    if target_id:
        return ResolvedTarget(str(target_id), civ)
    if text.isdigit():
        return ResolvedTarget(text)
    return None


def farm_factor(bot_civ, attacker_id, kind):
    """Diminishing returns for repeatedly farming the same bot
    with the same trick today: 1, 0.67, 0.5, 0.4..."""
    entry = ((bot_civ or {}).get("farmed") or {}).get(
        f"{attacker_id}:{kind}") or {}
    today = utcnow().strftime("%Y-%m-%d")
    count = entry.get("count", 0) if entry.get("day") == today else 0
    return 1.0 / (1.0 + 0.5 * count)


def record_farm(db, bot_id, attacker_id, kind):
    try:
        civ = db.get_civilization(str(bot_id)) or {}
        farmed = dict(civ.get("farmed") or {})
        key = f"{attacker_id}:{kind}"
        today = utcnow().strftime("%Y-%m-%d")
        entry = farmed.get(key) or {}
        count = entry.get("count", 0) if entry.get("day") == today else 0
        farmed[key] = {"count": count + 1, "day": today}
        db.client.collection("civilizations").document(
            str(bot_id)).update({"farmed": farmed})
    except Exception:
        logger.exception("farm record failed")


def provoke(db, bot_id, bot_civ, attacker_id, kind, rng=None):
    """Record a hostile act against a bot; returns a warning text
    when the bot is close to retaliating / sets a grudge the tick
    may turn into a war declaration. None = no visible reaction."""
    from bot import bot_countries as bc
    if not bc.is_bot(bot_civ):
        return None
    rng = rng or random
    try:
        civ = db.get_civilization(str(bot_id)) or dict(bot_civ)
        prov = dict(civ.get("provocations") or {})
        entry = dict(prov.get(str(attacker_id)) or {})
        last = parse_iso_utc(entry.get("last") or "")
        count = entry.get("count", 0) or 0
        if last and utcnow() - last > timedelta(days=7):
            count = 0  # old grudges cool off
        count += 1
        kinds = (list(entry.get("kinds") or []) + [kind])[-8:]
        prov[str(attacker_id)] = {
            "count": count, "last": iso_utc(), "kinds": kinds}
        updates = {"provocations": prov}
        tier = bc.tier_of(civ)
        threshold = {"easy": 5, "medium": 3, "hard": 2}[tier]
        warning = None
        if count >= threshold:
            updates["grudge_target"] = str(attacker_id)
            warning = (f"😤 **{civ.get('name')}** has had enough "
                       f"({count} provocations) — they hold a "
                       f"grudge and may declare war.")
        elif count == threshold - 1:
            warning = (f"⚠️ **{civ.get('name')}** is furious — "
                       f"one more provocation and they may "
                       f"retaliate with war.")
        db.client.collection("civilizations").document(
            str(bot_id)).update(updates)
        return warning
    except Exception:
        logger.exception("provoke failed")
        return None


def peace_accept_chance(bot_civ, offerer_civ, terms, offer_type,
                        war_points=None):
    """Bot decision on peace/ceasefire. Returns (p, factors)."""
    from bot import ally_calls as ac
    from bot import bot_countries as bc
    tier = bc.tier_of(bot_civ)
    base = {"easy": 0.75, "medium": 0.55, "hard": 0.35}[tier]
    factors = [(f"{tier.upper()} war-weariness", base)]
    p = base
    if offer_type == "ceasefire":
        factors.append(("ceasefire, not surrender", 0.15))
        p += 0.15
    ratio = ac.strength(offerer_civ) / max(1.0, ac.strength(bot_civ))
    delta = max(-0.25, min(0.30, 0.15 * math.log2(max(ratio, 0.05))))
    factors.append((f"your strength vs theirs ({ratio:.1f}×)", delta))
    p += delta
    if war_points:
        mine, theirs = war_points
        diff = mine - theirs
        if diff <= -20:
            factors.append((f"they're losing ({diff:+d})", 0.20))
            p += 0.20
        elif diff >= 20:
            factors.append((f"they're winning ({diff:+d})", -0.20))
            p -= 0.20
    demands = sum(int((terms or {}).get(r, 0) or 0)
                  for r in ("gold", "food", "wood", "stone"))
    gold = (bot_civ.get("resources") or {}).get("gold", 0) or 1
    if demands:
        delta = -min(0.35, 0.35 * demands / max(1, gold))
        factors.append((f"tribute demanded ({demands:,})", delta))
        p += delta
    annex = len((terms or {}).get("annex_territories") or [])
    if annex:
        factors.append((f"{annex} province(s) demanded", -0.12 * annex))
        p -= 0.12 * annex
    return max(0.03, min(0.97, p)), factors
