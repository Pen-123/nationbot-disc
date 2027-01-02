"""Territory shield: AI nations vs human-owned land.

Rules (user, 2027-01-02, corrected same day):

- If a player is down to ONE territory, AI/bot nations can
  NEVER take that last territory — bots cannot wipe a player
  off the map, online or offline. Campaign meter caps below
  capture against a one-province human.
- A multi-territory human CAN lose provinces to bots, but
  while they are offline it is much harder: defence scales
  with absence, defender losses/loot shrink, campaign meter
  gains halve. Online, bots contest normally.
- Human-vs-human and bot-vs-bot are completely unaffected.

"Offline" = ``last_active`` missing/unparseable or at least
OFFLINE_AFTER_MINUTES old. Shared by every AI capture path
(bot tick battles, AI-agent campaigns, alliance-war bots).
"""
from datetime import timedelta, timezone

OFFLINE_AFTER_MINUTES = 30
DEFENCE_BASE = 1.30        # at 30 min inactive
DEFENCE_PER_HOUR = 0.05    # per extra hour away
DEFENCE_CAP = 1.80
LAST_METER_CAP = 92.0      # meter ceiling vs 1-province human
METER_GAIN_MULT = 0.5      # offline meter gains halved


def _is_bot(civ):
    return bool((civ or {}).get("is_bot"))


def inactive_for(defender, now):
    """Timedelta since last active, or None when unknown."""
    from bot.utils import parse_iso_utc
    last = parse_iso_utc((defender or {}).get("last_active") or "")
    if last is None or now is None:
        return None
    if getattr(now, "tzinfo", None) is None:
        now = now.replace(tzinfo=timezone.utc)
    return now - last


def shield_state(attacker, defender, now):
    """Shield dict for an attacker->defender pair.

    ``capture_blocked``: bot attacker vs human with <=1
    province (always). ``active``: offline defence shield
    (bot vs offline human, any province count).
    ``defence_mult`` is 1.0 when inactive, so callers can
    multiply blindly.
    """
    state = {"active": False, "capture_blocked": False,
             "last_territory": False, "defence_mult": 1.0,
             "inactive_hours": None, "meter_cap": 100.0,
             "meter_gain_mult": 1.0}
    if not _is_bot(attacker) or _is_bot(defender) \
            or not defender:
        return state
    provinces = defender.get("owned_territories") or []
    if len(provinces) <= 1:
        state.update({"capture_blocked": True,
                      "last_territory": True,
                      "meter_cap": LAST_METER_CAP})
    away = inactive_for(defender, now)
    if away is not None and away < timedelta(
            minutes=OFFLINE_AFTER_MINUTES):
        state["inactive_hours"] = max(
            0.0, away.total_seconds() / 3600.0)
        return state
    hours = (None if away is None
             else away.total_seconds() / 3600.0)
    extra = 24.0 if hours is None else max(
        0.0, hours - OFFLINE_AFTER_MINUTES / 60.0)
    state.update({
        "active": True,
        "inactive_hours": hours,
        "defence_mult": min(
            DEFENCE_CAP, DEFENCE_BASE + DEFENCE_PER_HOUR * extra),
        "meter_gain_mult": METER_GAIN_MULT,
    })
    return state


def shield_note(state, defender_name="the defender"):
    """Player-facing one-liner, or '' when nothing applies."""
    if (state or {}).get("last_territory"):
        return (f"🛡️ **Last territory:** AI nations can never "
                f"take {defender_name}'s final province — bots "
                f"cannot wipe a player (meter capped at "
                f"{state['meter_cap']:.0f}%).")
    if (state or {}).get("active"):
        return (f"🛡️ **Offline defence:** {defender_name} is "
                f"offline — defence ×{state['defence_mult']:.2f}, "
                f"campaign gains halved. Their last province "
                f"can never be taken by AI.")
    return ""
