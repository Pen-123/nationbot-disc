"""The Port: one-time 5,000-gold long-term investment.

Aahil (2026-12-27): "you can build port which is 1 time so you can
attack overseas to any country but it costs 5k but it's a long term
investment you can attack anywhere you want".

Built once, permanent per civilization (``has_port`` +
``port_built_at`` on the civ doc). With a port, overseas reach is
unlimited: declare/attack any country anywhere — no shared land
border, no navy ships, no sea-adjacency/range needed (the port's
expedition fleet sails there). It also lets you .expand into
unclaimed land overseas. It does NOT extend air range (planes are
not ships; air still captures nothing) and fleet-vs-fleet actions
(.navalattack/.navalblockade) still need actual ships to fight with.

Bots do not auto-build ports (player investment feature); a port
owner targeting bot countries works like any other target.
"""

PORT_COST_GOLD = 5000


def has_port(civ):
    """True when this civ doc owns a built port."""
    return bool((civ or {}).get("has_port"))


def status_line(civ):
    """One-line port status for .status / .port / dashboard."""
    if has_port(civ):
        built = (civ or {}).get("port_built_at")
        when = f" (built {str(built)[:10]})" if built else ""
        return (f"⚓ **Port built**{when} — attack/declare overseas "
                f"on ANY country, no border or navy needed.")
    gold = ((civ or {}).get("resources") or {}).get("gold", 0)
    return (f"⚓ No port — build one for **{PORT_COST_GOLD:,} gold** "
            f"(one-time, `.buildport`; you have {gold:,}) to attack "
            f"overseas anywhere.")
