"""HOI4-ify presentation, keep it simple (Aahil 2026-12-28).

Pure text helpers for the HOI4-style screens: war-score bar,
capitulation line, national-focus-lite (next milestone) and
decisions (available actions with exact commands). No new systems
to learn — same dot commands, HOI4 dressing.
"""


def score_bar(my_points, opp_points, width=14):
    """HOI4 war-score bar: green share vs red share.
    ``🟩🟩🟩🟩⬜⬜🟥🟥`` style, centre marker when even-ish."""
    my, opp = max(0, int(my_points or 0)), max(0, int(opp_points or 0))
    total = my + opp
    if total == 0:
        return "⬜" * (width // 2) + "⚖️" + "⬜" * (width // 2)
    green = round(width * my / total)
    green = max(0, min(width, green))
    return "🟩" * green + "🟥" * (width - green)


def war_screen_line(my_name, opp_name, my_points, opp_points,
                    capitulation=None):
    """One-line HOI4 war screen: names, score, bar, capitulation."""
    line = (f"**{my_name}** {my_points} "
            f"{score_bar(my_points, opp_points)} "
            f"{opp_points} **{opp_name}**")
    if capitulation is not None:
        line += f"\n🏳️ Enemy capitulation: **{capitulation}%**" \
                " of their victory points taken"
    return line


def national_focus(civ, provinces=0, at_war=False, wonders=0):
    """Focus-tree-lite: the single next milestone, HOI4 style.
    Returns (focus_name, exact_next_command)."""
    civ = civ or {}
    gold = int((civ.get("resources") or {}).get("gold") or 0)
    soldiers = int((civ.get("military") or {}).get("soldiers") or 0)
    tech = int((civ.get("military") or {}).get("tech_level") or 1)
    if provinces <= 0:
        return "🌱 Found the Nation", ".start <name>"
    if at_war:
        return "⚔️ Win the War", ".wars"
    if provinces < 5:
        return "🗺️ Expand the Borders", ".expand <province>"
    if soldiers < 200:
        return "🪖 Build the Army", ".train soldiers 100"
    if tech < 3:
        return "🔬 Modernise the Military", ".buytech"
    if not civ.get("has_port"):
        return "⚓ Reach the Seas", ".buildport"
    if wonders < 1:
        return "🏛️ Raise a Wonder", ".wonders"
    if gold < 10000:
        return "🏭 Industrialise", ".tax"
    if provinces < 20:
        return "👑 Regional Power", ".justify <nation> conquest"
    return "🌍 World Power", ".pact war <pact>"


def decisions(civ, provinces=0, at_war=False, in_pact=False,
              revenge_name=None):
    """Decisions-lite: available HOI4-style decisions, each with
    the exact dot command. Max 4, most relevant first."""
    civ = civ or {}
    gold = int((civ.get("resources") or {}).get("gold") or 0)
    out = []
    if revenge_name:
        out.append(f"🔥 **Revenge** vs {revenge_name} — "
                   f"`.rematch {revenge_name}`")
    if at_war:
        out.append("🕊️ **Seek Peace** — `.wars` (terms priced "
                   "from war score)")
    if not civ.get("has_port") and gold >= 5000:
        out.append("⚓ **Build a Port** (5,000) — `.buildport`")
    if not in_pact and provinces >= 3:
        out.append("🛡️ **Join a Faction** — `.pact list`")
    if gold >= 2000:
        out.append("🔬 **Research** — `.buytech`")
    out.append("🎯 **National Focus** — `.focus` (timed tree)")
    out.append("🏛️ **World Congress** — `.congress` "
               "(propose/vote)")
    out.append("🥊 **Duel a Rival** — `.duel <nation> 100`")
    return out[:4]
