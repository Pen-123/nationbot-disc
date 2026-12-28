"""War theatre: deterministic headlines + economy ticker for wars.

Pure flavour layer (no DB, no gold minted, no prices moved): given
the same war event it always produces the same headline, so the
call-to-arms ping, the pact-war announcement, ``.livewar`` and the
website log all tell the same story. The economy lines are a
*modelled* market-shock readout derived from the war's own numbers
(battles, score lead, spoils) plus a pointer at the real financing
tool that already exists — war bonds (``bot.bonds`` / ``.bonds
issue``: borrow gold, +25% due in 7 days). Bond terms themselves
are untouched; nothing here grants or moves gold. Aid/rewards are
capped in bot.ally_calls, loot stays whatever battle resolution
already paid.
"""
import hashlib

# event type -> headline templates. {atk}/{dfn} = pact or nation
# names, {nation} = the actor, {province} = territory, {amount} =
# gold, {score} = "12–7" style shared score.
_HEADLINES = {
    "declaration": [
        "📰 **WAR!** {atk} declares on {dfn} — markets shudder, "
        "recruiters cheer, mapmakers reach for the red ink.",
        "📰 **{atk} vs {dfn}:** the great war begins. Bond desks "
        "open early; nobody is pricing in a short one.",
        "📰 Drums on the border: **{atk}** marches on **{dfn}**. "
        "Grain futures spike before the first shot.",
    ],
    "join": [
        "📰 **{nation}** answers the call and joins the war — "
        "the alliance grows teeth.",
        "📰 Flags multiply: **{nation}** piles in. The enemy's "
        "generals redraw the map, again.",
    ],
    "rally": [
        "📰 **{nation}** rallies to the colours — already in the "
        "fight, now fighting louder.",
    ],
    "aid": [
        "📰 War chest topped up: **{nation}** sends **{amount:,} "
        "gold** in aid. Quartermasters weep with joy.",
        "📰 **{nation}** opens the treasury — **{amount:,} gold** "
        "of aid crosses the border under armed guard.",
    ],
    "neutral": [
        "📰 **{nation}** stays neutral. Allies note it down; "
        "historians underline it twice.",
    ],
    "battle": [
        "📰 Battle joined — **{nation}** carries the day. "
        "Score now **{score}**.",
        "📰 Cannon smoke clears over the front: **{nation}** "
        "wins the clash. Score **{score}**.",
    ],
    "capture": [
        "📰 **{province}** falls! **{nation}** plants the flag "
        "while the ink on the maps is still wet.",
    ],
    "stage": [
        "📰 The noose tightens on **{province}** — campaign meter "
        "at **{amount}%**. Defenders dig deeper.",
    ],
    "peace": [
        "📰 **PEACE.** The guns fall silent, bondholders exhale, "
        "and the mapmakers finally get a day off.",
        "📰 Treaty signed: the great war ends. Markets rally on "
        "the oldest news there is — no more war.",
    ],
}


def _pick(templates, seed):
    digest = hashlib.sha256(str(seed).encode()).digest()
    return templates[digest[0] % len(templates)]


def headline(event_type, *, atk="the attackers", dfn="the defenders",
             nation="A nation", province="the province", amount=0,
             score="", seed=None):
    """One deterministic headline for a war event.

    seed defaults to the event contents, so re-rendering the same
    event (live view refresh, website) never changes the story;
    pass a war id / timestamp to vary identical-looking events.
    """
    templates = _HEADLINES.get(event_type) or _HEADLINES["battle"]
    if seed is None:
        seed = f"{event_type}:{atk}:{dfn}:{nation}:{province}:{score}"
    text = _pick(templates, seed)
    return text.format(atk=atk, dfn=dfn, nation=nation,
                       province=province, amount=int(amount or 0),
                       score=score or "level")


def market_shock_pct(battles=0, score_lead=0, members=2):
    """Modelled market-shock readout (%), deterministic from the
    war's own numbers. Flavour only — no price/gold is changed."""
    shock = 2 + min(18, int(battles or 0)) \
        + min(10, abs(int(score_lead or 0)) // 10) \
        + min(8, max(0, int(members or 2) - 2) * 2)
    return min(38, shock)


def ticker_lines(*, atk_name, dfn_name, atk_points=0, dfn_points=0,
                 battles=0, members=2, last_battle=None, seed=""):
    """2-3 economy/entertainment ticker lines for .livewar and
    announcements: market shock, war-bond financing, last spoils."""
    lead = int(atk_points or 0) - int(dfn_points or 0)
    shock = market_shock_pct(battles, lead, members)
    if lead > 0:
        mood = f"{atk_name} ahead — {dfn_name} credit wobbles"
    elif lead < 0:
        mood = f"{dfn_name} ahead — {atk_name} credit wobbles"
    else:
        mood = "dead even — both treasuries hold their breath"
    lines = [
        f"📉 **Markets:** war shock **-{shock}%** ({mood}). "
        f"{int(battles or 0)} battle(s) fought so far.",
        "💸 **War bonds:** finance the fight with `.bonds issue "
        "<amount>` (borrow gold, +25% due in 7 days — `.bonds` "
        "shows your limit).",
    ]
    spoils = (last_battle or {}).get("spoils") or {}
    gold = spoils.get("gold") if isinstance(spoils, dict) else None
    if gold:
        lines.append(
            f"🏴‍☠️ **Loot watch:** last battle hauled **{int(gold):,} "
            "gold** in spoils.")
    elif battles:
        lines.append(
            "🏴‍☠️ **Loot watch:** no spoils in the last clash — "
            "the next province could pay for the war.")
    return lines
