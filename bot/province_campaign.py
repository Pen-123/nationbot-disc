"""Province capture campaigns: direct strategy + staged meter.

Expansion is no longer "win once, take a province".  Every province
needs a DIRECT strategy that fits its geography (land border vs sea
link, terrain, capital, fronts, distance/supply).  A wrong strategy
is blocked before anything is charged.  A right strategy still only
advances a persistent 0/25/50/75/100 capture meter — minimum four
won offensives, final stage is the hardest, defeats regress the
meter, and repeating the same strategy lets the defender adapt.

Pure logic + Pillow renders + optional ffmpeg war film.  Persistence
helpers take a db handle (document collections, like the rest of the
bot); no Discord imports here.
"""
import hashlib
import io
import os
import random
import re
import shutil
import subprocess
import tempfile
import time

STAGES = (0, 25, 50, 75, 100)
MAX_DELTA_PER_WIN = 25.0      # hard cap: never fewer than 4 wins
DEFEAT_REGRESS = 10.0
FINAL_STAGE_MIN_MARGIN = 1.12  # 75->100 fast needs a convincing win...
FINAL_STAGE_MIN_LEVEL = 7      # ...or a max-effort level 7+ push
FINAL_STAGE_STALL_CAP = 92.0   # first weak final win stalls here...
FINAL_STAGE_GRIND_STEP = 2.0   # ...but each further final-stage win
# raises the cap by this much (92 -> 94 -> 96 -> 98 -> 100), so
# repeated wins ALWAYS eventually capture; a win never gains 0.

# strategy -> (label, domain, battle tactic, description)
STRATEGIES = {
    "direct_assault": ("⚔️ Direct Assault", "land", "frontal",
                       "Massed frontal push across a land border."),
    "flank_envelopment": ("🌀 Flank Envelopment", "land", "flank",
                          "Two+ fronts fold around the defence."),
    "siege_starvation": ("🏰 Siege & Starvation", "land", "siege",
                         "Cut supply, break fortifications, wait."),
    "blitz_breakthrough": ("⚡ Blitz Breakthrough", "land", "blitz",
                           "Armoured-speed rupture on open ground."),
    "guerrilla_infiltration": ("🌲 Guerrilla Infiltration", "land",
                               "guerrilla",
                               "Irregulars own rough terrain."),
    "naval_landing": ("🚢 Naval Landing", "sea", "naval",
                      "Fleet delivers the army onto the coast."),
    "air_suppression": ("✈️ Air Suppression", "air", "air",
                        "Air power softens; alone it captures "
                        "nothing — pair it via combined arms."),
    "combined_arms": ("🧩 Combined Arms", "combined", "flank",
                      "Air + sea + land sequenced together."),
}
STRATEGY_ALIASES = {
    "direct": "direct_assault", "frontal": "direct_assault",
    "assault": "direct_assault", "flank": "flank_envelopment",
    "pincer": "flank_envelopment", "envelopment": "flank_envelopment",
    "siege": "siege_starvation", "starvation": "siege_starvation",
    "blitz": "blitz_breakthrough", "breakthrough": "blitz_breakthrough",
    "guerrilla": "guerrilla_infiltration",
    "infiltration": "guerrilla_infiltration",
    "naval": "naval_landing", "landing": "naval_landing",
    "amphibious": "naval_landing", "air": "air_suppression",
    "combined": "combined_arms",
}
# battle tactic -> default province strategy
TACTIC_STRATEGY = {
    "frontal": "direct_assault", "flank": "flank_envelopment",
    "siege": "siege_starvation", "blitz": "blitz_breakthrough",
    "guerrilla": "guerrilla_infiltration", "naval": "naval_landing",
    "air": "air_suppression",
}


def normalize_strategy(word):
    if not word:
        return None
    key = str(word).strip().lower().replace("-", "_").replace(" ", "_")
    if key in STRATEGIES:
        return key
    return STRATEGY_ALIASES.get(key)



# -- province picker (huge nations: 200+ provinces) ----------------
# Discord selects cap at 25 options, so every picker surface shares
# these helpers: sort fronts first, filter, partial search, resolve
# a typed fragment to one province. Entries are dicts with at least
# "province"; bordering/capital/coastal/progress/fronts optional.
PROVINCE_FILTERS = ("all", "front", "capital", "coastal", "progress")


def normalize_province_query(query):
    """Lowercase, underscores/hyphens/punctuation -> single spaces."""
    q = re.sub(r"[^a-z0-9]+", " ", str(query or "").lower())
    return " ".join(q.split())


def province_matches(name, query):
    q = normalize_province_query(query)
    if not q:
        return True
    n = normalize_province_query(name)
    return q in n or all(tok in n for tok in q.split())


def sort_province_entries(entries):
    """Border/front provinces first (most fronts, then most
    campaign progress), then capital, then coastal, then the
    rest by progress; alphabetical inside each tier so paging
    is stable for a 200+ province empire."""
    def key(e):
        return (
            0 if e.get("bordering") else 1,
            -int(e.get("fronts") or 0),
            -float(e.get("progress") or 0),
            0 if e.get("capital") else 1,
            0 if e.get("coastal") else 1,
            normalize_province_query(e.get("province")),
        )
    return sorted(entries or [], key=key)


def filter_province_entries(entries, query="", filter_name="all"):
    """Search + filter, sorted fronts-first. Never truncates:
    callers paginate (Discord) or scroll/search (app)."""
    out = []
    for e in entries or []:
        if filter_name == "front" and not e.get("bordering"):
            continue
        if filter_name == "capital" and not e.get("capital"):
            continue
        if filter_name == "coastal" and not e.get("coastal"):
            continue
        if filter_name == "progress" and not float(
                e.get("progress") or 0) > 0:
            continue
        if not province_matches(e.get("province"), query):
            continue
        out.append(e)
    return sort_province_entries(out)


def resolve_province_query(names, query):
    """Typed fragment -> exact province name or None.

    Exact match wins, then unique prefix, then best-ranked
    substring match (shortest name, then alphabetical) so
    province=moscow / province=new_yor both land. Ambiguous
    fragments still resolve deterministically; pickers show
    the resolved name so the player sees what was chosen."""
    q = normalize_province_query(query)
    if not q:
        return None
    cands = [str(n) for n in names or [] if n]
    for n in cands:
        if normalize_province_query(n) == q:
            return n
    prefix = [n for n in cands
              if normalize_province_query(n).startswith(q)]
    pool = prefix or [n for n in cands if province_matches(n, q)]
    if not pool:
        return None
    return sorted(pool, key=lambda n: (
        len(normalize_province_query(n)),
        normalize_province_query(n)))[0]


def stage_of(progress):
    progress = max(0.0, min(100.0, float(progress or 0)))
    stage = 0
    for s in STAGES:
        if progress >= s:
            stage = s
    return stage


def meter_bar(progress, width=10):
    progress = max(0.0, min(100.0, float(progress or 0)))
    filled = int(round(progress / 100.0 * width))
    return ("🟩" * filled + "⬜" * (width - filled)
            + f" {progress:.0f}% (stage {stage_of(progress)}%)")


def operation_name(attacker, province):
    seed = int(hashlib.md5(f"{attacker}|{province}".encode())
               .hexdigest()[:8], 16)
    rng = random.Random(seed)
    return "Operation " + rng.choice(
        ["Iron Harvest", "Long Winter", "Broken Gate", "Silent Tide",
         "Ember Road", "Granite Fist", "Paper Crown", "Low Sun",
         "Salt & Smoke", "Verdict", "Hollow Bell", "North Wind"])


def province_profile(province, attacker_land, defender_land, *,
                     area=1000, ships=0, planes=0, soldiers=0,
                     defender_soldiers=0, stance="frontal",
                     has_port=False):
    """Geography + per-strategy feasibility/score for one province."""
    from bot import adjacency as adj
    from bot import battle_tactics as bt
    atk, dfn = list(attacker_land or []), list(defender_land or [])
    # State provinces: a legacy country name ("Spain") means its
    # states; border pairs yield state names, so match against the
    # expanded set. The front province is the bordering state.
    from bot.regions import expand_owned
    targets = set(expand_owned([province])) or {province}
    pairs = adj.border_pairs(atk, dfn, sea=True)
    mine = [a for a, b, _sea in pairs if b in targets]
    land_fronts = [a for a, b, sea in pairs
                   if b in targets and not sea]
    sea_fronts = [a for a, b, sea in pairs if b in targets and sea]
    front_states = sorted({b for _a, b, _s in pairs if b in targets})
    terrain = bt.terrain_of(front_states[0] if front_states else province)
    coastal = (any(adj.coastal(p) for p in targets)
               or terrain == "island")
    capital = bool(dfn and dfn[0] in targets | {province})
    hops = adj.hops(atk, sorted(targets))
    ratio = soldiers / max(1, defender_soldiers)
    profile = {
        "province": province, "terrain": terrain, "coastal": coastal,
        "capital": capital, "area": area, "hops": hops,
        "fronts": mine, "land_fronts": land_fronts,
        "sea_fronts": sea_fronts, "bordering": bool(mine),
        "has_port": bool(has_port),
        "force_ratio": ratio, "stance": stance,
        "supply": ("adjacent — supply lines short" if mine else
                   "⚓ supplied by port expedition fleet"
                   if has_port else
                   f"{hops} hop(s) away — supply strain modelled"
                   if hops else "no route — supply impossible"),
    }
    scores = {}
    for key in STRATEGIES:
        score, reasons, blockers = _score_strategy(
            key, profile, ships=ships, planes=planes)
        scores[key] = {"key": key, "label": STRATEGIES[key][0],
                       "domain": STRATEGIES[key][1],
                       "tactic": STRATEGIES[key][2],
                       "desc": STRATEGIES[key][3], "score": score,
                       "feasible": not blockers,
                       "acceptable": not blockers and score >= 0.55,
                       "reasons": reasons, "blockers": blockers}
    ranked = sorted(scores.values(),
                    key=lambda s: (s["acceptable"], s["score"]),
                    reverse=True)
    profile["strategies"] = scores
    profile["ranked"] = ranked
    profile["recommended"] = (ranked[0]["key"]
                              if ranked and ranked[0]["acceptable"]
                              else None)
    profile["acceptable"] = [s["key"] for s in ranked
                             if s["acceptable"]]
    return profile


def _score_strategy(key, p, *, ships, planes):
    score, reasons, blockers = 0.5, [], []
    terrain, ratio = p["terrain"], p["force_ratio"]
    if not p["bordering"] and not p.get("has_port"):
        blockers.append(
            f"{p['province']} does not border your land (or a narrow "
            "sea link) — capture the province in front of it first, "
            "or build a port (`.buildport`, 5,000 gold one-time) to "
            "attack overseas anywhere")
        return 0.0, reasons, blockers
    if p.get("has_port") and not p["bordering"]:
        reasons.append("⚓ port expedition — no border needed")
    if key == "air_suppression":
        blockers.append("air power alone captures nothing; use it "
                        "inside combined arms")
        if not planes:
            blockers.append("needs planes (`.buildplane`)")
        return 0.3, reasons, blockers
    if key == "naval_landing":
        if not ships and not p.get("has_port"):
            blockers.append("needs ships (`.buildship`) or a port "
                            "(`.buildport`)")
        if p.get("has_port"):
            score += 0.35
            reasons.append("⚓ port expedition fleet lands anywhere")
        elif p["sea_fronts"] or p["coastal"]:
            score += 0.35
            reasons.append("coastal/sea-link approach")
        else:
            blockers.append("no coast or sea link to land on")
        if terrain == "island":
            score += 0.15
            reasons.append("island province")
    elif key == "combined_arms":
        if not (ships or planes):
            blockers.append("needs ships or planes alongside land")
        score += 0.22 + (0.08 if ships and planes else 0)
        reasons.append("sequenced air/sea/land pressure")
        if p["capital"]:
            score += 0.1
            reasons.append("capital needs everything at once")
    elif not p["land_fronts"] and not p.get("has_port"):
        blockers.append("no land border — only a sea approach works "
                        "(naval landing / combined arms)")
        return 0.1, reasons, blockers
    if key == "direct_assault":
        score += 0.18 if terrain == "plains" else -0.05
        score += 0.15 if ratio >= 1.2 else (-0.15 if ratio < 0.7
                                            else 0)
        reasons.append(f"force ratio {ratio:.2f}")
        if terrain in ("mountain", "forest"):
            score -= 0.25
            reasons.append(f"{terrain} punishes frontal attacks")
    elif key == "flank_envelopment":
        if len(p["land_fronts"]) >= 2:
            score += 0.35
            reasons.append(f"{len(p['land_fronts'])} land fronts: "
                           + ", ".join(p["land_fronts"][:4]))
        else:
            blockers.append("needs 2+ land fronts into the province "
                            f"(you have {len(p['land_fronts'])})")
        if terrain == "plains":
            score += 0.08
    elif key == "siege_starvation":
        score += 0.25
        reasons.append("slow but breaks fortified/capital defence")
        if p["capital"]:
            score += 0.18
            reasons.append("capital province")
        if ratio < 0.8:
            score += 0.08
            reasons.append("works while outnumbered")
    elif key == "blitz_breakthrough":
        if terrain == "plains":
            score += 0.3
            reasons.append("open ground for speed")
        elif terrain in ("mountain", "forest", "island"):
            score -= 0.35
            reasons.append(f"{terrain} kills blitz momentum")
        if ratio >= 1.0:
            score += 0.1
    elif key == "guerrilla_infiltration":
        if terrain in ("mountain", "forest", "desert"):
            score += 0.35
            reasons.append(f"{terrain} favours irregulars")
        else:
            score -= 0.1
            reasons.append("open ground exposes infiltrators")
        if ratio < 1.0:
            score += 0.12
            reasons.append("underdog approach")
    if p["capital"] and key in ("blitz_breakthrough",
                                "guerrilla_infiltration"):
        score -= 0.2
        reasons.append("capital garrison blunts this approach")
    if p["area"] and p["area"] > 400000 and key == "direct_assault":
        score -= 0.08
        reasons.append("huge province, front dilutes")
    return max(0.0, min(1.15, score)), reasons, blockers


def strategy_gate(profile, strategy):
    """(ok, message) — wrong/no strategy = will not work, say why."""
    strategy = normalize_strategy(strategy)
    if not strategy:
        rec = profile.get("recommended")
        return False, ("⛔ No direct strategy chosen for "
                       f"**{profile['province']}** — it will not "
                       "work. " + (f"Staff recommends "
                                   f"**{STRATEGIES[rec][0]}**."
                                   if rec else
                                   "No strategy is feasible yet."))
    info = profile["strategies"][strategy]
    if info["acceptable"]:
        return True, ""
    why = "; ".join(info["blockers"]) or (
        f"fit score {info['score']:.2f} is too poor for "
        f"{profile['terrain']} terrain"
        + (" capital" if profile["capital"] else ""))
    rec = profile.get("recommended")
    return False, (f"⛔ **{info['label']}** will not work on "
                   f"**{profile['province']}**: {why}. "
                   + (f"Use **{STRATEGIES[rec][0]}** instead "
                      f"(acceptable: "
                      + ", ".join(STRATEGIES[k][0]
                                  for k in profile["acceptable"])
                      + ")." if rec else
                      "Build the missing arm / take the bordering "
                      "province first."))


def advance_meter(progress, *, won, margin=1.0, level=5,
                  strategy_score=0.8, repeat=0, strategy=None,
                  final_stage_wins=0, meter_cap=100.0,
                  gain_mult=1.0):
    """New progress after one offensive.  Much harder than before:
    capped at +25 (min 4 wins), stage resistance, final-stage gate,
    repeat-strategy adaptation, defeat regresses.

    meter_cap/gain_mult implement the offline shield (bot
    attacker vs offline human owner): gains shrink and the
    meter can never reach capture while shielded. A meter
    already above the cap is held, never pushed over it."""
    progress = max(0.0, min(100.0, float(progress or 0)))
    if not won:
        return max(0.0, progress - DEFEAT_REGRESS), \
            -min(progress, DEFEAT_REGRESS)
    delta = 15.0
    delta += min(7.0, max(0.0, (margin - 1.0) * 10.0))
    delta += (level - 5) * 0.8
    delta += (strategy_score - 0.7) * 10.0
    if strategy == "siege_starvation":
        delta += 2.0            # slow, but it grinds the meter
    if strategy == "blitz_breakthrough":
        delta += 3.0 if margin >= 1.2 else -3.0
    if repeat >= 3:
        delta *= 0.55           # defender has adapted to this plan
        # repeat = consecutive uses before this one
    stage = stage_of(progress)
    if stage >= 75:
        delta *= 0.85           # last quarter is a fortress
        if margin < FINAL_STAGE_MIN_MARGIN \
                and level < FINAL_STAGE_MIN_LEVEL:
            # Weak final win: stalls short of a fast capture, but
            # the cap rises with every final-stage win and the
            # gain is at least +2 — grinding wins capture in at
            # most 4 more wins from 92, never 92 -> 92 forever.
            cap = min(100.0, FINAL_STAGE_STALL_CAP
                      + FINAL_STAGE_GRIND_STEP
                      * max(0, int(final_stage_wins or 0)))
            cap = min(cap, meter_cap)
            new = min(cap, progress + max(
                FINAL_STAGE_GRIND_STEP, delta * gain_mult))
            if new <= progress and meter_cap >= 100.0:
                # already at/over the stall cap: grind still
                # advances (never 92 -> 92) unless shield-capped.
                new = min(100.0,
                          progress + FINAL_STAGE_GRIND_STEP)
            new = max(progress, min(meter_cap, new)) \
                if progress < meter_cap else progress
            return new, new - progress
    elif stage >= 50:
        delta *= 0.92
    delta = max(4.0, min(MAX_DELTA_PER_WIN, delta)) * gain_mult
    if progress >= 75 and margin >= 1.3 and level >= 7 \
            and meter_cap >= 100.0:
        delta = max(delta, 100.0 - progress)  # decisive finish
        delta = min(MAX_DELTA_PER_WIN, delta)
    new = min(meter_cap, progress + delta)
    if progress >= meter_cap:
        new = progress  # held at/above shield cap, no capture
    return new, new - progress


_STAGE_STORY = {
    25: ["{op} opens with a foothold in {prov}: border posts fall, "
         "supply dumps move up, and {defn} realizes this is not a "
         "raid — it is a campaign.",
         "First blood in {prov}. {atk} holds a strip of ground "
         "under {strat}, and the mapmakers reach for their pencils."],
    50: ["Half of {prov} is contested ground now. {defn} counter-"
         "attacks at dawn; {atk} answers by dusk. The province has "
         "two governments and neither sleeps.",
         "{op} reaches the midpoint: roads, depots and the "
         "provincial capital's outskirts are all in play in {prov}."],
    75: ["Encirclement. {atk} closes the ring around {prov}'s "
         "defenders — {strat} has cut the last clean supply road. "
         "{defn} is fighting for time, not territory.",
         "Breakthrough in {prov}: the defensive line folds, "
         "reserves are spent, and only the final strongpoints "
         "keep {defn}'s flag flying."],
    100: ["{prov} falls. After a grinding campaign, {atk}'s flag "
          "rises over the provincial capital and {op} enters the "
          "history books. {defn} has lost the province.",
          "The last garrison in {prov} surrenders at dawn. "
          "{op} is complete — {atk} owns {prov}, bought stage "
          "by stage, not in a single lucky battle."],
}


def story_beat(before, after, *, province, attacker, defender,
               strategy=None, won=True):
    op = operation_name(attacker, province)
    if not won:
        return (f"🛡️ {defender} throws {op} back in {province}. "
                f"The meter slips to {after:.0f}% — the province "
                "breathes again, and its defenders learn your plan.")
    crossed = [s for s in STAGES if before < s <= after and s]
    if not crossed:
        return (f"📜 {op} grinds forward in {province} "
                f"({before:.0f}% → {after:.0f}%). No stage falls "
                "yet — this province is being taken the hard way.")
    stage = crossed[-1]
    rng = random.Random(hash((province, stage, attacker)) & 0xffff)
    text = rng.choice(_STAGE_STORY[stage]).format(
        op=op, prov=province, atk=attacker, defn=defender,
        strat=STRATEGIES.get(strategy, ("the chosen strategy",))[0])
    return f"📜 **Stage {stage}% — {province}.** {text}"


# ---------------- persistence (document collection) ----------------

def campaign_id(attacker_id, defender_id, province):
    raw = f"{attacker_id}__{defender_id}__{province}"
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", raw)[:180]


def load_campaign(db, attacker_id, defender_id, province):
    doc = None
    try:
        snap = db.client.collection("province_campaigns").document(
            campaign_id(attacker_id, defender_id, province)).get()
        if snap is not None and getattr(snap, "exists", True):
            doc = snap.to_dict()
    except Exception:
        doc = None
    base = {"attacker_id": str(attacker_id),
            "defender_id": str(defender_id), "province": province,
            "progress": 0.0, "wins": 0, "losses": 0,
            "last_strategy": None, "repeat": 0, "history": [],
            "operation": None, "captured": False}
    if isinstance(doc, dict):
        base.update(doc)
    return base


def save_campaign(db, campaign):
    campaign = dict(campaign)
    campaign["updated_at"] = time.time()
    campaign["history"] = (campaign.get("history") or [])[-30:]
    try:
        db.client.collection("province_campaigns").document(
            campaign_id(campaign["attacker_id"],
                        campaign["defender_id"],
                        campaign["province"])).set(campaign)
        return True
    except Exception:
        return False


def record_offensive(db, attacker_id, defender_id, province, *,
                     won, margin=1.0, level=5, strategy=None,
                     strategy_score=0.8, attacker_name="Attacker",
                     defender_name="Defender", meter_cap=100.0,
                     gain_mult=1.0, shield_note=""):
    """Advance/regress the meter, persist, return result dict."""
    camp = load_campaign(db, attacker_id, defender_id, province)
    before = float(camp.get("progress") or 0)
    if before >= 100:
        # A completed campaign is spent once the province
        # changed hands: next offensive starts a FRESH meter
        # (no permanent 100% instant re-capture / ally steal).
        # Still defender-owned = legacy stuck 100%: this win
        # resolves the capture as before.
        try:
            _owner = db.get_territory_owner(province)
        except Exception:
            _owner = None
        if _owner is not None and str(_owner) != str(defender_id):
            before = 0.0
            camp["progress"] = 0.0
            camp["captured"] = False
            camp["final_stage_wins"] = 0
    repeat = (int(camp.get("repeat") or 0)
              if camp.get("last_strategy") == strategy else 0)
    final_wins = int(camp.get("final_stage_wins") or 0) \
        if before >= 75 else 0
    after, delta = advance_meter(
        before, won=won, margin=margin, level=level,
        strategy_score=strategy_score, repeat=repeat,
        strategy=strategy, final_stage_wins=final_wins,
        meter_cap=meter_cap, gain_mult=gain_mult)
    camp["final_stage_wins"] = (
        final_wins + 1 if won and before >= 75 and after < 100
        else 0)
    camp["progress"] = after
    camp["repeat"] = repeat + 1 if won else 0
    camp["last_strategy"] = strategy
    camp["wins"] = int(camp.get("wins") or 0) + (1 if won else 0)
    camp["losses"] = int(camp.get("losses") or 0) + (0 if won else 1)
    camp["operation"] = camp.get("operation") or operation_name(
        attacker_name, province)
    camp["captured"] = bool(after >= 100 and meter_cap >= 100.0)
    story = story_beat(before, after, province=province,
                       attacker=attacker_name, defender=defender_name,
                       strategy=strategy, won=won)
    note = None
    if won and before >= 75 and after < 100:
        note = (f"🏰 Final stage: {before:.0f}% → {after:.0f}%. "
                f"Fast finish needs a convincing win (margin "
                f"≥{FINAL_STAGE_MIN_MARGIN}x) or intensity "
                f"level {FINAL_STAGE_MIN_LEVEL}+; grinding wins "
                f"still advance +{FINAL_STAGE_GRIND_STEP:.0f}% "
                f"each and capture in at most "
                f"{max(1, int((100 - after + FINAL_STAGE_GRIND_STEP - 1) // FINAL_STAGE_GRIND_STEP))} "
                f"more win(s).")
        story = story + "\n" + note
    if shield_note and won and after < 100:
        story = story + "\n" + shield_note
        note = shield_note
    if after >= 100 and won and meter_cap >= 100.0:
        story = story + f"\n🏴 **{province} captured!** Campaign complete (100%)."
    camp.setdefault("history", []).append({
        "ts": time.time(), "won": bool(won), "before": before,
        "after": after, "strategy": strategy, "level": level,
        "margin": round(float(margin), 3), "story": story})
    saved = save_campaign(db, camp)
    return {"campaign": camp, "before": before, "after": after,
            "delta": delta, "stage_before": stage_of(before),
            "stage_after": stage_of(after), "story": story,
            "captured": bool(after >= 100 and meter_cap >= 100.0),
            "saved": saved,
            "note": note, "meter": meter_bar(after)}


def resolve_capture(db, attacker_id, defender_id, province):
    """Transfer a 100% campaign province from the DEFENDER.

    Never steals: if the province changed hands meanwhile
    (ally captured it first, third party, recaptured), the
    stale campaign resets to 0 instead of taking it from the
    current owner. On success the meter also resets, so a
    later recapture needs a fresh campaign."""
    conquer = getattr(db, "conquer_territory", None)
    if conquer is None:
        return False
    ok = False
    try:
        ok = bool(conquer(str(attacker_id), str(defender_id),
                          province))
    except Exception:
        ok = False
    if not ok:
        # Already ours (double-resolve) counts as captured.
        try:
            owner = db.get_territory_owner(province)
        except Exception:
            owner = None
        ok = str(owner or "") == str(attacker_id)
    try:
        camp = load_campaign(db, attacker_id, defender_id,
                             province)
        camp["progress"] = 0.0
        camp["captured"] = False
        camp["final_stage_wins"] = 0
        save_campaign(db, camp)
    except Exception:
        pass
    return ok


# ---------------- renders + war film ----------------

from functools import lru_cache as _lru_cache


@_lru_cache(maxsize=32)
def _font(size):
    from PIL import ImageFont
    for path in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
                 "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"):
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def _wrap(draw, text, font, width):
    words, lines, cur = str(text).split(), [], ""
    for w in words:
        trial = f"{cur} {w}".strip()
        if draw.textlength(trial, font=font) <= width or not cur:
            cur = trial
        else:
            lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    return lines


def render_province_png(province, attacker, defender, progress, *,
                        strategy=None, story="", stage=None):
    """Stage-advance / capture render.  Pillow only, fast."""
    from PIL import Image, ImageDraw
    W, H = 960, 540
    img = Image.new("RGB", (W, H), (18, 22, 38))
    d = ImageDraw.Draw(img)
    for y in range(H):
        t = y / H
        d.line([(0, y), (W, y)],
               fill=(int(18 + 40 * t), int(22 + 18 * t),
                     int(38 + 30 * (1 - t))))
    # Stylised province blob + front line sweeping by progress.
    cx, cy, r = 300, 270, 170
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(52, 64, 92),
              outline=(220, 220, 230), width=4)
    sweep = cx - r + int(2 * r * max(0, min(100, progress)) / 100)
    overlay = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    od.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(46, 160, 90, 255))
    mask = Image.new("L", (W, H), 0)
    ImageDraw.Draw(mask).rectangle([0, 0, sweep, H], fill=255)
    img.paste(Image.composite(overlay.convert("RGB"), img, mask),
              (0, 0))
    d = ImageDraw.Draw(img)
    d.line([(sweep, cy - r), (sweep, cy + r)], fill=(255, 210, 80),
           width=5)
    d.text((cx, cy), province[:28], font=_font(34),
           fill=(255, 255, 255), anchor="mm")
    stage = stage if stage is not None else stage_of(progress)
    d.text((540, 60), f"STAGE {stage}%", font=_font(44),
           fill=(255, 210, 80))
    d.text((540, 125), f"{attacker} → {defender}"[:44],
           font=_font(26), fill=(235, 238, 245))
    if strategy:
        d.text((540, 165), STRATEGIES.get(
            strategy, (strategy,))[0][:44], font=_font(24),
            fill=(170, 220, 255))
    # Meter segments 0/25/50/75/100
    x0, y0, seg = 540, 220, 92
    for i, s in enumerate(STAGES[1:]):
        fill = (46, 190, 100) if progress >= s else (70, 78, 100)
        d.rounded_rectangle([x0 + i * (seg + 8), y0,
                             x0 + i * (seg + 8) + seg, y0 + 34],
                            radius=8, fill=fill)
        d.text((x0 + i * (seg + 8) + seg // 2, y0 + 17), f"{s}%",
               font=_font(20), fill=(255, 255, 255), anchor="mm")
    y = 285
    for line in _wrap(d, story, _font(21), 390)[:7]:
        d.text((540, y), line, font=_font(21), fill=(225, 228, 238))
        y += 27
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _film_frame(title, lines, progress=None):
    from PIL import Image, ImageDraw
    W, H = 960, 540
    img = Image.new("RGB", (W, H), (14, 16, 28))
    d = ImageDraw.Draw(img)
    d.rectangle([0, 0, W, 90], fill=(120, 30, 30))
    d.text((W // 2, 45), title[:52], font=_font(36),
           fill=(255, 255, 255), anchor="mm")
    y = 150
    for line in lines:
        for wrapped in _wrap(d, line, _font(25), W - 120)[:4]:
            d.text((60, y), wrapped, font=_font(25),
                   fill=(232, 235, 245))
            y += 34
        y += 14
        if y > H - 110:
            break
    if progress is not None:
        d.rounded_rectangle([60, H - 70, W - 60, H - 38], radius=10,
                            fill=(60, 66, 88))
        d.rounded_rectangle(
            [60, H - 70, 60 + int((W - 120) * progress / 100),
             H - 38], radius=10, fill=(46, 190, 100))
        d.text((W // 2, H - 54), f"{progress:.0f}%",
               font=_font(22), fill=(255, 255, 255), anchor="mm")
    return img


def render_war_film(campaigns, *, attacker="Attacker",
                    defender="Defender", title=None, max_bytes=8_000_000):
    """Whole-war recap video.  Returns (bytes, filename, kind).

    mp4 via ffmpeg when available; animated GIF fallback otherwise.
    Frames: title, every recorded stage/story beat, finale.
    """
    events = []
    for camp in campaigns or []:
        for h in camp.get("history") or []:
            events.append((h.get("ts") or 0, camp, h))
    events.sort(key=lambda e: e[0])
    title = title or f"{attacker} vs {defender} — The War Film"
    frames = [_film_frame(title, [
        f"{attacker} marches on {defender}.",
        "Province by province. Stage by stage. No shortcuts."], 0)]
    for _ts, camp, h in events[-14:]:
        frames.append(_film_frame(
            f"{camp.get('province')} — {h.get('after', 0):.0f}%",
            [h.get("story", "")], h.get("after", 0)))
    won = any(c.get("captured") for c in campaigns or [])
    frames.append(_film_frame(
        "🏴 THE WAR IS DONE" if won else "⚔️ THE WAR CONTINUES",
        [f"{attacker} vs {defender}: "
         + ", ".join(f"{c.get('province')} "
                     f"{float(c.get('progress') or 0):.0f}%"
                     for c in campaigns or []) or "no campaigns yet"],
        100 if won else None))
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg:
        try:
            with tempfile.TemporaryDirectory() as td:
                for i, fr in enumerate(frames):
                    fr.save(os.path.join(td, f"f{i:03d}.png"))
                out = os.path.join(td, "war.mp4")
                subprocess.run(
                    [ffmpeg, "-y", "-framerate", "1/2", "-i",
                     os.path.join(td, "f%03d.png"), "-vf",
                     "scale=960:540,format=yuv420p", "-c:v",
                     "libx264", "-r", "24", "-movflags", "+faststart",
                     out], check=True, timeout=90,
                    capture_output=True)
                data = open(out, "rb").read()
                if 0 < len(data) <= max_bytes:
                    return data, "war_film.mp4", "mp4"
        except Exception:
            pass  # fall through to GIF
    buf = io.BytesIO()
    frames[0].save(buf, format="GIF", save_all=True,
                   append_images=frames[1:], duration=1800, loop=0)
    return buf.getvalue(), "war_film.gif", "gif"
