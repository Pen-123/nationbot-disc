"""Bot difficulty: faster growth, catch-up, tech/ships/planes,
AI-agent lock-in (2026-12-30, 5k-soldier player cooking bots)."""
import random

from bot import ai_agents as aa
from bot import bot_countries as bc


def _bot(tier="hard", provinces=("Italy",), gold=50000,
         soldiers=100, ideology="monarchy"):
    return {
        "user_id": f"bot:test-{tier}", "name": f"Test {tier}",
        "is_bot": True, "bot_tier": tier, "ideology": ideology,
        "owned_territories": list(provinces),
        "resources": {"gold": gold, "food": 20000, "wood": 20000,
                      "stone": 20000},
        "military": {"soldiers": soldiers, "spies": 5,
                     "tech_level": bc.TIERS[tier]["tech"]},
        "population": {"citizens": 5000, "happiness": 75},
    }


def test_tier_growth_rates_and_caps():
    assert bc.TIERS["easy"]["recruit"] == 10
    assert bc.TIERS["medium"]["recruit"] == 70
    assert bc.TIERS["hard"]["recruit"] == 240
    assert bc.TIERS["easy"]["army_cap"] == 600
    assert bc.TIERS["medium"]["army_cap"] == 5000
    assert bc.TIERS["hard"]["army_cap"] == 24000
    assert bc.TIERS["hard"]["soldiers"] == 5000
    assert bc.TIERS["hard"]["tech"] == 7


def test_catchup_target_vs_5k_human_is_tiered_and_capped():
    easy, _ = bc.garrison_target("easy", 2, 5000)
    med, _ = bc.garrison_target("medium", 4, 5000)
    hard, cap = bc.garrison_target("hard", 7, 5000)
    assert (easy, med, hard) == (1500, 4000, 7500)
    # Rubber-band ceiling: infinite human army, finite target.
    assert bc.garrison_target("hard", 7, 10**9)[0] == 30000
    assert bc.garrison_target("easy", 2, 10**9)[0] == 2500
    assert cap >= hard
    # Multiplier capped, 1.0 at/above target.
    assert bc.catchup_multiplier("hard", 100, 7500) == 8.5
    assert bc.catchup_multiplier("hard", 7500, 7500) == 1.0
    assert bc.catchup_multiplier("easy", 35, 1500) == 3.0


def test_paid_mobilization_spends_gold_and_food():
    bot = _bot("hard", soldiers=2500)
    gold0 = bot["resources"]["gold"]
    bc.bot_military_build(bot, strongest_human=5000)
    gained = bot["military"]["soldiers"] - 2500
    assert 0 < gained <= 800
    # Paid soldiers cost 20g each; HARD build_rate 1.0 means the
    # same tick may also buy tech/a ship/a plane.
    assert bot["resources"]["gold"] <= gold0 - gained * 20
    assert bot["garrison_target"] == 7500


def test_bot_gains_tech_ships_planes_over_ticks_coastal():
    bot = _bot("hard", provinces=("Veneto (Italy)", "Greece", "Cyprus"))
    for _ in range(30):
        bot["resources"]["gold"] += 5000
        bc.bot_military_build(bot, strongest_human=5000)
    assert sum(bc.bot_navy(bot).values()) > 0
    assert sum(bc.bot_airforce(bot).values()) > 0
    tech = bc.bot_military_tech(bot)
    assert max(tech.values()) > bc.TIERS["hard"]["tech"]
    assert bot["navy_ships"] == sum(bc.bot_navy(bot).values())
    assert bot["planes"] == sum(bc.bot_airforce(bot).values())


def test_landlocked_bot_no_ships_but_planes_and_tech():
    # Find a landlocked province from adjacency data.
    from bot import adjacency
    landlocked = next(
        p for p in ("Austria", "Switzerland", "Czechia", "Hungary")
        if not adjacency.coastal(p))
    bot = _bot("medium", provinces=(landlocked,))
    for _ in range(40):
        bot["resources"]["gold"] += 5000
        bc.bot_military_build(bot, strongest_human=5000)
    assert sum(bc.bot_navy(bot).values()) == 0
    assert sum(bc.bot_airforce(bot).values()) > 0
    assert max(bc.bot_military_tech(bot).values()) > 3


def test_fleet_caps_respected():
    bot = _bot("easy", provinces=("Greece",))
    bot["navy"] = {"frigate": 99}
    bot["airforce"] = {"fighter": 99}
    bot["military_tech"] = {"ground_tech": 3, "naval_tech": 3,
                            "air_tech": 3}
    bot["build_carry"] = 1.0
    events, _ = bc.bot_military_build(bot)
    assert not any("built" in e for e in events)
    assert bc.ship_cap("easy", 1) == 8
    assert bc.plane_cap("hard", 7) == 51


def test_tick_grows_bots_and_mirrors_fleets(db):
    bc.seed_bots(db, rng=random.Random(1))
    db.create_civilization("999", "Cooker")
    db.update_civilization("999", {
        "owned_territories": ["Cyprus"],
        "military": {"soldiers": 5000, "spies": 5,
                     "tech_level": 5}})
    before = {b["name"]: b["military"]["soldiers"]
              for b in bc.list_bots(db)}
    for i in range(6):
        bc.tick(db, rng=random.Random(50 + i), force=True)
    bots = bc.list_bots(db)
    hard = [b for b in bots if bc.tier_of(b) == "hard"]
    # Faster wars (counter-attacks, 2 alliance rounds) + shared
    # soldier-market supply: force-ticking ALL bots at once is
    # bloodier than live (6 due/wake-up), so assert HARD bots
    # retain most of their aggregate army while fighting.
    assert hard and sum(b["military"]["soldiers"] for b in hard) \
        > 0.6 * sum(before[b["name"]] for b in hard)
    assert any(sum(bc.bot_airforce(b).values()) > 0 for b in bots)
    # Fleet mirrors readable via db.get_navy (tactics/naval).
    assert any(sum(db.get_navy(b["user_id"]).values()) > 0
               for b in bots)


def _ctx(civs):
    return {"civs": civs,
            "by_id": {str(c["user_id"]): c for c in civs},
            "ally_map": {}, "pacts": [], "wars": []}


def test_agent_locks_in_on_recruit_when_outnumbered():
    agent = {"persona": "economic", "last_action_kind": "recruit"}
    civ = _bot("hard", soldiers=1000)
    rival = {"user_id": "999", "name": "Cooker",
             "owned_territories": ["Cyprus"],
             "resources": {"gold": 1000},
             "military": {"soldiers": 5000, "spies": 5,
                          "tech_level": 5},
             "population": {"citizens": 5000}}
    ctx = _ctx([civ, rival])
    threat = aa.threat_assessment(agent, civ, ctx)
    assert threat["lock_in"] is True
    assert threat["soldier_target"] == 5250
    candidates, _ = aa.candidate_actions(
        agent, civ, ctx, threat, {}, None)
    assert candidates[0]["action"] == "recruit"
    assert "LOCK-IN" in candidates[0]["why"]


def test_agent_build_prioritized_when_behind_on_fleet():
    agent = {"persona": "diplomatic"}
    civ = _bot("hard", soldiers=5000)
    rival = {"user_id": "999", "name": "Cooker",
             "owned_territories": ["Cyprus"],
             "resources": {"gold": 1000},
             "military": {"soldiers": 4000, "spies": 5,
                          "tech_level": 9},
             "navy": {"frigate": 10},
             "airforce": {"fighter": 8},
             "population": {"citizens": 5000}}
    ctx = _ctx([civ, rival])
    threat = aa.threat_assessment(agent, civ, ctx)
    assert threat["build_behind"] is True
    candidates, _ = aa.candidate_actions(
        agent, civ, ctx, threat, {}, None)
    build = next(c for c in candidates if c["action"] == "build")
    assert build["payoff"] == 95


def _rival(soldiers=10000, ships=0, planes=0, tech=5):
    return {"user_id": "999", "name": "Cooker",
            "owned_territories": ["Cyprus"],
            "resources": {"gold": 1000},
            "military": {"soldiers": soldiers, "spies": 5,
                         "tech_level": tech},
            "navy": {"frigate": ships},
            "airforce": {"fighter": planes},
            "population": {"citizens": 5000}}


def test_simulation_vs_10k_player_hard_reaches_comparable():
    # 24h of ticks (144 x 10m): free recruit + paid mobilization
    # + income, vs a 10k-soldier player.
    bot = _bot("hard", provinces=("Veneto (Italy)", "Greece",
                                  "Cyprus", "Norway", "Sweden",
                                  "Finland", "Ireland"),
               soldiers=2500)
    rival = _rival(10000)
    target, cap = bc.garrison_target("hard", 7, 10000)
    assert target == 13500
    for _ in range(144):
        eff = bc.effective_provinces(7)
        bot["resources"]["gold"] += int(3400 * eff)
        bot["resources"]["food"] += int(1200 * eff)
        bot["resources"]["wood"] += int(300 * eff)
        bot["resources"]["stone"] += int(240 * eff)
        s = bot["military"]["soldiers"]
        adapt = bc.adaptation_profile(bot, rival)
        carry = (bot.get("recruit_carry") or 0) + 240 \
            * bc.catchup_multiplier("hard", s, target) \
            * adapt["recruit_mult"]
        gained = int(carry)
        bot["recruit_carry"] = carry - gained
        bot["military"]["soldiers"] = min(cap, s + gained)
        bc.bot_military_build(bot, strongest_human=10000,
                              rival=rival)
    assert bot["military"]["soldiers"] >= 13500
    # Alliance combined: mediums+easies targets sum past player.
    combined = sum(bc.garrison_target(t, n, 10000)[0]
                   for t, n in (("hard", 7), ("medium", 4),
                                ("medium", 4), ("easy", 2)))
    assert combined > 10000


def test_adaptation_counters_composition():
    bot = _bot("hard", soldiers=1000)
    prof = bc.adaptation_profile(
        bot, _rival(soldiers=10000, ships=20, planes=15, tech=9))
    text = prof["text"]
    assert "soldier spam" in text and "navy" in text
    assert "air force" in text and "tech gap" in text
    assert prof["recruit_mult"] > 1.5
    assert prof["weights"]["plane"] > prof["weights"]["ship"]
    assert prof["spy_steal"] is True
    # EASY adapts less than HARD (capped/fair-ish).
    easy = bc.adaptation_profile(
        _bot("easy", soldiers=100), _rival(10000, 20, 15, 9))
    assert easy["recruit_mult"] < prof["recruit_mult"]


def test_adaptation_repeated_tactic_counter_stance():
    bot = _bot("hard", soldiers=5000)
    bot["tactic_counts"] = {"999": {"blitz": 4, "frontal": 1}}
    prof = bc.adaptation_profile(bot, _rival(soldiers=5000))
    assert "repeated blitz x4" in prof["text"]
    assert prof["stance"] == "guerrilla"  # blitz counter


def test_adaptation_builds_fighters_vs_plane_spam():
    bot = _bot("hard", provinces=("Greece",), soldiers=9000)
    bot["build_carry"] = 1.0
    rival = _rival(soldiers=9000, planes=20, tech=5)
    for _ in range(6):
        bot["resources"]["gold"] += 20000
        bot["build_carry"] = 1.0
        bc.bot_military_build(bot, strongest_human=9000,
                              rival=rival)
    assert bc.bot_airforce(bot)["fighter"] > 0
    assert bot["adaptation"]["counters"]


def test_truce_is_3h_and_existing_capped_on_load():
    from datetime import timedelta
    from bot import bot_diplomacy as bd
    from bot.utils import iso_utc, utcnow
    assert bd.TRUCE_HOURS_BOT == 3
    assert bd.TRUCE_HOURS_PLAYER == 3
    now = utcnow()
    civ = {"user_id": "1", "truces": {"2": iso_utc(
        now + timedelta(hours=48))}}
    until = bd.truce_until(civ, "2", now)
    assert until <= now + timedelta(hours=3)
    assert bd.format_truce_remaining(
        now + timedelta(hours=2, minutes=30), now) == "2h 30m"
    assert bd.format_truce_remaining(
        now + timedelta(minutes=42), now) == "42m"


def test_puppet_unrest_capped_at_100():
    from bot import war_goals as wg
    from bot import rebels
    civ = {"user_id": "p", "name": "Puppet", "puppet_of": "o",
           "puppet_unrest": 283, "rebel_unrest": 190,
           "owned_territories": ["Cyprus", "Malta"],
           "resources": {"gold": 0},
           "military": {"soldiers": 100},
           "population": {"happiness": 10}}
    assert rebels.unrest_of(civ) == 100
    overlord = {"user_id": "o", "name": "Overlord",
                "owned_territories": ["Greece"],
                "resources": {"gold": 0}, "puppets": ["p"]}
    civs = [civ, overlord]
    by_id = {c["user_id"]: c for c in civs}
    events, new_wars = [], []
    wg.process_puppets(civs, by_id, lambda c: c, events,
                       wars=[], new_wars=new_wars)
    assert civ["puppet_unrest"] <= 100


def test_bot_puppet_civil_war_vs_puppeteer_and_freedom():
    # Exact case: BOT puppet rises against its BOT puppeteer.
    from bot import war_goals as wg
    from bot import bot_countries as bc
    puppet = {"user_id": "p", "name": "Puppetland",
              "is_bot": True, "bot_tier": "medium",
              "puppet_of": "o", "puppet_unrest": 80,
              "owned_territories": ["Spain", "Portugal"],
              "capital_province": "Spain",
              "resources": {"gold": 5000},
              "military": {"soldiers": 1000}}
    overlord = {"user_id": "o", "name": "Puppeteer",
                "is_bot": True, "bot_tier": "hard",
                "owned_territories": ["France"],
                "capital_province": "France",
                "resources": {"gold": 10000},
                "military": {"soldiers": 800}, "puppets": ["p"]}
    civs = [puppet, overlord]
    by_id = {c["user_id"]: c for c in civs}
    events, new_wars = [], []
    wg.process_puppets(civs, by_id, lambda c: c, events,
                       wars=[], new_wars=new_wars)
    assert len(new_wars) == 1
    war = new_wars[0]
    assert war["civil_war"] is True
    assert war["attacker_id"] == "p"
    assert war["defender_id"] == "o"
    assert puppet["military"]["soldiers"] > 1000  # volunteers
    assert any("CIVIL WAR" in e for e in events)
    # Bot-vs-bot battles actually score the civil war (bordering
    # Spain/France): the puppet attacker resolves a tick battle
    # against its bot puppeteer.
    import random
    from datetime import datetime, timezone
    bc._resolve_bot_battle(
        puppet, overlord, war, random.Random(7),
        datetime.now(timezone.utc), {},
        {pr: c for c in civs
         for pr in c["owned_territories"]},
        civs=civs, by_id=by_id, touch=lambda c: c, events=events)
    assert war["war_score"]["battles"] == 1
    assert war["war_score"]["points"]
    # Win by +30: freedom + reparations.
    war["war_score"] = {"points": {"p": 40, "o": 0}}
    wg.process_puppets(civs, by_id, lambda c: c, events,
                       wars=[war], new_wars=[])
    assert puppet["puppet_of"] is None
    assert war["result"] == "independence"
    assert puppet["resources"]["gold"] > 3000


def test_overlord_can_crush_civil_war():
    from bot import war_goals as wg
    puppet = {"user_id": "p", "name": "Puppetland",
              "puppet_of": "o", "puppet_unrest": 90,
              "owned_territories": ["Cyprus"],
              "resources": {"gold": 0},
              "military": {"soldiers": 100}}
    overlord = {"user_id": "o", "name": "Puppeteer",
                "owned_territories": ["Greece"],
                "resources": {"gold": 10000}, "puppets": ["p"]}
    war = {"id": "w1", "attacker_id": "p", "defender_id": "o",
           "war_type": "independence", "civil_war": True,
           "result": "ongoing",
           "war_score": {"points": {"p": 0, "o": 40}}}
    civs = [puppet, overlord]
    wg.process_puppets(civs, {c["user_id"]: c for c in civs},
                       lambda c: c, [], wars=[war], new_wars=[])
    assert war["result"] == "independence_failed"
    assert puppet["puppet_of"] == "o"
    assert puppet["independence_cooldown_until"]
