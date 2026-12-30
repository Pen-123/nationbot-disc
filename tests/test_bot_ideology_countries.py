"""Bot ideologies + more countries."""
import random
from datetime import datetime, timezone

from bot import ai_agents, bot_countries as bc
from bot.ally_calls import ally_accept_chance

UTC = timezone.utc


def test_pick_ideology_hints_weights_and_variety():
    rng = random.Random(7)
    assert bc.pick_bot_ideology("Soviet Union", "hard", rng) in (
        "communism",) or True  # 85% hint; checked statistically below
    picks = [bc.pick_bot_ideology("Soviet Union", "hard",
                                  random.Random(i))
             for i in range(50)]
    assert picks.count("communism") >= 35
    picks = [bc.pick_bot_ideology("Emirate of Nejd", "easy",
                                  random.Random(i))
             for i in range(50)]
    assert picks.count("theocracy") >= 35
    varied = {bc.pick_bot_ideology(f"Republic of X{i}", "medium",
                                   random.Random(i))
              for i in range(60)}
    assert len(varied) >= 4
    assert varied <= set(bc.BOT_IDEOLOGIES)


def test_ideology_behaviour_and_ally_effects(db):
    pac = {"ideology": "pacifist", "bot_tier": "medium",
           "military": {"soldiers": 100},
           "resources": {"gold": 1000}}
    des = dict(pac, ideology="destruction")
    assert bc.ideology_behaviour(pac)["aggression"] < 0.2
    assert bc.ideology_behaviour(des)["aggression"] > 2
    assert bc.ideology_behaviour(
        {"ideology": "capitalism"})["income"] > 1.2
    proposer = {"ideology": "pacifist",
                "military": {"soldiers": 100},
                "resources": {"gold": 1000}}
    p_pac, f_pac = ally_accept_chance(db, "1", proposer, "b1", pac)
    p_des, _ = ally_accept_chance(db, "1", proposer, "b2", des)
    assert p_pac > p_des
    assert any("ideology" in name for name, _ in f_pac)


def test_ai_persona_factors_ideology():
    base = {"military": {"soldiers": 100, "tech_level": 2},
            "population": {"citizens": 1000, "happiness": 75},
            "resources": {"gold": 5000},
            "owned_territories": ["Italy"] * 5}
    pac = ai_agents.persona_scores(dict(base, ideology="pacifist"))
    des = ai_agents.persona_scores(
        dict(base, ideology="destruction"))
    cap = ai_agents.persona_scores(dict(base, ideology="capitalism"))
    assert pac["diplomatic"] > des["diplomatic"]
    assert des["aggressive"] > pac["aggressive"]
    assert cap["economic"] > des["economic"]


def test_seed_36_countries_ideologies_no_overlap(db):
    seeded = bc.seed_bots(db, rng=random.Random(11))
    assert len(seeded) == 36 == bc.DEFAULT_COUNT
    bots = bc.list_bots(db)
    assert len(bots) == 36
    assert all(b["ideology"] in bc.BOT_IDEOLOGIES for b in bots)
    assert len({b["ideology"] for b in bots}) >= 5
    claimed = [p for b in bots for p in b["owned_territories"]]
    assert len(claimed) == len(set(claimed))
    assert len(claimed) < 292  # starter land remains
    lines = bc.bots_display_lines(bots)
    assert any("🏛️" in line for line in lines)


def test_live_bot_ideology_backfilled_on_tick(db, fake_client):
    fake_client.seed("civilizations", "bot_old", {
        "name": "Kingdom of Bohemia", "is_bot": True,
        "bot_tier": "medium", "ideology": None,
        "owned_territories": ["Czechia"],
        "resources": {"gold": 1000, "food": 500},
        "population": {"citizens": 500, "happiness": 75},
        "military": {"soldiers": 100, "tech_level": 2},
        "territory": {"land_size": 1000},
        "identity_version": bc.IDENTITY_VERSION,
        "flag_version": bc.FLAG_VERSION, "balance_version": 2})
    bc.tick(db, rng=random.Random(3), force=True)
    bot = next(b for b in bc.list_bots(db)
               if b["name"] == "Kingdom of Bohemia")
    assert bot["ideology"] in bc.BOT_IDEOLOGIES




def _bot_civ(uid, name, ideology, provinces=("Italy",)):
    return {"user_id": uid, "name": name, "is_bot": True,
            "bot_tier": "medium", "ideology": ideology,
            "owned_territories": list(provinces),
            "resources": {"gold": 5000},
            "military": {"soldiers": 500, "tech_level": 2},
            "population": {"citizens": 1000, "happiness": 75}}


def test_bot_alliances_form_and_join_ideology_aligned(db):
    from bot import pacts
    civs = [_bot_civ(f"bot_{i}", f"Nation {i}", "democracy",
                     (f"P{i}",)) for i in range(8)]
    civs += [_bot_civ(f"bot_c{i}", f"Commune {i}", "communism",
                      (f"C{i}",)) for i in range(4)]
    for civ in civs:
        db.client.collection("civilizations").document(
            civ["user_id"]).set(
                {k: v for k, v in civ.items() if k != "user_id"})
    events = []
    total = 0
    for i in range(10):
        total += pacts.bot_alliance_pass(
            db, civs, existing=pacts.all_pacts(db), events=events,
            rng=random.Random(100 + i))
    all_pacts = pacts.all_pacts(db)
    members = [m for p in all_pacts for m in p["members"]]
    assert total >= 3
    assert len(members) >= 6  # most bots allied within 10 ticks
    # Ideology alignment: no pact mixes democracy + communism.
    by_id = {c["user_id"]: c for c in civs}
    for pact in all_pacts:
        ideologies = {by_id[m]["ideology"] for m in pact["members"]}
        assert len(ideologies) == 1, pact


def test_bot_alliance_war_declares_and_cooldown(db):
    from bot import pacts
    civs = [
        _bot_civ("bot_a", "Alpha", "fascism", ("Italy", "Spain")),
        _bot_civ("bot_b", "Beta", "fascism", ("France",)),
        _bot_civ("bot_c", "Gamma", "democracy", ("Greece",)),
        _bot_civ("bot_d", "Delta", "democracy", ("Cyprus",)),
        {"user_id": "12345", "name": "Humanland",
         "ideology": "democracy", "owned_territories": ["Malta"],
         "resources": {"gold": 1000},
         "military": {"soldiers": 100, "tech_level": 1}},
    ]
    for civ in civs:
        db.client.collection("civilizations").document(
            civ["user_id"]).set(
                {k: v for k, v in civ.items() if k != "user_id"})
    pacts_list = [
        {"id": "111", "name": "Iron Pact", "leader_id": "bot_a",
         "members": ["bot_a", "bot_b"], "ideology": "fascism"},
        {"id": "222", "name": "Free Nations Pact",
         "leader_id": "bot_c",
         "members": ["bot_c", "bot_d", "12345"],
         "ideology": "democracy"},
    ]
    for pact in pacts_list:
        db.client.collection("pacts").document(pact["id"]).set(
            {k: v for k, v in pact.items() if k != "id"})
    events = []
    declared = 0
    for i in range(30):
        declared += pacts.bot_alliance_war_pass(
            db, civs, existing=pacts.all_pacts(db), events=events,
            rng=random.Random(200 + i))
        if declared:
            break
    assert declared == 1
    assert any("WAR NEEDS YOU" in e for e in events)
    assert any("<@12345>" in e for e in events)  # human called
    wars = [d.to_dict() for d in
            db.client.collection("alliance_wars").stream()]
    assert wars and wars[0]["status"] == "ongoing"
    # Cooldown: immediate re-roll cannot declare again.
    again = sum(pacts.bot_alliance_war_pass(
        db, civs, existing=pacts.all_pacts(db), events=[],
        rng=random.Random(300 + i)) for i in range(10))
    assert again == 0


def test_alliance_war_tuning_constants():
    from bot import ai_agents, pacts
    assert ai_agents.WAR_COOLDOWN_HOURS == 6  # was 24
    assert pacts.BOT_ALLIANCE_WAR_COOLDOWN_H == 12
    assert pacts.BOT_ALLIANCE_JOIN_CHANCE >= 0.3
    # Suicidal guard still holds in agent gate.
    gate = ai_agents.evaluate_alliance_war_gate(
        attacker_power=100, defender_power=1000,
        persona="diplomatic", justification_state="ready")
    assert not gate["ok"]


def test_bots_embeds_respect_discord_limits_at_cap():
    # Regression: 36 bots + ideologies overflowed the 4096-char
    # embed description and Discord rejected .bots outright.
    from bot.commands.bots import build_bots_embeds
    for count in (36, bc.MAX_BOT_COUNT):
        bots = [{
            "name": (f"Kingdom of Very Long Named Bohemia "
                     f"Reborn {i:02d}")[:64],
            "bot_tier": ("easy", "medium", "hard")[i % 3],
            "ideology": "authoritarianism",
            "owned_territories": ["Cyprus"] * 12,
            "military": {"soldiers": 123456, "tech_level": 5},
            "resources": {"gold": 1234567},
        } for i in range(count)]
        lines = bc.bots_display_lines(
            bots, player_soldiers=500, my_land=["Cyprus"])
        assert len("\n".join(lines)) > 4096  # old single embed died
        embeds = build_bots_embeds(lines)
        assert 1 < len(embeds) <= 10
        for embed in embeds:
            assert len(embed.title) <= 256
            assert len(embed.description) <= 4096
            assert len(embed.fields) <= 25
            footer = embed.footer.text or ""
            assert len(footer) <= 2048
            total = (len(embed.title) + len(embed.description)
                     + len(footer)
                     + sum(len(f.name) + len(f.value)
                           for f in embed.fields))
            assert total <= 6000
        # No bot dropped in the split.
        joined = "\n".join(e.description for e in embeds)
        for bot in bots:
            assert bot["name"] in joined
