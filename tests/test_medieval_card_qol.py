"""Round 1 (2026-12-28): medieval era + profile cards + QoL
(nation/province slash autocomplete, exact-next-command errors).
"""
import asyncio
import io
import random
from datetime import timedelta

from PIL import Image

from bot import bot_countries as bc
from bot.autocomplete import nation_choices, province_choices
from bot.customize import color_distance
from bot.profile_card import card_stats, render_card
from bot.regions import ALL_PROVINCES
from bot.utils import iso_utc, utcnow
from tests.test_integration_local import (
    FakeBot, FakeCtx, FakeUser, make_civ)


# ---------------------------------------------------------- medieval era
def test_medieval_roster_data_valid():
    roster = bc.MEDIEVAL_ROSTER
    assert len(roster) == 20
    tiers = [tier for _n, tier, _h, _c in roster]
    assert tiers.count("easy") == 8
    assert tiers.count("medium") == 7
    assert tiers.count("hard") == 5
    names = [name for name, _t, _h, _c in roster]
    assert len(set(names)) == 20
    other_names = {name for era in ("modern", "ancient")
                   for name, _t, _h, _c in bc.ERAS[era]["roster"]}
    assert not (set(names) & other_names)  # unique across eras
    colors = [color for _n, _t, _h, color in roster]
    assert len(set(colors)) == 20
    # Map colours pairwise distinguishable (same bar as modern).
    for i, a in enumerate(colors):
        for b in colors[i + 1:]:
            assert color_distance(a, b) >= 20, (a, b)
    for name, _tier, home, _color in roster:
        assert home in ALL_PROVINCES, (name, home)
        core = bc.core_provinces(name)
        historic = bc.historic_provinces(name)
        assert core, name
        assert set(core) <= set(ALL_PROVINCES), name
        assert set(historic) <= set(ALL_PROVINCES), name
        assert set(core) <= set(historic), name
        assert name in bc.FLAG_DESIGNS, name
        assert bc.make_flag_b64("#123456", _tier, name)
        assert bc.capital_for(name, core) in core, name
    seen = {}
    for name in names:  # cores pairwise disjoint
        for province in bc.core_provinces(name):
            assert province not in seen, (province, name)
            seen[province] = name
    assert set(bc.MEDIEVAL_RESPAWN_HOMES) == \
        set(bc.MEDIEVAL_RESPAWN_NAMES)
    for name, home in bc.MEDIEVAL_RESPAWN_HOMES.items():
        assert home in ALL_PROVINCES, (name, home)
        assert bc._home_province(name) == home
    # No invented medieval puppets/pacts.
    assert not (set(names) & set(bc.HISTORIC_PUPPETS))


def test_medieval_fresh_seed_and_respawn(db):
    bc.set_config(db, era="medieval")
    assert bc.get_config(db)["era"] == "medieval"
    seeded = bc.seed_bots(db, rng=random.Random(1))
    assert len(seeded) == 36
    bots = bc.list_bots(db)
    assert {name for name, _t, _h, _c in bc.MEDIEVAL_ROSTER} <= \
        {b["name"] for b in bots}  # roster + extra countries
    assert len(bots) == 36
    assert all(b.get("bot_era") == "medieval" for b in bots)
    claimed = [p for b in bots for p in b["owned_territories"]]
    assert len(claimed) == len(set(claimed))
    for bot in bots:  # whole core held on an empty map
        assert set(bc.core_provinces(bot["name"])) <= \
            set(bot["owned_territories"]), bot["name"]
        assert bot["capital_province"] in bot["owned_territories"]
    assert bc.seed_bots(db, rng=random.Random(2)) == []
    seeded = bc.seed_bots(db, rng=random.Random(3), force_count=41)
    assert len(seeded) == 5
    assert seeded  # extra countries beyond roster
    # Wiped medieval bot respawns as a medieval name.
    bot = bc.list_bots(db)[0]
    db.update_civilization(bot["user_id"], {
        "owned_territories": [],
        "bot_wiped_at": iso_utc(utcnow() - timedelta(hours=7))})
    for province in bot["owned_territories"]:
        db.client.collection("territories").document(
            province).delete()
    db.invalidate_bulk_cache()
    bc.tick(db, rng=random.Random(9), force=True)
    revived = db.get_civilization(bot["user_id"])
    assert revived["owned_territories"]
    assert revived["name"] in bc.MEDIEVAL_RESPAWN_NAMES or revived["name"].startswith("Republic of ") or revived["name"].endswith(" Reborn")
    assert revived.get("bot_era") == "medieval"


def test_medieval_seed_never_steals_player_land(db, fake_client):
    make_civ(fake_client, 111, "Testland",
             territories=("Mongolia", "Paris (France)"))
    bc.set_config(db, era="medieval")
    bc.seed_bots(db, rng=random.Random(1))
    player = db.get_civilization("111")
    assert set(player["owned_territories"]) == \
        {"Mongolia", "Paris (France)"}
    for bot in bc.list_bots(db):
        assert "Mongolia" not in bot["owned_territories"]
        assert "Paris (France)" not in bot["owned_territories"]


# ---------------------------------------------------------- profile card
def _card_civ(**extra):
    civ = {"name": "Testlandia", "map_color": "#27436E",
           "resources": {"gold": 12345},
           "population": {"citizens": 999, "happiness": 80},
           "military": {"soldiers": 321, "spies": 7,
                        "tech_level": 3},
           "territory": {"land_size": 654321},
           "owned_territories": ["Greece", "Albania"],
           "capital_province": "Greece",
           "wonders": ["great_pyramid", "bogus_id"]}
    civ.update(extra)
    return civ


def test_profile_card_renders_and_stats():
    stats = card_stats(_card_civ(), achievements=4,
                       title="Warlord", rank=2, power=1000)
    assert stats["wonders"] == ["Great Pyramid"]  # bogus dropped
    assert stats["provinces"] == 2 and stats["rank"] == 2
    png = render_card(_card_civ(), 4, "⚔️ Warlord", 2, 1000)
    img = Image.open(io.BytesIO(png))
    assert img.size == (1200, 630) and img.format == "PNG"
    # Bot + empty/partial civs never crash the renderer.
    bot_png = render_card(
        _card_civ(name="Mongol Empire", is_bot=True,
                  bot_tier="hard", bot_era="medieval"),
        0, None, 1, 5000)
    assert Image.open(io.BytesIO(bot_png)).size == (1200, 630)
    assert render_card({}, 0, None, None, None)
    assert render_card(None, 0, None, None, None)


def test_card_command_defaults_and_errors(db, fake_client):
    from bot.commands.unions import UnionCommands
    make_civ(fake_client, 111, "Testland",
             territories=("Greece", "Albania"))
    bot = FakeBot(db)
    cog = UnionCommands(bot)

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.card.callback(cog, ctx)  # default: own nation
        assert ctx.sent[-1].get("file") is not None
        assert "Testland" in ctx.sent[-1]["content"]
        # By nation name (player) and unknown name error.
        ctx = FakeCtx(FakeUser(222))
        await cog.card.callback(cog, ctx, target="Testland")
        assert ctx.sent[-1].get("file") is not None
        ctx = FakeCtx(FakeUser(222))
        await cog.card.callback(cog, ctx, target="Nopeistan")
        assert ".card" in ctx.sent[-1]["content"]
        assert ".bots" in ctx.sent[-1]["content"]
        # No civ + no target: exact next command.
        ctx = FakeCtx(FakeUser(333))
        await cog.card.callback(cog, ctx)
        assert ".start <name>" in ctx.sent[-1]["content"]

    asyncio.run(scenario())


# ---------------------------------------------------------- QoL
def test_nation_autocomplete_ranking_and_caps():
    civs = [
        {"user_id": "1", "name": "Kingdom of France",
         "owned_territories": ["Paris (France)"]},
        {"user_id": "2", "name": "France Minor",
         "owned_territories": []},
        {"user_id": "bot:x", "name": "Mongol Empire",
         "is_bot": True, "bot_tier": "hard",
         "owned_territories": ["Mongolia"] * 42},
        {"user_id": "3", "name": "Kingdom of France",
         "owned_territories": []},  # union duplicate name
        {"user_id": "4", "name": None},
        "garbage",
    ]
    choices = nation_choices(civs, "france")
    values = [c.value for c in choices]
    assert values[0] == "France Minor"  # prefix beats word-prefix
    assert values.count("Kingdom of France") == 1
    choices = nation_choices(civs, "mongol", exclude_id="1")
    assert choices[0].value == "Mongol Empire"
    assert "HARD" in choices[0].name
    assert "42 provinces" in choices[0].name
    # Self excluded, cap 25, lengths legal.
    many = [{"user_id": str(i), "name": f"Nation {i:03d}",
             "owned_territories": []} for i in range(60)]
    choices = nation_choices(many, "nation", exclude_id="0")
    assert len(choices) == 25
    assert all(len(c.name) <= 100 and len(c.value) <= 100
               for c in choices)
    assert nation_choices([], "x") == []
    assert nation_choices(None, "") == []


def test_province_autocomplete():
    choices = province_choices("greece")
    assert choices and choices[0].value == "Greece"
    assert len(province_choices("")) == 25
    assert province_choices("zzzznope") == []


def test_justify_unknown_nation_gives_next_command(db, fake_client):
    from bot.commands.war_goals import WarGoalsCog
    make_civ(fake_client, 111, "Testland", territories=("Greece",))
    make_civ(fake_client, 222, "Otherland", territories=("Serbia",))
    cog = WarGoalsCog(FakeBot(db))

    async def scenario():
        ctx = FakeCtx(FakeUser(111))
        await cog.justify.callback(cog, ctx, target="Otherlnd")
        text = ctx.sent[-1]["content"]
        assert "Otherland" in text  # did-you-mean
        assert ".justify <nation>" in text  # exact next command
        ctx = FakeCtx(FakeUser(111))
        await cog.puppet.callback(cog, ctx, target="Nopeistan")
        assert ".puppet <nation>" in ctx.sent[-1]["content"]

    asyncio.run(scenario())
