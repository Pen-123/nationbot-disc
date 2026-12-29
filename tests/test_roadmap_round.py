"""Roadmap round: map timelapse snapshots/GIF, capital buildings,
living-world events."""
import random
from datetime import datetime, timedelta, timezone
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from bot import capital_buildings as cb
from bot import living_world as lw
from bot import timelapse as tl

T0 = datetime(2026, 12, 29, 10, 0, tzinfo=timezone.utc)


def seed_civ(fake_client, uid, name="France Empire", provinces=("France",),
             resources=None, happiness=50, **extra):
    civ = {"name": name, "owned_territories": list(provinces),
           "capital_province": provinces[0] if provinces else None,
           "map_color": "#3366cc",
           "resources": resources or {"gold": 5000, "food": 5000,
                                      "wood": 5000, "stone": 5000},
           "population": {"happiness": happiness}}
    civ.update(extra)
    fake_client.seed("civilizations", uid, civ)
    return civ


# ------------------------------------------------------------ timelapse
def test_snapshot_stores_compact_owners_and_meta(db, fake_client):
    seed_civ(fake_client, "1", provinces=("France", "Belgium"))
    seed_civ(fake_client, "2", name="Iberia", provinces=("Spain",))
    fake_client.seed("territories", "France", {"owner_id": "1"})
    fake_client.seed("territories", "Belgium", {"owner_id": "1"})
    fake_client.seed("territories", "Spain", {"owner_id": "2"})
    snap = tl.snapshot(db, now=T0)
    assert snap["owners"] == {"France": "1", "Belgium": "1",
                              "Spain": "2"}
    assert snap["civs"]["1"]["name"] == "France Empire"
    assert snap["civs"]["1"]["color"] == "#3366cc"
    stored = tl.list_snapshots(db)
    assert len(stored) == 1 and stored[0]["epoch"] == int(T0.timestamp())


def test_snapshot_falls_back_to_owned_territories(db, fake_client):
    seed_civ(fake_client, "1", provinces=("France",))
    snap = tl.snapshot(db, now=T0)
    assert snap["owners"] == {"France": "1"}


def test_snapshot_prunes_to_cap(db, fake_client):
    for i in range(65):
        epoch = int(T0.timestamp()) - (65 - i) * 3600
        fake_client.seed(tl.COLLECTION, f"{epoch:010d}",
                         {"ts": T0.isoformat(), "epoch": epoch,
                          "owners": {"France": "1"}, "civs": {}})
    tl.snapshot(db, now=T0)
    stored = tl.list_snapshots(db)
    assert len(stored) == tl.MAX_SNAPSHOTS == 60
    assert stored[-1]["epoch"] == int(T0.timestamp())  # newest kept


def test_take_snapshot_if_due_hourly(db, fake_client):
    seed_civ(fake_client, "1")
    assert tl.take_snapshot_if_due(db, now=T0) is not None
    assert tl.take_snapshot_if_due(
        db, now=T0 + timedelta(minutes=30)) is None
    assert tl.take_snapshot_if_due(
        db, now=T0 + timedelta(minutes=61)) is not None
    assert len(tl.list_snapshots(db)) == 2


def _synthetic_snaps():
    meta = {"1": {"name": "France Empire", "color": "#3366cc",
                  "capital": "France"},
            "2": {"name": "Iberia", "color": "#cc3333",
                  "capital": "Spain"}}
    frames = [
        {"France": "1", "Spain": "2"},
        {"France": "1", "Belgium": "1", "Spain": "2", "Portugal": "2"},
        {"France": "1", "Belgium": "1", "Germany": "1",
         "Spain": "1", "Portugal": "2", "Italy": "2"},
    ]
    return [{"ts": (T0 + timedelta(hours=i)).isoformat(),
             "epoch": int((T0 + timedelta(hours=i)).timestamp()),
             "owners": owners, "civs": meta}
            for i, owners in enumerate(frames)]


def test_timelapse_gif_frames_no_black_bookends(db):
    gif = tl.render_timelapse(db, snapshots=_synthetic_snaps())
    image = Image.open(BytesIO(gif))
    assert image.format == "GIF"
    assert image.n_frames == 3
    durations = []
    for i in range(image.n_frames):
        image.seek(i)
        frame = image.convert("RGB")
        pixels = list(frame.resize((48, 30)).getdata())
        mean = sum(sum(p) for p in pixels) / (len(pixels) * 3)
        assert mean > 30, f"frame {i} looks black (mean {mean})"
        durations.append(image.info.get("duration"))
    assert durations[0] == durations[-1] == tl.HOLD_MS
    assert durations[1] == tl.FRAME_MS


def test_timelapse_seeds_when_no_history(db, fake_client):
    seed_civ(fake_client, "1", provinces=("France",))
    snaps, seeded = tl.ensure_snapshots(db, now=T0)
    assert seeded and len(snaps) == 1
    gif = tl.render_timelapse(db, snapshots=snaps)
    assert Image.open(BytesIO(gif)).n_frames == 2  # held frame


def test_frame_selection_caps_and_keeps_ends():
    snaps = [{"epoch": i} for i in range(100)]
    chosen = tl._select_frames(snaps, frames=24)
    assert len(chosen) <= 24
    assert chosen[0]["epoch"] == 0 and chosen[-1]["epoch"] == 99


# ------------------------------------------------------------- buildings
def test_build_levels_and_deducts(db, fake_client):
    seed_civ(fake_client, "1")
    result = cb.build(db, "1", "walls")
    assert result["status"] == "ok" and result["level"] == 1
    civ = db.get_civilization("1")
    assert civ["capital_buildings"] == {"walls": 1}
    assert civ["resources"]["gold"] == 4000
    assert civ["resources"]["stone"] == 3800
    result = cb.build(db, "1", "wall")  # fuzzy id
    assert result["status"] == "ok" and result["level"] == 2


def test_build_insufficient_unknown_max(db, fake_client):
    seed_civ(fake_client, "1",
             resources={"gold": 10, "stone": 0, "wood": 0})
    result = cb.build(db, "1", "treasury")
    assert result["status"] == "error"
    assert result["reason"] == "insufficient"
    assert result["missing"]["gold"] == 1490
    assert db.get_civilization("1")["resources"]["gold"] == 10
    assert cb.build(db, "1", "death_star")["reason"] == "unknown"
    seed_civ(fake_client, "2", capital_buildings={"mint": 3})
    assert cb.build(db, "2", "mint")["reason"] == "max_level"
    assert cb.build(db, "ghost", "mint")["reason"] == "no_civilization"


def test_building_effect_helpers_pure():
    civ = {"capital_buildings": {"treasury": 2, "granary": 3,
                                 "barracks": 1, "walls": 3,
                                 "market_hall": 2, "observatory": 1,
                                 "mint": 2, "junk": 9}}
    assert cb.income_multiplier(civ) == 1.08
    assert cb.inflation_decay_multiplier(civ) == 1.5
    assert cb.food_multiplier(civ) == 1.18
    assert abs(cb.recruit_cost_multiplier(civ) - 0.94) < 1e-9
    assert abs(cb.capital_defence_multiplier(civ) - 1.36) < 1e-9
    assert cb.capital_defense_multiplier(civ) == \
        cb.capital_defence_multiplier(civ)
    assert abs(cb.exchange_spread_multiplier(civ) - 0.85 ** 2) < 1e-9
    assert cb.spy_multiplier(civ) == 1.08
    assert abs(cb.print_gold_inflation_multiplier(civ)
               - 0.85 ** 2) < 1e-9
    assert cb.effects(None)["income"] == 1.0
    assert cb.building_multiplier(civ, "nope") == 1.0
    assert cb.level_of({"capital_buildings": {"walls": 99}},
                       "walls") == 3  # clamped


def test_building_list_lines_show_shortfall():
    civ = {"resources": {"gold": 0, "stone": 0, "wood": 0},
           "capital_buildings": {"walls": 3}}
    lines = cb.list_lines(civ)
    assert len(lines) == len(cb.BUILDINGS) == 7
    assert any("MAX" in line for line in lines)
    assert any("short" in line for line in lines)
    assert cb.status_lines({}) == []


# ----------------------------------------------------------- living world
def test_world_event_applies_and_queues_shock(db, fake_client):
    seed_civ(fake_client, "1", provinces=("France", "Belgium"))
    seed_civ(fake_client, "2", name="Lowlands",
             provinces=("Netherlands",))
    result = lw.maybe_world_event(db, rng=random.Random(7),
                                  now=T0, force=True)
    assert result is not None
    assert result["region"] == "Western Europe"
    assert set(result["affected"]) == {"France Empire", "Lowlands"}
    assert result["announcement"]
    # No economy_state doc yet -> shock queued in world_events.
    assert result["shock_queued_in"] == "world_events/state"
    shocks = lw.pending_shocks(db)
    assert len(shocks) == 1
    assert shocks[0]["resource"] in ("food", "stone", "gold")
    assert lw.recent_events(db)[0]["id"] == result["id"]


def test_world_event_shock_goes_to_economy_doc_if_present(
        db, fake_client):
    seed_civ(fake_client, "1", provinces=("France",))
    fake_client.seed("economy_state", "commodity_market",
                     {"prices": {"food": 10}, "pending_shocks": []})
    result = lw.maybe_world_event(db, rng=random.Random(3),
                                  now=T0, force=True)
    assert result["shock_queued_in"] == "economy_state/commodity_market"
    doc = fake_client.data["economy_state"]["commodity_market"]
    assert len(doc["pending_shocks"]) == 1
    assert doc["prices"] == {"food": 10}  # untouched


def test_world_event_bounded_frequency(db, fake_client):
    seed_civ(fake_client, "1", provinces=("France",))
    assert lw.maybe_world_event(db, rng=random.Random(1), now=T0,
                                force=True) is not None
    # Inside the 6h gap: never fires, even at chance=1.
    assert lw.maybe_world_event(
        db, rng=random.Random(1), now=T0 + timedelta(hours=1),
        chance=1.0) is None
    # Chance roll can also veto after the gap.
    assert lw.maybe_world_event(
        db, rng=random.Random(1), now=T0 + timedelta(hours=7),
        chance=0.0) is None
    assert len(lw.recent_events(db, limit=10)) == 1


def test_world_event_empty_world_and_clamps(db, fake_client):
    assert lw.maybe_world_event(db, rng=random.Random(1), now=T0,
                                force=True) is None
    civ = {"resources": {"food": 10}, "population": {"happiness": 3},
           "capital_buildings": {"granary": 3}}
    updates, deltas = lw._apply_to_civ(civ, lw.BY_ID["plague"])
    assert updates["resources"]["food"] >= 0
    assert updates["population"]["happiness"] == 0  # clamped
    # Granary softens the food loss vs no granary.
    bare = {"resources": {"food": 10000},
            "population": {"happiness": 50}}
    stocked = dict(bare, capital_buildings={"granary": 3})
    _, bare_deltas = lw._apply_to_civ(bare, lw.BY_ID["drought"])
    _, stocked_deltas = lw._apply_to_civ(stocked, lw.BY_ID["drought"])
    assert stocked_deltas["food"] > bare_deltas["food"]


# ------------------------------------------------------------------ cog
def test_cog_commands_registered(db):
    from bot.commands.roadmap_round import RoadmapRoundCog
    cog = RoadmapRoundCog(SimpleNamespace(db=db))
    names = {c.name for c in cog.get_commands()}
    assert names == {"timelapse", "buildings", "worldevents"}
    msg = RoadmapRoundCog._build_message(
        {"status": "error", "reason": "insufficient",
         "building": cb.BY_ID["walls"], "cost": {"gold": 1000},
         "missing": {"gold": 5}})
    assert "short" in msg
