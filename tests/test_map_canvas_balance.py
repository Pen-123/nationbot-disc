"""Canvas interactive map + empire-spread balance (2026-12-27).

Aahil's live screenshot: SVG map shattered into shards, labels
were giant black bars. Rebuilt on canvas with real simplified
geometry, plain halo labels, one clipped flag per landmass,
bitmap-transform gestures. Soviet/British size balanced by
diminishing income/recruit/cap/expansion + overextension.
"""
import re

import pytest

from bot import battle_tactics as bt
from bot import bot_countries as bc
from bot import war_preview


# ---------------------------------------------------------- geometry
def test_dashboard_geometry_real_polygons_not_shards():
    from web.dashboard import _map_countries, _MAP_W, _MAP_H
    assert (_MAP_W, _MAP_H) == (1600, 1032)
    countries = _map_countries()
    assert len(countries) == 296  # region merge
    total_points = 0
    for country in countries:
        for path in country["paths"]:
            # delta-encoded tenths: "M x,y l dx dy ... Z"
            assert path.startswith("M") and path.endswith("Z")
            total_points += path.count(" ") + 1
    # Douglas-Peucker only: far below the raw 54k points, far
    # above the old decimation that shattered small provinces.
    assert 10_000 < total_points < 40_000
    veneto = next(c for c in countries
                  if c["name"].startswith("Veneto"))
    points = sum(p.count(" ") + 1 for p in veneto["paths"])
    assert points >= 8  # small province keeps its shape


def test_map_template_canvas_no_svg_patterns_or_textpath():
    html = open("web/templates/map.html").read()
    assert '<canvas id="world-map"' in html
    assert "textPath" not in html          # black-bar labels gone
    assert "<pattern" not in html          # no per-province SVG
    assert "ctx.clip(cl.path)" in html     # one flag per landmass
    assert "drawBitmap" in html            # GPU gesture transform
    assert "markerClusters" in html        # small-nation dots
    assert "computeWarFront" in html       # wars panel theatre
    assert "fitNation" in html             # click-to-zoom nation
    assert "Math.max(24" in html           # deep max zoom ~66x
    assert 'id="zoom-reset"' in html


# ---------------------------------------------------------- wars payload
@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager

    def seed(uid, name, territories):
        fake_client.seed("civilizations", str(uid), {
            "name": name, "ideology": "democracy",
            "resources": {"gold": 5000},
            "population": {"citizens": 1000, "happiness": 80},
            "military": {"soldiers": 100},
            "owned_territories": list(territories), "union": None})
        for province in territories:
            fake_client.seed("territories", province,
                             {"owner_id": str(uid)})

    seed(111, "Testland", ("France",))
    seed(222, "Otherland", ("Spain",))
    fake_client.seed("wars", "w1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "battles_log": []})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._STATS_CACHE.update(value=None, ts=0.0)
    yield dashboard, dashboard.app.test_client()


def test_ownership_payload_includes_wars(dash):
    _, client = dash
    payload = client.get("/api/ownership").get_json()
    assert len(payload["wars"]) == 1
    war = payload["wars"][0]
    assert war["name"]  # named war for the wars panel
    side_ids = [set(s["owner_ids"]) for s in war["sides"]]
    assert {"111"} in side_ids and {"222"} in side_ids
    html = client.get("/map").get_data(as_text=True)
    assert 'id="wars"' in html


# ---------------------------------------------------------- balance
def test_empire_spread_diminishing():
    # Puppets: Soviet direct = Russia core only (8), republics are
    # puppets; British direct 29 (Canada/India/UAE/Oman puppets).
    # Scaling flattened past 15 regions (synthetic sizes below).
    assert len(bc.historic_provinces("Soviet Union")) == 8
    assert len(bc.historic_provinces("British Empire")) == 29
    assert bc.effective_provinces(4) == 4
    assert bc.effective_provinces(15) == pytest.approx(10.6)
    assert bc.effective_provinces(29) == pytest.approx(14.1)
    assert bc.effective_provinces(41) == pytest.approx(17.1)
    # Army cap +90/region to 15, then +25 (buffed 2026-12-31).
    assert bc.army_cap(5000, 29) == 6700
    assert bc.army_cap(5000, 41) == 7000
    assert bc.army_cap(5000, 10) == 5900
    assert bc.recruit_factor(29) == pytest.approx(0.72, abs=0.01)
    assert bc.recruit_factor(10) == 1.0
    assert bc.expand_factor(29) == pytest.approx(0.52, abs=0.01)
    assert bc.expand_factor(41) == pytest.approx(0.37, abs=0.01)
    assert bc.expand_factor(10) == 1.0


def test_overextension_defense_penalty():
    # Soviet direct + republic puppets = old 29-province empire.
    owned = bc.historic_provinces("Soviet Union") + [
        p for n, _t, _e in bc.HISTORIC_PUPPETS["Soviet Union"]
        for p in bc.puppet_provinces(n)]
    capital = bc.capital_for("Soviet Union", owned)
    assert "Moscow" in capital
    sov = {"name": "Soviet Union", "owned_territories": owned,
           "capital_province": capital}
    near = bt.overextension_penalty(sov, capital)
    far = bt.overextension_penalty(sov, "Far East (Russia)")
    assert 0.05 < near < far <= 0.30
    # Small nations: no penalty.
    small = {"name": "Venice",
             "owned_territories": ["Veneto (Italy)"]}
    assert bt.overextension_penalty(small, "Veneto (Italy)") == 0.0
    atk, dfn, lines = bt.battle_modifiers(
        {"name": "X"}, sov, "frontal", "frontal",
        province="Far East (Russia)")
    assert dfn < 0.90  # ~14% overextension at Far East
    assert any("Overextended" in line for line in lines)


def test_capitals_are_historic():
    assert "Southern England" in bc.capital_for(
        "British Empire", bc.historic_provinces("British Empire"))
    assert "Brandenburg" in bc.capital_for(
        "Kingdom of Prussia",
        bc.historic_provinces("Kingdom of Prussia"))


# ---------------------------------------------------------- warpreview
def test_warpreview_theatre_crop_small_and_scattered():
    from bot.map_render import _load_projected, _normalize
    from bot.war_preview import _theatre_bbox, _canvas_size
    countries = dict(_load_projected())

    def entries_for(side_names):
        entries = []
        for side, names in enumerate(side_names):
            for name in names:
                rings = countries.get(_normalize(name)) or \
                    countries.get(name) or []
                if not rings:
                    continue
                biggest = max(rings, key=lambda r: (
                    (max(p[0] for p in r[0]) - min(p[0] for p in r[0]))
                    * (max(p[1] for p in r[0])
                       - min(p[1] for p in r[0]))))
                xs = [p[0] for p in biggest[0]]
                ys = [p[1] for p in biggest[0]]
                entries.append({
                    "name": name, "side": side,
                    "bbox": (min(xs), min(ys), max(xs), max(ys)),
                    "centroid": (sum(xs) / len(xs),
                                 sum(ys) / len(ys))})
        return entries

    # Small war: theatre is the small bbox itself, tight canvas.
    entries = entries_for([
        bc.historic_provinces("Republic of Venice"),
        bc.historic_provinces("Duchy of Savoy")])
    theatre = _theatre_bbox(entries, set(), set())
    assert theatre[2] - theatre[0] < 200  # not whole-Europe wide
    width, height = _canvas_size(theatre[2] - theatre[0],
                                 theatre[3] - theatre[1])
    assert 560 <= width <= 720 and 640 <= height <= 810

    # Scattered empire: British vs Nejd crops Arabia, not Canada.
    entries = entries_for([
        bc.historic_provinces("British Empire"),
        bc.historic_provinces("Emirate of Nejd")])
    theatre = _theatre_bbox(entries, set(), set())
    assert theatre[2] - theatre[0] <= 340
    assert theatre[3] - theatre[1] <= 300
    # Arabia in frame, Canada (x < 450) and Australia out.
    assert theatre[0] > 700


def test_map_template_landmass_labels_not_bbox_clusters():
    html = open("web/templates/map.html").read()
    # True landmass grouping (polygon proximity union-find), not
    # bbox-overlap merging that spanned Ottoman Libya->Turkey.
    assert "gapT = 10" in html
    assert "cl.bbox.x0 - gap" not in html
    # Label centreline verified against a raster mask of the
    # landmass before it can draw.
    assert "insideAt" in html and "getImageData" in html
    assert "largest landmass first" in html
