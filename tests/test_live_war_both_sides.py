"""Live war: same video / predetermined winner regression tests.

An ongoing war must not animate a projected winner sweeping to a
'WINS?' card. The front/momentum and both win chances follow the
real battles_log/score/forces/provinces, preview_version moves
when any of that state moves (so the page swaps the video), and
finished wars keep their victory/peace ending.
"""
import copy
import hashlib
import io
import re
import shutil
import subprocess

import pytest
from PIL import Image

from bot import war_preview


def _data(result="ongoing", points=(30, 20), log=None,
          soldiers=(5000, 4500)):
    return {
        "war_id": "live1", "result": result,
        "war_name": "The Live Test War",
        "declared_at": "2026-12-28T10:00:00+00:00",
        "ended_at": "2026-12-30T10:00:00+00:00"
        if result != "ongoing" else None,
        "battles": len(log or []),
        "battles_log": log or [],
        "sides": [
            {"points": points[0], "losses_inflicted": 90,
             "principal": {"id": "111", "name": "Testland",
                           "color": "#c0392b",
                           "soldiers": soldiers[0],
                           "provinces": ["Germany", "Belgium"]},
             "members": []},
            {"points": points[1], "losses_inflicted": 40,
             "principal": {"id": "222", "name": "Foeheim",
                           "color": "#2471a3",
                           "soldiers": soldiers[1],
                           "provinces": ["France", "Spain"]},
             "members": []}],
    }


def _parts(data):
    return [[s["principal"]] + s["members"] for s in data["sides"]]


def _battle(atk, dfn, outcome="attacker", **kw):
    return {"attacker_id": atk, "defender_id": dfn,
            "outcome": outcome, **kw}


# ---------------------------------------------------------- momentum

def test_momentum_swings_both_ways():
    # Side 0 wins twice, then side 1 wins three: front must push
    # positive, then come back negative (comeback), not saturate.
    log = [_battle("111", "222"), _battle("111", "222"),
           _battle("222", "111"), _battle("222", "111"),
           _battle("222", "111")]
    data = _data(points=(20, 30), log=log)
    values = war_preview._momentum_series(data, data["sides"])
    assert values[1] > 0 and values[2] > values[1]
    assert values[-1] < 0
    assert max(values) > 0.4 and min(values) < -0.2
    # Reverse fixture mirrors.
    log2 = [_battle("222", "111"), _battle("222", "111"),
            _battle("111", "222"), _battle("111", "222"),
            _battle("111", "222")]
    data2 = _data(points=(30, 20), log=log2)
    values2 = war_preview._momentum_series(data2, data2["sides"])
    assert values2[2] < 0 and values2[-1] > 0


def test_momentum_unknown_attacker_not_defaulted_to_side1():
    log = [_battle("999", "888")]
    data = _data(points=(0, 0), log=log)
    values = war_preview._momentum_series(data, data["sides"])
    assert values == [0.0, 0.0]


# -------------------------------------------------------- win chances

def test_win_chances_sum_both_live_and_flip_with_score():
    ahead = war_preview.win_chances_from([60, 10], [5000, 5000],
                                         [3, 3])
    behind = war_preview.win_chances_from([10, 60], [5000, 5000],
                                          [3, 3])
    for chances in (ahead, behind):
        assert abs(sum(chances) - 100) < 0.11
        assert all(0 < c < 100 for c in chances)
    assert ahead[0] > 50 > behind[0]
    assert ahead == [behind[1], behind[0]]


def test_win_chances_use_forces_and_provinces():
    base = war_preview.win_chances_from([20, 20], [5000, 5000],
                                        [3, 3])
    assert base == [50.0, 50.0]
    stronger = war_preview.win_chances_from([20, 20],
                                            [20000, 2000], [3, 3])
    bigger = war_preview.win_chances_from([20, 20], [5000, 5000],
                                          [12, 2])
    assert stronger[0] > base[0]
    assert bigger[0] > base[0]
    # Even a rout is not 0/100 while the war is live.
    rout = war_preview.win_chances_from([500, 0], [50000, 10],
                                        [30, 1])
    assert 0 < rout[1] and rout[0] < 100


def test_win_chance_series_flips_as_battles_land():
    log = [
        _battle("111", "222",
                war_score_delta={"attacker": 30, "defender": 0}),
        _battle("222", "111",
                war_score_delta={"attacker": 45, "defender": 0}),
    ]
    data = _data(points=(30, 45), log=log,
                 soldiers=(5000, 5000))
    series = war_preview._win_chance_series(
        data, data["sides"], _parts(data), [5000, 5000])
    assert series[1] > 50          # side 0 ahead after battle 1
    assert series[-1] < 50         # side 1 ahead after battle 2
    final = war_preview.war_win_chances(
        data, data["sides"], _parts(data), [5000, 5000])
    assert series[-1] == final[0]


# ------------------------------------------------------------ outcome

def test_ongoing_outcome_has_no_winner_and_no_wins_verdict():
    data = _data()
    outcome = war_preview.war_outcome(
        data, data["sides"], _parts(data), [5000, 4500])
    assert outcome["kind"] == "live"
    assert outcome["winner"] is None
    assert outcome["live"] is True
    assert outcome["projected"] is False
    text = war_preview.war_preview_text(
        data, data["sides"], _parts(data), [5000, 4500])
    assert "WINS" not in text["headline"]
    assert "WINS" not in text["footer"]
    assert "ONGOING" in text["headline"]
    assert "%" in text["subline"]
    # Both names + both chances are on the live card/footer.
    for name in ("Testland", "Foeheim"):
        assert name in text["subline"]


def test_finished_wars_keep_victory_and_peace():
    for result, kind, winner, headline in [
            ("attacker", "victory", 0, "Testland WINS"),
            ("defender", "victory", 1, "Foeheim WINS"),
            ("peace", "peace", None, "PEACE")]:
        data = _data(result=result)
        outcome = war_preview.war_outcome(
            data, data["sides"], _parts(data), [5000, 4500])
        assert outcome["kind"] == kind
        assert outcome["winner"] == winner
        assert outcome["live"] is False
        text = war_preview.war_preview_text(
            data, data["sides"], _parts(data), [5000, 4500])
        assert text["headline"] == headline


def test_ongoing_render_frames_differ_and_not_black():
    log = [_battle("111", "222"), _battle("222", "111"),
           _battle("111", "222")]
    gif = war_preview.render_war_preview_gif(
        _data(log=log), frames=24, max_width=320)
    img = Image.open(io.BytesIO(gif))
    assert img.info.get("loop") == 0
    hashes, nonblack = [], []
    for idx in range(img.n_frames):
        img.seek(idx)
        frame = img.convert("RGB")
        px = list(frame.getdata())
        nonblack.append(
            sum(1 for p in px if sum(p) > 60) / len(px))
        hashes.append(hashlib.md5(frame.tobytes()).hexdigest())
    assert len(set(hashes)) >= img.n_frames - 2
    # Map frames are bright; even the live status card must not
    # be the near-black predetermined end card.
    assert min(nonblack) > 0.35
    assert nonblack[0] > 0.8


# --------------------------------------------------------- dashboard

def _seed(fake_client):
    for uid, name, soldiers in ((111, "Testland", 5000),
                                (222, "Foeheim", 4500)):
        fake_client.seed("civilizations", str(uid), {
            "name": name, "ideology": "democracy",
            "region": "Europe", "resources": {"gold": 5000},
            "population": {"citizens": 1000, "happiness": 80},
            "military": {"soldiers": soldiers},
            "map_color": "#c0392b" if uid == 111 else "#2471a3",
            "owned_territories": []})
    for prov, owner in [("Germany", "111"), ("Belgium", "111"),
                        ("France", "222"), ("Spain", "222")]:
        fake_client.seed("territories", prov, {"owner_id": owner})
    fake_client.seed("wars", "war1", {
        "attacker_id": "111", "defender_id": "222",
        "result": "ongoing", "war_name": "Live Test War",
        "declared_at": "2026-12-28T10:00:00+00:00",
        "ended_at": None,
        "war_score": {
            "points": {"111": 30, "222": 20}, "battles": 2,
            "losses_inflicted": {"111": 90, "222": 40},
            "territories_taken": {"111": 1, "222": 0},
            "battles_log": [
                {"at": "2026-12-28T11:00:00+00:00",
                 "attacker_id": "111", "defender_id": "222",
                 "attacker_name": "Testland",
                 "defender_name": "Foeheim",
                 "outcome": "attacker", "attacker_losses": 10,
                 "defender_losses": 30},
                {"at": "2026-12-28T12:00:00+00:00",
                 "attacker_id": "222", "defender_id": "111",
                 "attacker_name": "Foeheim",
                 "defender_name": "Testland",
                 "outcome": "attacker", "attacker_losses": 5,
                 "defender_losses": 25}],
            "last_battle": {
                "at": "2026-12-28T12:00:00+00:00",
                "attacker_id": "222", "defender_id": "111",
                "outcome": "attacker"}}})
    fake_client.seed("province_campaigns", "c1", {
        "attacker_id": "111", "defender_id": "222",
        "province": "France", "progress": 50.0, "wins": 2,
        "losses": 1,
        "history": [{"ts": 1000, "won": True, "before": 0,
                     "after": 50, "story": "push"}]})


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    _seed(fake_client)
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._PREVIEW_CACHE.clear()
    yield dashboard, dashboard.app.test_client(), db, fake_client
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._PREVIEW_CACHE.clear()


def _expire(dashboard, db):
    dashboard._WARS_CACHE.update(ts=0.0)
    db.invalidate_bulk_cache("civilizations", "territories")
    db._bulk_cache.clear()


def test_live_page_and_api_show_both_win_chances(dash, tmp_path):
    _dashboard, client, _db, _fake = dash
    war = client.get("/api/wars/war1").get_json()
    assert war["live"] is True
    chances = war["win_chances"]
    assert abs(chances["attacker"] + chances["defender"]
               - 100) < 0.11
    assert 0 < chances["attacker"] < 100
    assert 0 < chances["defender"] < 100
    assert war["sides"]["attacker"]["win_chance"] == \
        chances["attacker"]
    assert war["sides"]["attacker"]["province_count"] == 2
    assert war["preview_version"].startswith("live2-")

    page = client.get("/wars/war1/live")
    assert page.status_code == 200
    body = page.data.decode()
    assert "Win chance — either side can still win" in body
    assert 'id="chance-atk-bar"' in body
    assert "Testland" in body and "Foeheim" in body
    assert "setInterval(poll, 5000)" in body
    assert "preview.jpg?v=" + war["preview_version"] in body
    # Poll swaps the GIF on version change even while paused,
    # and stale probe loads cannot overwrite a newer video.
    assert "gifToken" in body
    assert "if (playing) loadGif" not in body
    # Inline JS parses.
    if shutil.which("node"):
        scripts = re.findall(r"<script>(.*?)</script>", body,
                             re.S)
        assert scripts
        for i, script in enumerate(scripts):
            js = tmp_path / f"inline{i}.js"
            js.write_text(script)
            proc = subprocess.run(
                ["node", "--check", str(js)],
                capture_output=True)
            assert proc.returncode == 0, proc.stderr.decode()


def test_preview_version_changes_on_battle_and_forces(dash):
    dashboard, client, db, fake = dash
    v1 = client.get("/api/wars/war1").get_json()["preview_version"]

    # Log-only battle: points/battles count unchanged. The old
    # version string did not move here, so the video never swapped.
    war = copy.deepcopy(fake.data["wars"]["war1"])
    war["war_score"]["battles_log"].append({
        "at": "2026-12-28T13:00:00+00:00",
        "attacker_id": "222", "defender_id": "111",
        "outcome": "attacker", "province_captured": "Belgium",
        "attacker_losses": 2, "defender_losses": 40})
    fake.data["wars"]["war1"] = war
    _expire(dashboard, db)
    v2 = client.get("/api/wars/war1").get_json()["preview_version"]
    assert v2 != v1

    # Forces-only change (army grows): version + chances move.
    before = client.get("/api/wars/war1").get_json()
    fake.data["civilizations"]["222"]["military"]["soldiers"] = \
        30000
    _expire(dashboard, db)
    after = client.get("/api/wars/war1").get_json()
    assert after["preview_version"] != v2
    assert after["win_chances"]["defender"] > \
        before["win_chances"]["defender"]
    assert abs(after["win_chances"]["attacker"]
               + after["win_chances"]["defender"] - 100) < 0.11


def test_preview_gif_and_poster_end_to_end(dash):
    _dashboard, client, _db, _fake = dash
    war = client.get("/api/wars/war1").get_json()
    version = war["preview_version"]

    poster = client.get(
        f"/api/wars/war1/preview.jpg?v={version}")
    assert poster.status_code == 200
    assert poster.mimetype == "image/jpeg"
    assert "immutable" in poster.headers["Cache-Control"]
    pimg = Image.open(io.BytesIO(poster.data)).convert("RGB")
    px = list(pimg.getdata())
    assert sum(1 for p in px if sum(p) > 60) / len(px) > 0.8

    gif_resp = client.get(
        f"/api/wars/war1/preview.gif?v={version}")
    assert gif_resp.status_code == 200
    assert gif_resp.mimetype == "image/gif"
    assert "immutable" in gif_resp.headers["Cache-Control"]
    assert gif_resp.headers["X-Preview-Version"].startswith(
        "live2-web60-")
    img = Image.open(io.BytesIO(gif_resp.data))
    assert img.info.get("loop") == 0
    assert img.n_frames >= 55
    hashes, nonblack = [], []
    for idx in (0, img.n_frames // 2, img.n_frames - 1):
        img.seek(idx)
        frame = img.convert("RGB")
        px = list(frame.getdata())
        nonblack.append(
            sum(1 for p in px if sum(p) > 60) / len(px))
        hashes.append(hashlib.md5(frame.tobytes()).hexdigest())
    assert len(set(hashes)) == 3          # frames actually move
    assert min(nonblack) > 0.35           # no black end card
    assert nonblack[0] > 0.8

    # Cached: identical bytes on the second hit.
    again = client.get(f"/api/wars/war1/preview.gif?v={version}")
    assert again.data == gif_resp.data
    # A stale version URL serves current bytes but is not cached
    # immutably under the old URL.
    stale = client.get("/api/wars/war1/preview.gif?v=old-stale")
    assert stale.status_code == 200
    assert stale.headers["Cache-Control"] == "no-cache"


def test_livewar_embed_and_link_show_both_chances(dash,
                                                  monkeypatch):
    _dashboard, _client, db, _fake = dash
    from bot.commands.war_depth import (LiveWarView, live_war_embed,
                                        live_war_snapshot)
    snap = live_war_snapshot(db, {"id": "war1"})
    assert snap["ongoing"] is True
    assert abs(sum(snap["win_chances"]) - 100) < 0.11
    assert all(0 < c < 100 for c in snap["win_chances"])
    embed = live_war_embed(snap)
    fields = {f.name: f.value for f in embed.fields}
    chance_field = next(v for k, v in fields.items()
                        if "Win chance" in k)
    assert "Testland" in chance_field
    assert "Foeheim" in chance_field
    assert "%" in chance_field

    import bot.tunnel as tunnel
    monkeypatch.setattr(tunnel, "public_dashboard_url",
                        lambda: "https://example.test")
    view = LiveWarView(object(), 111, snap["war"])
    urls = [getattr(item, "url", None) for item in view.children]
    assert "https://example.test/wars/war1/live" in urls
