"""Warpreview visual regression (2026-12-28 user GIF: black
bookends, ~40 flag chips, static score, counts over land)."""
from io import BytesIO
from PIL import Image
from bot import war_preview as wp

DATA = {
    "war_id": "visual-test", "war_name": "Test War",
    "result": "peace", "declared_at": "2026-12-28T00:00:00+00:00",
    "ended_at": "2026-12-28T12:00:00+00:00", "battles": 10,
    "battles_log": [], "captures": [],
    "sides": [
        {"points": 100, "losses_inflicted": 50,
         "principal": {"id": "1", "name": "Norge",
                       "color": "#c8102e", "soldiers": 500,
                       "provinces": ["Norway", "Sweden"]},
         "members": []},
        {"points": 10, "losses_inflicted": 20,
         "principal": {"id": "2", "name": "France",
                       "color": "#c8102e", "soldiers": 200,
                       "provinces": ["Paris (France)",
                                     "Northern France (France)"]},
         "members": []}]}


def test_no_black_bookends_and_frames():
    gif = wp.render_war_preview_gif(DATA)
    im = Image.open(BytesIO(gif))
    assert im.n_frames > 300
    for idx in (0, im.n_frames - 1):
        im.seek(idx)
        frame = im.convert("RGB").resize((36, 32))
        px = list(frame.getdata())
        mean = sum(sum(c) for c in px) / (len(px) * 3)
        assert mean > 18, f"frame {idx} near-black mean={mean}"


def test_same_colour_sides_forced_distinct():
    parts = [[{"name": "A", "color": "#c8102e"}],
             [{"name": "B", "color": "#c8102e"}]]
    wp.assign_participant_colors(parts)
    from bot.customize import color_distance
    a = "#%02x%02x%02x" % parts[0][0]["_render_color"]
    b = "#%02x%02x%02x" % parts[1][0]["_render_color"]
    assert color_distance(a, b) >= 65


def test_marker_cap():
    sides = DATA["sides"]
    participants = [[s["principal"]] for s in sides]
    wp.assign_participant_colors(participants)
    scene = wp._scene(DATA, sides, participants)
    markers = wp._markers(scene, participants, [500, 200], 42)
    assert 0 < len(markers) <= 12  # max 6 per side
