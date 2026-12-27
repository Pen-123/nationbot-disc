"""Warpreview navy + fluidity: sea paths stay on water, boat/plane
sprites draw, GIF frame durations are uniform."""
from PIL import Image, ImageDraw

from bot import war_preview as wp


def test_sea_path_stays_on_water():
    mask = Image.new("L", (400, 300), 0)
    draw = ImageDraw.Draw(mask)
    draw.rectangle([150, 0, 250, 220], fill=255)  # land barrier
    path = wp._sea_path(mask, (40, 60), (360, 60))
    assert path and len(path) > 4
    for x, y in path:
        assert not mask.getpixel(
            (max(0, min(399, int(x))), max(0, min(299, int(y))))), \
            (x, y)
    point, heading = wp._path_point(path, 0.5)
    assert 0 <= point[0] <= 400 and heading != (0, 0)


def test_boat_and_plane_sprites():
    participant = {"name": "Kingdom of Italy", "color": "#1E7A4C"}
    boat = wp._boat_sprite(participant, 0, size=34)
    assert boat.size == (68, 34)
    assert boat.getchannel("A").getextrema()[1] == 255
    plane = wp._plane_sprite(participant, 0, size=30)
    assert plane.getchannel("A").getextrema()[1] == 255


def test_frame_timing_constants_uniform():
    # One constant duration for every frame (GIF stores 30ms).
    assert wp.FRAME_MS == round(1000 / wp.FPS)
    assert wp.FRAMES == wp.FPS * 12
