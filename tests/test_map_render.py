import io

from PIL import Image

from bot.map_render import PALETTE, UNOWNED, _darker, _project, render_map_png

from bot.customize import assign_distinct_color, hex_to_rgb
FIRST_COLOR = hex_to_rgb(assign_distinct_color([]))


def pixel(png, lon, lat):
    image = Image.open(io.BytesIO(png)).convert("RGB")
    x, y = _project(lon, lat)
    return image.getpixel((int(x), int(y)))


def test_map_renders_png_with_ownership():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Germany"],
              "rebel_provinces": []},
    })
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    image = Image.open(io.BytesIO(png))
    assert image.size == (1600, 1000)
    assert pixel(png, 2, 46) == FIRST_COLOR      # France coloured
    assert pixel(png, -100, 38) == UNOWNED       # USA unowned grey


def test_niger_does_not_colour_nigeria():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["Niger"], "rebel_provinces": []},
    })
    assert pixel(png, 9, 17) == FIRST_COLOR      # Niger
    assert pixel(png, 8, 9.5) == UNOWNED         # Nigeria stays grey


def test_rebel_provinces_are_darker():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Spain"],
              "rebel_provinces": ["Spain"]},
    })
    assert pixel(png, 2, 46) == FIRST_COLOR
    assert pixel(png, -7, 37.5) == _darker(FIRST_COLOR)


def test_empty_ownership_still_renders():
    png = render_map_png({})
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
