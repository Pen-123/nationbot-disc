import io

from PIL import Image

from bot.map_render import PALETTE, UNOWNED, _darker, _project, render_map_png

from bot.customize import assign_distinct_color, hex_to_rgb
FIRST_COLOR = hex_to_rgb(assign_distinct_color([]))


def pixel(png, lon, lat):
    image = Image.open(io.BytesIO(png)).convert("RGB")
    x, y = _project(lon, lat)
    return image.getpixel((int(x), int(y)))


def has_color_near(png, lon, lat, color, span=14):
    """HOI4 labels paint over territory centres, so exact-centre
    pixel checks scan a small window for the fill colour instead."""
    image = Image.open(io.BytesIO(png)).convert("RGB")
    x, y = _project(lon, lat)
    for dx in range(-span, span + 1, 2):
        for dy in range(-span, span + 1, 2):
            if image.getpixel((int(x) + dx, int(y) + dy)) == color:
                return True
    return False


def test_map_renders_png_with_ownership():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Germany"],
              "rebel_provinces": []},
    })
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    image = Image.open(io.BytesIO(png))
    assert image.size == (1600, 1000)
    assert has_color_near(png, 2, 46, FIRST_COLOR)  # France coloured
    assert pixel(png, -100, 38) == UNOWNED       # USA unowned grey


def test_niger_does_not_colour_nigeria():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["Niger"], "rebel_provinces": []},
    })
    assert has_color_near(png, 9, 17, FIRST_COLOR)  # Niger
    assert pixel(png, 5, 10) == UNOWNED          # Nigeria stays grey (off Lagos dot)


def test_rebel_provinces_are_darker():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Spain"],
              "rebel_provinces": ["Spain"]},
    })
    assert has_color_near(png, 2, 46, FIRST_COLOR)
    assert has_color_near(png, -7, 37.5, _darker(FIRST_COLOR))


def test_empty_ownership_still_renders():
    png = render_map_png({})
    assert png[:8] == b"\x89PNG\r\n\x1a\n"


# ---- flags/colors toggle + HOI4 labels ----

def _flag_b64(rgb):
    import base64
    from PIL import Image as _Image
    buf = io.BytesIO()
    _Image.new("RGB", (240, 160), rgb).save(buf, format="PNG")
    return base64.b64encode(buf.getvalue()).decode()


def test_normalize_map_mode():
    from bot.map_render import normalize_map_mode
    assert normalize_map_mode("flags") == "flags"
    assert normalize_map_mode(" Flag ") == "flags"
    assert normalize_map_mode("colors") == "colors"
    assert normalize_map_mode("colour") == "colors"
    assert normalize_map_mode("banana") is None
    assert normalize_map_mode(None) is None


def test_flags_mode_paints_flag_not_solid_color():
    ownership = {"1": {"name": "Russia", "color": "#00ff00",
                       "provinces": ["Russia"], "rebel_provinces": [],
                       "flag_image_b64": _flag_b64((200, 30, 30))}}
    colors_png = render_map_png(ownership, mode="colors")
    flags_png = render_map_png(ownership, mode="flags")
    assert has_color_near(colors_png, 90, 60, (0, 255, 0))
    # Flag red clipped into the territory (label may cover centre;
    # sample off-centre Siberia).
    assert pixel(flags_png, 130, 66) == (200, 30, 30)
    assert flags_png != colors_png


def test_flags_mode_tiny_nation_falls_back_to_color():
    ownership = {"1": {"name": "Cyprus", "color": "#123456",
                       "provinces": ["Cyprus"], "rebel_provinces": [],
                       "flag_image_b64": _flag_b64((200, 30, 30))}}
    png = render_map_png(ownership, mode="flags")
    assert pixel(png, 33, 35.2) != (200, 30, 30)


def test_label_geometry_follows_territory_axis():
    from bot.map_render import _load_projected, label_geometry
    rings = []
    for name, country_rings in _load_projected():
        if name == "Chile":  # long thin diagonal country
            rings = [pts for pts, _c in country_rings]
    geom = label_geometry(rings)
    assert geom is not None
    assert geom["length"] > geom["width"] * 2
    assert abs(geom["angle_deg"]) > 45  # steep axis, not horizontal
    assert -90 <= geom["angle_deg"] <= 90


def test_map_view_toggle_and_link_button(monkeypatch):
    from bot.commands.map_cog import MapRefreshView, dashboard_map_url
    monkeypatch.delenv("DASHBOARD_URL", raising=False)
    monkeypatch.delenv("WEBSITE_URL", raising=False)
    assert dashboard_map_url() is None
    view = MapRefreshView(None, 123)
    labels = [getattr(b, "label", None) for b in view.children]
    # Refresh, mode toggle, lines toggle, region dropdown (no
    # label), and no link button when the URL is unknown.
    assert labels == ["Refresh map", "Flags", "Lines: On", None]
    view.mode = "flags"
    view._sync_toggle()
    assert view.toggle_button.label == "Pacts"  # colors->flags->pact
    view.mode = "pact"
    view._sync_toggle()
    assert view.toggle_button.label == "Colors"
    monkeypatch.setenv("DASHBOARD_URL", "https://example.com/")
    assert dashboard_map_url() == "https://example.com/map"
    view = MapRefreshView(None, 123, mode="flags")
    assert [getattr(b, "label", None) for b in view.children] == [
        "Refresh map", "Pacts", "Lines: On", None, "Interactive Map"]


# ---- dashboard URL: env > Cloudflare tunnel ----

def test_tunnel_url_parsing():
    from bot.tunnel import parse_tunnel_url
    line = ("2026-12-27 INF |  https://brave-otter-1234.trycloudflare.com"
            "  |")
    assert parse_tunnel_url(line) == \
        "https://brave-otter-1234.trycloudflare.com"
    assert parse_tunnel_url("no url here") is None
    assert parse_tunnel_url("") is None
    assert parse_tunnel_url("https://evil.example.com") is None


def test_dashboard_port_env_priority(monkeypatch):
    from bot.tunnel import dashboard_port
    monkeypatch.delenv("PORT", raising=False)
    monkeypatch.delenv("SERVER_PORT", raising=False)
    assert dashboard_port() == 5000
    monkeypatch.setenv("SERVER_PORT", "25638")   # Pterodactyl
    assert dashboard_port() == 25638
    monkeypatch.setenv("PORT", "8080")
    assert dashboard_port() == 8080
    monkeypatch.setenv("PORT", "junk")
    assert dashboard_port() == 25638


def test_tunnel_priority_and_disable(monkeypatch):
    import bot.tunnel as tunnel
    from bot.commands.map_cog import dashboard_map_url
    for var in ("DASHBOARD_URL", "WEBSITE_URL", "NATIONBOT_TUNNEL"):
        monkeypatch.delenv(var, raising=False)
    tunnel._set_tunnel_url(None)
    assert tunnel.should_start_tunnel() is True
    assert dashboard_map_url() is None  # tunnel not up yet: hidden
    tunnel._set_tunnel_url("https://brave-otter-1234.trycloudflare.com")
    try:
        assert dashboard_map_url() == \
            "https://brave-otter-1234.trycloudflare.com/map"
        # Explicit env wins over the tunnel and stops it starting.
        monkeypatch.setenv("DASHBOARD_URL", "http://195.123.189.238:25638")
        assert tunnel.should_start_tunnel() is False
        assert dashboard_map_url() == "http://195.123.189.238:25638/map"
        monkeypatch.delenv("DASHBOARD_URL")
        monkeypatch.setenv("NATIONBOT_TUNNEL", "0")
        assert tunnel.should_start_tunnel() is False
    finally:
        tunnel._set_tunnel_url(None)


def test_tunnel_start_graceful_when_disabled(monkeypatch):
    from bot.tunnel import start_tunnel_async
    monkeypatch.setenv("NATIONBOT_TUNNEL", "0")
    monkeypatch.delenv("DASHBOARD_URL", raising=False)
    monkeypatch.delenv("WEBSITE_URL", raising=False)
    assert start_tunnel_async(5000) is False


# ---- landmass labels/flags (Ottoman-over-Egypt bug, 2026-12-27) ----

def _rings_for(provinces):
    from bot.map_render import _load_projected, _normalize
    from bot.regions import expand_owned
    countries = {}
    for name, country_rings in _load_projected():
        countries.setdefault(_normalize(name), country_rings)
        countries.setdefault(name, country_rings)
    rings = []
    for province in expand_owned(provinces):
        for pts, _c in countries.get(_normalize(province)) or \
                countries.get(province) or []:
            rings.append(pts)
    return rings


def _centreline_inside(geom, rings):
    """Every centreline sample inside own polygons (mask check)."""
    import math
    from PIL import Image as _Image, ImageDraw as _Draw
    mask = _Image.new("L", (1600, 1032), 0)
    draw = _Draw.Draw(mask)
    for ring in rings:
        if len(ring) >= 3:
            draw.polygon(ring, fill=255)
    px = mask.load()
    inside = 0
    ang = math.radians(geom["angle_deg"])
    for i in range(41):
        t = -geom["length"] / 2 + geom["length"] * i / 40
        x = int(geom["cx"] + t * math.cos(ang))
        y = int(geom["cy"] + t * math.sin(ang))
        if 0 <= x < 1600 and 0 <= y < 1032 and px[x, y]:
            inside += 1
    return inside >= 37  # >=90% (raster edge tolerance)


def test_ottoman_landmasses_separate_libya_from_anatolia():
    from bot.bot_countries import historic_provinces
    from bot.map_render import landmass_clusters, label_geometries
    rings = _rings_for(historic_provinces("Ottoman Empire"))
    clusters = landmass_clusters(rings)
    # Libya, Anatolia/Iraq, Hijaz/Yemen: no cluster bbox spans
    # across Egypt (x ~905-960, y ~400-470 in map units).
    assert len(clusters) >= 3
    for (x0, y0, x1, y1), _group, _area in clusters:
        spans_egypt = x0 < 905 and x1 > 960 and y0 < 400 and y1 > 470
        assert not spans_egypt
    geoms = label_geometries(rings, name="Ottoman Empire")
    assert len(geoms) >= 2  # Libya + Anatolia each labelled
    for geom in geoms:
        assert _centreline_inside(geom, rings)
        # Label centre is not over Egypt.
        assert not (905 < geom["cx"] < 960 and 400 < geom["cy"] < 470)


def test_castile_sardinia_separate_label_on_spain():
    from bot.bot_countries import historic_provinces
    from bot.map_render import landmass_clusters, label_geometries
    rings = _rings_for(historic_provinces("Kingdom of Castile"))
    clusters = landmass_clusters(rings)
    assert len(clusters) >= 3  # Spain, Sardinia, Sicily/islands
    spain = clusters[0][0]
    assert spain[2] < 840  # largest landmass is Spain, not spanning sea
    geoms = label_geometries(rings, name="Kingdom of Castile")
    assert geoms
    assert _centreline_inside(geoms[0], rings)
    assert geoms[0]["cx"] < 840  # on Spain, not Sardinia


def test_british_landmasses_each_own_flag_chunk():
    from bot.bot_countries import historic_provinces
    from bot.map_render import landmass_clusters
    from bot.bot_countries import puppet_provinces
    rings = _rings_for(historic_provinces("British Empire")
                       + puppet_provinces("Canada")
                       + puppet_provinces("India"))
    clusters = landmass_clusters(rings)
    big = [c for c in clusters if c[2] > 5000]
    assert len(big) >= 3  # Canada, Australia, India separate
    # Britain and Ireland are separate landmasses too.
    europe = [c[0] for c in clusters
              if 740 < c[0][0] < 860 and 200 < c[0][1] < 330]
    assert len(europe) >= 2


def test_warpreview_flag_fill_not_tiled():
    src = open("bot/war_preview.py").read()
    assert "_flag_landmass_layer" in src
    assert "tile_w" not in src and "_cover(flag, 132" not in src


# ---- render caches (speedup round) ----

def test_cached_render_identical_bytes_and_hits():
    from bot.map_render import _clear_caches, cache_stats
    ownership = {
        "1": {"name": "Testland", "color": "#c0392b",
              "provinces": ["France", "Germany", "Spain"],
              "rebel_provinces": []},
        "2": {"name": "Otherland", "color": "#2471a3",
              "provinces": ["Italy", "Poland"], "rebel_provinces": []},
    }
    _clear_caches()
    cold = render_map_png(ownership, mode="flags")
    stats_cold = cache_stats()
    warm = render_map_png(ownership, mode="flags")
    assert warm == cold  # cache path is pixel/byte identical
    stats_warm = cache_stats()
    assert stats_warm["labels"]["hits"] > stats_cold["labels"]["hits"]
    assert stats_warm["clusters"]["hits"] > \
        stats_cold["clusters"]["hits"]
    _clear_caches()
    assert render_map_png(ownership, mode="flags") == cold


def test_changed_ownership_renders_new_colors():
    before = {"1": {"name": "Testland", "color": "#c0392b",
                    "provinces": ["France"], "rebel_provinces": []}}
    after = {"1": {"name": "Testland", "color": "#c0392b",
                   "provinces": [], "rebel_provinces": []},
             "2": {"name": "Otherland", "color": "#2471a3",
                   "provinces": ["France"], "rebel_provinces": []}}
    png_before = render_map_png(before)
    png_after = render_map_png(after)  # caches warm from `before`
    assert has_color_near(png_before, 2, 46, (0xC0, 0x39, 0x2B))
    assert has_color_near(png_after, 2, 46, (0x24, 0x71, 0xA3))
    assert not has_color_near(png_after, 2, 46, (0xC0, 0x39, 0x2B))


# ---- regions + province lines ----

def test_region_parsing():
    from bot.commands.map_cog import parse_map_args
    from bot.map_render import is_map_region, normalize_map_region
    assert normalize_map_region("Europe") == "europe"
    assert normalize_map_region("north america") == "north_america"
    assert normalize_map_region("north-america") == "north_america"
    assert normalize_map_region("NA") == "north_america"
    assert normalize_map_region("middle east") == "middle_east"
    assert normalize_map_region("world") is None
    assert normalize_map_region("banana") is None
    assert is_map_region("world") and not is_map_region("banana")
    assert parse_map_args() == ("colors", None, True)
    assert parse_map_args("europe") == ("colors", "europe", True)
    assert parse_map_args("north", "america") == \
        ("colors", "north_america", True)
    assert parse_map_args("flags", "africa") == \
        ("flags", "africa", True)
    assert parse_map_args("middle", "east", "nolines") == \
        ("colors", "middle_east", False)
    assert parse_map_args("flags", "north_america", "off") == \
        ("flags", "north_america", False)  # slash values
    assert parse_map_args("banana") is None


def _region_pixel(png, region, lon, lat):
    from bot.map_render import _region_transform
    image = Image.open(io.BytesIO(png)).convert("RGB")
    x, y = _region_transform(region)(lon, lat)
    return image.getpixel((int(x), int(y)))


def test_region_render_zooms_and_crops():
    from bot.map_render import OCEAN
    ownership = {"1": {"name": "Testland", "color": "#c0392b",
                       "provinces": ["France"], "rebel_provinces": []}}
    europe = render_map_png(ownership, region="europe")
    assert europe[:8] == b"\x89PNG\r\n\x1a\n"
    # France is red at its zoomed position (label may cover the
    # centre, so scan a window in region coords).
    from bot.map_render import _region_transform
    image = Image.open(io.BytesIO(europe)).convert("RGB")
    x, y = _region_transform("europe")(2, 46)
    window = [image.getpixel((int(x) + dx, int(y) + dy))
              for dx in range(-30, 31, 3) for dy in range(-30, 31, 3)]
    assert (0xC0, 0x39, 0x2B) in window
    # Africa view: slack margins stay ocean (no Brazil/India).
    africa = render_map_png(ownership, region="africa")
    img = Image.open(io.BytesIO(africa)).convert("RGB")
    assert img.getpixel((60, 500)) == OCEAN
    assert img.getpixel((1540, 500)) == OCEAN
    # Unknown region falls back to the world map, never crashes.
    assert render_map_png(ownership, region="banana") == \
        render_map_png(ownership)


def test_province_lines_toggle():
    ownership = {"1": {"name": "Testland", "color": "#c0392b",
                       "provinces": ["France", "Germany", "Spain",
                                     "Italy", "Poland"],
                       "rebel_provinces": []}}
    on = render_map_png(ownership, region="europe",
                        province_lines=True)
    off = render_map_png(ownership, region="europe",
                         province_lines=False)
    assert on != off
    # Internal province borders (darker outline colour) mostly
    # vanish with lines off; the nation outline remains.
    outline = _darker((0xC0, 0x39, 0x2B))

    def outline_pixels(png):
        image = Image.open(io.BytesIO(png)).convert("RGB")
        return sum(1 for px in image.getdata() if px == outline)
    assert 0 < outline_pixels(off) < outline_pixels(on) * 0.75
    # Fill colour is still there with lines off.
    image = Image.open(io.BytesIO(off)).convert("RGB")
    assert (0xC0, 0x39, 0x2B) in set(image.getdata())


def test_region_dropdown_and_lines_preserve_state():
    import asyncio
    from bot.commands.map_cog import MapRefreshView

    calls = []

    class FakeCog:
        async def render_current_map(self, **kwargs):
            calls.append(kwargs)
            return b"png"

    class FakeResponse:
        async def defer(self):
            pass

    class FakeInteraction:
        def __init__(self, values):
            self.data = {"values": values}
            self.response = FakeResponse()
            self.user = type("U", (), {"id": 123})()
            self.edited = None

        async def edit_original_response(self, **kwargs):
            self.edited = kwargs

    view = MapRefreshView(FakeCog(), 123, mode="flags",
                          region=None, province_lines=False)
    values = [o.value for o in view.region_select.options]
    assert values == ["world", "europe", "africa", "north_america",
                      "south_america", "asia", "middle_east",
                      "oceania"]
    assert [o.value for o in view.region_select.options
            if o.default] == ["world"]
    assert view.lines_button.label == "Lines: Off"

    interaction = FakeInteraction(["europe"])
    asyncio.run(view._on_region_select(interaction))
    assert view.region == "europe"
    assert view.mode == "flags" and view.province_lines is False
    assert [o.value for o in view.region_select.options
            if o.default] == ["europe"]
    assert calls[-1]["region"] == "europe"
    assert calls[-1]["mode"] == "flags"
    assert calls[-1]["province_lines"] is False
    assert "Europe" in interaction.edited["content"]
    assert interaction.edited["attachments"][0].filename == \
        "europe_map.png"

    # Lines button flips state and keeps region/mode.
    interaction = FakeInteraction([])
    asyncio.run(view.lines_button.callback(interaction))
    assert view.province_lines is True
    assert view.lines_button.label == "Lines: On"
    assert calls[-1]["region"] == "europe"
    assert calls[-1]["province_lines"] is True
