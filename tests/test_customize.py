"""Nation customization: .color / .flag commands, map + dashboard."""
import asyncio
import base64
import io

import pytest
from PIL import Image

from bot.customize import (FlagError, check_public_url, flag_bytes,
                           parse_color, process_flag_image)
from bot.database import Database
from bot.map_render import _project, render_map_png
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", territories=("Spain",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222")]:
        client.seed("territories", province, {"owner_id": owner})
    return client, db, FakeBot(db)


def _png_bytes(color=(255, 0, 255), size=(400, 300)):
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, format="PNG")
    return buf.getvalue()


def _pixel(png, lon, lat):
    image = Image.open(io.BytesIO(png)).convert("RGB")
    x, y = _project(lon, lat)
    return image.getpixel((int(x), int(y)))


# ------------------------------------------------------------------ colour
def test_parse_color_hex_names_and_invalid():
    assert parse_color("#FF0000") == "#ff0000"
    assert parse_color("00ff00") == "#00ff00"
    assert parse_color("#0f0") == "#00ff00"
    assert parse_color("Purple") == "#862e9c"
    assert parse_color("gold") == "#e8b400"
    assert parse_color("not-a-colour") is None
    assert parse_color("#12345") is None
    assert parse_color("") is None
    assert parse_color(None) is None


def test_color_command_set_show_reset_invalid():
    from bot.commands.basic import BasicCommands
    client, db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))

    async def run():
        await cog.set_color.callback(cog, ctx, "#12AB34")
        assert db.get_civilization("111")["map_color"] == "#12ab34"
        await cog.set_color.callback(cog, ctx, None)       # show current
        assert "#12ab34" in ctx.sent[-1]["content"]
        await cog.set_color.callback(cog, ctx, "bogus")    # invalid
        assert "don't know that colour" in ctx.sent[-1]["content"]
        assert db.get_civilization("111")["map_color"] == "#12ab34"
        await cog.set_color.callback(cog, ctx, "reset")
        assert db.get_civilization("111")["map_color"] is None
        await cog.set_color.callback(cog, ctx, "red")
        assert db.get_civilization("111")["map_color"] == "#e03131"

    asyncio.run(run())


def test_color_command_requires_civ():
    from bot.commands.basic import BasicCommands
    _client, _db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(999, "Nobody"))
    asyncio.run(cog.set_color.callback(cog, ctx, "red"))
    assert "start a civilization" in ctx.sent[-1]["content"]


def test_map_png_uses_custom_color_and_darker_rebels():
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Spain"],
              "rebel_provinces": ["Spain"], "color": "#123456"},
    })
    # HOI4 label paints over the centre; scan a window for the fill.
    from tests.test_map_render import has_color_near
    assert has_color_near(png, 2, 46, (0x12, 0x34, 0x56))   # France
    rebel = _pixel(png, -7, 37.5)                            # Spain
    assert rebel != (0x12, 0x34, 0x56)


# -------------------------------------------------------------------- flag
def test_process_flag_image_shrinks_and_caps():
    b64, fmt, size = process_flag_image(_png_bytes(size=(2000, 1000)))
    raw = base64.b64decode(b64)
    assert fmt in ("png", "jpg") and size == len(raw) <= 200 * 1024
    image = Image.open(io.BytesIO(raw))
    assert max(image.size) <= 256


def test_process_flag_image_rejects_svg_and_junk():
    with pytest.raises(FlagError):
        process_flag_image(b'<svg xmlns="http://www.w3.org/2000/svg"></svg>')
    with pytest.raises(FlagError):
        process_flag_image(b"not an image at all")
    with pytest.raises(FlagError):
        process_flag_image(b"")


def test_flag_url_ssrf_guard():
    for bad in ("http://127.0.0.1/x.png", "http://localhost/x.png",
                "file:///etc/passwd", "ftp://example.com/x.png",
                "not a url"):
        with pytest.raises(FlagError):
            check_public_url(bad)


class _FakeAttachment:
    def __init__(self, raw, filename="flag.png"):
        self._raw = raw
        self.filename = filename
        self.size = len(raw)

    async def read(self):
        return self._raw


def test_flag_command_upload_show_reset():
    from bot.commands.basic import BasicCommands
    client, db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    ctx.message = type("M", (), {
        "attachments": [_FakeAttachment(_png_bytes())]})()

    async def run():
        await cog.set_flag.callback(cog, ctx)
        civ = db.get_civilization("111")
        raw, fmt = flag_bytes(civ)
        assert raw and fmt in ("png", "jpg")
        assert civ["flag_updated_at"]
        assert ctx.sent[-1]["file"] is not None
        ctx.message.attachments = []
        await cog.set_flag.callback(cog, ctx)              # show current
        assert "Current flag" in ctx.sent[-1]["content"]
        await cog.set_flag.callback(cog, ctx, url="reset")
        assert db.get_civilization("111")["flag_image_b64"] is None

    asyncio.run(run())


def test_flag_command_rejects_svg_attachment():
    from bot.commands.basic import BasicCommands
    _client, db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    ctx.message = type("M", (), {"attachments": [
        _FakeAttachment(b"<svg></svg>", filename="flag.svg")]})()
    asyncio.run(cog.set_flag.callback(cog, ctx))
    assert "SVG" in ctx.sent[-1]["content"]
    assert not db.get_civilization("111").get("flag_image_b64")


def test_map_png_solid_fill_rebels_darkened():
    b64, _fmt, _size = process_flag_image(_png_bytes(color=(255, 0, 255)))
    png = render_map_png({
        "1": {"name": "Testland", "provinces": ["France", "Spain"],
              "rebel_provinces": ["Spain"], "color": "#123456",
              "flag_image_b64": b64},
    })
    # France = solid colour, no flag tiling (label-aware scan).
    from tests.test_map_render import has_color_near
    assert has_color_near(png, 2, 46, (0x12, 0x34, 0x56))
    assert not has_color_near(png, 2, 46, (255, 0, 255), span=20)
    rebel = _pixel(png, -7, 37.5)                            # Spain darkened
    assert rebel[0] < 200 and rebel[2] < 200 and rebel[1] < 60
    from bot.map_render import UNOWNED
    assert _pixel(png, -100, 38) == UNOWNED               # USA untouched


def test_status_shows_flag_thumbnail_and_custom_color():
    from bot.commands.unions import UnionCommands
    client, db, bot = _world()
    b64, fmt, _size = process_flag_image(_png_bytes())
    db.update_civilization("111", {"map_color": "#123456",
                                   "flag_image_b64": b64,
                                   "flag_format": fmt})
    bot.get_user = lambda uid: FakeUser(uid)
    cog = UnionCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    asyncio.run(cog.status.callback(cog, ctx))
    sent = ctx.sent[-1]
    assert sent["embed"].color.value == 0x123456
    assert sent["embed"].thumbnail.url == f"attachment://flag.{fmt}"
    assert sent["file"].filename == f"flag.{fmt}"


def test_dashboard_payload_color_and_flag(monkeypatch):
    import web.dashboard as dash
    b64, fmt, _size = process_flag_image(_png_bytes())
    monkeypatch.setattr(dash, "_ownership", lambda: {
        "111": {"name": "Testland", "slug": "testland",
                "owner_username": "tester", "owner_display_name": None,
                "owner_usernames": [], "provinces": ["France"],
                "rebel_provinces": [], "color": "#123456",
                "flag_image_b64": b64, "flag_format": fmt},
    })
    payload = dash._ownership_payload()
    owner = payload["owners"][0]
    assert owner["color"] == "#123456"
    assert owner["flag"].startswith("data:image/")
    assert payload["provinces"]["France"]["color"] == "#123456"
    assert payload["provinces"]["France"]["flag_owner"] == "111"
