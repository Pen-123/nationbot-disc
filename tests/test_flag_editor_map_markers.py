"""Flag editor (.flag editor) + fleet/air markers on the web map."""
import asyncio
import base64
import io
from types import SimpleNamespace

import pytest
from PIL import Image

from bot.customize import (FLAG_PALETTE, FLAG_PATTERNS, FlagError,
                           default_flag_design, flag_bytes,
                           flag_design_fields, render_flag_design,
                           validate_flag_design)
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeUser, make_civ

DESIGN = {"pattern": "chevron_disc", "primary": "#1b3a6b",
          "secondary": "#f2eddc", "accent": "#c92a2a"}


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland",
             territories=("Western France (France)",))
    client.seed("territories", "Western France (France)",
                {"owner_id": "111"})
    return client, db, FakeBot(db)


# ------------------------------------------------------------ designs
def test_every_pattern_renders_at_preview_and_stored_size():
    for pattern in FLAG_PATTERNS:
        design = {**DESIGN, "pattern": pattern}
        assert render_flag_design(design).size == (240, 160)
        preview = render_flag_design(design, size=(480, 320))
        assert preview.size == (480, 320)
        # Not a blank rectangle: at least two colours on the flag.
        assert len(set(preview.getdata())) >= 2, pattern


def test_validate_flag_design_normalizes_and_rejects():
    assert validate_flag_design(
        {"pattern": "cross", "primary": "Navy",
         "secondary": "#FFF", "accent": "gold"}) == {
        "pattern": "cross", "primary": "#1b3a6b",
        "secondary": "#ffffff", "accent": "#e8b400"}
    with pytest.raises(FlagError):
        validate_flag_design({**DESIGN, "pattern": "polka_dot"})
    with pytest.raises(FlagError):
        validate_flag_design({**DESIGN, "primary": "not-a-colour"})
    with pytest.raises(FlagError):  # invisible pattern
        validate_flag_design({**DESIGN, "secondary": DESIGN["primary"]})
    with pytest.raises(FlagError):
        validate_flag_design(None)


def test_default_design_from_saved_and_map_colour():
    assert default_flag_design({"flag_design": DESIGN}) == DESIGN
    fresh = default_flag_design({"map_color": "#1971c2"})
    assert fresh["pattern"] == "hband_disc"
    assert fresh["primary"] == "#1971c2"
    # Corrupt saved design falls back instead of crashing the editor.
    assert default_flag_design(
        {"flag_design": {"pattern": "nope"}})["pattern"] == "hband_disc"


def test_design_fields_persist_as_flag_image():
    fields = flag_design_fields(DESIGN, updated_at="2026-12-28")
    assert fields["flag_design"] == DESIGN
    assert fields["flag_format"] == "png"
    raw = base64.b64decode(fields["flag_image_b64"])
    assert Image.open(io.BytesIO(raw)).size == (240, 160)
    # flag_bytes (map/status/dashboard path) reads it back.
    stored, fmt = flag_bytes({"flag_image_b64": fields["flag_image_b64"]})
    assert fmt == "png" and stored[:8] == b"\x89PNG\r\n\x1a\n"


def test_bot_flags_still_render_via_shared_renderer():
    from bot.bot_countries import FLAG_DESIGNS, make_flag_b64
    for name in list(FLAG_DESIGNS) + ["Extra Land", ""]:
        b64 = make_flag_b64("#2E5AAC", "hard", name)
        assert b64, name
        assert Image.open(io.BytesIO(base64.b64decode(b64))).size \
            == (240, 160)


# --------------------------------------------------------------- view
def test_editor_view_state_and_dropdowns():
    from bot.flag_editor import FlagEditorView
    applied = []

    async def apply_design(design):
        applied.append(design)
        return True

    view = FlagEditorView(111, DESIGN, apply_design, "Testland")
    assert len(view.pattern_select.options) == len(FLAG_PATTERNS) <= 25
    for select in view.color_selects.values():
        assert len(select.options) <= 25
    defaults = [o.value for o in view.pattern_select.options if o.default]
    assert defaults == ["chevron_disc"]

    view.set_pattern("cross")
    view.set_color("primary", "#2f9e44")
    assert view.design["pattern"] == "cross"
    assert view.design["primary"] == "#2f9e44"
    assert [o.value for o in view.pattern_select.options
            if o.default] == ["cross"]
    with pytest.raises(FlagError):
        view.set_pattern("bogus")
    with pytest.raises(FlagError):
        view.set_color("primary", view.design["secondary"])
    with pytest.raises(FlagError):
        view.set_color("fourth", "#000000")
    # Failed changes leave state untouched.
    assert view.design["pattern"] == "cross"

    preview = view.preview_file()
    assert preview.filename == "flag-preview.png"
    assert Image.open(preview.fp).size == (480, 320)
    assert "Cross" in view.embed().description

    assert asyncio.run(view.apply()) is True
    assert applied == [view.design]
    assert view.applied and all(item.disabled for item in view.children)
    # Apply is one-shot.
    assert asyncio.run(view.apply()) is True
    assert len(applied) == 1


def test_editor_swap_random_reset_and_custom_hex():
    import random as _random

    from bot.flag_editor import CUSTOM_HEX_VALUE, FlagEditorView

    async def apply_design(design):
        return True

    view = FlagEditorView(111, DESIGN, apply_design, "Testland")
    # Every colour dropdown offers custom hex entry.
    for select in view.color_selects.values():
        assert CUSTOM_HEX_VALUE in {o.value for o in select.options}

    before = view.preview_file().fp.read()
    view.swap_colors()  # primary->secondary->accent rotation
    assert view.design == {"pattern": "chevron_disc",
                           "primary": "#f2eddc",
                           "secondary": "#c92a2a",
                           "accent": "#1b3a6b"}
    assert view.preview_file().fp.read() != before

    view.rng = _random.Random(42)
    view.randomize()
    rolled = dict(view.design)
    assert rolled["pattern"] in FLAG_PATTERNS
    assert rolled["primary"] != rolled["secondary"]
    view.rng = _random.Random(42)
    view.reset()
    assert view.design == DESIGN
    view.randomize()
    assert view.design == rolled  # seeded rng is deterministic

    # Custom hex via the modal, incl. a colour outside the palette.
    edits = []

    def interaction():
        async def edit_message(**kwargs):
            edits.append(kwargs)
        async def send_message(content, ephemeral=False):
            edits.append({"error": content})
        return SimpleNamespace(response=SimpleNamespace(
            edit_message=edit_message, send_message=send_message))

    async def run_modal():
        from bot.flag_editor import CustomHexModal
        modal = CustomHexModal(view, "accent")
        modal.hex_input._value = "#12ab34"
        await modal.on_submit(interaction())
        bad = CustomHexModal(view, "primary")
        bad.hex_input._value = "not-a-colour"
        await bad.on_submit(interaction())

    asyncio.run(run_modal())
    assert view.design["accent"] == "#12ab34"
    # The off-palette colour shows as the current dropdown choice.
    assert any(o.default and o.value == "#12ab34"
               for o in view.color_selects["accent"].options)
    # Preview re-rendered onto the same message; bad hex rejected
    # ephemerally without touching state.
    assert edits[0]["attachments"][0].filename == "flag-preview.png"
    assert "error" in edits[1]
    assert view.design["primary"] == rolled["primary"]


def test_editor_timeout_disables_and_clears_message():
    from bot.flag_editor import FlagEditorView

    async def apply_design(design):
        return True

    view = FlagEditorView(111, DESIGN, apply_design, "Testland")
    edits = []

    class FakeMessage:
        async def edit(self, **kwargs):
            edits.append(kwargs)

    view.message = FakeMessage()
    asyncio.run(view.on_timeout())
    assert all(item.disabled for item in view.children)
    assert "timed out" in edits[0]["embed"].title
    assert "nothing was saved" in edits[0]["embed"].description


def test_editor_view_owner_only():
    from bot.flag_editor import FlagEditorView

    async def apply_design(design):
        return True

    view = FlagEditorView(111, DESIGN, apply_design)
    sent = []

    def interaction(uid):
        async def send_message(content, ephemeral=False):
            sent.append((content, ephemeral))
        return SimpleNamespace(
            user=SimpleNamespace(id=uid),
            response=SimpleNamespace(send_message=send_message))

    assert asyncio.run(view.interaction_check(interaction(111))) is True
    assert asyncio.run(view.interaction_check(interaction(222))) is False
    assert sent and sent[0][1] is True  # ephemeral nudge


def test_flag_editor_command_apply_persists_to_civ():
    from bot.commands.basic import BasicCommands
    _client, db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))

    async def run():
        await cog.set_flag.callback(cog, ctx, None, url="editor")
        sent = ctx.sent[-1]
        view = sent["view"]
        assert sent["file"].filename == "flag-preview.png"
        view.set_pattern("diagonal")
        view.set_color("accent", "#e8b400")
        assert await view.apply() is True

    asyncio.run(run())
    civ = db.get_civilization("111")
    assert civ["flag_design"]["pattern"] == "diagonal"
    assert civ["flag_design"]["accent"] == "#e8b400"
    assert civ["flag_image_b64"]
    assert civ["flag_updated_at"]
    # Reopening starts from the saved design.
    assert default_flag_design(civ)["pattern"] == "diagonal"


def test_flageditor_command_and_no_civ():
    from bot.commands.basic import BasicCommands
    _client, _db, bot = _world()
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    asyncio.run(cog.flag_editor.callback(cog, ctx))
    assert ctx.sent[-1]["view"].design["pattern"] == "hband_disc"
    nobody = FakeCtx(FakeUser(999, "Nobody"))
    asyncio.run(cog.flag_editor.callback(cog, nobody))
    assert "start a civilization" in nobody.sent[-1]["content"]


def test_flag_reset_and_upload_clear_saved_design():
    from bot.commands.basic import BasicCommands
    _client, db, bot = _world()
    db.update_civilization("111", flag_design_fields(DESIGN))
    cog = BasicCommands(bot)
    ctx = FakeCtx(FakeUser(111, "Tester"))
    asyncio.run(cog.set_flag.callback(cog, ctx, None, url="reset"))
    civ = db.get_civilization("111")
    assert civ["flag_image_b64"] is None
    assert civ["flag_design"] is None


def test_slash_customize_group_respects_caps():
    from bot.slash_commands import COMMAND_GROUPS, SLASH_GROUPS
    assert COMMAND_GROUPS["flageditor"] == "customize"
    assert len(SLASH_GROUPS["nation"][1]) == 25  # at Discord's cap
    for group, (_desc, cmds) in SLASH_GROUPS.items():
        assert 0 < len(cmds) <= 25, group
    assert len(FLAG_PALETTE) <= 25


# ------------------------------------------------------- fleet/air map
def test_marker_province_anchor_rules():
    import web.dashboard as dash
    coastal = "Western France (France)"   # SEA_LINKS member
    inland = "Germany"                    # not coastal / not a region
    assert dash._marker_province([inland, coastal], inland,
                                 coastal_only=True) == coastal
    assert dash._marker_province([inland, coastal], coastal,
                                 coastal_only=True) == coastal
    assert dash._marker_province([inland, coastal], coastal) == coastal
    assert dash._marker_province([inland], None) == inland
    assert dash._marker_province([], None) is None


def test_fleet_air_markers_payload_and_canvas(db, fake_client,
                                              monkeypatch):
    import web.dashboard as dash
    from bot.civilization import CivilizationManager
    make_civ(fake_client, 111, "Testland",
             territories=("Western France (France)",),
             capital_province="Western France (France)",
             has_port=True)
    make_civ(fake_client, 222, "Botland", territories=("Catalonia (Spain)",),
             is_bot=True, navy_ships=7)
    fake_client.seed("territories", "Western France (France)",
                     {"owner_id": "111"})
    fake_client.seed("territories", "Catalonia (Spain)",
                     {"owner_id": "222"})
    fake_client.seed("navy", "111", {"frigate": 3, "destroyer": 1})
    fake_client.seed("airforce", "111", {"fighter": 5})
    monkeypatch.setattr(dash, "db", db)
    monkeypatch.setattr(dash, "civ_manager", CivilizationManager(db))

    payload = dash.app.test_client().get("/api/ownership").get_json()
    markers = {(m["name"], m["kind"]): m for m in payload["markers"]}
    fleet = markers[("Testland", "fleet")]
    assert fleet["count"] == 4
    assert fleet["province"] == "Western France (France)"
    assert fleet["has_port"] is True
    assert 0 <= fleet["x"] <= 1600 and 0 <= fleet["y"] <= 1032
    air = markers[("Testland", "air")]
    assert air["count"] == 5
    assert air["province"] == "Western France (France)"
    # Bot fleets (civ navy_ships, no navy doc) show too.
    bot_fleet = [m for m in payload["markers"]
                 if "Botland" in m["name"] and m["kind"] == "fleet"]
    assert bot_fleet and bot_fleet[0]["count"] == 7
    owner = next(o for o in payload["owners"]
                 if o["name"] == "Testland")
    assert {m["kind"] for m in owner["markers"]} == {"fleet", "air"}
    assert owner["stats"]["capital_province"] == \
        "Western France (France)"

    html = dash.app.test_client().get("/map").get_data(as_text=True)
    for marker in ("drawFleetAirMarkers", "toggle-fleets",
                   "let MARKERS", "MARKERS = data.markers"):
        assert marker in html, marker
