"""App slick polish: no button/panel ever sits over text.

Layout-marker tests (no headless browser in CI): close buttons
in sticky header flow, toast/login as in-flow banners, a
reserved zoom/legend strip, wrapping top bar, internal panel
scroll, 40px+ touch targets, focus-visible, safe-area, and
panel exclusivity where panels would otherwise stack.
"""
import pathlib
import re
import shutil
import subprocess

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
TEMPLATES = ROOT / "web" / "templates"


def template(name):
    return (TEMPLATES / name).read_text(encoding="utf-8")


@pytest.fixture
def dash(db, fake_client, monkeypatch):
    import web.dashboard as dashboard
    from bot.civilization import CivilizationManager
    fake_client.seed("civilizations", "111", {
        "name": "Testland", "ideology": "democracy",
        "resources": {"gold": 5000},
        "population": {"citizens": 1000, "happiness": 80},
        "military": {"soldiers": 500, "tech_level": 3},
        "owned_territories": ["France"], "union": None})
    monkeypatch.setattr(dashboard, "db", db)
    monkeypatch.setattr(dashboard, "civ_manager",
                        CivilizationManager(db))
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._OWNERSHIP_CACHE.update(value=None, ts=0.0, db_id=None)
    yield dashboard, dashboard.app.test_client()
    dashboard._WARS_CACHE.update(value=None, ts=0.0, db_id=None)
    dashboard._OWNERSHIP_CACHE.update(value=None, ts=0.0, db_id=None)


def css_rule(html, selector):
    match = re.search(re.escape(selector) + r"\{([^}]*)\}", html)
    assert match, selector
    return match.group(1)


def test_app_renders_with_slick_layout(dash):
    _d, client = dash
    resp = client.get("/app")
    assert resp.status_code == 200
    html = resp.get_data(as_text=True)
    # Optimization budget from dda1414 still holds.
    assert len(html) < 120_000
    assert "api/map/geometry" in html  # lazy geometry intact
    for marker in ('id="notices"', 'id="ticker-text"',
                   'class="map-controls"', 'class="panel-head"',
                   'class="panel-body"', "aria-expanded",
                   "Terms of Service", "Privacy Policy"):
        assert marker in html, marker
    # Ticker JS writes only its text span, never wiping the
    # legal links that now share the footer row.
    assert 'getElementById("ticker").textContent' not in html
    assert 'getElementById("ticker-text").textContent' in html


def test_no_absolute_close_toast_or_login_over_text():
    html = template("activity.html")
    for selector in (".close", "#toast"):
        assert "position:absolute" not in css_rule(html, selector), \
            selector
    assert not re.search(
        r"#login-notice[^{]*\{[^}]*position:absolute", html)
    # Close buttons are in sticky header flow, 40px targets.
    head = css_rule(html, ".panel-head")
    assert "position:sticky" in head and "display:flex" in head
    close = css_rule(html, ".close")
    assert "width:40px" in close and "height:40px" in close
    # Banners are layout rows that push the stage down, with
    # internal scroll for long messages.
    assert "grid-template-rows:auto auto minmax(0,1fr) auto" in html
    banner = css_rule(html, "#login-notice,#toast")
    assert "display:flex" in banner
    assert "max-height:32dvh" in banner
    assert "overflow-y:auto" in banner
    assert 't.style.display="flex"' in html


def test_topbar_wraps_and_menu_is_not_clipped():
    html = template("activity.html")
    top = css_rule(html, "#top")
    assert "flex-wrap:wrap" in top
    assert "overflow:hidden" not in top  # used to clip More menu
    menu = css_rule(html, ".site-nav .menu")
    assert "overflow-y:auto" in menu
    assert "max-height:min(70dvh,440px)" in menu
    assert "calc(100vw - 16px)" in menu
    # The .link code input stays usable on tablet/mobile.
    assert ".auth input{display:none}" not in html
    assert "user-scalable=no" not in html
    assert "viewport-fit=cover" in html
    assert "env(safe-area-inset-bottom)" in html


def test_panels_scroll_internally_above_zoom_strip():
    html = template("activity.html")
    panel = css_rule(html, ".panel")
    assert "overflow-y:auto" in panel
    assert "overflow-x:hidden" in panel
    assert "overscroll-behavior:contain" in panel
    # Reserved strip: panels end 92px above the stage bottom,
    # the zoom/legend bar lives in that strip.
    assert "max-height:calc(100% - 92px)" in panel
    controls = css_rule(html, ".map-controls")
    assert "position:absolute" in controls
    assert "max-width:calc(100% - 24px)" in controls
    zoom = css_rule(html, ".zoom button")
    assert "width:44px" in zoom and "height:44px" in zoom
    legend = css_rule(html, "#legend")
    assert "text-overflow:ellipsis" in legend
    assert "min-width:0" in legend
    # Mobile bottom sheets also stop above the bar.
    assert "bottom:76px" in html
    assert "max-height:calc(100% - 88px)" in html


def test_panel_exclusivity_where_panels_would_stack():
    html = template("activity.html")
    # Nation (12+320) + gap = Command Centre left edge; the
    # centre (560) + wars panel (300) only fit side by side
    # from ~1228px up, below that opening it closes wars.
    assert 344 + 560 + 12 + 300 <= 1228
    assert "innerWidth<=900" in html
    assert 'id==="commands-panel"&&innerWidth<=1228' in html
    assert "syncPanelToggles" in html
    assert 'setAttribute("aria-expanded"' in html


def test_touch_targets_focus_and_motion():
    html = template("activity.html")
    for selector in (".site-nav a,.site-nav summary",
                     ".auth a,.auth button", ".chips button",
                     ".tab-actions button"):
        assert "min-height:40px" in css_rule(html, selector), \
            selector
    assert "min-height:44px" in css_rule(html, ".tabs button")
    focus = css_rule(
        html,
        "button:focus-visible,a:focus-visible,"
        "summary:focus-visible,input:focus-visible,"
        "select:focus-visible")
    assert "outline:2px solid" in focus
    assert "@media(prefers-reduced-motion:reduce)" in html
    assert "@keyframes panel-in" in html
    assert "transition:background-color .15s" in html
    for width in ("1400px", "1280px", "1024px", "900px",
                  "640px", "480px"):
        assert f"@media(max-width:{width})" in html, width
    # Long names/numbers wrap instead of blowing out grids.
    assert "grid-template-columns:minmax(0,1fr) minmax(0,1fr)" \
        in html
    assert "overflow-wrap:anywhere" in html
    # Stage resize (banner/topbar wrap) redraws the canvas.
    assert "ResizeObserver" in html
    # Tooltip clamps by its real size, under the panels.
    assert "tip.offsetWidth" in html
    assert "z-index:3" in css_rule(html, "#tooltip")


def test_map_page_panel_scrolls_close_in_flow(dash):
    _d, client = dash
    resp = client.get("/map")
    assert resp.status_code == 200
    html = resp.get_data(as_text=True)
    panel = css_rule(html, "#panel")
    assert "max-height:calc(100% - 28px)" in panel
    assert "overflow-y:auto" in panel
    assert "overscroll-behavior:contain" in panel
    close = css_rule(html, "#panel-close")
    assert "position:absolute" not in close  # was over the flag
    assert "width:40px" in close and "height:40px" in close
    assert 'class="panel-head"' in html
    assert "position:sticky" in css_rule(html, "#panel .panel-head")
    tooltip = css_rule(html, "#tooltip")
    assert "white-space:nowrap" not in tooltip
    assert "max-width:min(260px,calc(100% - 16px))" in tooltip
    assert "min-height:40px" in css_rule(html, ".toolbar button")


def test_dashboard_templates_no_overlay_text():
    nav = template("_nav.html")
    assert "overflow-x:clip" in nav
    assert "a:focus-visible" in nav
    assert "min-height:40px" in css_rule(nav, ".nb-back")
    war = template("war_detail.html")
    overlay = css_rule(war, ".overlay.top")
    assert "flex-wrap:wrap" in overlay
    assert "min-height:40px" in css_rule(
        war, ".controls button,.controls select")
    assert "minmax(0,1fr) auto minmax(0,1fr)" in war
    roadmap = template("roadmap.html")
    assert "minmax(min(290px,100%),1fr)" in roadmap
    index = template("index.html")
    assert "overflow-x: clip" in index
    assert "a:focus-visible" in index
    assert "min-height: 40px" in index


@pytest.mark.skipif(shutil.which("node") is None,
                    reason="node not available")
@pytest.mark.parametrize("name", ["activity.html", "map.html"])
def test_template_js_parses(name, tmp_path):
    html = template(name)
    scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
    assert scripts
    for i, script in enumerate(scripts):
        script = re.sub(r"\{\{.*?\}\}", "null", script, flags=re.S)
        script = script.replace("{% raw %}", "") \
                       .replace("{% endraw %}", "")
        path = tmp_path / f"{name}.{i}.js"
        path.write_text(script, encoding="utf-8")
        result = subprocess.run(
            ["node", "--check", str(path)],
            capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
