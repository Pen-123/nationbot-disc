import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))


def test_legal_content_covers_key_points():
    from bot.legal import TOS_SECTIONS, PP_SECTIONS
    tos = " ".join(p for _, ps in TOS_SECTIONS for p in ps).lower()
    pp = " ".join(p for _, ps in PP_SECTIONS for p in ps).lower()
    for needle in ("virtual", "no real", "discord", "ban",
                   "minimum age"):
        assert needle in tos, needle
    for needle in ("discord user id", "turso", "cookie",
                   "never sell", "cloudflare", "delete"):
        assert needle in pp, needle


def test_tos_pp_routes_render():
    os.environ.setdefault("DATABASE_BACKEND", "sqlite")
    from web.dashboard import app
    c = app.test_client()
    for path, needle in (("/tos", b"Terms of Service"),
                         ("/pp", b"Privacy Policy"),
                         ("/terms", b"Terms of Service"),
                         ("/privacy", b"Privacy Policy")):
        r = c.get(path)
        assert r.status_code == 200, (path, r.status_code)
        assert needle in r.data
        assert b'href="/tos"' in r.data and b'href="/pp"' in r.data


def test_commands_and_slash_registered():
    from bot.slash_commands import SLASH_GROUPS as GROUPS
    assert "tos" in GROUPS["info"][1] and "pp" in GROUPS["info"][1]
    assert len(GROUPS["info"][1]) <= 25
    src = open(os.path.join(os.path.dirname(__file__), "..",
                            "bot", "commands", "basic.py")).read()
    assert "name='tos'" in src and "name='pp'" in src
    assert "/tos" in src and "/pp" in src


def test_activity_footer_links():
    tpl = open(os.path.join(os.path.dirname(__file__), "..",
                            "web", "templates",
                            "activity.html")).read()
    assert "../../tos" in tpl and "../../pp" in tpl
