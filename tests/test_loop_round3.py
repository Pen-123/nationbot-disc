"""Loop round 3: seasonal resets + i18n (.language) + mobile
dashboard strings. Core logic against the fake Firestore, cog
callbacks with fake ctx, dashboard via Flask test client."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot import i18n, season_reset
from bot.commands.loop_round3 import LoopRound3Cog
from bot.commands.seasons import SeasonsCog, season_info_embed

UTC = timezone.utc
NOW = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)


def make_civ(fake_client, uid, name="Testland", gold=1000,
             soldiers=20, is_bot=False, **extra):
    data = {
        "name": name, "ideology": "democracy", "region": "Europe",
        "resources": {"gold": gold, "food": 1000, "wood": 500,
                      "stone": 500},
        "population": {"citizens": 500, "employed": 250,
                       "happiness": 80, "hunger": 0},
        "military": {"soldiers": soldiers, "spies": 5,
                     "tech_level": 4},
        "territory": {"land_size": 5000},
        "owned_territories": ["Italy"], "bonuses": {},
        "hyper_items": ["Anti-Nuke Shield"],
        "purchased_cards": ["gold_card"], "selected_cards": [],
        "bank": {"balance": 7777,
                 "card": {"tier": "gold", "balance": 123}},
        "loan_credit": {"score": 720, "repaid": 3},
        "language": "ur",
        "victory_achieved": True,
        "last_active": NOW.isoformat(),
    }
    if is_bot:
        data["is_bot"] = True
    data.update(extra)
    fake_client.seed("civilizations", str(uid), data)
    return data


class FakeUser:
    def __init__(self, uid):
        self.id = int(uid)
        self.bot = False


class FakeCtx:
    def __init__(self, uid):
        self.author = FakeUser(uid)
        self.sent = []

    async def send(self, content=None, **kwargs):
        self.sent.append({"content": content, **kwargs})

        class _Msg:
            pass
        return _Msg()


class FakeBot:
    def __init__(self, db):
        self.db = db
        self.owner_id = None

    async def is_owner(self, user):
        return False


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------- seasons
def test_start_info_and_length_clamp(db, fake_client):
    make_civ(fake_client, 1)
    assert season_reset.season_info(db, now=NOW)["status"] == \
        "not_started"
    result = season_reset.start_season(db, 999, now=NOW,
                                       started_by="1")
    assert result["status"] == "started"
    assert result["season_number"] == 1
    assert result["length_days"] == season_reset.MAX_LENGTH_DAYS
    info = season_reset.season_info(db, now=NOW + timedelta(days=1))
    assert info["status"] == "active"
    assert info["seconds_left"] == 89 * 86400
    assert not info["expired"]
    later = season_reset.season_info(
        db, now=NOW + timedelta(days=91))
    assert later["expired"]


def test_end_archives_rewards_titles_soft_reset_preserves_bank(
        db, fake_client):
    make_civ(fake_client, 1, name="Bigland", gold=90000,
             soldiers=900)
    make_civ(fake_client, 2, name="Smalland", gold=100,
             soldiers=10)
    make_civ(fake_client, 3, name="Botland", gold=999999,
             soldiers=9999, is_bot=True)
    fake_client.seed("territories", "Italy",
                     {"owner_id": "1"})
    fake_client.seed("territories", "France",
                     {"owner_id": "3"})
    fake_client.seed("navy", "1", {"frigate": 9})
    season_reset.start_season(db, 30, now=NOW)
    result = season_reset.end_season(
        db, now=NOW + timedelta(days=30), ended_by="admin")
    assert result["status"] == "ended"
    assert result["champion"]["name"] == "Bigland"  # bot unranked
    assert result["participants"] == 2
    assert result["territories_released"] == 2

    archive = season_reset.get_archive(db, 1)
    assert archive["standings"][0]["name"] == "Bigland"
    assert archive["standings"][0]["title"] == \
        "👑 Season Sovereign"
    assert season_reset.list_archives(db)[0]["champion"] == \
        "Bigland"

    civ = fake_client.data["civilizations"]["1"]
    # Starter + champion reward; stats/territory reset.
    assert civ["resources"]["gold"] == \
        500 + season_reset.END_REWARDS[1]["gold"]
    assert civ["population"]["citizens"] == 100
    assert civ["military"] == {"soldiers": 10, "spies": 2,
                               "tech_level": 1}
    assert civ["territory"]["land_size"] == 1000
    assert civ["owned_territories"] == []
    assert civ["victory_achieved"] is False
    # Preserved: bank account + card, credit, cards, language.
    assert civ["bank"] == {"balance": 7777,
                           "card": {"tier": "gold",
                                    "balance": 123}}
    assert civ["loan_credit"]["score"] == 720
    assert civ["purchased_cards"] == ["gold_card"]
    assert civ["hyper_items"] == ["Anti-Nuke Shield"]
    assert civ["language"] == "ur"
    assert civ["season_title"] == "👑 Season Sovereign"
    assert civ["season_wins"] == 1
    assert fake_client.data["navy"]["1"]["frigate"] == 0
    assert fake_client.data["territories"]["Italy"][
        "owner_id"] is None
    # Runner-up title/reward; bot reset with no reward.
    small = fake_client.data["civilizations"]["2"]
    assert small["season_title"] == "🥈 Season Viceroy"
    assert small["resources"]["gold"] == \
        500 + season_reset.END_REWARDS[2]["gold"]
    bot = fake_client.data["civilizations"]["3"]
    assert bot["resources"]["gold"] == 500
    assert "season_title" not in bot

    # Exactly once: repeat end pays/resets nothing again.
    again = season_reset.end_season(db, now=NOW)
    assert again["status"] == "already_ended"
    assert fake_client.data["civilizations"]["1"]["resources"][
        "gold"] == 500 + season_reset.END_REWARDS[1]["gold"]


def test_rollover_start_ends_previous(db, fake_client):
    make_civ(fake_client, 1)
    season_reset.start_season(db, 7, now=NOW)
    result = season_reset.start_season(
        db, 14, now=NOW + timedelta(days=3))
    assert result["season_number"] == 2
    assert result["length_days"] == 14
    assert result["ended_previous"]["status"] == "ended"
    assert season_reset.get_archive(db, 1) is not None
    assert season_reset.season_info(db, now=NOW)[
        "season_number"] == 2


def test_season_cog_info_archive_and_admin_guard(db, fake_client):
    make_civ(fake_client, 1)
    cog = SeasonsCog(FakeBot(db))
    ctx = FakeCtx(1)
    run(cog.season.callback(cog, ctx, "info"))
    embed = ctx.sent[-1]["embed"]
    assert "1" in embed.title  # localized (civ lang=ur)
    assert ctx.sent[-1]["view"] is not None  # buttons
    # Non-admin start/end change nothing.
    run(cog.season.callback(cog, ctx, "start", "30"))
    assert "bot-admin only" in ctx.sent[-1]["content"]
    assert season_reset.season_info(db)["status"] == "not_started"
    run(cog.season.callback(cog, ctx, "archive"))
    assert "No archived seasons" in \
        ctx.sent[-1]["embed"].description


def test_season_info_embed_localized(db, fake_client):
    make_civ(fake_client, 1)
    season_reset.start_season(db, 30, now=NOW)
    info = season_reset.season_info(db, now=NOW)
    rows = season_reset.standings(db)
    embed = season_info_embed(info, rows, lang="ar", viewer_id=1)
    assert i18n.t("ar", "season") in embed.title
    assert embed.footer.text == i18n.t("ar", "soft_reset_note")


# ------------------------------------------------------------- i18n
def test_i18n_strings_complete_and_fallback():
    keys = set(i18n.STRINGS["en"])
    for code in ("ar", "ur", "es"):
        assert set(i18n.STRINGS[code]) == keys, code
    assert i18n.t("ar", "dashboard") != "Dashboard"
    assert i18n.t("xx", "dashboard") == "Dashboard"
    assert i18n.t("en", "missing_key") == "missing_key"
    assert i18n.normalize_language("ar-EG") == "ar"
    assert i18n.normalize_language("Spanish") == "es"
    assert i18n.normalize_language("fr") is None
    assert i18n.is_rtl("ur") and i18n.is_rtl("ar")
    assert not i18n.is_rtl("es")


def test_language_command_buttons_and_set(db, fake_client):
    make_civ(fake_client, 1)
    cog = LoopRound3Cog(FakeBot(db))
    ctx = FakeCtx(1)
    run(cog.language.callback(cog, ctx))
    view = ctx.sent[-1]["view"]
    assert len(view.children) == 4  # en/ar/ur/es buttons
    run(cog.language.callback(cog, ctx, "es"))
    assert "Español" in ctx.sent[-1]["content"]
    assert fake_client.data["civilizations"]["1"][
        "language"] == "es"
    run(cog.language.callback(cog, ctx, "fr"))
    assert "Unknown language" in ctx.sent[-1]["content"]
    assert i18n.set_language(db, "404", "ar")["reason"] == \
        "no_civilization"


# --------------------------------------------------------- dashboard
def test_dashboard_language_picker_rtl_and_mobile():
    from web import dashboard as dash
    client = dash.app.test_client()
    # /updates renders without DB; nav carries picker + strings.
    resp = client.get("/updates?lang=ar")
    assert resp.status_code == 200
    html = resp.get_data(as_text=True)
    assert 'lang="ar"' in html and 'dir="rtl"' in html
    assert i18n.t("ar", "dashboard") in html
    assert 'name="lang"' in html  # picker
    assert "max-width:768px" in html  # mobile CSS
    assert "nb_lang=ar" in resp.headers.get("Set-Cookie", "")
    # Cookie alone keeps the language; bad lang falls back to en.
    resp = client.get("/updates")
    assert 'lang="ar"' in resp.get_data(as_text=True)
    # A bad ?lang= is ignored; the saved cookie still applies.
    resp = client.get("/updates?lang=xx")
    assert 'lang="ar"' in resp.get_data(as_text=True)
    resp = client.get("/updates?lang=es")
    html = resp.get_data(as_text=True)
    assert 'dir="ltr"' in html
    assert i18n.t("es", "world_map") in html
