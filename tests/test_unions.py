"""Union flow: unite -> accept/decline -> shared state -> leave."""
import asyncio
from datetime import datetime, timedelta, timezone

from bot.commands.basic import BasicCommands
from bot.commands.map_cog import MapCog
from bot.commands.unions import UnionCommands, UnionProposalView
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import FakeBot, FakeCtx, FakeMessage, FakeUser, make_civ


class Member(FakeUser):
    def __init__(self, uid, name=None):
        super().__init__(uid, name)
        self.mention = f"<@{uid}>"
        self.dms = []

    async def send(self, content=None, **kwargs):
        self.dms.append(content)
        return FakeMessage()


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    make_civ(client, 111, "Testland", gold=10000, citizens=1000,
             soldiers=500, territories=("France", "Germany"))
    make_civ(client, 222, "Other Empire", gold=3000, citizens=600,
             soldiers=100, territories=("Spain",))
    for province, owner in [("France", "111"), ("Germany", "111"),
                            ("Spain", "222")]:
        client.seed("territories", province, {"owner_id": owner})
    bot = FakeBot(db)
    bot.get_user = lambda uid: Member(uid)
    return client, db, bot


def _ctx(uid, name="Tester"):
    ctx = FakeCtx(Member(uid, name))
    ctx.guild = type("G", (), {"name": "Test Guild"})()
    return ctx


def test_unite_accept_shared_state_then_leave_and_reunite():
    client, db, bot = _world()
    cog = UnionCommands(bot)
    basic = BasicCommands(bot)
    a, b = Member(111, "A"), Member(222, "B")

    async def run():
        ctx_a, ctx_b = _ctx(111, "A"), _ctx(222, "B")
        await cog.unite.callback(cog, ctx_a, b, new_country="Test Union")
        assert "Union proposal" in ctx_a.sent[-1]["embed"].title
        assert ctx_a.sent[-1]["view"] is not None
        assert b.dms and "proposed uniting" in b.dms[0]
        # Duplicate proposal blocked either direction.
        await cog.unite.callback(cog, ctx_a, b, new_country="Again")
        assert "already a pending" in ctx_a.sent[-1]["content"]
        # Requester cannot accept their own proposal.
        await cog.accept_unite.callback(cog, ctx_a)
        assert "no pending union request" in ctx_a.sent[-1]["content"]
        # Target accepts without needing the request id.
        await cog.accept_unite.callback(cog, ctx_b)
        assert "is born" in ctx_b.sent[-1]["content"]

        for uid in ("111", "222"):
            civ = db.get_civilization(uid)
            assert civ["name"] == "Test Union"
            assert civ["union"]["members"] == ["111", "222"]
            assert civ["resources"]["gold"] == 13000  # shared, not doubled
            assert civ["military"]["soldiers"] == 600
        assert db.get_civilization("111")["original_union_name"] == "Testland"
        assert db.get_civilization("222")["original_union_name"] == "Other Empire"
        # Merged view does not double-count on repeated reads.
        for _ in range(3):
            merged = bot.civ_manager.get_civilization("111")
            assert merged["resources"]["gold"] == 13000
            assert merged["population"]["citizens"] == 1600
        # Already-in-union guard.
        await cog.unite.callback(cog, ctx_a, b, new_country="Nope")
        assert "already in a union" in ctx_a.sent[-1]["content"]
        # Map: one union identity with all three provinces.
        ownership = MapCog(bot).get_ownership_data(force=True)
        assert len(ownership) == 1
        info = next(iter(ownership.values()))
        assert info["name"] == "Test Union"
        assert sorted(info["provinces"]) == ["France", "Germany", "Spain"]
        # .color in a union is union-wide.
        await basic.set_color.callback(basic, ctx_b, "purple")
        assert "union-wide" in ctx_b.sent[-1]["content"]
        assert db.get_civilization("111")["map_color"] == "#862e9c"
        assert db.get_civilization("222")["map_color"] == "#862e9c"
        # Status shows the union for both.
        for ctx in (ctx_a, ctx_b):
            await cog.status.callback(cog, ctx)
            assert "Test Union" in ctx.sent[-1]["embed"].title

        # Leave: 500 fine, equal split, names restored, union dissolved.
        await cog.leave_union.callback(cog, ctx_a)
        assert "dissolved" in ctx_a.sent[-1]["content"]
        civ_a, civ_b = db.get_civilization("111"), db.get_civilization("222")
        assert civ_a["union"] is None and civ_b["union"] is None
        assert civ_a["name"] == "Testland"
        assert civ_b["name"] == "Other Empire"
        # 13000 total - 500 fine, split equally.
        assert civ_a["resources"]["gold"] + civ_b["resources"]["gold"] == 12500
        assert civ_a["military"]["soldiers"] == 300
        assert civ_b["military"]["soldiers"] == 300
        assert civ_a["population"]["citizens"] == 800
        assert civ_b["population"]["citizens"] == 800

        # Re-unite after leaving works.
        await cog.unite.callback(cog, ctx_a, b, new_country="Round Two")
        await cog.accept_unite.callback(cog, ctx_b)
        assert "is born" in ctx_b.sent[-1]["content"]
        assert db.get_civilization("111")["name"] == "Round Two"

    asyncio.run(run())


def test_unite_guards_self_and_no_civ():
    _client, _db, bot = _world()
    cog = UnionCommands(bot)

    async def run():
        ctx = _ctx(111, "A")
        await cog.unite.callback(cog, ctx, Member(111, "A"),
                                 new_country="Self")
        assert "yourself" in ctx.sent[-1]["content"]
        await cog.unite.callback(cog, ctx, Member(999, "Ghost"),
                                 new_country="Ghost Union")
        assert "doesn't have a civilization" in ctx.sent[-1]["content"]
        await cog.unite.callback(cog, ctx)
        assert "Usage" in ctx.sent[-1]["content"]

    asyncio.run(run())


def test_decline_and_expiry_clear_requests():
    client, db, bot = _world()
    cog = UnionCommands(bot)
    a, b = Member(111, "A"), Member(222, "B")

    async def run():
        ctx_a, ctx_b = _ctx(111, "A"), _ctx(222, "B")
        await cog.unite.callback(cog, ctx_a, b, new_country="No Thanks")
        await cog.decline_unite.callback(cog, ctx_b)
        assert "declined" in ctx_b.sent[-1]["content"]
        assert cog._pending_union_requests() == []
        # Expired request cannot be accepted.
        old = (datetime.now(timezone.utc).replace(tzinfo=None)
               - timedelta(hours=25)).isoformat()
        client.seed("union_requests", "old1", {
            "requester_id": "111", "target_id": "222",
            "new_country": "Stale Union", "status": "pending",
            "created_at": old})
        await cog.accept_unite.callback(cog, ctx_b, "old1")
        assert "expired" in ctx_b.sent[-1]["content"]
        assert db.get_civilization("111").get("union") is None

    asyncio.run(run())


def test_proposal_buttons_target_only():
    client, db, bot = _world()
    cog = UnionCommands(bot)
    a, b = Member(111, "A"), Member(222, "B")

    class FakeInteraction:
        def __init__(self, user):
            self.user = user
            self.messages = []
            outer = self

            class Resp:
                async def send_message(self, content=None, **kw):
                    outer.messages.append(content)

                async def edit_message(self, **kw):
                    outer.messages.append("edited")

            class Follow:
                async def send(self, content=None, **kw):
                    outer.messages.append(content)

            self.response = Resp()
            self.followup = Follow()

    async def run():
        ctx_a = _ctx(111, "A")
        await cog.unite.callback(cog, ctx_a, b, new_country="Button Union")
        view = ctx_a.sent[-1]["view"]
        assert isinstance(view, UnionProposalView)
        # Wrong user clicking does nothing.
        stranger = FakeInteraction(Member(999, "Stranger"))
        await view.accept_button.callback(stranger)
        assert "isn't for you" in stranger.messages[0]
        assert db.get_civilization("111").get("union") is None
        # Target clicking accepts.
        target = FakeInteraction(b)
        await view.accept_button.callback(target)
        assert any("is born" in (m or "") for m in target.messages)
        assert db.get_civilization("222")["name"] == "Button Union"

    asyncio.run(run())
