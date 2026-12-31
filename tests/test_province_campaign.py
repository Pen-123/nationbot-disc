"""Province campaign: strategy gate, meter, story, render, film."""
from bot import province_campaign as pc


class FakeDoc:
    def __init__(self, store, key):
        self.store, self.key = store, key
    @property
    def exists(self):
        return self.key in self.store
    def get(self):
        return self
    def to_dict(self):
        return dict(self.store.get(self.key) or {})
    def set(self, data):
        self.store[self.key] = dict(data)


class FakeCollection:
    def __init__(self, store):
        self.store = store
    def document(self, key):
        return FakeDoc(self.store, key)


class FakeClient:
    def __init__(self):
        self.store = {}
    def collection(self, name):
        return FakeCollection(self.store.setdefault(name, {}))


class FakeDB:
    def __init__(self):
        self.client = FakeClient()


def test_island_needs_naval_strategy():
    prof = pc.province_profile(
        "Cyprus", ["Turkey"], ["Cyprus"], ships=5, planes=0,
        soldiers=1000, defender_soldiers=500)
    ok, msg = pc.strategy_gate(prof, "direct_assault")
    assert not ok and "will not work" in msg
    ok, _ = pc.strategy_gate(prof, "naval_landing")
    assert ok
    ok, msg = pc.strategy_gate(prof, None)
    assert not ok and "No direct strategy" in msg


def test_mountain_rejects_blitz_accepts_guerrilla():
    prof = pc.province_profile(
        "Nepal", ["India"], ["Nepal", "Bhutan"], ships=0,
        planes=0, soldiers=800, defender_soldiers=800)
    assert not pc.strategy_gate(prof, "blitz_breakthrough")[0]
    assert pc.strategy_gate(prof, "guerrilla_infiltration")[0]


def test_meter_min_four_wins_and_final_gate():
    progress = 0
    for _ in range(3):
        progress, delta = pc.advance_meter(
            progress, won=True, margin=3.0, level=10,
            strategy_score=1.1)
        assert delta <= 25
    assert progress < 100
    # Weak win at final stage stalls short of capture.
    stalled, _ = pc.advance_meter(
        80, won=True, margin=1.01, level=3, strategy_score=0.9)
    assert stalled < 100
    final, _ = pc.advance_meter(
        80, won=True, margin=1.5, level=8, strategy_score=1.0)
    assert final == 100
    regressed, delta = pc.advance_meter(
        50, won=False)
    assert regressed == 40 and delta == -10
    # Repeat adaptation.
    _, fresh = pc.advance_meter(0, won=True, margin=1.3, level=5,
                                repeat=0)
    _, adapted = pc.advance_meter(0, won=True, margin=1.3, level=5,
                                  repeat=3)
    assert adapted < fresh


def test_record_offensive_persists_and_stories():
    db = FakeDB()
    result = None
    for _ in range(4):
        result = pc.record_offensive(
            db, "1", "2", "France", won=True, margin=2.0,
            level=9, strategy="direct_assault",
            strategy_score=1.0, attacker_name="Spain",
            defender_name="Francia")
    assert result["captured"] and result["after"] == 100
    assert "Stage 100%" in result["story"]
    loaded = pc.load_campaign(db, "1", "2", "France")
    assert loaded["progress"] == 100 and len(loaded["history"]) == 4
    assert "100%" in pc.meter_bar(100)


def test_render_and_war_film_smoke():
    png = pc.render_province_png(
        "France", "Spain", "Francia", 50,
        strategy="direct_assault", story="Half contested.")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    db = FakeDB()
    pc.record_offensive(db, "1", "2", "France", won=True,
                        margin=2.0, level=9,
                        strategy="direct_assault",
                        attacker_name="Spain", defender_name="Francia")
    camp = pc.load_campaign(db, "1", "2", "France")
    data, filename, kind = pc.render_war_film(
        [camp], attacker="Spain", defender="Francia")
    assert data and filename.endswith((".mp4", ".gif"))
    assert kind in ("mp4", "gif")


def test_profile_legacy_country_expands_to_states():
    # Pre-state-provinces ownership ("France"/"Spain") must still
    # find the land border through the subdivided states.
    p = pc.province_profile("Spain", ["France"], ["Spain"],
                            soldiers=500, defender_soldiers=200)
    assert p["bordering"] and p["land_fronts"]
    assert p["recommended"] is not None
    far = pc.province_profile("Spain", ["Poland"], ["Spain"],
                              soldiers=500, defender_soldiers=200)
    assert not far["bordering"] and far["recommended"] is None


def test_stuck_92_repeated_weak_wins_eventually_capture():
    # Regression: 92% stage-75, weak wins (margin<1.12, level<7)
    # used to gain 0 forever (92 -> 92). Every win now gains
    # at least +2 and repeated wins capture.
    db = FakeDB()
    camp = pc.load_campaign(db, "1", "2", "France")
    camp["progress"] = 92.0
    pc.save_campaign(db, camp)
    seen = [92.0]
    result = None
    for _ in range(6):
        result = pc.record_offensive(
            db, "1", "2", "France", won=True, margin=1.01,
            level=3, strategy="direct_assault",
            strategy_score=0.9, attacker_name="Spain",
            defender_name="Francia")
        assert result["delta"] >= 2.0, result
        assert result["after"] > seen[-1]
        seen.append(result["after"])
        if result["captured"]:
            break
    assert result["captured"] and result["after"] == 100
    assert len(seen) <= 6  # 92 -> 94 -> 96 -> 98 -> 100
    # Pure meter: same guarantee without persistence.
    progress, wins = 92.0, 0
    for _ in range(6):
        new, delta = pc.advance_meter(
            progress, won=True, margin=1.0, level=1,
            final_stage_wins=wins)
        assert delta >= 2.0
        progress, wins = new, wins + 1
        if progress >= 100:
            break
    assert progress == 100


def test_final_stage_note_explains_requirements():
    db = FakeDB()
    camp = pc.load_campaign(db, "1", "2", "France")
    camp["progress"] = 92.0
    pc.save_campaign(db, camp)
    result = pc.record_offensive(
        db, "1", "2", "France", won=True, margin=1.01, level=3,
        strategy="direct_assault", attacker_name="Spain",
        defender_name="Francia")
    assert result["after"] == 94.0
    assert result["note"] and "1.12" in result["note"]
    assert "level 7" in result["note"]
    assert result["note"] in result["story"]


def test_stuck_100_campaign_resolves_capture():
    # Regression: 100% stage-100, 100 -> 100, province not taken
    # (AI-agent campaigns never called conquer_territory).
    class DB(FakeDB):
        def __init__(self):
            super().__init__(); self.calls = []
        def conquer_territory(self, victor, loser, prov,
                              expected_owner_id="__loser__"):
            self.calls.append((victor, loser, prov, expected_owner_id))
            return expected_owner_id == "__any__"  # owner check fails
    db = DB()
    camp = pc.load_campaign(db, "1", "2", "Norway")
    camp["progress"] = 100.0; camp["captured"] = True
    pc.save_campaign(db, camp)
    result = pc.record_offensive(
        db, "1", "2", "Norway", won=True, margin=1.01, level=3,
        strategy="direct_assault", attacker_name="Soviet Union",
        defender_name="Free Norge")
    assert result["before"] == 100 and result["after"] == 100
    assert result["captured"] and "Norway captured" in result["story"]
    assert pc.resolve_capture(db, "1", "2", "Norway") is True
    assert db.calls[-1][3] == "__any__"
