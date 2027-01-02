"""Huge-nation tactics province picker (200+ provinces).

Regression: province select was provinces[:25] with no paging or
search, so a nation owning everything made most provinces
unpickable in .tactics.
"""
import asyncio

from bot import province_campaign as pc
from bot.tactics import parse_tactics_options
from bot.tactics_menu import TacticsMenuView


def _entries(n=250):
    entries = [{"province": f"Province {i:03d}", "progress": 0,
                "bordering": False, "capital": False,
                "coastal": i % 5 == 0, "fronts": 0,
                "hint": "plains"} for i in range(n)]
    entries[200].update(bordering=True, fronts=3, progress=50)
    entries[201].update(bordering=True, fronts=1)
    entries[202].update(capital=True, coastal=True)
    entries[203].update(province="Moscow Oblast")
    entries[204].update(province="New York")
    return entries


def test_sort_fronts_capital_coastal_first():
    ordered = pc.sort_province_entries(_entries())
    assert ordered[0]["province"] == "Province 200"  # 3 fronts
    assert ordered[1]["province"] == "Province 201"  # bordering
    names = [e["province"] for e in ordered]
    assert names.index("Province 202") < names.index("Province 001")
    assert len(ordered) == 250  # nothing truncated


def test_filter_and_partial_search():
    entries = _entries()
    assert [e["province"] for e in pc.filter_province_entries(
        entries, query="mosc")] == ["Moscow Oblast"]
    assert [e["province"] for e in pc.filter_province_entries(
        entries, query="new yor")] == ["New York"]
    fronts = pc.filter_province_entries(entries, filter_name="front")
    assert {e["province"] for e in fronts} == {
        "Province 200", "Province 201"}
    cap = pc.filter_province_entries(entries, filter_name="capital")
    assert [e["province"] for e in cap] == ["Province 202"]
    prog = pc.filter_province_entries(entries,
                                      filter_name="progress")
    assert [e["province"] for e in prog] == ["Province 200"]


def test_resolve_partial_province_query():
    names = [e["province"] for e in _entries()]
    assert pc.resolve_province_query(names, "moscow_oblast") == \
        "Moscow Oblast"
    assert pc.resolve_province_query(names, "new_yor") == "New York"
    assert pc.resolve_province_query(names, "province 249") == \
        "Province 249"
    assert pc.resolve_province_query(names, "atlantis") is None
    assert pc.resolve_province_query(names, "") is None


def test_text_province_partial_kept_for_resolution():
    out = parse_tactics_options("province=new_yor strategy=siege")
    assert out["province"] == "new yor"
    assert pc.resolve_province_query(["New York", "Boston"],
                                     out["province"]) == "New York"


def _view(entries):
    plan = {"level": 5, "recommended_level": 5,
            "chosen_formation": {"key": "concentrated",
                                 "domain": "land",
                                 "name": "Concentrated",
                                 "feasible": True},
            "formation_options": [],
            "campaign": {"provinces": entries,
                         "province_total": len(entries),
                         "strategies": [], "gate_ok": True}}
    state = {"domain": "land", "formation": None, "level": 5,
             "province": entries[0]["province"], "strategy": None}
    return TacticsMenuView(1, state, plan,
                           lambda s, r: plan,
                           lambda p, s: None,
                           lambda i, s, p: None)


def test_menu_pages_all_250_within_25_cap():
    view = _view(_entries())
    seen = set()
    for page in range(view.prov_page_count()):
        view.prov_page = page
        options = view.province_options()
        assert len(options) <= 25
        seen.update(o.value for o in options
                    if not o.value.startswith("__prov_"))
    assert len(seen) == 250  # every province reachable by paging
    view.prov_page = 0
    values = [o.value for o in view.province_options()]
    assert "__prov_next__" in values
    assert "__prov_search__" in values
    assert "__prov_filter__" in values


def test_menu_search_and_filter_narrow_list():
    view = _view(_entries())
    view.prov_query = "mosc"
    options = view.province_options()
    assert "Moscow Oblast" in [o.value for o in options]
    assert "__prov_clear__" in [o.value for o in options]
    view.prov_query, view.prov_filter = "", "front"
    picked = [o.value for o in view.province_options()
              if not o.value.startswith("__prov_")]
    assert set(picked) == {"Province 200", "Province 201"}
    view.prov_query = "zzzz"
    assert "__prov_clear__" in [
        o.value for o in view.province_options()]


def test_app_picker_search_markup_present():
    html = open("web/templates/activity.html").read()
    assert "Search province (partial ok)" in html
    assert "provFilter" in html and "fronts first" in html
