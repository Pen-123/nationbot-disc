"""Pact war = war with EVERY member of the enemy pact.

Regression: alliance wars rode leader-vs-leader + coalition
auto-join, but members were skipped (no border / bilateral ally
of the enemy leader / puppet of enemy), so e.g. a member could
not attack (or be attacked by) most of the enemy pact, bots only
hit the enemy leader, and peace only truced the leaders.
"""
from bot import alliance_wars as aw
from bot import coalition as coal
from bot import pacts
from bot.database import Database
from conftest import FakeFirestoreClient
from test_integration_local import justify_ready, make_civ


def _world():
    client = FakeFirestoreClient()
    db = Database(client=client, cache_ttl=0)
    # Iron: 111 leader (France), 222 (Belgium), 777 (Netherlands,
    # bilaterally allied to enemy leader 999).
    # Enemy: 999 leader (Germany), 888 (Spain, no border with Iron
    # leader's coalition front check vs Germany? Spain borders
    # France), 666 (Italy).
    for uid, name, terr in [
            (111, "Testland", "France"), (222, "Belgiumland", "Belgium"),
            (777, "Traitorland", "Netherlands"),
            (999, "Enemyland", "Germany"), (888, "Spainland", "Spain"),
            (666, "Italyland", "Italy")]:
        make_civ(client, uid, name, gold=5000, territories=(terr,))
        client.seed("territories", terr, {"owner_id": str(uid)})
    iron = pacts.create_pact(db, "Iron Bloc", "111")
    pacts.add_member(db, iron, "222")
    pacts.add_member(db, iron, "777")
    enemy = pacts.create_pact(db, "Enemy Pact", "999")
    pacts.add_member(db, enemy, "888")
    pacts.add_member(db, enemy, "666")
    client.seed("alliances", "a1", {
        "name": "secret", "leader_id": "777",
        "members": ["777", "999"]})
    return client, db, iron, enemy


def _declare(client, db, iron, enemy):
    justify_ready(client, 111, 999)
    result = aw.declare_alliance_war(db, iron, enemy)
    assert result["status"] == "ok", result
    return result


def test_every_member_at_war_with_every_enemy_member():
    client, db, iron, enemy = _world()
    result = _declare(client, db, iron, enemy)
    # Nobody skipped: pact war pulls in the whole pact.
    assert result["skipped"] == []
    assert set(result["joined"]) == {"222", "777", "888", "666"}
    for a in ("111", "222", "777"):
        for b in ("999", "888", "666"):
            assert coal.war_between(db, a, b) is not None, (a, b)
            assert aw.at_war(db, a, b), (a, b)
    # Same side is not war; same-side friendly fire guard sees it.
    assert coal.war_between(db, "222", "777") is None
    assert coal.same_side(db, "222", "777")
    assert coal.same_side(db, "888", "666")
    # Enemy list for a member = whole enemy pact.
    assert set(aw.enemy_member_ids(db, "222")) == \
        {"999", "888", "666"}


def test_legacy_alliance_war_without_coalition_joins():
    """Wars declared before the fix (members skipped, no coalition
    docs) still count member-vs-member via the alliance doc."""
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    for doc_id in list(client.data.get("coalitions") or {}):
        del client.data["coalitions"][doc_id]
    assert coal.war_between(db, "777", "666") is not None
    assert coal.war_between(db, "222", "888") is not None


def test_new_pact_member_pulled_into_ongoing_pact_war():
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    make_civ(client, 555, "Portland", gold=1000,
             territories=("Portugal",))
    client.seed("territories", "Portugal", {"owner_id": "555"})
    iron = pacts.pact_for(db, "111")
    pacts.add_member(db, iron, "555")
    assert coal.war_between(db, "555", "888") is not None
    assert set(aw.enemy_member_ids(db, "555")) == \
        {"999", "888", "666"}


def test_peace_ends_all_and_truces_every_pair():
    client, db, iron, enemy = _world()
    _declare(client, db, iron, enemy)
    offer = aw.offer_alliance_peace(db, iron)
    assert offer["status"] == "ok", offer
    enemy = pacts.pact_for(db, "999")
    result = aw.decide_alliance_peace(db, enemy, accept=True)
    assert result["status"] == "accepted", result
    for a in ("111", "222", "777"):
        for b in ("999", "888", "666"):
            assert coal.war_between(db, a, b) is None, (a, b)
            assert db.get_active_ceasefire(a, b), (a, b)
