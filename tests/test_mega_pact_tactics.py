import asyncio
from bot import pacts
from bot.database import Database
from bot.tactics import FORMATIONS, parse_tactics_options, plan_offense
from bot.tactics_menu import TacticsMenuView, LEVEL_CHOICES, BATTLE_TACTICS
from conftest import FakeFirestoreClient
from test_integration_local import make_civ

def _db():
    c=FakeFirestoreClient(); db=Database(client=c, cache_ttl=0)
    make_civ(c,111,"Killerland",soldiers=5000,gold=9000,territories=("France",))
    make_civ(c,222,"Leaderland",soldiers=100,gold=100,territories=("Spain",))
    make_civ(c,333,"Memberland",soldiers=200,gold=100,territories=("Italy",))
    return c,db

def test_seize_leadership_human_kills_bot_or_human_leader():
    c,db=_db()
    pact=pacts.create_pact(db,"NATO","222")
    pacts.add_member(db,pact,"333")
    text=pacts.seize_leadership(db,"111","222")
    assert text and "seized leadership" in text
    pact=pacts.pact_for(db,"111")
    assert pact["leader_id"]=="111" and "222" not in pact["members"]
    assert "333" in pact["members"]

def test_seize_noop_nonleader():
    c,db=_db(); pact=pacts.create_pact(db,"NATO","222")
    pacts.add_member(db,pact,"333")
    assert pacts.seize_leadership(db,"111","333") is None

def test_aid_parse_and_transfer():
    assert pacts.parse_aid_args("NATO 1000 200")==("NATO",1000,200)
    assert pacts.parse_aid_args("Central Powers gold=500 soldiers=50")==("Central Powers",500,50)
    c,db=_db()
    ok,text=pacts.send_aid(db,"111","333",1000,200)
    assert ok
    assert db.get_civilization("111")["resources"]["gold"]==8000
    assert db.get_civilization("333")["military"]["soldiers"]==400
    ok,_=pacts.send_aid(db,"111","333",999999,0); assert not ok

def test_new_formations_and_battle_tactic_parse():
    for k in ("shock","infiltration","guerrilla_war","wolfpack","minefield","carpet","interdiction"):
        assert k in FORMATIONS
    assert parse_tactics_options("land shock battle=flank")["battle_tactic"]=="flank"
    assert LEVEL_CHOICES==list(range(1,11)) and len(BATTLE_TACTICS)==7

def test_menu_rows_and_options():
    plan={"chosen_formation":{"key":"shock","name":"Shock","feasible":True},
          "formation_options":[],"level":5,"recommended_level":5,"campaign":{}}
    async def plan_fn(st,refetch): return plan
    view=TacticsMenuView(1,{"domain":"land","formation":"shock","level":5},plan,plan_fn,lambda p,s:None,lambda i,s,p:None)
    rows={}
    for item in view.children: rows.setdefault(item.row,[]).append(item)
    assert max(rows)<=4
    selects=[i for i in view.children if hasattr(i,"options")]
    assert any(len(s.options)==10 for s in selects)  # levels
    assert any(len(s.options)==7 for s in selects)   # battle tactics
    asyncio.run(view.apply(battle_tactic="blitz"))
    assert view.state["battle_tactic"]=="blitz"
