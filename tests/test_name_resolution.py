"""Nation-name resolution: distinctive token beats polity words.

Regression: typing "kingdom of prussia" / "kingdom of italy"
resolved to Republic of Genoa, because bare "kingdom" was a
unique prefix of the old alias "kingdom of tamar" (-> Genoa) and
several commands only passed the first word to the resolver.
"""
import pytest

from bot import bot_countries as bc
from bot import bot_reactions as br


class _DB:
    def get_all_civilizations(self):
        return [{"name": name, "user_id": f"bot:{i}",
                 "is_bot": True, "bot_tier": tier}
                for i, (name, tier, _home, _color)
                in enumerate(bc.ROSTER)]


DB = _DB()
NAMES = [name for name, _t, _h, _c in bc.ROSTER]


def _short(name):
    return " ".join(bc._distinctive_tokens(name))


@pytest.mark.parametrize("name", NAMES)
def test_every_historic_bot_full_name_resolves_to_itself(name):
    for query in (name, name.lower(), name.upper()):
        civ = bc.find_bot_by_name(DB, query)
        assert civ is not None and civ["name"] == name, query


@pytest.mark.parametrize("name", NAMES)
def test_every_historic_bot_short_name_resolves_to_itself(name):
    civ = bc.find_bot_by_name(DB, _short(name))
    assert civ is not None and civ["name"] == name, _short(name)


def test_reported_bug_exactly():
    assert bc.find_bot_by_name(
        DB, "kingdom of prussia")["name"] == "Kingdom of Prussia"
    assert bc.find_bot_by_name(
        DB, "kingdom of italy")["name"] == "Kingdom of Italy"
    assert bc.find_bot_by_name(
        DB, "republic of genoa")["name"] == "Republic of Genoa"
    assert bc.find_bot_by_name(
        DB, "genoa")["name"] == "Republic of Genoa"
    # Distinctive token wins even with the wrong polity word.
    assert bc.find_bot_by_name(
        DB, "kingdom of genoa")["name"] == "Republic of Genoa"
    assert bc.find_bot_by_name(
        DB, "republic of prussia")["name"] == "Kingdom of Prussia"


@pytest.mark.parametrize("query", [
    "kingdom", "kingdom of", "republic", "republic of", "empire",
    "emirate", "duchy", "sultanate", "of", "the", "union",
    "commonwealth",
])
def test_generic_polity_words_never_pick_a_nation(query):
    assert bc.find_bot_by_name(DB, query) is None
    assert bc.resolve_target(DB, query) == (None, None)
    assert br.resolve_target_arg(DB, query) is None


def test_ambiguous_suggestions_list_candidates():
    kingdoms = bc.suggest_names(DB, "kingdom")
    assert kingdoms and all(
        n.startswith("Kingdom") for n in kingdoms)
    assert "Republic of Genoa" not in kingdoms
    empires = bc.suggest_names(DB, "empire")
    assert empires and all(n.endswith("Empire") for n in empires)


def test_old_aliases_still_resolve():
    assert bc.find_bot_by_name(DB, "brickistan")["name"] == \
        "Kingdom of Prussia"
    assert bc.find_bot_by_name(DB, "brick")["name"] == \
        "Kingdom of Prussia"
    assert bc.find_bot_by_name(DB, "kingdom of tamar")["name"] == \
        "Republic of Genoa"


@pytest.mark.parametrize("name", NAMES)
def test_all_command_funnels_resolve(name):
    """ally/pact-invite (_pair_civs), attack/declare/tactics
    (military _resolve_target), scout, propaganda/hyperitems and
    espionage all funnel through resolve_target /
    resolve_target_arg / find_bot_by_name."""
    for query in (name, name.lower(), _short(name)):
        target_id, civ = bc.resolve_target(DB, query)
        assert civ is not None and civ["name"] == name, query
        resolved = br.resolve_target_arg(DB, query)
        assert resolved is not None
        assert resolved.civ["name"] == name, query


@pytest.mark.parametrize("text,want,rest", [
    ("Kingdom of Prussia Iron Pact", "Kingdom of Prussia",
     "Iron Pact"),                       # .ally <nation> <pact>
    ("kingdom of italy", "Kingdom of Italy", ""),
    ("Kingdom of Italy sea blockade", "Kingdom of Italy",
     "sea blockade"),                    # .tactics <nation> <opts>
    ("Republic of Genoa", "Republic of Genoa", ""),
    ("Prussia Iron Pact", "Kingdom of Prussia", "Iron Pact"),
])
def test_match_name_prefix_for_multiword_commands(text, want, rest):
    civ, leftover = bc.match_name_prefix(DB, text)
    assert civ is not None and civ["name"] == want
    assert leftover == rest


@pytest.mark.parametrize("text", [
    "kingdom iron", "kingdom of", "republic iron pact",
])
def test_match_name_prefix_never_matches_polity_word(text):
    civ, _rest = bc.match_name_prefix(DB, text)
    assert civ is None


class _DupDB:
    """Live bug 2027-01-02: Mexican Empire declared on the HARD
    Soviet Union, then `.attack soviet union 10` said not at war.
    Two civs share the name and get_all_civilizations() sorts by
    last_active, so the exact-name pick flipped between calls."""
    def __init__(self, order):
        self._civs = order
        self._wars = [{"attacker_id": "111",  # Mexican Empire
                       "defender_id": "bot:soviet-union",
                       "result": "ongoing"}]
    def get_all_civilizations(self):
        return list(self._civs)
    def get_wars(self, user_id=None, status="ongoing",
                 resolve_names=True):
        return list(self._wars)


_BOT_SOVIET = {"name": "Soviet Union", "user_id": "bot:soviet-union",
               "is_bot": True, "bot_tier": "hard",
               "owned_territories": ["Russia", "Ukraine"]}
_DUP_SOVIET = {"name": "Soviet Union", "user_id": "999",
               "is_bot": False, "owned_territories": ["Russia"]}


def test_declare_then_attack_same_soviet_union_any_order():
    for order in ([_BOT_SOVIET, _DUP_SOVIET],
                  [_DUP_SOVIET, _BOT_SOVIET]):
        db = _DupDB(order)
        # .declare Soviet Union and .attack soviet union 10
        # (level token stripped by parse / resolver retry)
        for query in ("Soviet Union", "soviet union",
                      "soviet union 10"):
            tid, civ = bc.resolve_target(
                db, query, for_user_id="111")
            assert tid == "bot:soviet-union", (order, query)
            assert civ["bot_tier"] == "hard"
        # Even without a caller, the pick is deterministic:
        # the bot, never whichever was last_active.
        assert bc.find_bot_by_name(
            db, "Soviet Union")["user_id"] == "bot:soviet-union"


def test_attack_level_parsing_multiword():
    from bot import battle_tactics as bt
    tokens, level, tactic = bt.parse_attack_args(
        "soviet union 10".split())
    assert tokens == ["soviet", "union"] and level == 10
