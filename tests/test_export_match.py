"""Pure-function tests for src/export/match.py (no database)."""

from src.export.match import _defence, _progression, _shots, _totals, chain_index, play_endings, tie_rivals
from src.export.config import MATCH_TOTALS

SEQUENCES = [{"sequence_id": "70_away_015"}, {"sequence_id": "70_away_002"}]

# Two chains of play 1 (a shot saved, then the goal on the rebound) and one of play 2.
END = play_endings(
    {"70_away_015": 1, "70_away_016": 1, "70_away_002": 2},
    [{"play_id": 1, "sequence_id": "70_away_015", "json_index": 50.0, "event_id": 50, "goal": False},
     {"play_id": 1, "sequence_id": "70_away_016", "json_index": 60.0, "event_id": 60, "goal": True},
     {"play_id": 2, "sequence_id": "70_away_002", "json_index": 90.0, "event_id": 90, "goal": False}])


def _shot(team_id: int, sequence_id: str | None) -> dict:
    return {
        "team_id": team_id, "player_id": 1, "player_name": "A", "minute": 5,
        "x": 90.0, "y": 30.0, "xg": 0.1, "event_type": "Miss", "blocked": False,
        "headed": False, "right_foot": True, "left_foot": False,
        "shot_play_pattern": "regular_play", "first_time": False, "big_chance": False,
        "goal_mouth_y": None, "goal_mouth_z": None, "sequence_id": sequence_id,
    }


def test_chain_index_points_into_the_shipped_list():
    s = chain_index(SEQUENCES)
    assert s({"sequence_id": "70_away_002"}) == 1
    # A chain under the event floor is not shipped, so there is nothing to open.
    assert s({"sequence_id": "70_away_099"}) is None
    assert s({"sequence_id": None}) is None


def test_only_the_published_teams_shots_link():
    s = chain_index(SEQUENCES)
    shots = _shots([_shot(10, "70_away_015"), _shot(20, "70_away_015")], 10, 20, s)
    assert [shot["s"] for shot in shots] == [0, None]


def test_progression_and_defence_rows_carry_s():
    s = chain_index(SEQUENCES)
    prog = _progression([{
        "event_type": "Carry", "x": 40.0, "y": 30.0, "end_x": 60.0, "end_y": 30.0,
        "xt": 0.02, "vaep_value": 0.0312, "chipped": False, "outcome": "success", "minute": 12, "player_name": "B",
        "sequence_id": "70_away_002", "json_index": 40.0, "event_id": 40,
    }], s, END)
    assert prog[0]["s"] == 1 and prog[0]["minute"] == 12 and prog[0]["player"] == "B"
    assert prog[0]["vaep"] == 0.031 and prog[0]["chipped"] is False

    defence = _defence([{
        "event_type": "Ball recovery", "x": 30.0, "y": 20.0, "outcome": "success",
        "minute": 3, "player_name": "C", "sequence_id": "70_home_001",
        "json_index": 10.0, "event_id": 10,
    }], 35.0, s, END)
    assert defence["actions"][0]["s"] is None
    assert prog[0]["end"] == "shot" and defence["actions"][0]["end"] is None


def test_a_play_ends_in_what_comes_after_the_action():
    at = lambda chain, i: END({"sequence_id": chain, "json_index": float(i), "event_id": i})  # noqa: E731
    # Saved at 50 in the chain, scored at 60 on the rebound: the play is a goal,
    # and the chain a click opens does not show it.
    assert at("70_away_015", 45) == {"end": "goal", "end_later": True}
    # After the last shot, nothing: what it won led nowhere.
    assert at("70_away_016", 61) == {"end": None}
    # The goal's own chain, and one that is not the team's.
    assert at("70_away_016", 55) == {"end": "goal"}
    assert at("70_home_001", 1) == {"end": None} and at(None, 1) == {"end": None}


def test_totals_ship_attempts_only_where_a_row_has_them():
    row = {c: 0.5 for t in MATCH_TOTALS for c in (t.column, t.attempts) if c}
    home = {**row, "crosses_into_box_completed": 3, "crosses_into_box": 12, "xt_for": 1.2345}
    away = {**row, "crosses_into_box_completed": 0, "crosses_into_box": 7}
    totals = {t["key"]: t for t in _totals({1: home, 2: away}, 1, 2)}
    assert totals["crosses_into_box"] == {
        "key": "crosses_into_box", "home": 3, "away": 0, "home_of": 12, "away_of": 7}
    assert totals["xt_created"]["home"] == 1.23
    assert "home_of" not in totals["possession_pct"]


# ── tie_rivals: which action an opponent's event explains ─────────────────────

def _own(json_index: float, player_id: int) -> dict:
    return {"sequence_id": "s", "json_index": json_index, "player_id": player_id}


def _rival(json_index: float, event_type: str, outcome: str, victim_id: int | None = None) -> dict:
    return {"sequence_id": "s", "json_index": json_index, "event_type": event_type,
            "outcome": outcome, "surname": "Guerra", "victim_id": victim_id}


def test_a_missed_tackle_goes_on_the_carry_that_beat_it():
    # Valencia 31'05": the carry shares the tackle's json_index.
    chain = [_own(545.0, 1), _own(546.0, 2), _own(547.0, 2)]
    tie_rivals(chain, [_rival(546.0, "Attempted Tackle", "failure", 2)])
    assert [e.get("rivals") for e in chain] == [
        None, [{"type": "attempted_tackle", "surname": "Guerra"}], None]


def test_a_late_tackle_goes_on_the_pass_it_was_aimed_at():
    chain = [_own(10.0, 1), _own(12.0, 2)]
    tie_rivals(chain, [_rival(11.0, "Attempted Tackle", "failure", 1)])
    assert "rivals" in chain[0] and "rivals" not in chain[1]


def test_a_deflection_is_told_from_a_touch_and_the_rest_is_left_out():
    chain = [_own(10.0, 1), _own(14.0, 2)]
    tie_rivals(chain, [_rival(11.0, "Ball touch", "success"), _rival(12.0, "Ball touch", "failure"),
                       _rival(13.0, "Foul", "success")])
    assert [r["type"] for r in chain[1]["rivals"]] == ["deflection", "touch"]
