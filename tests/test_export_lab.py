"""The row builders of src/export/lab.py."""

import pandas as pd
import pytest

from src.export.lab import _aerials, _shots, _triples
from src.export.lab_totals import CORNER_COUNTS, Bag, _errors, corner_marks


def _shot(**over):
    return {"match_id": 1, "play_id": 7, "play_type": "corner", "minute": 12, "player_id": 3,
            "player_name": "A", "x": 98.04, "y": 30.0, "xg": 0.1234, "event_type": "Attempt Saved",
            "blocked": True, "headed": True, "right_foot": False, "left_foot": False, **over}


def test_shots_keep_their_play_and_order():
    out = _shots([_shot(), _shot(play_id=8, event_type="Goal", blocked=False)], {"7", "8"})[1]
    assert [(s["play"], s["outcome"]) for s in out] == [("7", "blocked"), ("8", "goal")]
    assert (out[0]["x"], out[0]["xg"], out[0]["body_part"]) == (98.0, 0.123, "head")


def test_a_shot_without_a_chain_raises():
    with pytest.raises(ValueError):
        _shots([_shot()], {"8"})


def test_flows_and_aerials():
    flows = pd.DataFrame({"from_zone": [11, 12], "to_zone": [12, 13], "n": [4, 2]})
    assert _triples(flows) == [11, 12, 4, 12, 13, 2]
    row = {"match_id": 1, "player_id": 3, "player_name": "A", "won": 2, "total": 5}
    assert _aerials([row])[1] == [{"player_id": 3, "name": "A", "won": 2, "total": 5}]


def _corner(**over):
    return {"y": 0.3, "end_x": 101.0, "end_y": 30.0, "swing_in": True, "swing_out": False, "shot_count": 0, **over}


def _marks(**over):
    row = corner_marks(pd.DataFrame([_corner(**over)])).iloc[0]
    return {k for k in CORNER_COUNTS if row[k]}


def test_corner_marks():
    assert _marks() == {"n", "in", "six", "near"}
    # The same delivery from the other corner is at the far post.
    assert _marks(y=67.7, shot_count=2) == {"n", "in", "six", "left", "shot"}
    # Between the six-yard box and the penalty spot; then beyond the spot.
    assert _marks(end_x=96.0, swing_in=False, swing_out=True) == {"n", "out", "near"}
    assert _marks(end_x=92.0) == {"n", "in"}
    # A short corner has no swing, whatever Opta tagged.
    assert _marks(end_y=8.0) == {"n", "short"}
    assert _marks(y=67.7, end_y=60.0) == {"n", "short", "left"}


def test_corner_marks_use_the_published_end_point():
    # 33.966 is published as 34.0, which the page reads as the far half.
    assert "near" not in _marks(end_y=33.966)


def test_errors_count_once_and_only_when_they_led_somewhere():
    bag = Bag(pd.MultiIndex.from_tuples([(1, 8), (1, 9)], names=["match_id", "team_id"]))
    _errors(bag, pd.DataFrame([
        {"match_id": 1, "team_id": 8, "to_shot": True, "to_goal": False},
        {"match_id": 1, "team_id": 8, "to_shot": False, "to_goal": True},
        {"match_id": 1, "team_id": 9, "to_shot": False, "to_goal": False},
    ]))
    assert bag.data["errors"].tolist() == [[1, 1], [0, 0]]
