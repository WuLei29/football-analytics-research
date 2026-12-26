"""The row builders of src/export/lab.py."""

import pandas as pd
import pytest

from src.export.lab import _aerials, _shots, _triples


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
