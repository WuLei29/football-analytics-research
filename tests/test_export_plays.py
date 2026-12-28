"""Pure-function tests for src/export/plays.py (no database)."""

import gzip

import pandas as pd
import pytest

from src.export.plays import (ACTION_COLUMNS, PHASES, PLAY_COLUMNS, TAGS,
                              build_columns, encode_actions, pack, zone_index)


def _event(play_id="a", event_type="Pass", zone=13, end_zone=43.0, is_gk=False, **tags):
    return {"play_id": play_id, "event_type": event_type, "zone": zone,
            "end_zone": end_zone, "is_gk": is_gk, **{t: tags.get(t, False) for t in TAGS}}


def _play(play_id="a", team_id=8, **over):
    return {"play_id": play_id, "team_id": team_id, "is_home": True, "play_type": "corner",
            "outcome": "goal", "shot_count": 1, "goal_count": 1, "xg_play": 0.3456,
            "goal_diff": -2, "xt": None, "peak_p_score": 0.1, **{f"has_{k}": k == "direct_fk_pk" for k in PHASES}, **over}


def test_zone_index_covers_the_grid():
    assert zone_index(11) == 0 and zone_index(65) == 29
    with pytest.raises(ValueError):
        zone_index(66)


def test_actions_are_packed_as_documented():
    out = encode_actions(pd.DataFrame([
        _event(is_gk=True, long=True),
        _event(event_type="Carry", zone=43, end_zone=43.0),   # stays in its zone: dropped
        _event(event_type="Miss", zone=63, end_zone=None),
    ]))
    assert out[ACTION_COLUMNS].values.tolist() == [
        [2 + 32, 17, 1],        # goalkeeper in 13, pass to 43, long
        [27, 31 + 3 * 32, 0],   # shot in 63, no destination
    ]


def test_an_unknown_event_fails():
    with pytest.raises(ValueError):
        encode_actions(pd.DataFrame([_event(event_type="Foul")]))


def test_file_layout_and_order():
    plays = pd.DataFrame([_play("b"), _play("a"), _play("c", team_id=3)])
    events = pd.DataFrame([_event("a", zone=63), _event("b", zone=11), _event("c")])
    p, actions = build_columns(plays, events, [3, 8])
    # By club, then by content: "b" starts in a lower zone than "a".
    assert p["play_id"].tolist() == ["c", "b", "a"]
    assert p["xt"].tolist() == [0, 0, 0]
    raw = gzip.decompress(pack(p, actions))
    assert len(raw) == 3 * len(PLAY_COLUMNS) + 3 * len(ACTION_COLUMNS)
    col = {c: list(raw[i * 3:(i + 1) * 3]) for i, c in enumerate(PLAY_COLUMNS)}
    assert col["club"] == [0, 1, 1] and col["flags"] == [1, 1, 1]   # home, losing
    assert col["phases_hi"] == [4] * 3                              # bit 10
    assert col["xg_lo"][0] + 256 * col["xg_hi"][0] == 3456


def test_split_plays_are_refused():
    with pytest.raises(ValueError):
        build_columns(pd.DataFrame([_play("a"), _play("b")]),
                      pd.DataFrame([_event("a"), _event("b"), _event("a")]), [8])
