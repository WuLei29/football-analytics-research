"""P(score) rebuilt from the stored VAEP differences (src/gold/sequence_danger.py)."""

import pytest

from src.gold.sequence_danger import KICK_OFF, chances

PASS, SHOT, PENALTY, CORNER = 0, 11, 12, 5


def _action(team, second, offensive=0.0, defensive=0.0, type_id=PASS, result=1):
    return (team, 1, 0, second, type_id, result, offensive, defensive)


def test_differences_add_up_and_swap_sides_when_the_ball_changes_hands():
    out = chances([
        _action(1, 0, None, None),     # the kick-off, unknown to the model
        _action(1, 2, 0.05, -0.01),    # own chance up, own risk up by 0.01
        _action(2, 4, 0.02, 0.03),     # starts from the other side's two chances
    ])
    assert out[0] == KICK_OFF[0]
    assert out[1] == pytest.approx(KICK_OFF[0] + 0.05)
    assert out[2] == pytest.approx(KICK_OFF[1] + 0.01 + 0.02)


def test_a_long_gap_and_a_goal_start_from_zero():
    late = chances([_action(1, 0, None, None), _action(1, 2, 0.05), _action(1, 13, 0.03)])
    assert late[2] == pytest.approx(0.03)
    goal = chances([_action(1, 0, None, None), _action(1, 2, 0.9, type_id=SHOT), _action(2, 4, 0.01)])
    assert goal[2] == pytest.approx(0.01)


def test_the_corner_and_penalty_priors_belong_to_the_current_action():
    corner = chances([_action(1, 0, None, None), _action(1, 2, 0.01, type_id=CORNER), _action(1, 4, 0.02)])
    assert corner[1:] == pytest.approx([0.0465 + 0.01, 0.0465 + 0.03])
    penalty = chances([_action(1, 0, None, None), _action(1, 2, -0.1, type_id=PENALTY, result=0)])
    assert penalty[1] == pytest.approx(0.792453 - 0.1)


def test_a_missing_vaep_after_the_first_action_raises():
    with pytest.raises(ValueError):
        chances([_action(1, 0, None, None), _action(1, 2, None, None)])
