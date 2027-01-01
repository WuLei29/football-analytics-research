"""Pure helpers of the screen-03 export (src/export/squad.py, player.py,
match.simplify). No database: every function under test takes rows."""

from datetime import date

import pytest

from src.export.match import simplify
from src.export.config import KPI_FORMULAS, PLAYER_KPIS, PLAYER_SPINE, PlayerKpi
from src.export.player import (
    FACED_KINDS, FLAG_ASSIST, FLAG_COMPLETED, FLAG_LONG, FLAG_MEDIUM,
    FLAG_PROGRESSIVE, FLAG_RESTART, RX_IN_BOX, RX_PROGRESSIVE, TOUCH_KEYS, age_on, carry_row,
    danger_pct, defence_outcome, faced_row, goal_third, kpi_percentiles,
    kpi_value, league_goal, pass_row, reception_row, shot_kind, top_ids,
    touch_key,
)
from src.export.player_percentiles import rank_season
from src.export.squad import display_name, squad_order


def test_display_name_prefers_known_name_split_on_last_space():
    assert display_name({"known_name": "Puado", "first_name": "Javier"}) == {
        "first": "", "last": "Puado", "full": "Puado"}
    assert display_name({"known_name": "Kike García"})["last"] == "García"


def test_display_name_falls_back_to_short_names():
    row = {"known_name": None, "first_name": "Omar", "last_name": "El Hilali Mohamed",
           "short_first_name": "Omar", "short_last_name": "El Hilali",
           "match_name": "O. El Hilali"}
    assert display_name(row) == {"first": "Omar", "last": "El Hilali", "full": "O. El Hilali"}


def test_squad_order_groups_by_role_then_minutes_then_id():
    rows = [
        {"player_id": 3, "role_group": "ST", "primary_position_group": "ST", "minutes_played": 900},
        {"player_id": 2, "role_group": "AM", "primary_position_group": "MID", "minutes_played": 500},
        {"player_id": 1, "role_group": "GK", "primary_position_group": "GK", "minutes_played": 90},
        {"player_id": 5, "role_group": "MID", "primary_position_group": "MID", "minutes_played": 500},
        {"player_id": 4, "role_group": "MID", "primary_position_group": "MID", "minutes_played": 500},
    ]
    assert [r["player_id"] for r in squad_order(rows)] == [1, 4, 5, 2, 3]


def test_simplify_keep_forces_the_index_and_default_is_unchanged():
    # A zig-zag: every inner point is far from the start-end line.
    points = [[float(i * 10), 0.0 if i % 2 else 20.0] for i in range(12)]
    plain = simplify(points, 3)
    assert len(plain) == 5
    kept = simplify(points, 3, keep=(6,))
    assert any(p is points[6] for p in kept)
    assert kept[0] is points[0] and kept[-1] is points[-1]
    # Short chains come back whole.
    short = points[:4]
    assert simplify(short, 6, keep=(2,)) is short


def test_defence_outcome_follows_the_brief():
    assert defence_outcome("Challenge", "failure") == "lost"
    assert defence_outcome("Attempted Tackle", "success") == "lost"
    assert defence_outcome("Tackle", "success") == "won"
    assert defence_outcome("Tackle", "failure") == "lost"
    assert defence_outcome("Clearance", "failure") == "won"


def test_pass_row_flags():
    row = {"x": 10.04, "y": 5.0, "end_x": 40.0, "end_y": 6.0, "completed": True,
           "progressive": True, "key_pass": None, "assist": False, "xt": 0.01234,
           "minute": 57, "restart": False, "vaep": -0.02149}
    assert pass_row(row, 3, 12) == [10.0, 5.0, 40.0, 6.0, FLAG_COMPLETED | FLAG_PROGRESSIVE,
                                    3, 0.012, 57, 12, -0.021]
    assert pass_row({**row, "completed": False, "progressive": False, "assist": True},
                    0, None)[4] == FLAG_ASSIST
    # No drawable chain: the row ships `s` = null, never a made-up index.
    assert pass_row(row, 0, None)[8] is None
    assert pass_row({**row, "restart": True}, 0, None)[4] & FLAG_RESTART


def test_versus_is_the_distance_to_the_peers_mean():
    metric = {"position_group": "CB", "attempts_column": None, "min_attempts": None}
    rows = [{"player_id": i, "team_id": 1, "role_group": "CB", "minutes_played": 900 + i,
             "won": won, "lost": lost}
            for i, (won, lost) in enumerate([(1.0, 5.0), (2.0, 5.0), (3.0, 2.0)])]
    out = rank_season(rows, [{**metric, "metric": "won", "higher_is_better": True},
                             {**metric, "metric": "lost", "higher_is_better": False}],
                      lambda row: 901)
    # The first is under the gate: nobody is compared with him, nor he with them.
    assert out[(0, 1)]["versus"] == {}
    z, mean, minutes = out[(2, 1)]["versus"]["won"]
    assert (round(z, 4), mean, minutes) == (0.7071, 2.5, 901.5)
    # Losing less is better: positive, and the mean reads as the metric does.
    z, mean, _ = out[(2, 1)]["versus"]["lost"]
    assert z > 0 and mean == 3.5


def test_reception_row_flags():
    row = {"rx_x": 95.04, "rx_y": 30.0, "progressive": True, "rx_in_box": True, "minute": 12}
    assert reception_row(row, 2, 5) == [95.0, 30.0, RX_PROGRESSIVE | RX_IN_BOX, 2, 12, 5]
    assert reception_row({**row, "progressive": False, "rx_in_box": False}, 0, None)[2] == 0


def test_touch_keys_are_unique_snake_case():
    assert len(set(TOUCH_KEYS)) == len(TOUCH_KEYS)
    assert touch_key("Ball recovery") == "ball_recovery"
    assert touch_key("Keeper pick-up") == "keeper_pick_up"


def _spine(eligible=True, **percentiles):
    metrics = [{"key": k, "percentile": v} for k, v in percentiles.items()]
    return {"eligible": eligible, "cards": [{"key": "c", "metrics": metrics}] if eligible else []}


def test_every_kpi_is_a_ranked_metric_of_its_role():
    # The card prints the percentile of the percentile cards, so a KPI outside
    # the role's spine would have none.
    for role, kpis in PLAYER_KPIS.items():
        spine = {m.key for _, metrics in PLAYER_SPINE[role] for m in metrics}
        assert {k.key for k in kpis} <= spine, role
        assert {k.key for k in kpis} <= set(KPI_FORMULAS), role


def test_kpi_percentiles_come_from_the_cards():
    keys = [k.key for k in PLAYER_KPIS["ST"]]
    got = kpi_percentiles("ST", _spine(**{k: 10 * i for i, k in enumerate(keys)}, other=99))
    assert got == {k: 10 * i for i, k in enumerate(keys)}
    assert set(kpi_percentiles("ST", _spine(eligible=False)).values()) == {None}
    with pytest.raises(KeyError):
        kpi_percentiles("ST", _spine(npxg_per_90=50))


def test_carry_row_ships_the_length_classes_as_flags():
    row = {"x": 30.0, "y": 34.0, "end_x": 40.02, "end_y": 34.0, "completed": True,
           "progressive": False, "length_m": 10.02, "xt": 0.0, "minute": 3}
    assert carry_row(row, 1, None)[4] == FLAG_COMPLETED | FLAG_MEDIUM
    assert carry_row({**row, "length_m": 9.99}, 1, None)[4] == FLAG_COMPLETED
    assert carry_row({**row, "length_m": 20.0, "progressive": True, "completed": False},
                     1, None)[4] == FLAG_PROGRESSIVE | FLAG_MEDIUM | FLAG_LONG


def test_goal_third_is_seen_from_the_pitch():
    # Opta's own "low left" (Q76) runs 51.8-54.8, "low right" (Q80) 45.3-48.1.
    assert [goal_third(y) for y in (54.8, 51.7, 51.6, 50, 48.4, 48.3, 45.2)] == [0, 0, 1, 1, 1, 2, 2]


def _shot(**kw):
    return {"headed": False, "right_foot": False, "left_foot": False, "first_time": False, **kw}


def test_shot_kind_first_touch_is_the_foot_only():
    assert shot_kind(_shot(right_foot=True)) == "foot"
    assert shot_kind(_shot(left_foot=True, first_time=True)) == "first"
    assert shot_kind(_shot(headed=True, first_time=True)) == "head"
    assert shot_kind(_shot(first_time=True)) == "other"


def test_league_goal_counts_first_touch_inside_the_foot():
    rows = [
        {**_shot(right_foot=True, first_time=True), "goal_mouth_y": 54.0, "shots": 10, "goals": 4},
        {**_shot(right_foot=True), "goal_mouth_y": 50.0, "shots": 20, "goals": 3},
        {**_shot(headed=True), "goal_mouth_y": 46.0, "shots": 5, "goals": 2},
        {**_shot(), "goal_mouth_y": 46.0, "shots": 1, "goals": 1},
    ]
    assert league_goal(rows) == {
        "all": [[4, 10], [3, 20], [3, 6]],
        "foot": [[4, 10], [3, 20], [0, 0]],
        "head": [[0, 0], [0, 0], [2, 5]],
        "first": [[4, 10], [0, 0], [0, 0]],
    }


def test_faced_row_sets_penalties_apart():
    row = {**_shot(right_foot=True), "goal_mouth_y": 46.24, "goal_mouth_z": 5.0,
           "event_type": "Goal", "shot_play_pattern": "penalty", "minute": 9, "surname": "X"}
    assert faced_row(row, 2) == [46.2, 5.0, 2, 0, FACED_KINDS.index("penalty"), 2, 9, "X"]
    assert faced_row({**row, "event_type": "Attempt Saved", "shot_play_pattern": "regular_play"},
                     2)[3:5] == [1, FACED_KINDS.index("foot")]


def test_danger_pct_floors_and_never_says_100():
    assert danger_pct(98.76) == 98.7
    assert danger_pct(100.0) == 99.9
    assert danger_pct(None) is None


def test_age_on():
    assert age_on(date(2003, 9, 12), date(2026, 5, 24)) == 22
    assert age_on(date(2003, 5, 24), date(2026, 5, 24)) == 23
    assert age_on(None, date(2026, 5, 24)) is None


def _match(minutes, **parts):
    return {"minutes": minutes, "kpi_parts": parts}


def test_kpi_value_rebuilds_rates_and_per_90():
    matches = [
        _match(90, key_passes=1, tackles=2, tackles_missed=1, dribbled_past=1, vaep_no_shots=0.3),
        _match(45, key_passes=2, tackles=0, tackles_missed=0, dribbled_past=0, vaep_no_shots=0.15),
    ]
    assert kpi_value(PlayerKpi("key_passes_per_90"), matches) == 2.0
    # A rate is pooled over the matches, not an average of match rates.
    assert kpi_value(PlayerKpi("ground_duel_win_rate", "pct", 1), matches) == 50.0
    assert kpi_value(PlayerKpi("vaep_no_shots_per_90", decimals=3), matches) == 0.3
    # No denominator in the selection: not applicable, never 0.
    assert kpi_value(PlayerKpi("ground_duel_win_rate", "pct", 1), matches[1:]) is None


def test_top_ids_puts_nulls_last_and_breaks_ties_on_start_event():
    rows = [
        {"sequence_id": "a", "xt": 0.1, "start_event_id": 9},
        {"sequence_id": "b", "xt": None, "start_event_id": 1},
        {"sequence_id": "c", "xt": 0.1, "start_event_id": 2},
        {"sequence_id": "d", "xt": 0.5, "start_event_id": 5},
    ]
    assert top_ids(rows, "xt", 3) == ["d", "c", "a"]
    assert top_ids(rows, "xt", 9)[-1] == "b"
