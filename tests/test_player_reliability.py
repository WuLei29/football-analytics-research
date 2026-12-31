"""The pure parts of the player-card reliability test."""

import numpy as np

from src.export.player_reliability import columns_of, full_season, random_halves, value


def test_halves_split_every_player_and_venue_evenly():
    # Two players: 6 home and 5 away; 3 home and 4 away.
    player = np.repeat([0, 1], [11, 7])
    home = np.array([1] * 6 + [0] * 5 + [1] * 3 + [0] * 4, dtype=bool)
    starts = np.array([0, 11])
    rng = np.random.default_rng(1)
    for _ in range(50):
        half = random_halves(player, home, starts, rng)
        for p in (0, 1):
            for venue in (True, False):
                on = (player == p) & (home == venue)
                assert abs(int(half[on].sum()) - int((~half[on]).sum())) <= 1


def test_full_season_steps_a_half_up():
    assert full_season(0.0) == 0.0
    assert abs(full_season(0.81) - 0.895) < 0.001


def test_value_forms_rates_per_90_and_nothing_over_nothing():
    s = {"take_ons_won": np.array([5.0, 0.0]), "take_ons": np.array([10.0, 0.0]),
         "crosses": np.array([4.0, 2.0]), "minutes_played": np.array([180.0, 90.0])}
    rate = value("take_on_success_rate", s)
    assert rate[0] == 0.5 and np.isnan(rate[1])
    assert value("crosses_per_90", s).tolist() == [2.0, 2.0]
    assert columns_of("crosses_per_90") == ["crosses", "minutes_played"]
