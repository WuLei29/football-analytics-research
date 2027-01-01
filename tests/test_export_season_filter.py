"""Screen 01's match filter (src/export/season_filter.py)."""

import re

import pytest

from src.export.config import NamedPeriod, PROFILE_METRICS, PROJECT_ROOT, SEASON_FORMULAS
from src.export.season_filter import check_teams, evaluate, presets
from src.export.season_reliability import IN_THE_LAB, METRICS

COACHES = [
    NamedPeriod("Manolo González", ("2025-26", 1), ("2026-27", 10)),
    NamedPeriod("Sergio García", ("2026-27", 11), ("2026-27", 11)),
    NamedPeriod("Eder Sarabia", ("2026-27", 12), ("2026-27", 38)),
]


def _found(season, played):
    return {p["key"]: p["matchdays"] for p in presets(COACHES, season, played, 38, 5)}


def test_coaches_of_a_running_season():
    # One match is no spell, and no second half means no first one either.
    assert _found("2026-27", list(range(1, 18))) == {
        "manolo-gonzalez": list(range(1, 11)), "eder-sarabia": list(range(12, 18))}


def test_a_coach_with_the_whole_season_leaves_only_the_halves():
    assert _found("2025-26", list(range(1, 39))) == {
        "primera-vuelta": list(range(1, 20)), "segunda-vuelta": list(range(20, 39))}


def test_a_match_brought_forward_belongs_to_its_coach():
    assert _found("2026-27", [1, 2, 12, 13, 14, 15, 30])["eder-sarabia"] == [12, 13, 14, 15, 30]
    assert _found("2026-27", []) == {}


def test_a_ratio_is_of_sums_and_a_count_is_per_match():
    rows = [{"tackles_won": 9, "tackles": 10}, {"tackles_won": 0, "tackles": 90}]
    assert evaluate(rows, "tackle_success_rate") == pytest.approx(0.09)
    assert evaluate(rows, "tackles_won") == 4.5
    assert evaluate([], "tackles_won") is None


def test_every_profile_metric_has_a_formula():
    assert {m.key for m in PROFILE_METRICS} <= set(SEASON_FORMULAS)


def test_a_missing_club_raises():
    with pytest.raises(ValueError, match="clubs"):
        check_teams({1: []}, [{"team_id": 2}], "2026-27")


def _site(name):
    return (PROJECT_ROOT / "web/lib/season" / name).read_text(encoding="utf-8")


def test_every_figure_of_the_page_has_a_reliability():
    # A figure reads the lab's score or this export's, never neither.
    lab_key = re.search(r"const LAB_KEY.*?\{(.*?)\n\};", _site("readings.ts"), re.S).group(1)
    assert set(re.findall(r"^  (\w+):", lab_key, re.M)) - {"points"} == IN_THE_LAB
    scored = set(re.findall(r'^  "?(\w+)"?: (?:null|\{)', _site("reliability.ts"), re.M))
    assert scored == set(METRICS)
