"""The second position of a player (`positions.py`)."""

import re

import pytest

from src.export.config import PROJECT_ROOT, SECOND_POSITION_METRICS
from src.export.positions import metric_columns, positions_block


def _row(group, minutes, matches=5, **sums):
    return {"position_group": group, "minutes": minutes, "matches": matches,
            **dict.fromkeys(metric_columns(), 0), **sums}


LEAGUE = {g: _row(g, 9000, 100, crosses=200) for g in SECOND_POSITION_METRICS}


def test_second_position_uses_only_its_own_minutes():
    rows = [_row("CB", 540, crosses=30), _row("LB", 270, 4, crosses=9)]
    block = positions_block(rows, "CB", 17, LEAGUE)
    assert block["main"] == {"group": "CB", "minutes": 540, "pct": 67}
    assert block["second"] == {"group": "LB", "minutes": 270, "pct": 33}
    assert block["other_minutes"] == 270
    crosses = next(m for m in block["as_second"]["metrics"] if m["key"] == "crosses_per_90")
    assert (crosses["value"], crosses["league"]) == (3.0, 2.0)


@pytest.mark.parametrize("second, named, compared", [
    (194, False, False),     # 19.4 % of his minutes
    (195, True, False),      # 19.5 % rounds to 20; 195' is under 15 % of the club's
    (230, True, True),       # 15 % of 17 matches is 229.5'
])
def test_floors(second, named, compared):
    block = positions_block([_row("CB", 1000 - second), _row("LB", second)], "CB", 17, LEAGUE)
    assert (block["second"] is not None, block["as_second"] is not None) == (named, compared)


def test_main_is_golds_group_even_when_another_adds_up_to_more():
    # Forward 45 %, two midfield slots 55 % together: his peers are forwards.
    block = positions_block([_row("MID", 550), _row("ST", 450)], "ST", 17, LEAGUE)
    assert (block["main"]["group"], block["second"]["group"]) == ("ST", "MID")


def test_one_position_only():
    block = positions_block([_row("GK", 900)], "GK", 17, LEAGUE)
    assert (block["second"], block["other_minutes"], block["as_second"]) == (None, 0, None)


def test_metrics_are_among_the_steadiest_of_the_role():
    text = (PROJECT_ROOT / "web/lib/player/reliability.ts").read_text(encoding="utf-8")
    sheets = {g: dict(re.findall(r"(\w+): (-?[\d.]+),", body))
              for g, body in re.findall(r"^  (\w+): \{(.*?)^  \},", text, re.S | re.M)}
    for group, keys in SECOND_POSITION_METRICS.items():
        for key in keys:
            assert float(sheets["FB" if group in ("RB", "LB") else group][key]) >= 0.6, (group, key)
