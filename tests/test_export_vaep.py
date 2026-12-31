"""The per-match sums of src/export/vaep.py."""

import pytest

from src.export.vaep import FAMILIES, _family_totals, _loss, _values


def _row(family, v, **loss):
    return {"match_id": 1, "team_id": 8, "family": family, "n": 2, "v": v,
            "loss_n": loss.get("n", 0), "loss_chance": loss.get("chance"),
            "loss_risk": loss.get("risk"), "final_third": loss.get("f3")}


def test_families_and_losses_add_up_per_side():
    side = _family_totals([
        _row("pass", 0.5, n=3, chance=0.2, risk=0.1, f3=0.4),
        _row("touch", -0.3, n=1, chance=0.1, risk=-0.02, f3=-0.1),
        _row("tackle", 0.1),
    ])[1, 8]
    values = dict(zip(FAMILIES, _values(side)))
    assert (values["pass"], values["touch"], values["shot"]) == (0.5, -0.3, 0.0)
    assert _loss(side["loss"]) == [4, 0.3, 0.08]
    assert side["f3"] == pytest.approx(0.3)


def test_unmapped_spadl_type_raises():
    with pytest.raises(ValueError):
        _family_totals([_row(None, 0.1)])
