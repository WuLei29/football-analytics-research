"""
positions.py
------------
Where a player has played this season, and how he does in his second position:
the `positions` object of players/{id}.json (WEB_DATA §9.z).

The percentile cards rank a player in ONE role with all his minutes, whatever
position they were played in. This says how those minutes split and, for a
second position with enough of them, gives a few figures from those minutes
alone beside La Liga's average in the position. No percentile: three or four
matches are mostly luck (md/ANALYTICS_REVIEW_2026.md §2).

Positions are the peer groups (RB, LB, W...), so a winger who changes sides has
one. They come from the formation slot of each match: Opta records no change of
position during a match.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from . import db
from .config import (
    PLAYER_SPINE,
    SECOND_POSITION_CLUB_SHARE,
    SECOND_POSITION_METRICS,
    SECOND_POSITION_MIN_PCT,
)
from .io import r

Row = dict[str, Any]


def _column(metric: str) -> str:
    """The match column behind a "<column>_per_90" metric."""
    return metric.removesuffix("_per_90")


def metric_columns() -> list[str]:
    return sorted({_column(k) for keys in SECOND_POSITION_METRICS.values() for k in keys})


def _decimals(group: str, metric: str) -> int:
    """As the percentile cards of the role print it."""
    return next(m.decimals for _, ms in PLAYER_SPINE[group] for m in ms if m.key == metric)


def positions_block(rows: list[Row], main: str, team_matches: int,
                    league: dict[str, Row]) -> dict[str, Any]:
    """`rows`: one per position group of the player, with its minutes, matches
    and summed columns. `main` is gold's primary group, the one that decides
    his peers. `league`: the same sums over every player, by group."""
    minutes = {row["position_group"]: float(row["minutes"]) for row in rows}
    total = sum(minutes.values())

    def share(group: str) -> dict[str, Any]:
        return {"group": group, "minutes": round(minutes[group]),
                "pct": round(100 * minutes[group] / total)}

    others = sorted((row for row in rows if row["position_group"] != main),
                    key=lambda row: (-float(row["minutes"]), row["position_group"]))
    second = others[0] if others else None
    block: dict[str, Any] = {
        "main": share(main),
        "second": None,
        "other_minutes": round(total - minutes[main]),
        "as_second": None,
    }
    if second is None:
        return block
    group = second["position_group"]
    second_share = share(group)
    if second_share["pct"] < SECOND_POSITION_MIN_PCT:
        return block
    block["second"] = second_share
    if group in SECOND_POSITION_METRICS and minutes[group] >= SECOND_POSITION_CLUB_SHARE * team_matches * 90:
        def per_90(row: Row, metric: str) -> float:
            return r(float(row[_column(metric)]) * 90 / float(row["minutes"]), 3)
        block["as_second"] = {
            "matches": int(second["matches"]),
            "metrics": [{"key": k, "value": per_90(second, k), "league": per_90(league[group], k),
                         "decimals": _decimals(group, k)}
                        for k in SECOND_POSITION_METRICS[group]],
        }
    return block


def player_positions(conn, cs_id: int) -> dict[tuple[int, int], dict[str, Any]]:
    """The block of every player-club row of a season, keyed (player_id, team_id)."""
    columns = metric_columns()
    rows = db.fetch_position_sums(conn, cs_id, columns)
    league: dict[str, Row] = {}
    players: dict[tuple[int, int], list[Row]] = defaultdict(list)
    for row in rows:
        players[(row["player_id"], row["team_id"])].append(row)
        into = league.setdefault(row["position_group"], dict.fromkeys(["minutes", *columns], 0.0))
        for c in into:
            into[c] += float(row[c])
    return {key: positions_block(own, own[0]["primary_position_group"], own[0]["team_matches"], league)
            for key, own in players.items()}
