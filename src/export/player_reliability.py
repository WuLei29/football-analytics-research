"""
player_reliability.py
---------------------
Which metrics of the player cards tell the players of a role apart, and which
are mostly luck. Writes what the site reads to decide a bar
(`web/lib/player/reliability.ts`).

    python -m src.export.player_reliability                 (print the scores)
    python -m src.export.player_reliability --write         (and save them)

Not part of `python -m src.export`: a score belongs to a metric and a role, not
to a player or a matchday. It is measured on one complete season, 2025/26, and
used for every season; run it again when 2026/27 is complete. Method, lists and
reasons: md/ANALYTICS_REVIEW_2026.md §2.

The test (the lab's own, md/DATA_LAB.md §9.2, on players): split each player's
matches into two random halves, home and away balanced; form every metric in
both; correlate the halves across the role; average over many splits; step the
half-season figure up to a season (Spearman-Brown). Near 1 the metric describes
the player, near 0 the order is luck.

RB and LB are tested together ("FB"), for sample size. Every formula is checked
against the season value stored in gold before anything is measured.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

import numpy as np

from . import db
from .config import PLAYER_SPINE, PROJECT_ROOT, min_minutes_for

OUT = PROJECT_ROOT / "web" / "lib" / "player" / "reliability.ts"
SEASON_ID, SEASON_LABEL = 1, "2025/26"      # the last complete season
SPLITS, SEED = 1000, 7
MIN_PLAYERS = 10

# Rates: (numerator, denominators summed). Everything else is
# "<column>_per_90", or one of DIFFERENCES per 90.
RATES: dict[str, tuple[str, list[str]]] = {
    "aerial_win_rate": ("aerials_won", ["aerials_won", "aerials_lost"]),
    "claim_rate": ("claims_successful", ["claims"]),
    "clean_sheet_rate": ("clean_sheet", ["played_full_match"]),
    "cross_completion_rate": ("crosses_completed", ["crosses"]),
    "gk_long_ball_pct": ("gk_long_balls", ["gk_passes"]),
    "gk_pass_completion_rate": ("gk_passes_completed", ["gk_passes"]),
    "ground_duel_win_rate": ("tackles", ["tackles", "tackles_missed", "dribbled_past"]),
    "long_ball_accuracy": ("long_balls_completed", ["long_balls"]),
    "long_pass_completion_rate": ("passes_long_completed", ["passes_long"]),
    "pass_completion_rate": ("passes_completed", ["passes"]),
    "save_pct": ("saves", ["saves", "goals_conceded"]),
    "take_on_success_rate": ("take_ons_won", ["take_ons"]),
}
DIFFERENCES = {
    "goals_prevented_per_90": ("xg_faced", "goals_conceded"),
    "xg_overperformance_per_90": ("goals_non_penalty", "npxg"),
    "vaep_defensive_no_shots_per_90": ("vaep_no_shots", "vaep_offensive_no_shots"),
}


def columns_of(metric: str) -> list[str]:
    """The match columns a metric is built from."""
    if metric in RATES:
        num, den = RATES[metric]
        return [num, *den]
    if metric in DIFFERENCES:
        return [*DIFFERENCES[metric], "minutes_played"]
    if metric == "npxg_per_shot":
        return ["npxg", "shots", "penalties_taken"]
    if metric == "sweeper_avg_x":
        return ["sweeper_avg_x", "keeper_sweeper_actions"]
    if not metric.endswith("_per_90"):
        raise KeyError(f"no formula for {metric!r}: add it to RATES")
    return [metric.removesuffix("_per_90"), "minutes_played"]


def value(metric: str, s: dict[str, np.ndarray]) -> np.ndarray:
    """The metric from summed columns, one value per player; NaN over nothing."""
    def over(num, den):
        return np.divide(num, den, out=np.full(len(num), np.nan), where=den > 0)
    if metric in RATES:
        num, den = RATES[metric]
        return over(s[num], sum(s[c] for c in den))
    if metric in DIFFERENCES:
        a, b = DIFFERENCES[metric]
        return over((s[a] - s[b]) * 90, s["minutes_played"])
    if metric == "npxg_per_shot":
        return over(s["npxg"], s["shots"] - s["penalties_taken"])
    if metric == "sweeper_avg_x":       # a mean: weighted by its actions
        return over(s["sweeper_x_sum"], s["keeper_sweeper_actions"])
    return over(s[metric.removesuffix("_per_90")] * 90, s["minutes_played"])


def random_halves(player: np.ndarray, home: np.ndarray, starts: np.ndarray,
                  rng: np.random.Generator) -> np.ndarray:
    """True for the matches of the first half. Rows are sorted by player; each
    player's home matches are dealt alternately, then his away ones."""
    order = np.lexsort((rng.random(len(player)), home, player))
    sizes = np.diff(np.append(starts, len(player)))
    place = np.arange(len(player)) - np.repeat(starts, sizes)
    first = np.repeat(rng.integers(0, 2, len(starts)), sizes)
    half = np.empty(len(player), dtype=bool)
    half[order] = (place + first) % 2 == 0
    return half


def full_season(half: float) -> float:
    """Spearman-Brown: the reliability of the two halves together."""
    return 2 * half / (1 + half)


def measure(conn, splits: int) -> tuple[dict[tuple[str, str], float], dict[str, float], dict[str, float]]:
    """({(role, metric): score}, {role: mean minutes of its players}, the
    take-on example for /metodologia)."""
    metrics = sorted({m.key for cards in PLAYER_SPINE.values()
                      for _, ms in cards for m in ms if not m.out_of})
    spec = {(r["metric"], r["position_group"]): r for r in db.fetch_percentile_metrics(conn)}
    floors = {r["attempts_column"] for r in spec.values() if r["attempts_column"]}
    seasons = [r for r in db.fetch_player_season_rows(conn, SEASON_ID, sorted({*metrics, *floors}))
               if r["role_group"] and r["minutes_played"] >= min_minutes_for(r["team_matches"])]
    index = {(r["player_id"], r["team_id"]): i for i, r in enumerate(seasons)}

    columns = sorted({c for m in metrics for c in columns_of(m)})
    rows = [r for r in db.fetch_player_match_rows(conn, SEASON_ID, columns)
            if (r["player_id"], r["team_id"]) in index]
    # Gold's order is the index's order: both sort by player, then club.
    player = np.array([index[(r["player_id"], r["team_id"])] for r in rows])
    if (np.diff(player) < 0).any() or len(set(player)) != len(seasons):
        raise ValueError("match rows and season rows do not line up")
    home = np.array([bool(r["is_home"]) for r in rows])
    data = {c: np.array([float(r[c] or 0) for r in rows]) for c in columns}
    data["sweeper_x_sum"] = data.pop("sweeper_avg_x") * data["keeper_sweeper_actions"]
    names = list(data)
    table = np.column_stack([data[c] for c in names])
    starts = np.flatnonzero(np.diff(player, prepend=-1))

    def summed(mask: np.ndarray) -> dict[str, np.ndarray]:
        totals = np.add.reduceat(table * mask[:, None], starts, axis=0)
        return dict(zip(names, totals.T))

    # The formulas above must say what gold says.
    whole = summed(np.ones(len(rows), dtype=bool))
    for m in metrics:
        stored = np.array([np.nan if s[m] is None else float(s[m]) for s in seasons])
        has = ~np.isnan(stored)         # a keeper's metrics are NULL for the rest
        if not np.allclose(value(m, whole)[has], stored[has], atol=1e-3):
            raise ValueError(f"{m}: the formula here does not give gold's season value")

    role = np.array(["FB" if s["role_group"] in ("RB", "LB") else s["role_group"] for s in seasons])
    members: dict[tuple[str, str], np.ndarray] = {}
    for group in ("GK", "CB", "FB", "MID", "AM", "W", "ST"):
        listed = "RB" if group == "FB" else group
        for key in dict.fromkeys(m.key for _, ms in PLAYER_SPINE[listed] for m in ms if not m.out_of):
            rule = spec.get((key, listed))
            if rule is None:            # shown without a bar for this role
                continue
            on = role == group
            if rule["attempts_column"]:
                on &= np.array([(s[rule["attempts_column"]] or 0) >= rule["min_attempts"] for s in seasons])
            members[(group, key)] = np.flatnonzero(on)

    rng = np.random.default_rng(SEED)
    seen: dict[tuple[str, str], list[float]] = {k: [] for k in members}
    for _ in range(splits):
        half = random_halves(player, home, starts, rng)
        a, b = summed(half), summed(~half)
        va = {m: value(m, a) for m in metrics}
        vb = {m: value(m, b) for m in metrics}
        for (group, key), who in members.items():
            x, y = va[key][who], vb[key][who]
            ok = ~(np.isnan(x) | np.isnan(y))
            if ok.sum() >= MIN_PLAYERS and x[ok].std() > 0 and y[ok].std() > 0:
                seen[(group, key)].append(float(np.corrcoef(x[ok], y[ok])[0, 1]))
    played = np.array([float(s["minutes_played"]) for s in seasons])
    minutes = {group: float(played[role == group].mean()) for group in dict.fromkeys(g for g, _ in members)}
    unmeasured = [k for k, v in seen.items() if not v]
    if unmeasured:
        raise ValueError(f"no score for {unmeasured}")
    scores = {k: full_season(float(np.mean(v))) for k, v in seen.items()}

    # Example: how many take-ons before skill separates wingers as much as
    # luck does. Luck is the coin-toss spread p(1 - p) / n; skill, the rest.
    who = members[("W", "take_on_success_rate")]
    won, tried = whole["take_ons_won"][who], whole["take_ons"][who]
    p = won.sum() / tried.sum()
    skill = np.var(won / tried, ddof=1) - np.mean(p * (1 - p) / tried)
    example = {"typical": float(np.median(tried)), "needed": float(p * (1 - p) / skill)}
    return scores, minutes, example


HEADER = f"""/**
 * reliability.ts — how far each metric of the player cards tells the players of
 * a role apart (`trust.ts`, md/ANALYTICS_REVIEW_2026.md §2).
 *
 * WRITTEN BY `python -m src.export.player_reliability --write`: do not edit.
 *
 * Each score compares two random halves of every player's matches and is stepped
 * up to a season: near 1 the metric describes the player, near 0 the order is
 * luck. Measured on La Liga {SEASON_LABEL}, the last complete season, and used for
 * every season; run it again when 2026/27 is complete. FB is RB and LB together.
 *
 * `RELIABILITY_MINUTES` is the minutes those players averaged: a score is that of
 * a season of that length, and `level.ts` steps it to the minutes at hand.
 */

export const RELIABILITY: Record<string, Record<string, number>> = {{
"""


def render(scores: dict[tuple[str, str], float], minutes: dict[str, float]) -> str:
    lines = []
    for group in dict.fromkeys(g for g, _ in scores):
        lines.append(f"  {group}: {{")
        lines += [f"    {key}: {s:.3f}," for (g, key), s in scores.items() if g == group]
        lines.append("  },")
    means = ", ".join(f"{group}: {m:.0f}" for group, m in minutes.items())
    return (HEADER + "\n".join(lines) + "\n};\n\n"
            + f"export const RELIABILITY_MINUTES: Record<string, number> = {{ {means} }};\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--splits", type=int, default=SPLITS)
    parser.add_argument("--write", action="store_true", help=f"save {OUT.name}")
    args = parser.parse_args(argv)
    conn = db.connect()
    try:
        scores, minutes, example = measure(conn, args.splits)
    finally:
        conn.close()
    for (group, key), s in sorted(scores.items(), key=lambda kv: (kv[0][0], kv[1])):
        print(f"{group:4} {s:6.3f}  {key}")
    for low, high in ((-9, 0.3), (0.3, 0.5), (0.5, 9)):
        print(f"[{low}, {high}): {sum(low <= s < high for s in scores.values())}")
    print(f"wingers' take-ons: {example['typical']:.0f} a season, {example['needed']:.0f} for skill to weigh as much as luck")
    if args.write:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(render(scores, minutes), encoding="utf-8", newline="\n")
        print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
