"""
season_reliability.py
---------------------
Which figures of screen 01 tell the clubs apart, and which are mostly luck.
Writes what the page reads to label them (`web/lib/season/reliability.ts`).

    python -m src.export.season_reliability                 (print the scores)
    python -m src.export.season_reliability --write         (and save them)

Not part of `python -m src.export`: run it again when a season grows, as
`npm run lab:reliability`, whose method this is (md/DATA_LAB.md §9.6, §9.7): split every
club's matches into two random halves, home and away balanced, form each metric
in both, and ask how much of the spread between clubs repeats. All the published
seasons together.

Only the metrics the lab does not have (IN_THE_LAB lists the others: those read
the lab's own score, so a figure has one label on both pages). Under 0.3, with
or without Barcelona and Real Madrid, a metric gets no label: "Muy variable".
"""

from __future__ import annotations

import argparse
import sys

import numpy as np

from . import db
from .config import PROJECT_ROOT, SEASON_FORMULAS
from .seasons import load_seasons

OUT = PROJECT_ROOT / "web" / "lib" / "season" / "reliability.ts"
SPLITS, SEED = 2000, 7
HALF = 19           # lib/lab/reliability.ts: `r` is that of a half this long
FLOOR = 0.3
TOP_TWO = ("BAR", "RMA")
MIN_MATCHES = 10    # a half shorter than this says nothing

# Mirrors LAB_KEY in web/lib/season/readings.ts.
IN_THE_LAB = {"xg_difference", "possession_pct", "defensive_line_height", "aerial_win_rate",
              "field_tilt", "progressive_passes", "crosses", "xg_set_piece", "xg_open_play", "touches_in_box"}
METRICS = [k for k in SEASON_FORMULAS if k not in IN_THE_LAB]


class Season:
    """One season's matches, sorted by club, as the sums each metric divides."""

    def __init__(self, conn, cs_id: int) -> None:
        columns = sorted({c for k in METRICS for part in SEASON_FORMULAS[k].values() for c in part})
        rows = sorted(db.fetch_season_matches(conn, cs_id, columns), key=lambda x: (x["team_id"], x["match_id"]))
        abbr = {t["team_id"]: t["team_abbreviation"] for t in db.fetch_league_table(conn, cs_id)}
        team = np.array([x["team_id"] for x in rows])
        self.starts = np.flatnonzero(np.diff(team, prepend=-1))
        self.sizes = np.diff(np.append(self.starts, len(rows)))
        self.club = np.repeat(np.arange(len(self.starts)), self.sizes)
        self.top = np.array([abbr[t] in TOP_TWO for t in team[self.starts]])
        self.home = np.array([bool(x["is_home"]) for x in rows])
        self.matches = float(self.sizes.mean())

        def total(part: dict[str, int] | None) -> np.ndarray:
            if part is None:
                return np.ones(len(rows))
            return sum(w * np.array([float(x[c]) for x in rows]) for c, w in part.items())
        self.num = np.column_stack([total(SEASON_FORMULAS[k]["num"]) for k in METRICS])
        self.den = np.column_stack([total(SEASON_FORMULAS[k].get("den")) for k in METRICS])

    def values(self, mask: np.ndarray) -> np.ndarray:
        """Club x metric, over the matches of `mask`."""
        over = [np.add.reduceat(x * mask[:, None], self.starts, axis=0) for x in (self.num, self.den)]
        return over[0] / over[1]

    def half(self, rng: np.random.Generator) -> np.ndarray:
        """True for one random half: each club's home matches dealt alternately,
        then its away ones."""
        order = np.lexsort((rng.random(len(self.club)), self.home, self.club))
        place = np.arange(len(self.club)) - np.repeat(self.starts, self.sizes)
        first = np.repeat(rng.integers(0, 2, len(self.starts)), self.sizes)
        out = np.empty(len(self.club), dtype=bool)
        out[order] = (place + first) % 2 == 0
        return out


def measure(seasons: list[Season], splits: int) -> dict[str, tuple[float, float, float]]:
    """metric -> (score, score without the top two, real spread over a season)."""
    rng = np.random.default_rng(SEED)
    scores = []
    halves = []
    for s in seasons:
        pairs = [(s.values(h), s.values(~h)) for h in (s.half(rng) for _ in range(splits))]
        halves.append(np.array(pairs))                      # split x 2 x club x metric
    for drop in (False, True):
        signal = noise = half = every = 0
        for s, pairs in zip(seasons, halves):
            x = pairs[:, :, ~s.top if drop else slice(None)]
            d = x - x.mean(axis=2, keepdims=True)
            df = x.shape[2] - 1
            cov = (d[:, 0] * d[:, 1]).sum(axis=1).mean(axis=0) / df
            var = (d ** 2).sum(axis=2).mean(axis=(0, 1)) / df
            n = s.matches / 2
            signal = signal + cov * n
            noise = noise + (var - cov) * n * s.matches
            half, every = half + n, every + s.matches
        signal, noise = signal / half, noise / every
        scores.append(signal / (signal + noise / HALF))
    full = max(seasons, key=lambda s: s.matches)
    sd = full.values(np.ones(len(full.club), dtype=bool)).std(axis=0)
    out = {}
    for i, key in enumerate(METRICS):
        r, rest = float(scores[0][i]), float(scores[1][i])
        known = max(r, 0.05)
        out[key] = (r, rest, float(sd[i] * np.sqrt(full.matches / (full.matches + HALF * (1 - known) / known))))
    return out


HEADER = """/**
 * reliability.ts — what the labels of screen 01 know about the metrics the lab
 * does not have (`readings.ts`, md/DATA_LAB.md §9.7).
 *
 * WRITTEN BY `python -m src.export.season_reliability --write`: do not edit. Run it again
 * when a season grows, or after adding or changing a metric.
 *
 *   r  how much of what separates the clubs repeats from one half of 19 matches to
 *      another
 *   s  the real spread between clubs over a season, luck taken out
 *
 * `null`: mostly luck, so no label ("Muy variable").
 */

export const SEASON_RELIABILITY: Record<string, { r: number; s: number } | null> = {
"""


def render(found: dict[str, tuple[float, float, float]]) -> str:
    def line(key: str, r: float, rest: float, s: float) -> str:
        return f"  {key}: " + ("null" if min(r, rest) < FLOOR else f"{{ r: {r:.3f}, s: {s:.5g} }}") + ","
    return HEADER + "\n".join(line(k, *v) for k, v in found.items()) + "\n};\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--splits", type=int, default=SPLITS)
    parser.add_argument("--write", action="store_true", help=f"save {OUT.name}")
    args = parser.parse_args(argv)
    conn = db.connect()
    try:
        seasons = [Season(conn, s.competition_season_id) for s in load_seasons(conn)]
    finally:
        conn.close()
    seasons = [s for s in seasons if s.matches >= MIN_MATCHES]
    found = measure(seasons, args.splits)
    print(f"{'':32}{'score':>7}{'no top 2':>10}")
    for key, (r, rest, _) in sorted(found.items(), key=lambda kv: kv[1][0]):
        print(f"{key:32}{r:7.2f}{rest:10.2f}{'  no label' if min(r, rest) < FLOOR else ''}")
    if args.write:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(render(found), encoding="utf-8", newline="\n")
        print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
