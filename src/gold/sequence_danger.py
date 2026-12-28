"""Peak danger of a chain: how close to a goal it ever got, before the shot.

Spec: md/GOLD_LAYER.md §4.1.5, "Peak danger".

Runs as:  python -m src.gold.build_gold --step sequence_danger

Writes ``peak_p_score`` on gold.sequences and gold.plays: the highest chance of
scoring the VAEP model gave the team after one of its own actions in the chain,
its shots left out (they are xG's). NULL when the chain has no other action the
model values: a penalty, a direct free kick, a lone rebound.

Why not SUM(vaep) to rank chains. Each VAEP is a difference between two states,
so over a chain the differences cancel out and the sum says where it ENDED: one
bad last pass erases everything built before it, and a ranking by the sum is a
list of the goals.

silver.events stores the differences, not the probabilities. ``chances`` undoes
the subtraction of ``src/silver/events/vaep.py`` with the same guards, so no
model is loaded here. Checked against the model on 31 matches of 2025/26 and
2026/27: median error 0, under 0.003 on 99% of actions, largest 0.05 (the drift
of re-scoring rows read back from Postgres, see MAX_DRIFT in src/export/vaep.py).
"""

from __future__ import annotations

import logging
from typing import Sequence

from psycopg2.extras import execute_values

from src.silver.events.vaep import (
    _CORNER_PREV_SCORES, _CORNER_TYPES, _PENALTY_PREV_SCORES, _PERIOD_OFFSETS,
    _RESULT_SUCCESS, _SAMEPHASE_SECONDS, _SHOT_PENALTY, _SHOT_TYPES,
)

log = logging.getLogger("build_gold.sequence_danger")

MATCH_BATCH = 50

# The first action of a match has no VAEP, so its state is unknown until a
# guard resets the chain of differences. It is a kick-off, and the model
# hardly tells kick-offs apart: over the 380 second halves of 2025/26, whose
# first action does carry its probability, P(score) is 0.0019 (sd 0.0010) and
# P(concede) 0.0009 (sd 0.0005).
KICK_OFF = (0.0019, 0.0009)

# How far below 0 that estimate can push the first seconds of a match (worst
# seen: -0.0065). Beyond it, the guards here and in vaep.py have drifted apart.
TOLERANCE = 0.01

# (team_id, period, minute, second, type_id, result_id, offensive, defensive)
Action = tuple


def chances(actions: Sequence[Action]) -> list[float]:
    """P(score) for the acting team after each SPADL action of ONE match, in
    (json_index, event_id) order."""
    out: list[float] = []
    prev = None
    for team, period, minute, second, type_id, result_id, offensive, defensive in actions:
        clock = max(0.0, (minute - _PERIOD_OFFSETS.get(period, 0)) * 60.0 + (second or 0))
        if prev is None:
            score, concede = KICK_OFF
        elif offensive is None:
            raise ValueError("a SPADL action has no VAEP; run src.silver.events.vaep")
        else:
            p_team, p_clock, p_type, p_result, p_score, p_concede = prev
            before, against = (p_score, p_concede) if p_team == team else (p_concede, p_score)
            if (abs(clock - p_clock) > _SAMEPHASE_SECONDS
                    or (p_type in _SHOT_TYPES and p_result == _RESULT_SUCCESS)):
                before = against = 0.0
            if type_id == _SHOT_PENALTY:
                before = _PENALTY_PREV_SCORES
            elif type_id in _CORNER_TYPES:
                before = _CORNER_PREV_SCORES
            score, concede = before + offensive, against - defensive
        out.append(score)
        prev = (team, clock, type_id, result_id, score, concede)
    return out


_FETCH = """
SELECT e.match_id, e.sequence_id, s.team_id,
       e.team_id, e.period, e.minute, e.second,
       e.spadl_type_id, e.spadl_result_id, e.vaep_offensive, e.vaep_defensive
FROM silver.events e
LEFT JOIN gold.sequences s ON s.sequence_id = e.sequence_id
WHERE e.match_id = ANY (%(match_ids)s) AND e.spadl_type_id IS NOT NULL
ORDER BY e.match_id, e.json_index NULLS LAST, e.event_id
"""

_UPDATE_SEQUENCES = """
UPDATE gold.sequences s SET peak_p_score = v.peak
FROM (VALUES %s) AS v(sequence_id, peak)
WHERE s.sequence_id = v.sequence_id
"""

_UPDATE_PLAYS = """
UPDATE gold.plays p SET peak_p_score = x.peak
FROM (SELECT play_id, max(peak_p_score) AS peak
      FROM gold.sequences WHERE match_id = ANY (%(match_ids)s) GROUP BY play_id) x
WHERE x.play_id = p.play_id AND p.peak_p_score IS DISTINCT FROM x.peak
"""


def run_danger_pass(conn, match_ids: list[int] | None = None) -> tuple[int, float]:
    """Fill both columns for the matches (all when None).

    Returns ``(sequences_written, highest_peak)``.
    """
    written, highest = 0, 0.0
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT match_id FROM gold.sequences "
                    "WHERE %(ids)s::int[] IS NULL OR match_id = ANY (%(ids)s::int[]) "
                    "ORDER BY 1", {"ids": match_ids})
        scope = [r[0] for r in cur.fetchall()]
        cur.execute("UPDATE gold.sequences SET peak_p_score = NULL "
                    "WHERE match_id = ANY (%(match_ids)s) AND peak_p_score IS NOT NULL",
                    {"match_ids": scope})

        for start in range(0, len(scope), MATCH_BATCH):
            cur.execute(_FETCH, {"match_ids": scope[start:start + MATCH_BATCH]})
            by_match: dict[int, list[tuple]] = {}
            for row in cur.fetchall():
                by_match.setdefault(row[0], []).append(row)

            peaks: dict[str, float] = {}
            for match_id, rows in by_match.items():
                for row, p in zip(rows, chances([r[3:] for r in rows])):
                    if not -TOLERANCE <= p <= 1 + TOLERANCE:
                        raise ValueError(f"match {match_id}: rebuilt P(score) is {p:.4f}")
                    _, sequence_id, owner, team, *_, type_id, _, _, _ = row
                    if sequence_id is not None and team == owner and type_id not in _SHOT_TYPES:
                        peaks[sequence_id] = max(peaks.get(sequence_id, 0.0), p)
            if peaks:
                execute_values(cur, _UPDATE_SEQUENCES, list(peaks.items()), page_size=5000)
                written += len(peaks)
                highest = max(highest, max(peaks.values()))

        cur.execute(_UPDATE_PLAYS, {"match_ids": scope})
    conn.commit()
    return written, highest
