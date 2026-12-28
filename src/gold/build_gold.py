"""Gold-layer build runner.

Spec: md/GOLD_LAYER.md §5 (build order), §6 Step 10, §9 (the weekend guide).

Runs the gold builds in dependency order and reports what each one wrote::

    python -m src.gold.build_gold                     # full rebuild
    python -m src.gold.build_gold --step sequences
    python -m src.gold.build_gold --match-ids 1 2 3   # scope to some matches
    python -m src.gold.build_gold --competition-season-id 2

The runner enforces the §5 order rather than trusting the caller. Running a
step whose input table is empty produces a table that looks complete and is
silently wrong -- ``team_match_stats`` built before the phase pass leaves
``counter_attack_sequences`` at zero across the league -- so every step
declares a precondition and the run aborts if it is not met.

Default posture is a FULL REBUILD (§7). At the current volume the whole chain
runs in a couple of minutes, and a full rebuild is self-healing: it cannot
leave rows computed under an old definition sitting next to rows computed
under a new one. ``--match-ids`` exists for fast iteration while developing a
query, not as a routine refresh strategy.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

log = logging.getLogger("build_gold")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = Path(__file__).resolve().parent
DDL_DIR = PROJECT_ROOT / "sql" / "ddl"

# Applied in this order: functions and pitch zones before anything that uses
# them, team tables last. Each file is idempotent.
SEED_DIR = PROJECT_ROOT / "sql" / "seed"

DDL_FILES = [
    DDL_DIR / "gold_functions.sql",
    DDL_DIR / "gold_sequences.sql",
    DDL_DIR / "gold_plays.sql",       # references gold.sequences
    DDL_DIR / "gold_teams.sql",
    DDL_DIR / "gold_players.sql",
    DDL_DIR / "gold_receptions.sql",
    DDL_DIR / "gold_game_states.sql",
    # Seeded reference data, not a build step: it changes only when a new
    # formation id appears in the data (§5).
    SEED_DIR / "formation_slot_positions.sql",
]

# The §5 dependency order. Do not reorder.
STEP_ORDER = [
    "ddl",
    "game_states",
    "sequences",
    "sequence_phases",
    # Plays group the sequences and label them with the tipo de jugada
    # (md/GOLD_PLAYS.md). The tree reads the phase flags, so after them.
    "plays",
    # Writes a column on both tables above, so after them (§4.1.5).
    "sequence_danger",
    "team_match_stats",
    "team_season_stats",
    # Before the player build since 15 Oct 2026: player_match_stats counts
    # receptions by zone from it (GOLD_LAYER §4.6.17). It needs only the
    # sequences and the team rows, both built above.
    "pass_receptions",
    "player_match_stats",
    "player_season_stats",
    "player_percentiles",
]


# ───────────────────────────────────────────────────────────────────────────
# Connection
# ───────────────────────────────────────────────────────────────────────────
def connect():
    load_dotenv(PROJECT_ROOT / ".env")
    dsn = os.environ.get("FOOTBALL_DB_DSN")
    if not dsn:
        raise SystemExit(
            "FOOTBALL_DB_DSN is not set. Put it in .env at the project root."
        )
    return psycopg2.connect(dsn)


def _count(cur, table: str) -> int:
    cur.execute(f"SELECT count(*) FROM {table}")
    return cur.fetchone()[0]


def _run_sql_file(cur, path: Path, params: dict | None = None) -> None:
    sql = path.read_text(encoding="utf-8")
    cur.execute(sql, params)


# ───────────────────────────────────────────────────────────────────────────
# Preconditions — §5: "the runner must enforce the order rather than trusting
# the caller". Each returns an error string, or None when satisfied.
# ───────────────────────────────────────────────────────────────────────────
def _check_game_state_columns(cur) -> str | None:
    # silver.events.*_before are written by the events pipeline's
    # post-processing (src/silver/events/game_state.py). Missing or partial
    # columns would give NULL segments and NULL sequence state (§4.8).
    cur.execute(
        "SELECT count(*) FROM information_schema.columns "
        "WHERE table_schema = 'silver' AND table_name = 'events' "
        "AND column_name = 'home_players_before'"
    )
    if cur.fetchone()[0] == 0:
        return (
            "silver.events has no game-state columns. Run "
            "`python -m src.silver.events.game_state` first (§4.8)."
        )
    cur.execute(
        "SELECT count(*) FROM silver.events "
        "WHERE home_goals_before IS NULL OR home_players_before IS NULL"
    )
    n = cur.fetchone()[0]
    if n:
        return (
            f"{n:,} silver.events rows have NULL game state. Run "
            "`python -m src.silver.events.game_state` first (§4.8)."
        )
    return None


def _check_sequences(cur) -> str | None:
    problem = _check_game_state_columns(cur)
    if problem:
        return problem
    cur.execute(
        "SELECT count(*) FROM silver.events WHERE sequence_id IS NOT NULL"
    )
    if cur.fetchone()[0] == 0:
        return (
            "silver.events has no sequence_id values. Run "
            "`python -m src.silver.events.sequences` first (§5 step 1)."
        )
    return None


def _check_sequence_phases(cur) -> str | None:
    if _count(cur, "gold.sequences") == 0:
        return "gold.sequences is empty. Run --step sequences first."
    return None


def _check_plays(cur) -> str | None:
    # The tree reads has_set_piece / has_counter_attack / has_high_transition.
    # Before the phase pass they are all FALSE, which would label every set
    # piece and counter as open play: plausible-looking and wrong.
    if _count(cur, "gold.sequences") == 0:
        return "gold.sequences is empty. Run --step sequences first."
    if _count(cur, "gold.sequence_phase_segments") == 0:
        return (
            "gold.sequence_phase_segments is empty. The tipo de jugada reads "
            "the phase flags (md/GOLD_PLAYS.md §3). Run --step sequence_phases first."
        )
    return None


def _check_sequence_danger(cur) -> str | None:
    if _count(cur, "gold.plays") == 0:
        return "gold.plays is empty. Run --step plays first."
    cur.execute("SELECT count(*) FROM silver.events WHERE vaep_value IS NOT NULL")
    if cur.fetchone()[0] == 0:
        return "silver.events has no VAEP. Run `python -m src.silver.events.vaep` first."
    return None


def _check_team_match_stats(cur) -> str | None:
    if _count(cur, "gold.sequences") == 0:
        return "gold.sequences is empty. Run --step sequences first."
    if _count(cur, "gold.sequence_phase_segments") == 0:
        return (
            "gold.sequence_phase_segments is empty. The phase pass is a HARD "
            "dependency of the team build, not an optional enrichment (§5): "
            "without it counter_attack_sequences and high_transition_sequences "
            "are zero across the league, which looks plausible and is wrong. "
            "Run --step sequence_phases first."
        )
    return None


def _check_team_season_stats(cur) -> str | None:
    if _count(cur, "gold.team_match_stats") == 0:
        return "gold.team_match_stats is empty. Run --step team_match_stats first."
    return None


def _check_player_match_stats(cur) -> str | None:
    if _count(cur, "gold.team_match_stats") == 0:
        return (
            "gold.team_match_stats is empty. The player build reads it for "
            "match context and for the opponent possession share that every "
            "padj_* column depends on (§4.6.14). Run --step team_match_stats."
        )
    if _count(cur, "gold.pass_receptions") == 0:
        return (
            "gold.pass_receptions is empty. The player build counts receptions "
            "by zone from it (§4.6.17); an empty table would zero them all "
            "without an error. Run --step pass_receptions."
        )
    if _count(cur, "gold.formation_slot_positions") == 0:
        return (
            "gold.formation_slot_positions is empty. Apply "
            "sql/seed/formation_slot_positions.sql (the ddl step does this)."
        )
    # §5: "fail loudly on an unmapped (team_formation, formation_position) pair
    # rather than silently emitting a NULL position". A NULL position would
    # drop the player out of every percentile peer set without an error.
    cur.execute(
        """
        SELECT DISTINCT ml.team_formation, ml.formation_position
        FROM silver.match_lineups ml
        LEFT JOIN gold.formation_slot_positions f
          ON f.team_formation     = ml.team_formation
         AND f.formation_position = ml.formation_position
        WHERE ml.minute_in IS NOT NULL
          AND ml.formation_position IS NOT NULL
          AND f.position IS NULL
        ORDER BY 1, 2
        """
    )
    unmapped = cur.fetchall()
    if unmapped:
        pairs = ", ".join(f"formation {f} slot {s}" for f, s in unmapped[:10])
        return (
            f"{len(unmapped)} unmapped formation slot(s): {pairs}. "
            "Add them to sql/seed/formation_slot_positions.sql "
            "(regeneration procedure in GOLD_LAYER.md §9.6 deviation 11)."
        )
    return None


def _check_player_season_stats(cur) -> str | None:
    if _count(cur, "gold.player_match_stats") == 0:
        return "gold.player_match_stats is empty. Run --step player_match_stats first."
    return None


def _check_player_percentiles(cur) -> str | None:
    if _count(cur, "gold.player_season_stats") == 0:
        return "gold.player_season_stats is empty. Run --step player_season_stats first."
    if _count(cur, "gold.percentile_metrics") == 0:
        return "gold.percentile_metrics is empty. Re-run the ddl step."
    return None


def _check_pass_receptions(cur) -> str | None:
    # Context (season, opponent, date) is read from the team rows, and the
    # spell rule reads sequence_id: a reception built before either would be
    # silently missing rows rather than wrong-looking (§4.7).
    problem = _check_sequences(cur)
    if problem:
        return problem
    if _count(cur, "gold.team_match_stats") == 0:
        return "gold.team_match_stats is empty. Run --step team_match_stats first."
    return None


# ───────────────────────────────────────────────────────────────────────────
# Steps
# ───────────────────────────────────────────────────────────────────────────
def step_ddl(conn, args) -> str:
    with conn.cursor() as cur:
        for path in DDL_FILES:
            if not path.exists():
                raise SystemExit(f"missing DDL file: {path}")
            log.info("  applying %s", path.name)
            _run_sql_file(cur, path)
    conn.commit()
    return f"{len(DDL_FILES)} DDL files applied"


def step_game_states(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_game_states.sql", params)
        n = _count(cur, "gold.match_game_states")
    conn.commit()
    return f"gold.match_game_states {n:,} rows"


def step_sequences(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_sequences.sql", params)
        n_seq = _count(cur, "gold.sequences")
        n_players = _count(cur, "gold.sequence_players")
    conn.commit()
    return f"gold.sequences {n_seq:,} rows | gold.sequence_players {n_players:,} rows"


def step_sequence_phases(conn, args) -> str:
    # Imported here so the SQL-only steps do not pay for it.
    from src.gold.sequence_phases import run_phase_pass

    n_seq, n_segments = run_phase_pass(conn, match_ids=args.match_ids)
    return (
        f"{n_seq:,} sequences classified | "
        f"gold.sequence_phase_segments {n_segments:,} rows"
    )


def step_plays(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_plays.sql", params)
        n_plays = _count(cur, "gold.plays")
        cur.execute("SELECT count(*) FROM gold.sequences WHERE is_second_play")
        n_second = cur.fetchone()[0]
    conn.commit()
    return f"gold.plays {n_plays:,} rows | {n_second:,} sequences are a segunda jugada"


def step_sequence_danger(conn, args) -> str:
    # Imported here so the SQL-only steps do not pay for it.
    from src.gold.sequence_danger import run_danger_pass

    n, highest = run_danger_pass(conn, match_ids=args.match_ids)
    return f"peak danger on {n:,} sequences | highest {highest:.3f}"


def step_team_match_stats(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_team_match_stats.sql", params)
        n = _count(cur, "gold.team_match_stats")
    conn.commit()
    return f"gold.team_match_stats {n:,} rows"


def step_team_season_stats(conn, args) -> str:
    # Scoped DELETE + INSERT per competition_season_id (§4.4.2), so loading a
    # Segunda matchday never touches La Liga rows.
    with conn.cursor() as cur:
        if args.competition_season_id is not None:
            season_ids = [args.competition_season_id]
        else:
            cur.execute(
                "SELECT DISTINCT competition_season_id "
                "FROM silver.team_competition_seasons ORDER BY 1"
            )
            season_ids = [r[0] for r in cur.fetchall()]

        sql = (SQL_DIR / "build_team_season_stats.sql").read_text(encoding="utf-8")
        for cs_id in season_ids:
            cur.execute(sql, {"cs_id": cs_id})
        n = _count(cur, "gold.team_season_stats")
    conn.commit()
    return f"gold.team_season_stats {n:,} rows across {len(season_ids)} season(s)"


def step_player_match_stats(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_player_match_stats.sql", params)
        n = _count(cur, "gold.player_match_stats")
    conn.commit()
    return f"gold.player_match_stats {n:,} rows"


def _season_ids(cur, args) -> list[int]:
    if args.competition_season_id is not None:
        return [args.competition_season_id]
    cur.execute(
        "SELECT DISTINCT competition_season_id "
        "FROM silver.team_competition_seasons ORDER BY 1"
    )
    return [r[0] for r in cur.fetchall()]


def step_player_season_stats(conn, args) -> str:
    with conn.cursor() as cur:
        season_ids = _season_ids(cur, args)
        sql = (SQL_DIR / "build_player_season_stats.sql").read_text(encoding="utf-8")
        for cs_id in season_ids:
            cur.execute(sql, {"cs_id": cs_id})
        n = _count(cur, "gold.player_season_stats")
    conn.commit()
    return f"gold.player_season_stats {n:,} rows across {len(season_ids)} season(s)"


def step_player_percentiles(conn, args) -> str:
    with conn.cursor() as cur:
        season_ids = _season_ids(cur, args)
        sql = (SQL_DIR / "build_player_percentiles.sql").read_text(encoding="utf-8")
        for cs_id in season_ids:
            cur.execute(sql, {"cs_id": cs_id})
        n = _count(cur, "gold.player_season_percentiles")
    conn.commit()
    return f"gold.player_season_percentiles {n:,} rows"


def step_pass_receptions(conn, args) -> str:
    params = {"match_ids": args.match_ids}
    with conn.cursor() as cur:
        _run_sql_file(cur, SQL_DIR / "build_pass_receptions.sql", params)
        n = _count(cur, "gold.pass_receptions")
    conn.commit()
    return f"gold.pass_receptions {n:,} rows"


STEPS = {
    "ddl": (step_ddl, None),
    "game_states": (step_game_states, _check_game_state_columns),
    "sequences": (step_sequences, _check_sequences),
    "sequence_phases": (step_sequence_phases, _check_sequence_phases),
    "plays": (step_plays, _check_plays),
    "sequence_danger": (step_sequence_danger, _check_sequence_danger),
    "team_match_stats": (step_team_match_stats, _check_team_match_stats),
    "team_season_stats": (step_team_season_stats, _check_team_season_stats),
    "player_match_stats": (step_player_match_stats, _check_player_match_stats),
    "player_season_stats": (step_player_season_stats, _check_player_season_stats),
    "player_percentiles": (step_player_percentiles, _check_player_percentiles),
    "pass_receptions": (step_pass_receptions, _check_pass_receptions),
}


# ───────────────────────────────────────────────────────────────────────────
# CLI
# ───────────────────────────────────────────────────────────────────────────
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build the gold layer in dependency order (GOLD_LAYER.md §5)."
    )
    parser.add_argument(
        "--step",
        choices=STEP_ORDER,
        help="run a single step instead of the whole chain",
    )
    parser.add_argument(
        "--from-step",
        choices=STEP_ORDER,
        help="run from this step to the end of the chain",
    )
    parser.add_argument(
        "--match-ids",
        type=int,
        nargs="+",
        help=(
            "scope the match-grain builds to these matches. Omit for a full "
            "rebuild, which is the recommended weekend posture (§7)."
        ),
    )
    parser.add_argument(
        "--competition-season-id",
        type=int,
        help="scope the season build to one competition_season_id",
    )
    parser.add_argument(
        "--skip-ddl",
        action="store_true",
        help="skip the DDL step (it is idempotent; skipping only saves a second)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    if args.step:
        steps = [args.step]
    elif args.from_step:
        steps = STEP_ORDER[STEP_ORDER.index(args.from_step):]
    else:
        steps = list(STEP_ORDER)

    if args.skip_ddl and "ddl" in steps:
        steps.remove("ddl")

    if args.match_ids:
        log.info("scoped to %d match(es): %s", len(args.match_ids), args.match_ids)
    elif args.competition_season_id is not None:
        log.info(
            "all matches; season builds scoped to competition_season_id %d",
            args.competition_season_id,
        )
    else:
        log.info("full rebuild (all matches, all seasons)")

    conn = connect()
    conn.autocommit = False
    total_start = time.perf_counter()
    try:
        for name in steps:
            fn, precheck = STEPS[name]
            if precheck is not None:
                with conn.cursor() as cur:
                    problem = precheck(cur)
                if problem:
                    log.error("step '%s' cannot run: %s", name, problem)
                    conn.rollback()
                    return 1

            log.info("── %s ──", name)
            started = time.perf_counter()
            try:
                summary = fn(conn, args)
            except Exception:
                conn.rollback()
                log.exception("step '%s' failed — transaction rolled back", name)
                return 1
            log.info("   %s  (%.1fs)", summary, time.perf_counter() - started)
    finally:
        conn.close()

    log.info("done in %.1fs", time.perf_counter() - total_start)
    return 0


if __name__ == "__main__":
    sys.exit(main())
