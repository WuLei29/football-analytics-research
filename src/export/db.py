"""
db.py
-----
Every SQL statement the export runs. Nothing else in src/export/ touches
psycopg2, the same separation the events pipeline uses (parser/carries/xt are
pure, db.py is the only SQL).

Spec: md/WEB_DATA.md §4, §5, §6.

The connection is opened READ ONLY: the export is a consumer of gold and
silver and must never be able to write to either (WEB_PLAN.md §7).
"""

from __future__ import annotations

import os
from typing import Any

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

from .config import PROFILE_METRICS


def connect():
    """Open a read-only connection using FOOTBALL_DB_DSN from .env."""
    load_dotenv()
    dsn = os.getenv("FOOTBALL_DB_DSN")
    if not dsn:
        raise EnvironmentError("FOOTBALL_DB_DSN is not set in your .env file.")
    conn = psycopg2.connect(dsn)
    conn.set_session(readonly=True, autocommit=True)
    return conn


def _rows(conn, sql: str, params: dict | tuple | None = None) -> list[dict[str, Any]]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def _one(conn, sql: str, params: dict | tuple | None = None) -> dict[str, Any] | None:
    found = _rows(conn, sql, params)
    return found[0] if found else None


# ---------------------------------------------------------------------------
# Column validation
# ---------------------------------------------------------------------------

def assert_columns_exist(conn, table: str, columns: list[str]) -> None:
    """Fail loudly on a metric key that is not a real column (§11).

    The registries in config.py are interpolated into SELECT lists, so a typo
    would otherwise surface as a Postgres error deep inside a build or -- worse,
    if the name happened to exist elsewhere -- as a plausible wrong number.
    This is the export's equivalent of gold gate G12.
    """
    schema, name = table.split(".")
    actual = {
        row["column_name"]
        for row in _rows(
            conn,
            """SELECT column_name FROM information_schema.columns
               WHERE table_schema = %s AND table_name = %s""",
            (schema, name),
        )
    }
    missing = [c for c in columns if c not in actual]
    if missing:
        raise KeyError(f"{table} has no column(s): {', '.join(sorted(missing))}")


# ---------------------------------------------------------------------------
# Seasons and teams (manifest, §4)
# ---------------------------------------------------------------------------

SEASON_SQL = """
SELECT cs.competition_season_id,
       s.label                AS season_label,
       c.competition_code,
       c.name                 AS competition_name,
       c.tier_level,
       cs.num_teams,
       cs.total_matchdays
FROM silver.competition_seasons cs
JOIN silver.competitions c USING (competition_id)
JOIN silver.seasons      s USING (season_id)
WHERE cs.competition_season_id = %(cs_id)s
"""


def fetch_season(conn, cs_id: int) -> dict[str, Any]:
    row = _one(conn, SEASON_SQL, {"cs_id": cs_id})
    if row is None:
        raise LookupError(f"competition_season_id {cs_id} does not exist in silver")
    return row


SEASON_AGG_SQL = """
SELECT count(*)                        AS clubs,
       min(matches_played)             AS min_played,
       max(matches_played)             AS max_played,
       max(matchdays_scheduled)        AS matchdays_scheduled,
       max(last_matchday_played)       AS last_matchday_played,
       min(first_match_date)           AS first_match_date,
       max(through_match_date)         AS through_match_date
FROM gold.team_season_stats
WHERE competition_season_id = %(cs_id)s
"""


def fetch_season_aggregate(conn, cs_id: int) -> dict[str, Any]:
    """League-wide coverage of a season, from the 20 gold rows."""
    row = _one(conn, SEASON_AGG_SQL, {"cs_id": cs_id})
    if not row or not row["clubs"]:
        raise LookupError(
            f"gold.team_season_stats is empty for competition_season_id {cs_id}; "
            "run `python -m src.gold.build_gold` before exporting"
        )
    return row


MATCHDAY_COUNTS_SQL = """
SELECT matchday, count(*) AS matches
FROM silver.matches
WHERE competition_season_id = %(cs_id)s AND matchday IS NOT NULL
GROUP BY matchday
"""


def fetch_matchday_counts(conn, cs_id: int) -> dict[int, int]:
    """matchday -> matches loaded. Feeds the §3.5 coverage derivation."""
    return {
        int(row["matchday"]): int(row["matches"])
        for row in _rows(conn, MATCHDAY_COUNTS_SQL, {"cs_id": cs_id})
    }


TEAM_SQL = """
SELECT team_id, name, short_name, abbreviation, city
FROM silver.teams
WHERE team_id = %(team_id)s
"""


def fetch_team(conn, team_id: int) -> dict[str, Any]:
    row = _one(conn, TEAM_SQL, {"team_id": team_id})
    if row is None:
        raise LookupError(f"team_id {team_id} does not exist in silver.teams")
    return row


# ---------------------------------------------------------------------------
# League table + team profile (§5)
# ---------------------------------------------------------------------------

TABLE_COLUMNS = [
    "team_id", "team_name", "team_short_name", "team_abbreviation",
    "league_position", "matches_played", "wins", "draws", "losses",
    "goals_for", "goals_against", "goal_difference",
    "xg_for", "xg_against", "xg_difference", "points",
]


# Team columns the site counts its own way, in Temporada and in the lab alike (the
# author, 1 Jan 2027; WEB_DATA §5.2). gold keeps its columns as they are:
#
#   progressive passes   without the goalkeeper's, 17-18% of Espanyol's: mostly
#                        long balls, a third of them completed
#   xG and goals at set pieces, xG in open play   by the tipo de jugada of the
#                        play (gold.plays), not by Opta's mark on the shot. Open
#                        play is every other type, counter-attacks included
_KEEPER_SPLIT = ("progressive_passes", "progressive_passes_completed")
SITE_COLUMNS = {
    **{c: f"tms.{c} - COALESCE(gk.{c}, 0)" for c in _KEEPER_SPLIT},
    "xg_set_piece": "COALESCE(pl.xg_set_piece, 0)",
    "xg_open_play": "COALESCE(pl.xg_open_play, 0)",
    "set_piece_goals_for": "COALESCE(pl.set_piece_goals_for, 0)",
}
_SET_PIECES = "play_type IN ('corner', 'free_kick', 'direct_free_kick', 'throw_in')"
SITE_MATCHES = f"""gold.team_match_stats tms
            LEFT JOIN (SELECT match_id, team_id, {", ".join(f"sum({c})::int AS {c}" for c in _KEEPER_SPLIT)}
                       FROM gold.player_match_stats WHERE position_group = 'GK'
                       GROUP BY 1, 2) gk USING (match_id, team_id)
            LEFT JOIN (SELECT match_id, team_id,
                              sum(xg) FILTER (WHERE {_SET_PIECES}) AS xg_set_piece,
                              sum(goal_count) FILTER (WHERE {_SET_PIECES})::int AS set_piece_goals_for,
                              sum(xg) FILTER (WHERE NOT {_SET_PIECES}
                                              AND play_type <> 'penalty') AS xg_open_play
                       FROM gold.plays GROUP BY 1, 2) pl USING (match_id, team_id)"""


def _with_site_columns(conn, cs_id: int, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`rows` (one per club, with `team_id`) with the season totals of the
    SITE_COLUMNS they hold in place of gold's."""
    cols = ", ".join(f"sum({sql}) AS {c}" for c, sql in SITE_COLUMNS.items())
    ours = {row["team_id"]: row for row in _rows(
        conn,
        f"""SELECT team_id, {cols} FROM {SITE_MATCHES}
            WHERE tms.competition_season_id = %(cs_id)s GROUP BY team_id""",
        {"cs_id": cs_id},
    )}
    return [{k: ours[row["team_id"]][k] if k in SITE_COLUMNS else v for k, v in row.items()}
            for row in rows]


def fetch_league_table(conn, cs_id: int) -> list[dict[str, Any]]:
    """One row per club: standings columns plus the 24 profile metrics (§5.1)."""
    metric_cols = [m.key for m in PROFILE_METRICS]
    assert_columns_exist(conn, "gold.team_season_stats", TABLE_COLUMNS + metric_cols)
    cols = ", ".join(TABLE_COLUMNS + metric_cols)
    return _with_site_columns(conn, cs_id, _rows(
        conn,
        f"""SELECT {cols}
            FROM gold.team_season_stats
            WHERE competition_season_id = %(cs_id)s
            ORDER BY league_position""",
        {"cs_id": cs_id},
    ))


# ---------------------------------------------------------------------------
# Season overview (§6)
# ---------------------------------------------------------------------------

TEAM_SEASON_COLUMNS = [
    "matches_played", "matchdays_scheduled", "last_matchday_played",
    "wins", "draws", "losses", "points", "points_per_match", "league_position",
    "goals_for", "goals_against", "goal_difference", "form_last_5",
    "xg_for", "xg_against", "xg_difference", "possession_pct",
    "set_piece_goals_for",
]


def fetch_team_season(conn, cs_id: int, team_id: int) -> dict[str, Any]:
    assert_columns_exist(conn, "gold.team_season_stats", TEAM_SEASON_COLUMNS)
    cols = ", ".join(TEAM_SEASON_COLUMNS)
    row = _one(
        conn,
        f"""SELECT {cols}
            FROM gold.team_season_stats
            WHERE competition_season_id = %(cs_id)s AND team_id = %(team_id)s""",
        {"cs_id": cs_id, "team_id": team_id},
    )
    if row is None:
        raise LookupError(
            f"gold.team_season_stats has no row for team {team_id} "
            f"in competition_season {cs_id}"
        )
    return _with_site_columns(conn, cs_id, [{"team_id": team_id, **row}])[0]


def fetch_kpi_column(conn, cs_id: int, column: str) -> list[dict[str, Any]]:
    """Every club's value of one KPI, for the ranks (§6)."""
    assert_columns_exist(conn, "gold.team_season_stats", [column])
    rows = _with_site_columns(conn, cs_id, _rows(
        conn,
        f"""SELECT team_id, {column}
            FROM gold.team_season_stats
            WHERE competition_season_id = %(cs_id)s""",
        {"cs_id": cs_id},
    ))
    return [{"team_id": row["team_id"], "value": row[column]} for row in rows]


TEAM_MATCHES_SQL = """
SELECT tms.match_id,
       tms.matchday,
       tms.match_date,
       tms.is_home,
       tms.result,
       tms.goals_for,
       tms.goals_against,
       tms.xg_for,
       tms.xg_against,
       tms.xt_for,
       tms.xt_against,
       opp.team_id      AS opponent_team_id,
       opp.name         AS opponent_name,
       opp.short_name   AS opponent_short_name,
       opp.abbreviation AS opponent_abbr
FROM gold.team_match_stats tms
JOIN silver.teams opp ON opp.team_id = tms.opponent_team_id
WHERE tms.competition_season_id = %(cs_id)s AND tms.team_id = %(team_id)s
ORDER BY tms.matchday, tms.match_date
"""


def fetch_team_matches(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, TEAM_MATCHES_SQL, {"cs_id": cs_id, "team_id": team_id})


def fetch_leaders(conn, cs_id: int, team_id: int, metric: str, limit: int,
                  min_minutes: float = 0, exclude_gk: bool = False,
                  ) -> list[dict[str, Any]]:
    """Top `limit` players of one club by `metric` (§6 leader boxes).

    `min_minutes` is the §3.6 floor, applied to per-90 boxes only, and
    `exclude_gk` drops keepers from a box where their number is not
    comparable (VAEP). Both default to "everyone", which is what the count
    boxes want.

    Ties break on minutes played then name, so a refresh that changes nothing
    does not reshuffle the box.

    The name is `silver.players.match_name` -- the provider's short form,
    "M. Dmitrović" -- not the full name gold carries: a leader box is 88 px
    wide and "Luca Warrick Daeovie Koleosho" does not fit it.
    """
    assert_columns_exist(conn, "gold.player_season_stats", [metric])
    return _rows(
        conn,
        f"""SELECT pss.player_id,
                   COALESCE(p.match_name, pss.player_name) AS player_name,
                   pss.shirt_number,
                   pss.primary_position_group, pss.minutes_played,
                   pss.{metric} AS value
            FROM gold.player_season_stats pss
            LEFT JOIN silver.players p ON p.player_id = pss.player_id
            WHERE pss.competition_season_id = %(cs_id)s
              AND pss.team_id = %(team_id)s
              AND pss.{metric} IS NOT NULL
              AND pss.minutes_played >= %(min_minutes)s
              {"AND pss.primary_position_group <> 'GK'" if exclude_gk else ""}
            ORDER BY pss.{metric} DESC, pss.minutes_played DESC, pss.player_name
            LIMIT %(limit)s""",
        {"cs_id": cs_id, "team_id": team_id, "limit": limit,
         "min_minutes": min_minutes},
    )


# ---------------------------------------------------------------------------
# Screen 01's match filter (§6.1): the matches the page sums
# ---------------------------------------------------------------------------

# Columns of SEASON_FORMULAS that are not a column of gold.team_match_stats: a
# mean over actions is summable only with its weight (GOLD_LAYER §4.5.13).
_SEASON_MATCH_DERIVED = {
    "line_x": "defensive_line_height::float8 * defensive_actions",
    "line_actions": "CASE WHEN defensive_line_height IS NOT NULL "
                    "THEN defensive_actions ELSE 0 END",
    **SITE_COLUMNS,
}


def fetch_season_matches(conn, cs_id: int, columns: list[str]) -> list[dict[str, Any]]:
    """Every club's matches of a season: the result and `columns`."""
    plain = [c for c in columns if c not in _SEASON_MATCH_DERIVED]
    assert_columns_exist(conn, "gold.team_match_stats", plain)
    cols = ",\n".join(f"COALESCE({_SEASON_MATCH_DERIVED.get(c, c)}, 0) AS {c}"
                      for c in columns if c not in ("goals_for", "xg_for", "xg_against"))
    return _rows(
        conn,
        f"""SELECT match_id, matchday, team_id, opponent_team_id, is_home, points,
                   goals_for, goals_against, xg_for, xg_against,
                   {cols}
            FROM {SITE_MATCHES}
            WHERE tms.competition_season_id = %(cs_id)s
            ORDER BY matchday, match_id, is_home DESC""",
        {"cs_id": cs_id},
    )


def fetch_season_player_matches(conn, cs_id: int, team_id: int, columns: list[str],
                                ) -> list[dict[str, Any]]:
    """One club's player matches, for the leader boxes. Shirt and position
    group are the season's: who a player is does not change with the filter."""
    assert_columns_exist(conn, "gold.player_match_stats", columns)
    cols = ", ".join(f"pms.{c}" for c in columns)
    return _rows(
        conn,
        f"""SELECT tms.matchday, pms.player_id,
                   COALESCE(p.match_name, pss.player_name) AS player_name,
                   pss.shirt_number, pss.primary_position_group,
                   pms.minutes_played, {cols}
            FROM gold.player_match_stats pms
            JOIN gold.team_match_stats tms
              ON tms.match_id = pms.match_id AND tms.team_id = pms.team_id
            JOIN gold.player_season_stats pss
              ON pss.competition_season_id = pms.competition_season_id
             AND pss.player_id = pms.player_id AND pss.team_id = pms.team_id
            LEFT JOIN silver.players p ON p.player_id = pms.player_id
            WHERE pms.competition_season_id = %(cs_id)s AND pms.team_id = %(team_id)s
            ORDER BY pms.player_id, tms.matchday""",
        {"cs_id": cs_id, "team_id": team_id},
    )


# ---------------------------------------------------------------------------
# Player percentiles (§3.6, §9)
# ---------------------------------------------------------------------------

def fetch_percentile_metrics(conn) -> list[dict[str, Any]]:
    """gold.percentile_metrics: which metric is ranked for which role, which
    way is good, and the attempt floor. The site reads the same seed gold
    ranks with, so the two cannot disagree on WHAT is ranked."""
    return _rows(
        conn,
        """SELECT metric, position_group, higher_is_better,
                  attempts_column, min_attempts
           FROM gold.percentile_metrics
           ORDER BY metric, position_group""",
    )


def fetch_player_season_rows(conn, cs_id: int, columns: list[str]) -> list[dict[str, Any]]:
    """Every player-club row of one season, with the given metric columns.

    The whole league, not one club: a percentile is a rank among every La
    Liga player of the same role. Ordered on the primary key so the output
    is stable between runs.
    """
    assert_columns_exist(conn, "gold.player_season_stats", columns)
    cols = ", ".join(f"pss.{c}" for c in sorted(set(columns)))
    return _rows(
        conn,
        f"""SELECT pss.player_id, pss.team_id, pss.role_group,
                   pss.minutes_played, pss.team_matches, {cols}
            FROM gold.player_season_stats pss
            WHERE pss.competition_season_id = %(cs_id)s
            ORDER BY pss.player_id, pss.team_id""",
        {"cs_id": cs_id},
    )


def fetch_position_sums(conn, cs_id: int, columns: list[str]) -> list[dict[str, Any]]:
    """One row per player, club and position group played: minutes, matches and
    the summed columns, over the whole league (`positions.py`)."""
    assert_columns_exist(conn, "gold.player_match_stats", columns)
    cols = ", ".join(f"COALESCE(SUM(pms.{c}), 0) AS {c}" for c in sorted(set(columns)))
    return _rows(
        conn,
        f"""SELECT pms.player_id, pms.team_id, pms.position_group,
                   pss.primary_position_group, pss.team_matches,
                   SUM(pms.minutes_played) AS minutes, COUNT(*) AS matches, {cols}
            FROM gold.player_match_stats pms
            JOIN gold.player_season_stats pss USING (competition_season_id, player_id, team_id)
            WHERE pms.competition_season_id = %(cs_id)s
              AND pms.minutes_played > 0 AND pms.position_group IS NOT NULL
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY 1, 2, 3""",
        {"cs_id": cs_id},
    )


def fetch_player_match_rows(conn, cs_id: int, columns: list[str]) -> list[dict[str, Any]]:
    """Every player-match row of one season, with the given columns: what the
    reliability test splits in two (`player_reliability.py`)."""
    assert_columns_exist(conn, "gold.player_match_stats", columns)
    cols = ", ".join(f"pms.{c}" for c in sorted(set(columns)))
    return _rows(
        conn,
        f"""SELECT pms.player_id, pms.team_id, pms.match_id, pms.is_home, {cols}
            FROM gold.player_match_stats pms
            WHERE pms.competition_season_id = %(cs_id)s
            ORDER BY pms.player_id, pms.team_id, pms.match_id""",
        {"cs_id": cs_id},
    )


# ---------------------------------------------------------------------------
# Match file (§7)
#
# This block is where the export stops reading gold aggregates and starts
# reading silver.events. Every query below is scoped to ONE match, and every
# one of them ships a derived structure -- a shot list, an aggregated network,
# a binned surface, a simplified polyline -- never an event table
# (WEB_PLAN.md §6, level B).
#
# The project rule for anything sequential is ORDER BY (json_index, event_id):
# json_index alone is not unique (GOLD_SEQUENCES.md §6, Fix 0), and a tie there
# silently reorders a possession chain.
# ---------------------------------------------------------------------------

MATCH_SQL = """
SELECT m.match_id,
       m.matchday,
       m.match_date::date AS match_date,
       m.venue,
       m.match_length_min,
       m.home_team_id,
       m.away_team_id,
       m.home_score,
       m.away_score,
       m.home_score_ht,
       m.away_score_ht,
       h.short_name   AS home_short_name,
       h.abbreviation AS home_abbr,
       a.short_name   AS away_short_name,
       a.abbreviation AS away_abbr
FROM silver.matches m
JOIN silver.teams h ON h.team_id = m.home_team_id
JOIN silver.teams a ON a.team_id = m.away_team_id
WHERE m.match_id = %(match_id)s
"""


def fetch_match(conn, match_id: int) -> dict[str, Any]:
    row = _one(conn, MATCH_SQL, {"match_id": match_id})
    if row is None:
        raise LookupError(f"match_id {match_id} does not exist in silver.matches")
    return row


def fetch_team_match_ids(conn, cs_id: int, team_id: int) -> list[int]:
    """Every match of one club in one season, oldest first."""
    return [
        int(row["match_id"])
        for row in _rows(
            conn,
            """SELECT match_id
               FROM gold.team_match_stats
               WHERE competition_season_id = %(cs_id)s AND team_id = %(team_id)s
               ORDER BY matchday, match_date""",
            {"cs_id": cs_id, "team_id": team_id},
        )
    ]


# The totals of §7.2 that gold holds (the other two: MATCH_OPEN_PLAY_SQL) plus the columns other blocks read from the same row:
# the defensive line the pitch draws and the goals the header prints.
MATCH_TOTAL_COLUMNS = [
    "possession_pct", "xg_for", "shots", "shots_on_target", "big_chances",
    "passes_completed", "pass_completion_rate", "final_third_entries",
    "touches_in_box", "xt_for", "yellow_cards", "red_cards",
    "fouls_committed", "duels_won", "ball_recoveries", "corners_for",
    "xg_open_play", "xg_set_piece",
]
MATCH_EXTRA_COLUMNS = ["defensive_line_height", "goals_for", "goals_against"]


def fetch_match_team_stats(conn, match_id: int) -> list[dict[str, Any]]:
    """Both rows of gold.team_match_stats for one match, with the SITE_COLUMNS
    among them counted as Temporada and the lab count them (xG by tipo de jugada)."""
    assert_columns_exist(conn, "gold.team_match_stats",
                         MATCH_TOTAL_COLUMNS + MATCH_EXTRA_COLUMNS)
    cols = ", ".join(f"{SITE_COLUMNS.get(c, f'tms.{c}')} AS {c}"
                     for c in MATCH_TOTAL_COLUMNS + MATCH_EXTRA_COLUMNS)
    rows = _rows(
        conn,
        f"""SELECT tms.team_id, tms.is_home, {cols}
            FROM {SITE_MATCHES}
            WHERE tms.match_id = %(match_id)s""",
        {"match_id": match_id},
    )
    if len(rows) != 2:
        raise LookupError(
            f"gold.team_match_stats has {len(rows)} rows for match {match_id}, "
            "expected 2; run `python -m src.gold.build_gold`"
        )
    return rows


# A pass that restarts play: free kick (5), corner (6), throw-in (107), goal
# kick (124), kick-off (279), the qualifiers `gold.pass_receptions.restart`
# reads. "Open play" on screen 02 is every action that is not one, so the
# network, the flows, the xT surface, the progression map and the two totals
# below agree. What follows a restart (the header after a corner) is open play.
IS_RESTART = """(e.event_type IN ('Pass', 'Offside Pass')
       AND COALESCE(e.raw_data->'qualifier' @> ANY (ARRAY[
           '[{"qualifierId": 5}]', '[{"qualifierId": 6}]', '[{"qualifierId": 107}]',
           '[{"qualifierId": 124}]', '[{"qualifierId": 279}]']::jsonb[]), FALSE))"""

# The two totals gold has no column for (§7.2, 29 Dec 2026). VAEP: the lab's
# "play" set (VAEP_ZONES_SQL: pass, cross, take-on, carry), so no shot, no
# defending and none of the fouls and deflections Opta logs twice. Crosses: Q2
# passes that end in the box from outside it, `passes_into_penalty_area`'s rule.
MATCH_OPEN_PLAY_SQL = f"""
SELECT team_id,
       COALESCE(SUM(vaep_value) FILTER (WHERE spadl_type_id IN (0, 1, 7, 21)), 0)
                                                               AS vaep_open_play,
       COUNT(*) FILTER (WHERE into_box)                        AS crosses_into_box,
       COUNT(*) FILTER (WHERE into_box AND outcome = 'success') AS crosses_into_box_completed
FROM (
    SELECT e.team_id, e.vaep_value, e.spadl_type_id, e.outcome,
           e.event_type = 'Pass'
           AND e.raw_data->'qualifier' @> '[{{"qualifierId": 2}}]'
           AND gold.in_box(e.end_x, e.end_y) AND NOT gold.in_box(e.x, e.y) AS into_box
    FROM silver.events e
    WHERE e.match_id = %(match_id)s AND e.team_id IS NOT NULL
      AND NOT {IS_RESTART}
) a
GROUP BY team_id
"""


def fetch_match_open_play(conn, match_id: int) -> list[dict[str, Any]]:
    """Both teams' open-play VAEP and crosses into the box."""
    return _rows(conn, MATCH_OPEN_PLAY_SQL, {"match_id": match_id})


MOMENTUM_SQL = """
SELECT team_id,
       period,
       greatest(minute, 1) AS minute,
       sum(xt)             AS xt
FROM silver.events
WHERE match_id = %(match_id)s AND xt IS NOT NULL AND period IN (1, 2)
GROUP BY team_id, period, greatest(minute, 1)
"""


def fetch_momentum(conn, match_id: int) -> list[dict[str, Any]]:
    """xT per team per (period, minute). Minute 0 is folded into minute 1.

    The stream's clock starts at 0 (kick-off is second 0 of minute 0) and the
    chart's first bin is minute 1, so those few events belong to the opening
    bin rather than to a bin the axis never draws.

    The period is part of the key because the clock does NOT run through:
    the second half starts again at minute 45, so a first half with three
    minutes of stoppage has minutes 45-47 twice in the same match. Grouping
    by minute alone stacked the end of one half onto the start of the other.
    """
    return _rows(conn, MOMENTUM_SQL, {"match_id": match_id})


# Every name the site prints comes from `silver.players.match_name` — the
# provider's short display form ("Pere Milla"), the one column that is filled
# for every player and never drifts. `silver.events.player_name` is a copy
# taken at load time and disagrees with it on ~17k rows (accents, mostly), so
# the event queries join `players` rather than read the copy.
#
# `off_player_name` (1 Nov 2026): the player a substitute replaced. Opta emits
# a substitution as typeId 18 (player off) immediately followed by typeId 19
# (player on) for the same team — 4,702 of 4,703 pairs adjacent in
# (json_index, event_id) order, measured that day — so the previous event of a
# 19 names who went off. Null when the pair is not adjacent.
MARKERS_SQL = """
WITH ev AS (
    SELECT e.*,
           lag(e.type_id)   OVER w AS prev_type_id,
           lag(e.team_id)   OVER w AS prev_team_id,
           lag(e.player_id) OVER w AS prev_player_id
    FROM silver.events e
    WHERE e.match_id = %(match_id)s
    WINDOW w AS (ORDER BY e.json_index, e.event_id)
)
SELECT e.event_id, e.minute, e.period, e.type_id, e.event_type, e.team_id,
       e.player_id,
       COALESCE(p.match_name, e.player_name) AS player_name,
       CASE WHEN e.type_id = 19 AND e.prev_type_id = 18
                 AND e.prev_team_id = e.team_id
            THEN po.match_name END AS off_player_name,
       gold.is_own_goal(e.raw_data)  AS own_goal,
       e.raw_data -> 'qualifier' AS qualifiers
FROM ev e
LEFT JOIN silver.players p  ON p.player_id  = e.player_id
LEFT JOIN silver.players po ON po.player_id = e.prev_player_id
WHERE e.event_type = 'Goal' OR e.type_id IN (17, 19, 30)
ORDER BY e.period, e.minute, e.json_index, e.event_id
"""


def fetch_match_markers(conn, match_id: int) -> list[dict[str, Any]]:
    """Goals, cards, players coming on, and period ends.

    Only typeId 19 (player on) is read for substitutions: 18 and 19 come in
    pairs and drawing both would put two lines on the same minute. The 18 is
    still read, as `off_player_name` on its 19.
    """
    return _rows(conn, MARKERS_SQL, {"match_id": match_id})


# On-ball events, for a player's mean position. The excluded types are the
# administrative ones that carry a coordinate but describe no touch.
NETWORK_NODES_SQL = """
SELECT ml.player_id,
       -- As the chains name him: Gavi, not Páez Gavira.
       COALESCE(p.known_name, p.short_last_name, p.last_name) AS surname,
       ml.shirt_number,
       avg(e.x)          AS x,
       avg(e.y)          AS y,
       max(pms.touches)  AS touches,
       count(e.event_id) AS on_ball_events
FROM silver.match_lineups ml
JOIN silver.players p ON p.player_id = ml.player_id
LEFT JOIN gold.player_match_stats pms
       ON pms.match_id = ml.match_id AND pms.player_id = ml.player_id
LEFT JOIN silver.events e
       ON e.match_id = ml.match_id
      AND e.player_id = ml.player_id
      AND e.x IS NOT NULL
      AND e.event_type NOT IN ('Card', 'Player off', 'Player on',
                               'Team set up', 'Formation change')
WHERE ml.match_id = %(match_id)s
  AND ml.team_id = %(team_id)s
  AND ml.starting_xi
GROUP BY ml.player_id, surname, ml.shirt_number, ml.formation_position
HAVING count(e.event_id) > 0
ORDER BY ml.formation_position
"""


def fetch_network_nodes(conn, match_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, NETWORK_NODES_SQL, {"match_id": match_id, "team_id": team_id})


# OPEN-PLAY completed passes from gold.pass_receptions (12 Nov 2026). Before,
# this read silver.events with a match-wide lead(): every completed pass,
# restarts included (a goalkeeper-defender edge of 5 was all goal kicks), and
# a pass followed by an opponent's Attempted Tackle / Challenge before the
# receiver's touch was dropped. pass_receptions resolves the receiver on the
# team's own stream and carries `restart`. Before/after over 88 Espanyol
# matches: 1,986 -> 1,861 drawn XI edges, 17,181 -> 15,311 passes on them.
NETWORK_EDGES_SQL = """
WITH ev AS (
    SELECT pr.team_id, pr.passer_id AS player_id, pr.receiver_id AS next_player,
           e.value_assist
    FROM gold.pass_receptions pr
    JOIN silver.events e ON e.event_id = pr.pass_event_id
    WHERE pr.match_id = %(match_id)s
      AND pr.restart IS NULL
)
SELECT least(player_id, next_player)    AS player_a,
       greatest(player_id, next_player) AS player_b,
       count(*)                         AS passes,
       -- Per direction, a = the lower player_id (1 Nov 2026, for the edge
       -- hover). Key pass / assist: Q-derived `value_assist` on the pass
       -- (13/14/15 the shot missed or was saved, 16 it was a goal), the
       -- football-metrics definitions; the receiver is the next event's
       -- player, who is the shooter.
       count(*) FILTER (WHERE player_id < next_player) AS passes_ab,
       count(*) FILTER (WHERE player_id > next_player) AS passes_ba,
       count(*) FILTER (WHERE player_id < next_player
                          AND value_assist IN ('13', '14', '15')) AS key_passes_ab,
       count(*) FILTER (WHERE player_id > next_player
                          AND value_assist IN ('13', '14', '15')) AS key_passes_ba,
       count(*) FILTER (WHERE player_id < next_player
                          AND value_assist = '16') AS assists_ab,
       count(*) FILTER (WHERE player_id > next_player
                          AND value_assist = '16') AS assists_ba
FROM ev
WHERE team_id = %(team_id)s
  AND next_player <> player_id
GROUP BY 1, 2
HAVING count(*) >= %(min_combinations)s
ORDER BY passes DESC, 1, 2
"""


def fetch_network_edges(conn, match_id: int, team_id: int,
                        min_combinations: int) -> list[dict[str, Any]]:
    return _rows(conn, NETWORK_EDGES_SQL, {
        "match_id": match_id,
        "team_id": team_id,
        "min_combinations": min_combinations,
    })


# Body part, blocked and big chance are qualifier reads (§14 item 3 keeps the
# option of moving to spadl_bodypart_id open). Q82 is what separates a save
# from a block: both arrive as 'Attempt Saved'.
SHOTS_SQL = """
SELECT e.event_id,
       e.team_id,
       e.player_id,
       COALESCE(p.match_name, e.player_name) AS player_name,
       e.minute,
       e.sequence_id,
       e.event_type,
       e.x, e.y, e.xg,
       e.shot_play_pattern,
       e.first_time,
       e.goal_mouth_y,
       e.goal_mouth_z,
       e.raw_data -> 'qualifier' @> '[{"qualifierId": 82}]'  AS blocked,
       e.raw_data -> 'qualifier' @> '[{"qualifierId": 214}]' AS big_chance,
       e.raw_data -> 'qualifier' @> '[{"qualifierId": 15}]'  AS headed,
       e.raw_data -> 'qualifier' @> '[{"qualifierId": 20}]'  AS right_foot,
       e.raw_data -> 'qualifier' @> '[{"qualifierId": 72}]'  AS left_foot
FROM silver.events e
LEFT JOIN silver.players p ON p.player_id = e.player_id
WHERE e.match_id = %(match_id)s
  AND gold.is_shot(e.event_type, e.raw_data)
ORDER BY e.period, e.minute, e.json_index, e.event_id
"""


def fetch_shots(conn, match_id: int) -> list[dict[str, Any]]:
    """Both teams' shots. Mirroring the opponent happens in match.py.

    An own goal is not a shot (`gold.is_shot`): it ships in a list of its own,
    `fetch_own_goals`, so nothing that counts shots can include one.
    """
    return _rows(conn, SHOTS_SQL, {"match_id": match_id})


# Opta logs an own goal in its SCORER's frame; `x`, `y` here are in the frame of
# the team that BENEFITS, the side of the pitch it is drawn on. The chain is the
# one gold gave the outcome `own_goal_for`: always the last before the goal.
OWN_GOALS_SQL = """
SELECT e.match_id, e.team_id AS scorer_team_id, e.player_id,
       COALESCE(p.match_name, e.player_name) AS player_name,
       e.minute, 105 - e.x AS x, 68 - e.y AS y,
       c.sequence_id, c.play_id, c.play_type
FROM silver.events e
JOIN silver.matches m USING (match_id)
LEFT JOIN silver.players p ON p.player_id = e.player_id
LEFT JOIN LATERAL (
    SELECT s.sequence_id, pl.play_id, pl.play_type
    FROM gold.sequences s
    JOIN gold.plays pl ON pl.play_id = s.play_id
    JOIN silver.events last ON last.event_id = s.end_event_id
    WHERE s.match_id = e.match_id AND s.outcome = 'own_goal_for'
      AND s.team_id <> e.team_id
      AND (last.json_index, last.event_id) < (e.json_index, e.event_id)
    ORDER BY last.json_index DESC, last.event_id DESC
    LIMIT 1
) c ON TRUE
WHERE e.event_type = 'Goal' AND gold.is_own_goal(e.raw_data)
  AND m.status = 'completed'
  AND (%(match_id)s::int IS NULL OR e.match_id = %(match_id)s)
  AND (%(cs_id)s::int IS NULL OR m.competition_season_id = %(cs_id)s)
ORDER BY e.match_id, e.period, e.json_index, e.event_id
"""


def fetch_own_goals(conn, match_id: int | None = None, cs_id: int | None = None
                    ) -> list[dict[str, Any]]:
    """The own goals of one match, or of one season."""
    return _rows(conn, OWN_GOALS_SQL, {"match_id": match_id, "cs_id": cs_id})


# The 12 x 8 grid of xt.py (§3.3). Binned with those exact edges, so the
# surface is a straight sum over the cells the model itself scored on. Open play
# only since 29 Dec 2026, like the 30 zones below: corners made the two corner
# cells the darkest of the pitch.
XT_GRID_SQL = f"""
SELECT least(floor(e.x / 105 * 12)::int, 11) AS cx,
       least(floor(e.y / 68  *  8)::int,  7) AS cy,
       sum(e.xt)                             AS xt
FROM silver.events e
WHERE e.match_id = %(match_id)s
  AND e.team_id = %(team_id)s
  AND e.xt IS NOT NULL
  AND NOT {IS_RESTART}
  AND e.x BETWEEN 0 AND 105
  AND e.y BETWEEN 0 AND 68
GROUP BY 1, 2
HAVING sum(e.xt) <> 0
ORDER BY 1, 2
"""


def fetch_xt_grid(conn, match_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, XT_GRID_SQL, {"match_id": match_id, "team_id": team_id})


# The same sum on the 30 zones of gold.pitch_zones, which is the grid the rest
# of the site draws on. Bucketed in SQL against the zone edges rather than
# re-binned from the 12 x 8 cells on the site: the two grids do not nest, and
# an area-weighted split of a cell is an estimate where this is exact.
# `x_max`/`y_max` are inclusive on the last strip/channel only, so a shot from
# the goal line (x = 105) still lands in strip 6.
XT_ZONES_SQL = f"""
SELECT z.zone_id,
       sum(e.xt) AS xt
FROM silver.events e
JOIN gold.pitch_zones z
  ON e.x >= z.x_min AND (e.x < z.x_max OR (z.x_strip = 6 AND e.x <= z.x_max))
 AND e.y >= z.y_min AND (e.y < z.y_max OR (z.y_channel = 5 AND e.y <= z.y_max))
WHERE e.match_id = %(match_id)s
  AND e.team_id = %(team_id)s
  AND e.xt IS NOT NULL
  AND NOT {IS_RESTART}
GROUP BY z.zone_id
HAVING sum(e.xt) <> 0
ORDER BY z.zone_id
"""


def fetch_xt_zones(conn, match_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, XT_ZONES_SQL, {"match_id": match_id, "team_id": team_id})


# Passing flows (WEB_DATA §7.1, 12 Nov 2026): completed OPEN-PLAY passes counted
# from the zone the pass starts in to the zone it arrives in, whoever passed.
# gold.pass_receptions is the source because it already is "one completed pass
# with a resolved receiver" and carries `restart` (NULL = open play: no kick-off,
# corner, throw-in, goal kick or free kick). The origin zone goes through
# gold.zone_id, the same helper that wrote rx_zone_id, so the two ends cannot
# disagree on a boundary. match._flows keeps the pairs with
# n >= PASS_FLOW_MIN_PASSES; same-zone passes are counted, not drawn.
PASS_FLOWS_SQL = """
SELECT gold.zone_id(pr.pass_x, pr.pass_y) AS from_zone,
       pr.rx_zone_id                      AS to_zone,
       count(*)                           AS n
FROM gold.pass_receptions pr
WHERE pr.match_id = %(match_id)s
  AND pr.team_id = %(team_id)s
  AND pr.restart IS NULL
GROUP BY 1, 2
ORDER BY n DESC, 1, 2
"""


def fetch_pass_flows(conn, match_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, PASS_FLOWS_SQL, {"match_id": match_id, "team_id": team_id})


# `minute`, `player_name` and `sequence_id` feed the arrows' hover card and
# the click that opens the chain (22 Oct 2026). By VAEP and open play only since
# 29 Dec 2026: 223 of Espanyol's 246 corners pass gold.is_progressive, which
# only asks how much closer to goal the ball ends. `chipped` is Opta's Q155;
# a launch (Q157) or a header never carries it, so its absence is not "along
# the ground".
PROGRESSION_SQL = f"""
SELECT e.event_type, e.x, e.y, e.end_x, e.end_y, e.xt, e.vaep_value, e.outcome,
       COALESCE(e.raw_data->'qualifier' @> '[{{"qualifierId": 155}}]', FALSE) AS chipped,
       e.minute, e.sequence_id, e.json_index, e.event_id,
       COALESCE(p.match_name, e.player_name) AS player_name
FROM silver.events e
LEFT JOIN silver.players p ON p.player_id = e.player_id
WHERE e.match_id = %(match_id)s
  AND e.team_id = %(team_id)s
  AND e.event_type IN ('Pass', 'Carry')
  AND e.x IS NOT NULL AND e.end_x IS NOT NULL
  AND gold.is_progressive(e.x, e.y, e.end_x, e.end_y)
  AND NOT {IS_RESTART}
ORDER BY e.vaep_value DESC NULLS LAST, e.json_index, e.event_id
LIMIT %(limit)s
"""


def fetch_progression(conn, match_id: int, team_id: int, limit: int
                      ) -> list[dict[str, Any]]:
    return _rows(conn, PROGRESSION_SQL,
                 {"match_id": match_id, "team_id": team_id, "limit": limit})


# Every defensive action of the team, which is what the block is about: the
# shape of the whole block, read against the average line.
#
# This used to be `ORDER BY e.x DESC LIMIT 34`. That drew a press, not a block:
# a team makes ~105 of these a match (median over the 458 loaded), so a third
# of them reached the page -- and not a random third, the third furthest up the
# pitch. `defensive_line_height` is averaged over all of them in
# `gold.team_match_stats`, so the dashed marker sat below the visible cloud and
# read as a bug. Chronological order now, so overlapping marks stack by time
# rather than by depth, with `json_index` as the tiebreaker the rest of the
# pipeline uses.
#
# `Aerial` joined the set on 22 Sep 2026. Opta writes a mirror record for
# both contesting players, so a team's own rows are its aerials won AND lost
# and the 50/50 split is real, not a sampling artefact -- it is the one type
# here that is a genuine two-sided duel. Median per team-match 102 -> 128.
DEFENCE_SQL = """
SELECT e.event_type, e.x, e.y, e.outcome, e.minute, e.sequence_id,
       e.json_index, e.event_id,
       COALESCE(p.match_name, e.player_name) AS player_name
FROM silver.events e
LEFT JOIN silver.players p ON p.player_id = e.player_id
WHERE e.match_id = %(match_id)s
  AND e.team_id = %(team_id)s
  AND e.event_type IN ('Tackle', 'Interception', 'Ball recovery',
                       'Challenge', 'Blocked Pass', 'Clearance', 'Aerial')
  AND e.x IS NOT NULL
ORDER BY e.minute, e.second, e.json_index, e.event_id
"""


def fetch_defensive_actions(conn, match_id: int, team_id: int
                            ) -> list[dict[str, Any]]:
    return _rows(conn, DEFENCE_SQL, {"match_id": match_id, "team_id": team_id})


# Which play each of the team's chains belongs to, and the team's shots inside
# those plays: what `match.play_ending` reads to say how the play of a recovery
# or a pass ended, rebounds included.
CHAIN_PLAYS_SQL = """
SELECT sequence_id, play_id FROM gold.sequences
WHERE match_id = %(match_id)s AND team_id = %(team_id)s
"""

PLAY_SHOTS_SQL = """
SELECT s.play_id, e.sequence_id, e.json_index, e.event_id, e.event_type = 'Goal' AS goal
FROM silver.events e
JOIN gold.sequences s ON s.sequence_id = e.sequence_id AND s.team_id = e.team_id
WHERE e.match_id = %(match_id)s AND e.team_id = %(team_id)s
  AND gold.is_shot(e.event_type, e.raw_data)
ORDER BY e.json_index, e.event_id
"""


def fetch_play_endings(conn, match_id: int, team_id: int
                       ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """({sequence_id: play_id}, the team's shots with their play) of one match."""
    params = {"match_id": match_id, "team_id": team_id}
    return ({row["sequence_id"]: row["play_id"] for row in _rows(conn, CHAIN_PLAYS_SQL, params)},
            _rows(conn, PLAY_SHOTS_SQL, params))


# `play_type` is the tipo de jugada of the play the chain belongs to
# (md/GOLD_PLAYS.md §3); a LEFT JOIN so a gold built without the `plays`
# step reaches match.py as a NULL and fails there loudly, not as a missing row.
SEQUENCES_SQL = """
SELECT s.sequence_id, s.period, s.start_minute, s.start_second, s.duration_seconds,
       s.event_count, s.pass_count, s.shot_count, s.xt, s.xg, s.peak_p_score,
       s.start_zone, s.start_trigger, s.outcome, s.primary_phase,
       s.final_third_entry, s.penalty_box_entry,
       p.play_type, s.is_second_play
FROM gold.sequences s
LEFT JOIN gold.plays p ON p.play_id = s.play_id
WHERE s.match_id = %(match_id)s
  AND s.team_id = %(team_id)s
  AND s.event_count >= %(min_events)s
ORDER BY s.xt DESC NULLS LAST, s.start_minute, s.start_second, s.start_event_id
"""


# The chains below the floor that belong to a play the sequence lab lists
# (PLAY_IN_LAB), so that a play can be drawn without a hole.
SHORT_CHAINS_SQL = SEQUENCES_SQL.replace(
    "s.event_count >= %(min_events)s",
    "s.event_count < %(min_events)s AND (p.event_count >= 2 OR p.shot_count > 0)",
)


def fetch_short_chains(conn, match_id: int, team_id: int, min_events: int
                       ) -> list[dict[str, Any]]:
    return _rows(conn, SHORT_CHAINS_SQL, {
        "match_id": match_id, "team_id": team_id, "min_events": min_events,
    })


def fetch_sequences(conn, match_id: int, team_id: int, min_events: int
                    ) -> list[dict[str, Any]]:
    """All of the match's sequences above the event floor, best xT first."""
    return _rows(conn, SEQUENCES_SQL, {
        "match_id": match_id, "team_id": team_id, "min_events": min_events,
    })


# The team-mate caught offside: Opta puts his source id in Q7 of the pass.
OFFSIDE_SURNAME = """(SELECT COALESCE(op.short_last_name, op.last_name)
        FROM jsonb_array_elements(e.raw_data -> 'qualifier') oq
        JOIN silver.players op ON op.source_player_id = oq ->> 'value'
        WHERE e.event_type = 'Offside Pass' AND oq ->> 'qualifierId' = '7'
        LIMIT 1)"""

SEQUENCE_EVENTS_SQL = f"""
SELECT e.sequence_id,
       e.event_id,
       e.json_index,
       e.event_type,
       e.minute, e.second,
       e.x, e.y, e.end_x, e.end_y,
       e.outcome,
       e.spadl_result_id,
       e.player_id,
       e.xg,
       e.goal_mouth_y,
       COALESCE(p.short_last_name, p.last_name)   AS surname,
       COALESCE(e.jersey_number, ml.shirt_number) AS shirt_number,
       -- Every qualifier id on the event. match.py reads the cross (Q2), the
       -- pass sub-types (Q1/Q3/Q4) and the restarts (Q5/Q6/Q107/Q124/Q279).
       COALESCE(ARRAY(SELECT (q ->> 'qualifierId')::int
                      FROM jsonb_array_elements(e.raw_data -> 'qualifier') q),
                ARRAY[]::int[])                    AS qualifier_ids,
       {OFFSIDE_SURNAME} AS offside_surname
FROM silver.events e
LEFT JOIN silver.players p ON p.player_id = e.player_id
LEFT JOIN silver.match_lineups ml
       ON ml.match_id = e.match_id AND ml.player_id = e.player_id
WHERE e.match_id = %(match_id)s
  AND e.team_id = %(team_id)s
  AND e.sequence_id = ANY(%(sequence_ids)s)
  AND e.x IS NOT NULL
ORDER BY e.sequence_id, e.json_index, e.event_id
"""


def fetch_sequence_events(conn, match_id: int, team_id: int,
                          sequence_ids: list[str]) -> list[dict[str, Any]]:
    """Every event of the given sequences, in the project's canonical order.

    Filtered to the sequence owner's events. A sequence carries the OPPONENT's
    failed contests too -- an attempted tackle, a lost aerial, a challenge --
    under the same `sequence_id` (GOLD_SEQUENCES.md §6); they are part of the
    possession but not of the chain being drawn, and without this filter each
    one put an opponent's shirt number on the published team's pitch.
    """
    if not sequence_ids:
        return []
    return _rows(conn, SEQUENCE_EVENTS_SQL, {
        "match_id": match_id, "team_id": team_id, "sequence_ids": sequence_ids,
    })


# The other side of the same chains: the opponent's touches and failed contests
# that never took the ball. Never drawn; match.with_rivals ties each one to an
# action, so its hover card can say why the ball or the player moved.
# `victim_id` is the player an Attempted Tackle was aimed at (Q399).
SEQUENCE_RIVALS_SQL = """
SELECT e.sequence_id, e.json_index, e.event_type, e.outcome,
       COALESCE(p.known_name, p.short_last_name, p.last_name) AS surname,
       (SELECT vp.player_id
        FROM jsonb_array_elements(e.raw_data -> 'qualifier') vq
        JOIN silver.players vp ON vp.source_player_id = vq ->> 'value'
        WHERE vq ->> 'qualifierId' = '399'
        LIMIT 1) AS victim_id
FROM silver.events e
JOIN gold.sequences s ON s.sequence_id = e.sequence_id AND s.match_id = e.match_id
JOIN silver.players p ON p.player_id = e.player_id
WHERE e.sequence_id = ANY(%(sequence_ids)s)
  AND e.team_id <> s.team_id
  AND e.event_type = ANY(%(types)s)
ORDER BY e.sequence_id, e.json_index, e.event_id
"""


def fetch_sequence_rivals(conn, sequence_ids: list[str], types: list[str]
                          ) -> list[dict[str, Any]]:
    if not sequence_ids:
        return []
    return _rows(conn, SEQUENCE_RIVALS_SQL, {"sequence_ids": sequence_ids, "types": types})


MATCH_PLAYER_COLUMNS = [
    "ball_recoveries", "passes_completed", "passes_into_final_third", "xg", "xa",
]

MATCH_PLAYERS_SQL = """
SELECT pms.player_id,
       pms.team_id,
       t.abbreviation AS abbr,
       COALESCE(p.match_name, p.known_name, p.full_name) AS name,
       pms.minutes_played,
       {cols}
FROM gold.player_match_stats pms
JOIN silver.players p ON p.player_id = pms.player_id
JOIN silver.teams   t ON t.team_id  = pms.team_id
WHERE pms.match_id = %(match_id)s
"""


def fetch_match_players(conn, match_id: int) -> list[dict[str, Any]]:
    """Both teams' player rows; the four boxes are ranked in match.py."""
    assert_columns_exist(conn, "gold.player_match_stats", MATCH_PLAYER_COLUMNS)
    cols = ", ".join(f"pms.{c}" for c in MATCH_PLAYER_COLUMNS)
    return _rows(conn, MATCH_PLAYERS_SQL.format(cols=cols), {"match_id": match_id})


# ---------------------------------------------------------------------------
# Squad and player files (§8, §9, README-PLAYER "Data contract")
#
# Everything below is scoped to ONE club's season. The event-level queries
# read the player's own rows of silver.events, which are already in his
# team's attacking frame (§3.1), so nothing here mirrors a coordinate. Every
# ORDER BY ends on event_id, the unique key, so a refresh that changes nothing
# writes the same file.
# ---------------------------------------------------------------------------

# The bio fields of silver.players plus the season row of gold. The names are
# silver's: gold's `player_name` is the full name, too long for a 52px H1.
SQUAD_SQL = """
SELECT pss.player_id,
       p.first_name, p.last_name, p.short_first_name, p.short_last_name,
       p.known_name, p.match_name,
       p.nationality, p.preferred_foot, p.height_cm, p.date_of_birth,
       pss.shirt_number,
       pss.primary_position, pss.primary_position_group, pss.role_group,
       pss.primary_position_pct, pss.is_utility,
       pss.matches_played, pss.matches_started, pss.matches_subbed_off,
       pss.minutes_played, pss.team_matches,
       pss.yellow_cards, pss.red_cards,
       pss.penalties_taken, pss.penalties_scored
FROM gold.player_season_stats pss
JOIN silver.players p ON p.player_id = pss.player_id
WHERE pss.competition_season_id = %(cs_id)s
  AND pss.team_id = %(team_id)s
  AND pss.minutes_played > 0
ORDER BY pss.minutes_played DESC, pss.player_id
"""


def fetch_squad(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    """Every player who has played for the club this season."""
    return _rows(conn, SQUAD_SQL, {"cs_id": cs_id, "team_id": team_id})


def fetch_player_kpi_rows(conn, cs_id: int, team_id: int, columns: list[str]
                          ) -> list[dict[str, Any]]:
    """The KPI columns for every player of the club, for the rank-in-squad
    sub line. Ordered on the key so ties rank the same way every run."""
    assert_columns_exist(conn, "gold.player_season_stats", columns)
    cols = ", ".join(f"pss.{c}" for c in sorted(set(columns)))
    return _rows(
        conn,
        f"""SELECT pss.player_id, pss.minutes_played, pss.team_matches, {cols}
            FROM gold.player_season_stats pss
            WHERE pss.competition_season_id = %(cs_id)s
              AND pss.team_id = %(team_id)s
              AND pss.minutes_played > 0
            ORDER BY pss.player_id""",
        {"cs_id": cs_id, "team_id": team_id},
    )


# The player's events of the season, for this club only: a player who
# changed clubs mid-season gets one page per club, each with its own events.
_PLAYER_EVENTS_FROM = """
FROM silver.events e
JOIN silver.matches m ON m.match_id = e.match_id
WHERE m.competition_season_id = %(cs_id)s
  AND e.team_id = %(team_id)s
  AND e.player_id = %(player_id)s
"""

# One row per match the player played for the club this season, in date
# order: the match context for the page's match filter, the bio counts, and
# the gold columns the headline KPIs are rebuilt from (KPI_FORMULAS). `{cols}`
# is that column list, checked against the table before it is formatted in.
PLAYER_MATCHES_SQL = """
SELECT pms.match_id, pms.matchday, pms.match_date, pms.is_home,
       tms.goals_for, tms.goals_against,
       opp.abbreviation AS opponent_abbr, opp.short_name AS opponent_short_name,
       pms.started, pms.subbed_off, pms.minutes_played,
       pms.yellow_cards, pms.red_cards,
       COALESCE(pms.penalties_taken, 0)  AS penalties_taken,
       COALESCE(pms.penalties_scored, 0) AS penalties_scored
       {cols}
FROM gold.player_match_stats pms
JOIN gold.team_match_stats tms
  ON tms.match_id = pms.match_id AND tms.team_id = pms.team_id
JOIN silver.teams opp ON opp.team_id = pms.opponent_team_id
WHERE pms.competition_season_id = %(cs_id)s
  AND pms.team_id = %(team_id)s
  AND pms.player_id = %(player_id)s
  AND pms.minutes_played > 0
ORDER BY pms.match_date, pms.match_id
"""


def fetch_player_matches(conn, cs_id: int, team_id: int, player_id: int,
                         columns: list[str]) -> list[dict[str, Any]]:
    assert_columns_exist(conn, "gold.player_match_stats", columns)
    # Two booleans the KPIs sum as 0 / 1. Everything else is numeric
    # and may be NULL for a role it does not apply to (saves on a striker).
    booleans = {"clean_sheet", "played_full_match"}
    cols = "".join(
        f",\n       COALESCE(pms.{c}, false)::int AS {c}" if c in booleans
        else f",\n       COALESCE(pms.{c}, 0) AS {c}"
        for c in sorted(set(columns))
    )
    return _rows(conn, PLAYER_MATCHES_SQL.format(cols=cols),
                 _player_params(cs_id, team_id, player_id))


# `value_assist` is the typeId of the shot the pass created: 16 is a goal
# (assist), 13/14/15 a miss, post or save (key pass). Key passes EXCLUDE
# assists (football-metrics §3).
#
# Every pass of the season ships (16 Oct 2026): the page filters by match, so
# the caps -- the 150 most recent, the 60 best progressive by VAEP -- are applied
# on the site AFTER the filter, not here. Chronological, so "most recent" is
# the tail of the list.
PLAYER_PASSES_SQL = f"""
SELECT e.match_id, e.minute, e.sequence_id, e.x, e.y, e.end_x, e.end_y, e.xt,
       e.outcome = 'success'                       AS completed,
       gold.is_progressive(e.x, e.y, e.end_x, e.end_y) AS progressive,
       e.value_assist IN ('13', '14', '15')        AS key_pass,
       e.value_assist = '16'                       AS assist,
       e.vaep_value                                AS vaep,
       -- Kick-off, corner, throw-in, goal kick, free kick: the qualifiers
       -- gold.pass_receptions.restart reads. Pass groups use open play only.
       COALESCE(e.raw_data -> 'qualifier' @> ANY (ARRAY[
           '[{{"qualifierId": 279}}]', '[{{"qualifierId": 6}}]',
           '[{{"qualifierId": 107}}]', '[{{"qualifierId": 124}}]',
           '[{{"qualifierId": 5}}]']::jsonb[]), false)  AS restart
{_PLAYER_EVENTS_FROM}
  AND e.event_type = 'Pass'
  AND e.x IS NOT NULL AND e.end_x IS NOT NULL
ORDER BY m.match_date, e.match_id, e.json_index, e.event_id
"""


def fetch_player_passes(conn, cs_id: int, team_id: int, player_id: int
                        ) -> list[dict[str, Any]]:
    return _rows(conn, PLAYER_PASSES_SQL, _player_params(cs_id, team_id, player_id))


# Every carry of `min_length` metres or more (30 Dec 2026; progressive ones
# only until then): the shorter ones are hundreds of nudges. 'Carry' is the
# synthesised type_id = -1. Uncapped and chronological, like the passes.
PLAYER_CARRIES_SQL = f"""
SELECT e.match_id, e.minute, e.sequence_id, e.x, e.y, e.end_x, e.end_y, e.xt,
       e.outcome = 'success' AS completed,
       gold.is_progressive(e.x, e.y, e.end_x, e.end_y) AS progressive,
       gold.action_length(e.x, e.y, e.end_x, e.end_y)  AS length_m
{_PLAYER_EVENTS_FROM}
  AND e.event_type = 'Carry'
  AND e.x IS NOT NULL AND e.end_x IS NOT NULL
  AND gold.action_length(e.x, e.y, e.end_x, e.end_y) >= %(min_length)s
ORDER BY m.match_date, e.match_id, e.json_index, e.event_id
"""


def fetch_player_carries(conn, cs_id: int, team_id: int, player_id: int,
                         min_length: float) -> list[dict[str, Any]]:
    params = _player_params(cs_id, team_id, player_id)
    params["min_length"] = min_length
    return _rows(conn, PLAYER_CARRIES_SQL, params)


# The on-ball touch set of gold.player_match_stats.touches, word for word, so
# the heat map and the touch counts on the page describe the same events.
TOUCH_TYPES = ("Pass", "Carry", "Take On", "Ball touch", "Clearance",
               "Ball recovery", "Keeper pick-up", "Claim", "Punch", "Smother",
               "Goal", "Attempt Saved", "Miss", "Post")

PLAYER_TOUCH_ZONES_SQL = f"""
SELECT e.match_id, gold.zone_id(e.x, e.y) AS zone_id, count(*) AS touches
{_PLAYER_EVENTS_FROM}
  AND e.event_type = ANY(%(touch_types)s)
  AND e.x BETWEEN 0 AND 105 AND e.y BETWEEN 0 AND 68
GROUP BY 1, 2
ORDER BY 1, 2
"""


def fetch_player_touch_zones(conn, cs_id: int, team_id: int, player_id: int
                             ) -> list[dict[str, Any]]:
    params = _player_params(cs_id, team_id, player_id)
    params["touch_types"] = list(TOUCH_TYPES)
    return _rows(conn, PLAYER_TOUCH_ZONES_SQL, params)


# The same touches one by one, for the map's "events" layer (16 Oct 2026):
# the zone rows above stay the heat map's source, these are its dots. Same
# filter, so the dots of a zone add up to its count.
PLAYER_TOUCHES_SQL = f"""
SELECT e.match_id, e.minute, e.sequence_id, e.event_type, e.x, e.y
{_PLAYER_EVENTS_FROM}
  AND e.event_type = ANY(%(touch_types)s)
  AND e.x BETWEEN 0 AND 105 AND e.y BETWEEN 0 AND 68
ORDER BY m.match_date, e.match_id, e.json_index, e.event_id
"""


def fetch_player_touches(conn, cs_id: int, team_id: int, player_id: int
                         ) -> list[dict[str, Any]]:
    params = _player_params(cs_id, team_id, player_id)
    params["touch_types"] = list(TOUCH_TYPES)
    return _rows(conn, PLAYER_TOUCHES_SQL, params)


# Receptions: gold.pass_receptions by receiver. Opta records no receiver; the
# table resolves it as the next same-team action after a completed pass, and
# the reception point is the pass end (GOLD_LAYER §4.7).
PLAYER_RECEPTION_ZONES_SQL = """
SELECT match_id, rx_zone_id AS zone_id, count(*) AS receptions
FROM gold.pass_receptions
WHERE competition_season_id = %(cs_id)s
  AND team_id = %(team_id)s
  AND receiver_id = %(player_id)s
GROUP BY match_id, rx_zone_id
ORDER BY match_id, rx_zone_id
"""

# Every reception one by one (16 Oct 2026; was the progressive subset only):
# the map's "events" layer draws them all and keeps the progressive ones --
# progressive pass AND first action within `max_gap` of the pass end
# (README-PLAYER §3b) -- loud. `sequence_id` is the pass's chain.
PLAYER_RECEPTIONS_SQL = """
SELECT match_id, minute, sequence_id, rx_x, rx_y, rx_in_box,
       is_progressive AND rx_gap_m <= %(max_gap)s AS progressive
FROM gold.pass_receptions
WHERE competition_season_id = %(cs_id)s
  AND team_id = %(team_id)s
  AND receiver_id = %(player_id)s
ORDER BY match_date, match_id, pass_event_id
"""


def fetch_player_reception_zones(conn, cs_id: int, team_id: int, player_id: int
                                 ) -> list[dict[str, Any]]:
    return _rows(conn, PLAYER_RECEPTION_ZONES_SQL,
                 _player_params(cs_id, team_id, player_id))


def fetch_player_receptions(conn, cs_id: int, team_id: int, player_id: int,
                            max_gap: float) -> list[dict[str, Any]]:
    params = _player_params(cs_id, team_id, player_id)
    params["max_gap"] = max_gap
    return _rows(conn, PLAYER_RECEPTIONS_SQL, params)


# Same columns and qualifier reads as SHOTS_SQL, so a shot here and the same
# shot on its match page are drawn identically.
PLAYER_SHOTS_SQL = f"""
SELECT e.event_id, e.match_id, m.matchday, e.sequence_id,
       e.minute, e.event_type, e.x, e.y, e.xg,
       e.shot_play_pattern, e.first_time, e.goal_mouth_y, e.goal_mouth_z,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 82}}]'  AS blocked,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 214}}]' AS big_chance,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 15}}]'  AS headed,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 20}}]'  AS right_foot,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 72}}]'  AS left_foot
{_PLAYER_EVENTS_FROM}
  AND gold.is_shot(e.event_type, e.raw_data)
  AND e.x IS NOT NULL
ORDER BY m.match_date, e.match_id, e.period, e.minute, e.json_index, e.event_id
"""


def fetch_player_shots(conn, cs_id: int, team_id: int, player_id: int
                       ) -> list[dict[str, Any]]:
    return _rows(conn, PLAYER_SHOTS_SQL, _player_params(cs_id, team_id, player_id))


# The goal view (30 Dec 2026). On target is the project's rule: a goal, or an
# 'Attempt Saved' without Q82 (a blocked shot never reached the goal).
_ON_TARGET = """(gold.is_goal(e.event_type, e.raw_data)
       OR (e.event_type = 'Attempt Saved'
           AND NOT COALESCE(e.raw_data -> 'qualifier' @> '[{"qualifierId": 82}]', false)))"""

# What a goalkeeper faced on target while on the pitch: the opponent's events
# inside gold's minute window (build_player_match_stats.sql, keeper_faced).
# The goalmouth pair is the goal itself and has no attacking direction.
KEEPER_SHOTS_SQL = f"""
SELECT e.match_id, e.minute, e.event_type, e.first_time, e.shot_play_pattern,
       e.goal_mouth_y, e.goal_mouth_z,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 15}}]' AS headed,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 20}}]' AS right_foot,
       e.raw_data -> 'qualifier' @> '[{{"qualifierId": 72}}]' AS left_foot,
       COALESCE(p.short_last_name, p.last_name) AS surname
FROM gold.player_match_stats pms
JOIN silver.matches m ON m.match_id = pms.match_id
JOIN silver.match_lineups ml
  ON ml.match_id = pms.match_id AND ml.player_id = pms.player_id
JOIN silver.events e
  ON e.match_id = pms.match_id
 AND e.team_id <> pms.team_id
 AND e.minute BETWEEN COALESCE(ml.minute_in, 0)
                  AND COALESCE(ml.minute_out, m.match_length_min)
LEFT JOIN silver.players p ON p.player_id = e.player_id
WHERE pms.competition_season_id = %(cs_id)s
  AND pms.team_id = %(team_id)s
  AND pms.player_id = %(player_id)s
  AND pms.position = 'GK'
  AND {_ON_TARGET}
ORDER BY m.match_date, e.match_id, e.period, e.minute, e.json_index, e.event_id
"""


def fetch_keeper_shots(conn, cs_id: int, team_id: int, player_id: int
                       ) -> list[dict[str, Any]]:
    return _rows(conn, KEEPER_SHOTS_SQL, _player_params(cs_id, team_id, player_id))


# La Liga's on-target shots of one season by where they crossed the goal, no
# penalties: the reference beside a player's thirds.
LEAGUE_GOALMOUTH_SQL = f"""
SELECT e.goal_mouth_y, e.first_time,
       COALESCE(e.raw_data -> 'qualifier' @> '[{{"qualifierId": 15}}]', false) AS headed,
       COALESCE(e.raw_data -> 'qualifier' @> '[{{"qualifierId": 20}}]', false) AS right_foot,
       COALESCE(e.raw_data -> 'qualifier' @> '[{{"qualifierId": 72}}]', false) AS left_foot,
       count(*) AS shots,
       count(*) FILTER (WHERE e.event_type = 'Goal') AS goals
FROM silver.events e
JOIN silver.matches m ON m.match_id = e.match_id
WHERE m.competition_season_id = %(cs_id)s
  AND {_ON_TARGET}
  AND e.shot_play_pattern IS DISTINCT FROM 'penalty'
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 2, 3, 4, 5
"""


def fetch_league_goalmouth(conn, cs_id: int) -> list[dict[str, Any]]:
    return _rows(conn, LEAGUE_GOALMOUTH_SQL, {"cs_id": cs_id})


# README-PLAYER §3b: won = Tackle success, Interception, Ball recovery,
# Blocked Pass, Clearance; lost = Tackle failure, Attempted Tackle, Challenge.
# Aerials are left out on purpose: they are duels on the percentile cards,
# and on a centre back's map ~150 of them bury every other mark.
PLAYER_DEFENCE_SQL = f"""
SELECT e.match_id, e.event_type, e.x, e.y, e.outcome, e.minute, m.matchday,
       e.sequence_id
{_PLAYER_EVENTS_FROM}
  AND e.event_type IN ('Tackle', 'Interception', 'Ball recovery', 'Blocked Pass',
                       'Clearance', 'Attempted Tackle', 'Challenge')
  AND e.x IS NOT NULL
ORDER BY m.match_date, e.match_id, e.json_index, e.event_id
"""


def fetch_player_defence(conn, cs_id: int, team_id: int, player_id: int
                         ) -> list[dict[str, Any]]:
    return _rows(conn, PLAYER_DEFENCE_SQL, _player_params(cs_id, team_id, player_id))


# Every chain the player touched while his team had the ball, with 3+ events
# (GOLD_LAYER §4.1.9). `is_possessing_team` drops the sandwich and deflection
# rows (§4.1.0 #2). The page ranks this index for whatever matches are
# selected, and draws a chain from its match file (WEB_DATA §7.3) -- the same
# sequence_id, because both files come out of the same export run.
PLAYER_SEQUENCE_INDEX_SQL = """
SELECT s.sequence_id, s.match_id, s.start_event_id,
       s.xt, s.peak_p_score, s.shot_count, s.pass_count
FROM gold.sequence_players sp
JOIN gold.sequences s ON s.sequence_id = sp.sequence_id
JOIN silver.matches m ON m.match_id = s.match_id
WHERE sp.competition_season_id = %(cs_id)s
  AND sp.team_id = %(team_id)s
  AND sp.player_id = %(player_id)s
  AND sp.is_possessing_team
  AND s.event_count >= %(min_events)s
ORDER BY m.match_date, s.match_id, s.start_event_id
"""


def fetch_player_sequence_index(conn, cs_id: int, team_id: int, player_id: int,
                                min_events: int) -> list[dict[str, Any]]:
    params = _player_params(cs_id, team_id, player_id)
    params["min_events"] = min_events
    return _rows(conn, PLAYER_SEQUENCE_INDEX_SQL, params)


# Every possession of the season with `min_events`+ actions and a peak danger,
# ranked: percent_rank, the share of La Liga's with less danger. Only this
# club's come back; the rank is over the league's.
DANGER_RANK_SQL = """
SELECT sequence_id, danger_pct FROM (
    SELECT sequence_id, team_id,
           100 * percent_rank() OVER (ORDER BY peak_p_score) AS danger_pct
    FROM gold.sequences
    WHERE competition_season_id = %(cs_id)s
      AND event_count >= %(min_events)s
      AND peak_p_score IS NOT NULL
) ranked
WHERE team_id = %(team_id)s
ORDER BY sequence_id
"""

LEAGUE_CHAINS_SQL = """
SELECT count(*) AS sequences,
       100.0 * count(*) FILTER (WHERE shot_count > 0) / count(*) AS shot_share
FROM gold.sequences
WHERE competition_season_id = %(cs_id)s AND event_count >= %(min_events)s
"""


# What a danger figure is read against: half of La Liga's plays stay under the
# first, the top 10% and the top 1% start at the others. In %.
DANGER_SCALE_SQL = """
SELECT percentile_cont(ARRAY[0.5, 0.9, 0.99]) WITHIN GROUP (ORDER BY 100 * peak_p_score) AS cuts
FROM gold.sequences
WHERE competition_season_id = %(cs_id)s AND event_count >= %(min_events)s
  AND peak_p_score IS NOT NULL
"""


def fetch_danger_scale(conn, cs_id: int, min_events: int) -> list[float]:
    """[median, start of the top 10%, start of the top 1%] of the season."""
    return _rows(conn, DANGER_SCALE_SQL, {"cs_id": cs_id, "min_events": min_events})[0]["cuts"]


def fetch_danger_ranks(conn, cs_id: int, team_id: int, min_events: int) -> dict[str, float]:
    rows = _rows(conn, DANGER_RANK_SQL,
                 {"cs_id": cs_id, "team_id": team_id, "min_events": min_events})
    return {row["sequence_id"]: float(row["danger_pct"]) for row in rows}


def fetch_league_chains(conn, cs_id: int, min_events: int) -> dict[str, Any]:
    return _rows(conn, LEAGUE_CHAINS_SQL, {"cs_id": cs_id, "min_events": min_events})[0]


# The match file's sequence header (SEQUENCES_SQL), for chosen chains across
# matches: the season top lists ship in full so the default view needs no
# fetch.
PLAYER_SEQUENCE_ROWS_SQL = """
SELECT s.sequence_id, s.match_id, s.period, s.start_minute, s.start_second, s.duration_seconds,
       s.event_count, s.pass_count, s.shot_count, s.xt, s.xg, s.peak_p_score,
       s.start_zone, s.start_trigger, s.outcome, s.primary_phase,
       s.final_third_entry, s.penalty_box_entry,
       p.play_type, s.is_second_play
FROM gold.sequences s
LEFT JOIN gold.plays p ON p.play_id = s.play_id
WHERE s.team_id = %(team_id)s
  AND s.sequence_id = ANY(%(sequence_ids)s)
ORDER BY s.sequence_id
"""

# SEQUENCE_EVENTS_SQL without the match scope.
PLAYER_SEQUENCE_EVENTS_SQL = f"""
SELECT e.sequence_id,
       e.event_id,
       e.json_index,
       e.event_type,
       e.minute, e.second,
       e.x, e.y, e.end_x, e.end_y,
       e.outcome,
       e.spadl_result_id,
       e.player_id,
       e.xg,
       e.goal_mouth_y,
       COALESCE(p.short_last_name, p.last_name)   AS surname,
       COALESCE(e.jersey_number, ml.shirt_number) AS shirt_number,
       COALESCE(ARRAY(SELECT (q ->> 'qualifierId')::int
                      FROM jsonb_array_elements(e.raw_data -> 'qualifier') q),
                ARRAY[]::int[])                    AS qualifier_ids,
       {OFFSIDE_SURNAME} AS offside_surname
FROM silver.events e
LEFT JOIN silver.players p ON p.player_id = e.player_id
LEFT JOIN silver.match_lineups ml
       ON ml.match_id = e.match_id AND ml.player_id = e.player_id
WHERE e.team_id = %(team_id)s
  AND e.sequence_id = ANY(%(sequence_ids)s)
  AND e.x IS NOT NULL
ORDER BY e.sequence_id, e.json_index, e.event_id
"""


def fetch_player_sequence_rows(conn, team_id: int, sequence_ids: list[str]
                               ) -> list[dict[str, Any]]:
    if not sequence_ids:
        return []
    return _rows(conn, PLAYER_SEQUENCE_ROWS_SQL,
                 {"team_id": team_id, "sequence_ids": sequence_ids})


def fetch_player_sequence_events(conn, team_id: int, sequence_ids: list[str]
                                 ) -> list[dict[str, Any]]:
    if not sequence_ids:
        return []
    return _rows(conn, PLAYER_SEQUENCE_EVENTS_SQL,
                 {"team_id": team_id, "sequence_ids": sequence_ids})


def _player_params(cs_id: int, team_id: int, player_id: int,
                   limit: int | None = None) -> dict[str, Any]:
    params: dict[str, Any] = {"cs_id": cs_id, "team_id": team_id, "player_id": player_id}
    if limit is not None:
        params["limit"] = limit
    return params


# ---------------------------------------------------------------------------
# VAEP: the lab's value blocks and /metodologia (WEB_DATA §10b)
# ---------------------------------------------------------------------------

# One family per SPADL type. Two rows are set apart because the value is an
# artefact of how Opta logs them, not of what the player did: `foul` (Opta
# writes one row per side, so the fouled player is charged too) and
# `deflection` (Ball touch with outcome 'success'). The site shows neither.
VAEP_FAMILY = """
CASE WHEN e.spadl_type_id = 0             THEN 'pass'
     WHEN e.spadl_type_id = 1             THEN 'cross'
     WHEN e.spadl_type_id = 21            THEN 'carry'
     WHEN e.spadl_type_id = 7             THEN 'take_on'
     WHEN e.spadl_type_id IN (3, 4, 5, 6) THEN 'set_piece'
     WHEN e.spadl_type_id IN (2, 22)      THEN 'restart'
     WHEN e.spadl_type_id IN (11, 12, 13) THEN 'shot'
     WHEN e.spadl_type_id = 9             THEN 'tackle'
     WHEN e.spadl_type_id = 10            THEN 'interception'
     WHEN e.spadl_type_id = 18            THEN 'clearance'
     WHEN e.spadl_type_id BETWEEN 14 AND 17 THEN 'keeper'
     WHEN e.spadl_type_id = 8             THEN 'foul'
     WHEN e.spadl_type_id = 19 AND e.outcome = 'success' THEN 'deflection'
     WHEN e.spadl_type_id = 19            THEN 'touch'
END"""

# A loss: an open-play pass, cross, take-on or touch that failed. A player
# robbed while carrying is not here: Dispossessed has no SPADL type, and the
# model credits the opponent's tackle instead.
VAEP_IS_LOSS = """(e.spadl_type_id IN (0, 1, 7) AND e.spadl_result_id = 0
                   OR e.spadl_type_id = 19 AND e.outcome <> 'success')"""

VAEP_FAMILIES_SQL = f"""
SELECT e.match_id, e.team_id, {VAEP_FAMILY} AS family,
       COUNT(*)              AS n,
       SUM(e.vaep_value)     AS v,
       COUNT(*)              FILTER (WHERE {VAEP_IS_LOSS}) AS loss_n,
       -SUM(e.vaep_offensive) FILTER (WHERE {VAEP_IS_LOSS}) AS loss_chance,
       -SUM(e.vaep_defensive) FILTER (WHERE {VAEP_IS_LOSS}) AS loss_risk,
       -- The "play" set of VAEP_ZONES_SQL, in its last ten zones.
       SUM(e.vaep_value) FILTER (WHERE e.spadl_type_id IN (0, 1, 7, 21)
                                   AND gold.zone_id(e.x, e.y) >= 50)  AS final_third
FROM silver.events e
JOIN silver.matches m ON m.match_id = e.match_id
WHERE m.competition_season_id = %(cs_id)s
  AND e.vaep_value IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""


def fetch_vaep_families(conn, cs_id: int) -> list[dict[str, Any]]:
    """Every club's VAEP per match and action family, with its losses."""
    return _rows(conn, VAEP_FAMILIES_SQL, {"cs_id": cs_id})


VAEP_ZONES_SQL = f"""
SELECT e.match_id, gold.zone_id(e.x, e.y) AS zone_id,
       -- Without the goalkeeper's: his many short, safe passes lit up the own box.
       COUNT(*)          FILTER (WHERE e.spadl_type_id IN (0, 1, 7, 21)
                                   AND pms.position_group IS DISTINCT FROM 'GK') AS play_n,
       SUM(e.vaep_value) FILTER (WHERE e.spadl_type_id IN (0, 1, 7, 21)
                                   AND pms.position_group IS DISTINCT FROM 'GK') AS play_v,
       SUM(e.vaep_value) FILTER (WHERE e.spadl_type_id IN (0, 1, 7, 21)
                                   AND pms.position_group = 'GK')                AS keeper_v,
       COUNT(*)          FILTER (WHERE e.spadl_type_id IN (9, 10, 18))   AS defend_n,
       SUM(e.vaep_value) FILTER (WHERE e.spadl_type_id IN (9, 10, 18))   AS defend_v,
       COUNT(*)          FILTER (WHERE {VAEP_IS_LOSS})                   AS loss_n,
       -SUM(e.vaep_offensive) FILTER (WHERE {VAEP_IS_LOSS})              AS loss_chance,
       -SUM(e.vaep_defensive) FILTER (WHERE {VAEP_IS_LOSS})              AS loss_risk
FROM silver.events e
JOIN silver.matches m ON m.match_id = e.match_id
LEFT JOIN gold.player_match_stats pms
       ON pms.match_id = e.match_id AND pms.player_id = e.player_id AND pms.team_id = e.team_id
WHERE m.competition_season_id = %(cs_id)s
  AND e.team_id = %(team_id)s
  AND e.vaep_value IS NOT NULL
  AND e.x IS NOT NULL AND e.y IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2
"""


# Every play by tipo de jugada, with the VAEP of the team's own actions in it.
# Shots are left out, as in the player figures: the goals would decide it.
VAEP_PLAY_TYPES_SQL = """
SELECT p.match_id, p.team_id, p.play_type,
       COUNT(DISTINCT p.play_id) AS n, COALESCE(SUM(e.vaep_value), 0) AS v
FROM gold.plays p
JOIN gold.sequences s ON s.play_id = p.play_id
LEFT JOIN silver.events e
       ON e.sequence_id = s.sequence_id AND e.team_id = p.team_id
      AND e.spadl_type_id NOT IN (11, 12, 13)
WHERE p.competition_season_id = %(cs_id)s
  AND p.play_type = ANY(%(types)s)
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""


def fetch_vaep_play_types(conn, cs_id: int, types: list[str]) -> list[dict[str, Any]]:
    return _rows(conn, VAEP_PLAY_TYPES_SQL, {"cs_id": cs_id, "types": types})


def fetch_vaep_zones(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, VAEP_ZONES_SQL, {"cs_id": cs_id, "team_id": team_id})


# Deliveries: crossed free kicks, crossed corners, short corners. Short free
# kicks are left out: most are a restart anywhere on the pitch.
VAEP_TAKERS_SQL = """
SELECT e.match_id, e.player_id, e.spadl_type_id AS type_id,
       COALESCE(p.short_last_name, p.last_name) AS surname,
       COUNT(*) AS n, SUM(e.vaep_value) AS v
FROM silver.events e
JOIN silver.matches m ON m.match_id = e.match_id
JOIN silver.players p ON p.player_id = e.player_id
WHERE m.competition_season_id = %(cs_id)s
  AND e.team_id = %(team_id)s
  AND e.spadl_type_id IN (3, 5, 6)
  AND e.vaep_value IS NOT NULL
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3
"""


def fetch_vaep_takers(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, VAEP_TAKERS_SQL, {"cs_id": cs_id, "team_id": team_id})


def fetch_vaep_delivery_means(conn, cs_id: int) -> list[dict[str, Any]]:
    """The league's mean VAEP of each delivery type, a taker's baseline."""
    return _rows(conn, """
        SELECT e.spadl_type_id AS type_id, COUNT(*) AS n, AVG(e.vaep_value) AS mean
        FROM silver.events e
        JOIN silver.matches m ON m.match_id = e.match_id
        WHERE m.competition_season_id = %(cs_id)s
          AND e.spadl_type_id IN (3, 5, 6)
          AND e.vaep_value IS NOT NULL
        GROUP BY 1 ORDER BY 1""", {"cs_id": cs_id})


def fetch_league_opponents(conn, cs_id: int) -> list[dict[str, Any]]:
    """Who played whom, for the "against" side, with the season's checks."""
    return _rows(conn, """
        SELECT match_id, team_id, opponent_team_id, matchday, is_home,
               points, xg_difference, xt_net
        FROM gold.team_match_stats
        WHERE competition_season_id = %(cs_id)s
        ORDER BY match_id, team_id""", {"cs_id": cs_id})


def fetch_coverage(conn) -> dict[str, Any]:
    """What /metodologia says the database holds."""
    row = _one(conn, """
        SELECT (SELECT COUNT(DISTINCT match_id) FROM gold.team_match_stats) AS matches,
               (SELECT COUNT(*) FROM silver.events)              AS events,
               (SELECT COUNT(vaep_value) FROM silver.events)     AS valued_actions""")
    if row is None:
        raise LookupError("silver.events is empty")
    return row


def fetch_sequence_at(conn, match_id: int, team_id: int, period: int,
                      start_minute: int, start_second: int) -> str:
    """The sequence_id of the chain that starts at this clock. Raises if gone."""
    found = _rows(conn, """
        SELECT sequence_id FROM gold.sequences
        WHERE match_id = %(match_id)s AND team_id = %(team_id)s
          AND period = %(period)s
          AND start_minute = %(minute)s AND start_second = %(second)s
        ORDER BY sequence_id""", {
        "match_id": match_id, "team_id": team_id, "period": period,
        "minute": start_minute, "second": start_second,
    })
    if len(found) != 1:
        raise LookupError(
            f"expected one sequence of team {team_id} in match {match_id} at "
            f"{start_minute}:{start_second:02d}, found {len(found)}; "
            "see VAEP_ANATOMY in src/export/config.py")
    return found[0]["sequence_id"]


def fetch_match_spadl(conn, match_id: int) -> list[dict[str, Any]]:
    """A match's SPADL actions: the input `calculate_vaep` scored, in order."""
    return _rows(conn, """
        SELECT event_id, json_index, team_id, period, minute, second,
               x, y, end_x, end_y, sequence_id, xt,
               spadl_type_id, spadl_result_id, spadl_bodypart_id,
               vaep_value, vaep_offensive, vaep_defensive
        FROM silver.events
        WHERE match_id = %(match_id)s AND spadl_type_id IS NOT NULL
        ORDER BY json_index, event_id""", {"match_id": match_id})


# ---------------------------------------------------------------------------
# The lab (WEB_DATA §10c). One season's rows for all clubs, aggregated in
# lab_totals.py: every club goes through the same code, so a sample's rank is
# always like against like.
# ---------------------------------------------------------------------------

def _frame(conn, sql: str, params: dict | None = None):
    """A query as a DataFrame. Plain tuples: a season is ~800k events."""
    import pandas as pd

    with conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def _has(qualifier: int) -> str:
    return f"""e.raw_data->'qualifier' @> '[{{"qualifierId": {qualifier}}}]'"""


# `restart` is the CASE of build_pass_receptions.sql; `corner` first because a
# corner is what blocks 4.x count.
LAB_EVENTS_SQL = f"""
SELECT e.event_id, e.match_id, e.team_id, e.player_id, e.period,
       e.minute, e.minute * 60 + e.second AS clock, e.json_index,
       e.event_type, e.outcome = 'success' AS ok, e.x, e.y, e.end_x, e.end_y,
       e.sequence_id, e.xg,
       CASE WHEN e.team_id = m.home_team_id THEN e.home_goals_before - e.away_goals_before
            ELSE e.away_goals_before - e.home_goals_before END     AS goal_diff,
       CASE WHEN e.team_id = m.home_team_id THEN e.home_players_before - e.away_players_before
            ELSE e.away_players_before - e.home_players_before END AS player_diff,
       gold.zone_id(e.x, e.y)                              AS zone_id,
       gold.action_length(e.x, e.y, e.end_x, e.end_y)      AS length,
       gold.is_progressive(e.x, e.y, e.end_x, e.end_y)     AS progressive,
       COALESCE(pms.position_group = 'GK', FALSE)          AS keeper,
       COALESCE({_has(2)}, FALSE)   AS is_cross,
       gold.is_own_goal(e.raw_data) AS own_goal,
       COALESCE({_has(124)}, FALSE) AS goal_kick,
       COALESCE({_has(6)} OR {_has(107)} OR {_has(124)} OR {_has(5)} OR {_has(279)}, FALSE) AS restart
FROM silver.events e
JOIN silver.matches m USING (match_id)
LEFT JOIN gold.player_match_stats pms
       ON pms.match_id = e.match_id AND pms.player_id = e.player_id AND pms.team_id = e.team_id
WHERE m.competition_season_id = %(cs_id)s
  AND m.status = 'completed'
  AND e.team_id IS NOT NULL
  AND e.event_type IN ('Pass','Carry','Take On','Ball touch','Clearance','Ball recovery',
                       'Keeper pick-up','Claim','Punch','Smother','Goal','Attempt Saved',
                       'Miss','Post','Tackle','Interception','Blocked Pass','Challenge',
                       'Foul','Offside provoked')
ORDER BY e.match_id, e.json_index, e.event_id
"""

LAB_SEQUENCES_SQL = """
SELECT s.sequence_id, s.match_id, s.team_id, s.period,
       s.start_minute * 60 + s.start_second AS t0,
       s.end_minute * 60 + s.end_second     AS t1,
       GREATEST(COALESCE(lead(s.start_minute * 60 + s.start_second) OVER w, pe.period_end)
                - (s.start_minute * 60 + s.start_second), 0) AS held_sec,
       s.event_count, s.sequence_type, s.start_trigger, s.outcome,
       s.start_x, s.start_y, s.end_x, s.end_y, s.start_third,
       s.duration_seconds, s.field_progression, s.pass_count, s.shot_count, s.xg,
       s.final_third_entry, s.has_counter_attack, s.has_direct_long,
       s.start_goals_for - s.start_goals_against AS goal_diff
FROM gold.sequences s
JOIN (SELECT match_id, period, max(minute * 60 + second) AS period_end
      FROM silver.events JOIN silver.matches USING (match_id)
      WHERE competition_season_id = %(cs_id)s
      GROUP BY 1, 2) pe USING (match_id, period)
WHERE s.competition_season_id = %(cs_id)s
WINDOW w AS (PARTITION BY s.match_id, s.period
             ORDER BY s.start_minute, s.start_second, s.start_event_id)
ORDER BY s.match_id, s.period, t0, s.start_event_id
"""

LAB_SEGMENTS_SQL = """
SELECT p.sequence_id, p.phase_order, p.phase_type, p.duration_seconds
FROM gold.sequence_phase_segments p
JOIN gold.sequences s USING (sequence_id)
WHERE s.competition_season_id = %(cs_id)s
  AND s.sequence_type = 'open_play' AND s.event_count >= 3
ORDER BY p.sequence_id, p.phase_order
"""

LAB_PLAYS_SQL = """
SELECT play_id, match_id, team_id, opponent_team_id, play_type, shot_count,
       goal_count, xg, second_play_xg
FROM gold.plays WHERE competition_season_id = %(cs_id)s
"""

# Every corner of the season, both clubs of each match: the pass that takes it
# (Q6; the first one of its play) with Opta's swing tag, Q223 in / Q224 out.
LAB_CORNERS_SQL = f"""
SELECT DISTINCT ON (p.play_id)
       p.play_id, p.match_id, p.team_id, p.shot_count, e.y, e.end_x, e.end_y,
       COALESCE({_has(223)}, FALSE) AS swing_in, COALESCE({_has(224)}, FALSE) AS swing_out
FROM gold.plays p
JOIN gold.sequences s USING (play_id)
JOIN silver.events e ON e.sequence_id = s.sequence_id
WHERE p.competition_season_id = %(cs_id)s AND p.play_type = 'corner' AND {_has(6)}
ORDER BY p.play_id, e.json_index, e.event_id
"""

# The play each shot belongs to, for its tipo de jugada.
LAB_SEQUENCE_PLAY_SQL = """
SELECT s.sequence_id, p.play_type
FROM gold.sequences s JOIN gold.plays p USING (play_id)
WHERE s.competition_season_id = %(cs_id)s AND s.shot_count > 0
"""

LAB_TEAM_MATCHES_SQL = """
SELECT * FROM gold.team_match_stats
WHERE competition_season_id = %(cs_id)s
ORDER BY match_date, match_id, team_id
"""

LAB_GAME_STATES_SQL = """
SELECT g.match_id, g.team_id, g.segment_no, g.goal_diff,
       g.players_for - g.players_against AS player_diff, g.duration_sec
FROM gold.team_game_states g
JOIN silver.matches m USING (match_id)
WHERE m.competition_season_id = %(cs_id)s
ORDER BY g.match_id, g.team_id, g.segment_no
"""

LAB_CENTRE_BACKS_SQL = """
SELECT match_id, player_id FROM gold.player_match_stats
WHERE competition_season_id = %(cs_id)s AND position_group = 'CB'
"""

# Errors Opta marks as leading to a shot (Q169) or to a goal (Q170), by the club
# that makes them. Annotations on top of the action, so not in LAB_EVENTS_SQL.
LAB_ERRORS_SQL = f"""
SELECT e.match_id, e.team_id,
       COALESCE({_has(169)}, FALSE) AS to_shot, COALESCE({_has(170)}, FALSE) AS to_goal
FROM silver.events e JOIN silver.matches m USING (match_id)
WHERE m.competition_season_id = %(cs_id)s AND m.status = 'completed' AND e.event_type = 'Error'
"""


def fetch_lab_frames(conn, cs_id: int) -> dict[str, Any]:
    params = {"cs_id": cs_id}
    return {
        "events": _frame(conn, LAB_EVENTS_SQL, params),
        "sequences": _frame(conn, LAB_SEQUENCES_SQL, params),
        "segments": _frame(conn, LAB_SEGMENTS_SQL, params),
        "plays": _frame(conn, LAB_PLAYS_SQL, params),
        "corners": _frame(conn, LAB_CORNERS_SQL, params),
        "sequence_play": _frame(conn, LAB_SEQUENCE_PLAY_SQL, params),
        "team_matches": _frame(conn, LAB_TEAM_MATCHES_SQL, params),
        "states": _frame(conn, LAB_GAME_STATES_SQL, params),
        "centre_backs": _frame(conn, LAB_CENTRE_BACKS_SQL, params),
        "errors": _frame(conn, LAB_ERRORS_SQL, params),
    }


# Block 1.6: the starting eleven by formation slot. Substitutes are left out:
# the slot they came on to belongs to whatever shape the team had by then.
LAB_SLOTS_SQL = """
SELECT ml.match_id, ml.formation_position AS slot, ml.player_id, ml.team_formation
FROM silver.match_lineups ml JOIN silver.matches m USING (match_id)
WHERE m.competition_season_id = %(cs_id)s AND ml.team_id = %(team_id)s
  AND m.status = 'completed' AND ml.starting_xi
ORDER BY m.match_date, ml.match_id, ml.formation_position
"""

LAB_SLOT_PASSES_SQL = """
SELECT match_id, passer_id, receiver_id, count(*) AS n
FROM gold.pass_receptions
WHERE competition_season_id = %(cs_id)s AND team_id = %(team_id)s AND restart IS NULL
GROUP BY 1, 2, 3
"""


def fetch_lab_slots(conn, cs_id: int, team_id: int):
    params = {"cs_id": cs_id, "team_id": team_id}
    return _frame(conn, LAB_SLOTS_SQL, params), _frame(conn, LAB_SLOT_PASSES_SQL, params)


def fetch_formation_slots(conn) -> list[dict[str, Any]]:
    return _rows(conn, """
        SELECT team_formation, formation_position, position
        FROM gold.formation_slot_positions
        ORDER BY team_formation, formation_position""")


# The two sets of plays the lab draws one by one: every set piece of the club's
# matches, both sides; and the club's own open-play plays that end in a shot or
# in a rival's own goal, or are a counter-attack (blocks 1.14 and 3.4). They
# never overlap.
LAB_SET_PIECE_PLAYS = """%(team_id)s IN (p.team_id, p.opponent_team_id)
  AND p.play_type = ANY(%(types)s)"""
LAB_OPEN_PLAYS = """p.team_id = %(team_id)s AND NOT p.play_type = ANY(%(types)s)
  AND (p.shot_count > 0 OR p.outcome = 'own_goal_for' OR p.play_type = 'counter_attack')"""

LAB_PLAY_HEADERS_SQL = """
SELECT p.play_id, p.match_id, p.team_id, p.play_type, p.period,
       p.start_minute, p.start_second, p.duration_seconds,
       p.shot_count, p.goal_count, p.xg, p.xt, p.peak_p_score, p.outcome, p.start_trigger
FROM gold.plays p
WHERE p.competition_season_id = %(cs_id)s AND {plays}
ORDER BY p.match_id, p.period, p.start_minute, p.start_second, p.play_id
"""

# The same columns as SEQUENCE_EVENTS_SQL, so match._actions reads them.
LAB_PLAY_EVENTS_SQL = f"""
SELECT s.play_id, e.sequence_id, e.event_id, e.json_index, e.event_type,
       e.minute, e.second, e.x, e.y, e.end_x, e.end_y, e.outcome, e.spadl_result_id,
       e.player_id, e.xg, e.goal_mouth_y,
       COALESCE(pl.short_last_name, pl.last_name) AS surname,
       COALESCE(e.jersey_number, ml.shirt_number) AS shirt_number,
       COALESCE(ARRAY(SELECT (q ->> 'qualifierId')::int
                      FROM jsonb_array_elements(e.raw_data -> 'qualifier') q),
                ARRAY[]::int[])                    AS qualifier_ids,
       {OFFSIDE_SURNAME} AS offside_surname
FROM gold.plays p
JOIN gold.sequences s ON s.play_id = p.play_id
JOIN silver.events e  ON e.sequence_id = s.sequence_id AND e.team_id = p.team_id
LEFT JOIN silver.players pl ON pl.player_id = e.player_id
LEFT JOIN silver.match_lineups ml
       ON ml.match_id = e.match_id AND ml.player_id = e.player_id
WHERE p.competition_season_id = %(cs_id)s AND {{plays}}
  AND e.x IS NOT NULL
ORDER BY s.play_id, e.json_index, e.event_id
"""


def fetch_lab_drawn_plays(conn, cs_id: int, team_id: int, set_pieces: list[str], which: str
                          ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(headers, their events) of LAB_SET_PIECE_PLAYS or LAB_OPEN_PLAYS."""
    params = {"cs_id": cs_id, "team_id": team_id, "types": set_pieces}
    return tuple(_rows(conn, sql.replace("{plays}", which), params)
                 for sql in (LAB_PLAY_HEADERS_SQL, LAB_PLAY_EVENTS_SQL))


# Blocks 1.14 and 4.8: the club's shots (own goals: OWN_GOALS_SQL). The columns
# match._shot_outcome and match._body_part read, plus the play.
LAB_SHOTS_SQL = f"""
SELECT e.match_id, s.play_id, p.play_type, e.player_id,
       COALESCE(pl.match_name, e.player_name) AS player_name,
       e.minute, e.event_type, e.x, e.y, e.xg,
       {_has(82)} AS blocked, {_has(15)} AS headed,
       {_has(20)} AS right_foot, {_has(72)} AS left_foot
FROM silver.events e
JOIN silver.matches m USING (match_id)
JOIN gold.sequences s ON s.sequence_id = e.sequence_id
JOIN gold.plays p ON p.play_id = s.play_id
LEFT JOIN silver.players pl ON pl.player_id = e.player_id
WHERE m.competition_season_id = %(cs_id)s AND e.team_id = %(team_id)s
  AND m.status = 'completed'
  AND gold.is_shot(e.event_type, e.raw_data)
ORDER BY e.match_id, e.json_index, e.event_id
"""


def fetch_lab_shots(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, LAB_SHOTS_SQL, {"cs_id": cs_id, "team_id": team_id})


# Block 4.8: aerial duels in the rival's box from our own set pieces. A lost
# duel belongs to no sequence of ours, so both results are tied to the play by
# the clock: from the restart to %(after)s s past the play's end.
LAB_BOX_AERIALS_SQL = """
SELECT e.match_id, e.player_id, COALESCE(pl.match_name, e.player_name) AS player_name,
       count(*) FILTER (WHERE e.outcome = 'success') AS won, count(*) AS total
FROM silver.events e
JOIN silver.matches m USING (match_id)
LEFT JOIN silver.players pl ON pl.player_id = e.player_id
WHERE m.competition_season_id = %(cs_id)s AND e.team_id = %(team_id)s
  AND m.status = 'completed' AND e.event_type = 'Aerial' AND gold.in_box(e.x, e.y)
  AND EXISTS (
      SELECT 1 FROM gold.plays p
      WHERE p.match_id = e.match_id AND p.team_id = e.team_id AND p.period = e.period
        AND p.play_type = ANY(%(types)s)
        AND e.minute * 60 + e.second - (p.start_minute * 60 + p.start_second)
            BETWEEN 0 AND p.duration_seconds + %(after)s)
GROUP BY 1, 2, 3
ORDER BY 1, 2
"""


def fetch_lab_box_aerials(conn, cs_id: int, team_id: int, types: list[str], after: int
                          ) -> list[dict[str, Any]]:
    return _rows(conn, LAB_BOX_AERIALS_SQL,
                 {"cs_id": cs_id, "team_id": team_id, "types": types, "after": after})


# Block 1.5: PASS_FLOWS_SQL for a whole season, every club (the league mark).
LAB_PASS_FLOWS_SQL = """
SELECT pr.match_id, pr.team_id, gold.zone_id(pr.pass_x, pr.pass_y) AS from_zone,
       pr.rx_zone_id AS to_zone, count(*) AS n
FROM gold.pass_receptions pr
WHERE pr.competition_season_id = %(cs_id)s AND pr.restart IS NULL
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4
"""


def fetch_lab_pass_flows(conn, cs_id: int):
    return _frame(conn, LAB_PASS_FLOWS_SQL, {"cs_id": cs_id})


# ---------------------------------------------------------------------------
# The sequence lab (md/SEQUENCE_LAB.md §6): every club's plays
#
# A play is in when it has 2+ actions or a shot: a one-touch play has no
# path to search, but a penalty or a direct free kick is one action, and
# leaving it out would lose its goal.
# ---------------------------------------------------------------------------

PLAY_IN_LAB = "(p.event_count >= 2 OR p.shot_count > 0)"

PLAY_PHASES = ["buildup", "fast_buildup", "midblock", "fast_midblock", "attacking",
               "fast_attacking", "set_piece", "counter_attack", "high_transition",
               "direct_long", "direct_fk_pk"]

PLAYS_SQL = f"""
SELECT p.play_id, p.match_id, p.team_id, p.is_home, p.period, p.start_minute,
       p.start_second, p.duration_seconds, p.event_count, p.play_type, p.outcome,
       p.shot_count, p.goal_count, p.xg_play, p.xt, p.peak_p_score,
       f.start_goals_for - f.start_goals_against AS goal_diff,
       {", ".join(f"h.has_{k}" for k in PLAY_PHASES)}
FROM gold.plays p
JOIN gold.sequences f ON f.sequence_id = p.play_id
JOIN (SELECT play_id, {", ".join(f"bool_or(has_{k}) AS has_{k}" for k in PLAY_PHASES)}
      FROM gold.sequences WHERE competition_season_id = %(cs_id)s
      GROUP BY play_id) h ON h.play_id = p.play_id
WHERE p.competition_season_id = %(cs_id)s AND {PLAY_IN_LAB}
ORDER BY p.play_id
"""

# The team's own actions. An own goal is logged as its scorer's 'Goal' and is
# no shot of the play; a lost tackle did not win the ball.
PLAY_EVENTS_SQL = f"""
SELECT s.play_id, e.event_type,
       gold.zone_id(e.x, e.y)         AS zone,
       gold.zone_id(e.end_x, e.end_y) AS end_zone,
       COALESCE(pms.position_group = 'GK', FALSE) AS is_gk,
       e.event_type IN ('Pass', 'Offside Pass') AND COALESCE({_has(1)}, FALSE)   AS long,
       e.event_type IN ('Pass', 'Offside Pass') AND COALESCE({_has(2)}, FALSE)   AS cross,
       e.event_type IN ('Pass', 'Offside Pass') AND COALESCE({_has(4)}, FALSE)   AS through,
       e.event_type IN ('Pass', 'Offside Pass') AND COALESCE({_has(196)}, FALSE) AS switch,
       e.event_type IN ('Pass', 'Offside Pass') AND COALESCE({_has(195)}, FALSE) AS pull_back
FROM gold.plays p
JOIN gold.sequences s ON s.play_id = p.play_id
JOIN silver.events e  ON e.sequence_id = s.sequence_id AND e.team_id = p.team_id
LEFT JOIN gold.player_match_stats pms
       ON pms.match_id = e.match_id AND pms.player_id = e.player_id
WHERE p.competition_season_id = %(cs_id)s AND {PLAY_IN_LAB}
  AND e.x IS NOT NULL
  AND (e.event_type IN ('Pass', 'Offside Pass', 'Carry', 'Take On', 'Miss',
                        'Attempt Saved', 'Post', 'Ball recovery', 'Interception')
       OR (e.event_type = 'Tackle' AND e.outcome = 'success')
       OR gold.is_goal(e.event_type, e.raw_data))
ORDER BY s.play_id, e.json_index, e.event_id
"""


def fetch_lab_plays(conn, cs_id: int) -> dict[str, Any]:
    params = {"cs_id": cs_id}
    return {"plays": _frame(conn, PLAYS_SQL, params),
            "events": _frame(conn, PLAY_EVENTS_SQL, params)}


def fetch_play_totals(conn, cs_id: int) -> list[dict[str, Any]]:
    """What the exported plays must add up to: gold.plays with no filter."""
    return _rows(conn, """
        SELECT team_id, sum(shot_count) AS shot_count, sum(goal_count) AS goal_count,
               sum(xg_play) AS xg_play
        FROM gold.plays WHERE competition_season_id = %(cs_id)s
        GROUP BY team_id ORDER BY team_id""", {"cs_id": cs_id})


def fetch_play_clubs(conn, cs_id: int) -> list[dict[str, Any]]:
    return _rows(conn, """
        SELECT tms.team_id, t.short_name, t.abbreviation AS abbr,
               count(*) FILTER (WHERE tms.is_home)     AS matches_home,
               count(*) FILTER (WHERE NOT tms.is_home) AS matches_away
        FROM gold.team_match_stats tms JOIN silver.teams t USING (team_id)
        WHERE tms.competition_season_id = %(cs_id)s
        GROUP BY 1, 2, 3 ORDER BY tms.team_id""", {"cs_id": cs_id})


def fetch_play_minutes(conn, cs_id: int) -> list[dict[str, Any]]:
    """Minutes by venue and scoreline: the scoreline filter's denominator."""
    return _rows(conn, """
        SELECT g.team_id, g.is_home, g.score_state, sum(g.duration_sec) / 60.0 AS minutes
        FROM gold.team_game_states g JOIN silver.matches m USING (match_id)
        WHERE m.competition_season_id = %(cs_id)s
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""", {"cs_id": cs_id})


def fetch_play_chains(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    return _rows(conn, f"""
        SELECT s.play_id, s.sequence_id
        FROM gold.sequences s JOIN gold.plays p USING (play_id)
        WHERE p.competition_season_id = %(cs_id)s AND p.team_id = %(team_id)s
          AND {PLAY_IN_LAB}
        ORDER BY s.play_id, s.play_chain_number""", {"cs_id": cs_id, "team_id": team_id})


def fetch_play_actors(conn, cs_id: int, team_id: int) -> list[dict[str, Any]]:
    """Who touched the ball in each play, in order, one row per action."""
    return _rows(conn, f"""
        SELECT s.play_id, e.player_id, COALESCE(pl.match_name, e.player_name) AS name
        FROM gold.plays p
        JOIN gold.sequences s ON s.play_id = p.play_id
        JOIN silver.events e  ON e.sequence_id = s.sequence_id AND e.team_id = p.team_id
        LEFT JOIN silver.players pl ON pl.player_id = e.player_id
        WHERE p.competition_season_id = %(cs_id)s AND p.team_id = %(team_id)s
          AND e.player_id IS NOT NULL AND {PLAY_IN_LAB}
        ORDER BY s.play_id, e.json_index, e.event_id""", {"cs_id": cs_id, "team_id": team_id})
