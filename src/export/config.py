"""
config.py
---------
Everything the export needs to know that is not in the database: which teams
and seasons to publish, their slugs, the metric registries the design's blocks
render, and the percentile gate.

Spec: md/WEB_DATA.md §1, §3.6, §5.1, §6, §7.2.

Adding a club to the site is one entry in EXPORT_TEAMS. Nothing else here or
in the exporters is team-specific.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = PROJECT_ROOT / "web" / "public" / "data"

# Bumped when a field is removed or retyped in any published file (§2).
SCHEMA_VERSION = 4


# ---------------------------------------------------------------------------
# Scope (§1)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TeamConfig:
    slug: str
    team_id: int


# The clubs whose pages are published. Order is the manifest's order.
EXPORT_TEAMS: list[TeamConfig] = [
    TeamConfig(slug="espanyol", team_id=8),
]

# competition_season_id -> published, newest first. 2024/25 (id 3) is
# deliberately absent: only 47 of its 380 league matches are loaded, so its
# table, ranks and percentiles are wrong (WEB_PLAN.md §9.4 A).
EXPORT_SEASONS: list[int] = [9, 1]


# ---------------------------------------------------------------------------
# Percentile gate (§3.6)
# ---------------------------------------------------------------------------

# A player enters the percentile peer set once they have played this share of
# the minutes their club has had available so far:
#
#     minutes_played >= MIN_MINUTES_SHARE * team_matches * 90
#
# gold.player_season_percentiles uses a flat 450-minute floor instead, which is
# empty for the first ~13 matchdays of every season. The site's numbers are the
# export's and will differ from gold's; gold stays the authority in Postgres.
MIN_MINUTES_SHARE = 0.25
MINUTES_PER_MATCH = 90


def min_minutes_for(team_matches: int) -> float:
    """The §3.6 eligibility floor for a club that has played `team_matches`."""
    return MIN_MINUTES_SHARE * team_matches * MINUTES_PER_MATCH


# A role with fewer eligible players than this is ranked inside a larger one:
# RB + LB -> FB, AM -> MID. Same number as build_player_percentiles.sql.
PEER_POOL_MIN = 20


# ---------------------------------------------------------------------------
# Player percentile spine: screen 03 block 4 (§9, README-PLAYER §4)
# ---------------------------------------------------------------------------
#
# Four cards of six metrics per ROLE (player_season_stats.role_group: the
# formation-slot group, with high-playing midfielders split out as AM). The
# keys are columns on gold.player_season_stats.
#
# WHICH rows get a bar is not decided here: a metric is ranked for a role iff
# gold.percentile_metrics lists it for that role, and its direction and
# attempt floor come from the same row. So Postgres and the site agree on
# what is ranked; they differ only in the minutes gate (§3.6). A row that is
# not ranked ships its value with `percentile: null` and renders as "—".

@dataclass(frozen=True)
class SpineMetric:
    key: str                    # column on gold.player_season_stats
    # "pct" for the 0-1 rates gold stores (shipped x100); "raw" otherwise.
    scale: str = "raw"
    decimals: int = 2
    # Shown as "value / out_of" without a bar (penalties saved of faced).
    out_of: str | None = None


def _m(key: str, scale: str = "raw", decimals: int | None = None,
       out_of: str | None = None) -> SpineMetric:
    if decimals is None:
        decimals = 1 if scale == "pct" else 2
    return SpineMetric(key, scale, decimals, out_of)


# (card key, metrics). Card keys are translated in web/lib/labels.ts.
PLAYER_SPINE: dict[str, list[tuple[str, list[SpineMetric]]]] = {
    "GK": [
        ("goalkeeping", [_m("save_pct", "pct"), _m("goals_prevented_per_90"),
                         _m("saves_per_90"), _m("goals_conceded_per_90"),
                         _m("clean_sheet_rate", "pct"), _m("xg_faced_per_90")]),
        ("area",        [_m("claims_per_90"), _m("claim_rate", "pct"),
                         _m("punches_per_90"), _m("keeper_sweeper_actions_per_90"),
                         _m("sweeper_avg_x", decimals=1),
                         _m("padj_clearances_per_90")]),
        ("distribution", [_m("passes_per_90", decimals=1),
                          _m("gk_pass_completion_rate", "pct"),
                          _m("long_pass_completion_rate", "pct"),
                          _m("gk_long_ball_pct", "pct"),
                          _m("progressive_passes_per_90"),
                          _m("passes_received_per_90", decimals=1)]),
        ("value",       [_m("vaep_per_90", decimals=3),
                         _m("vaep_defensive_per_90", decimals=3),
                         _m("vaep_offensive_per_90", decimals=3),
                         _m("errors_per_90"),
                         _m("penalties_saved", decimals=0, out_of="penalties_faced")]),
    ],
    "CB": [
        ("defending",   [_m("padj_interceptions_per_90"), _m("padj_clearances_per_90"),
                         _m("shots_blocked_per_90"), _m("padj_blocked_passes_per_90"),
                         _m("padj_ball_recoveries_per_90"), _m("errors_per_90")]),
        ("duels",       [_m("padj_tackles_per_90"), _m("ground_duel_win_rate", "pct"),
                         _m("dribbled_past_per_90"), _m("aerials_won_per_90"),
                         _m("aerial_win_rate", "pct"), _m("fouls_committed_per_90")]),
        ("passing",     [_m("passes_per_90", decimals=1),
                         _m("pass_completion_rate", "pct"),
                         _m("long_balls_per_90"), _m("long_ball_accuracy", "pct"),
                         _m("progressive_passes_per_90"),
                         _m("passes_into_final_third_per_90")]),
        ("impact",      [_m("vaep_no_shots_per_90", decimals=3),
                         _m("vaep_defensive_no_shots_per_90", decimals=3),
                         _m("vaep_offensive_no_shots_per_90", decimals=3),
                         _m("progressive_carries_per_90"), _m("headed_shots_per_90"),
                         _m("aerials_won_att_third_per_90")]),
    ],
    "FB": [
        ("defending",   [_m("padj_interceptions_per_90"), _m("padj_ball_recoveries_per_90"),
                         _m("padj_clearances_per_90"), _m("shots_blocked_per_90"),
                         _m("def_actions_final_third_per_90"),
                         _m("vaep_defensive_no_shots_per_90", decimals=3)]),
        ("duels",       [_m("padj_tackles_per_90"), _m("ground_duel_win_rate", "pct"),
                         _m("dribbled_past_per_90"), _m("aerials_won_per_90"),
                         _m("aerial_win_rate", "pct"), _m("fouls_committed_per_90")]),
        ("progression", [_m("pass_completion_rate", "pct"),
                         _m("progressive_passes_per_90"), _m("progressive_carries_per_90"),
                         _m("progressive_carries_into_final_third_per_90"),
                         _m("receptions_final_third_per_90"),
                         _m("take_on_success_rate", "pct")]),
        ("creation",    [_m("crosses_per_90"), _m("cross_completion_rate", "pct"),
                         _m("passes_into_penalty_area_per_90"), _m("xa_per_90"),
                         _m("shot_creating_actions_per_90"),
                         _m("vaep_no_shots_per_90", decimals=3)]),
    ],
    "MID": [
        ("defending",   [_m("padj_interceptions_per_90"), _m("padj_ball_recoveries_per_90"),
                         _m("padj_blocked_passes_per_90"),
                         _m("def_actions_final_third_per_90"),
                         _m("vaep_defensive_no_shots_per_90", decimals=3), _m("errors_per_90")]),
        ("duels",       [_m("padj_tackles_per_90"), _m("ground_duel_win_rate", "pct"),
                         _m("dribbled_past_per_90"), _m("aerials_won_per_90"),
                         _m("aerial_win_rate", "pct"), _m("fouls_committed_per_90")]),
        ("passing_progression",
                        [_m("passes_per_90", decimals=1),
                         _m("pass_completion_rate", "pct"),
                         _m("progressive_passes_per_90"),
                         _m("passes_into_final_third_per_90"),
                         _m("progressive_carries_per_90"), _m("xt_per_90", decimals=3)]),
        ("creation",    [_m("key_passes_per_90"), _m("xa_per_90"),
                         _m("through_balls_per_90"), _m("shot_creating_actions_per_90"),
                         _m("npxg_per_90"), _m("vaep_no_shots_per_90", decimals=3)]),
    ],
    "AM": [
        ("pressing",    [_m("padj_ball_recoveries_per_90"),
                         _m("def_actions_final_third_per_90"),
                         _m("padj_tackles_per_90"), _m("ground_duel_win_rate", "pct"),
                         _m("padj_interceptions_per_90"),
                         _m("vaep_defensive_no_shots_per_90", decimals=3)]),
        ("passing",     [_m("passes_per_90", decimals=1),
                         _m("pass_completion_rate", "pct"),
                         _m("progressive_passes_per_90"),
                         _m("passes_into_final_third_per_90"),
                         _m("passes_into_penalty_area_per_90"),
                         _m("through_balls_per_90")]),
        ("carrying",    [_m("progressive_carries_into_final_third_per_90"),
                         _m("take_ons_per_90"), _m("take_on_success_rate", "pct"),
                         _m("receptions_final_third_per_90"),
                         _m("xt_per_90", decimals=3), _m("dispossessed_per_90")]),
        ("creation",    [_m("key_passes_per_90"), _m("xa_per_90"),
                         _m("shot_creating_actions_per_90"), _m("npxg_per_90"),
                         _m("goals_non_penalty_per_90"), _m("vaep_no_shots_per_90", decimals=3)]),
    ],
    "W": [
        ("pressing",    [_m("padj_ball_recoveries_per_90"),
                         _m("def_actions_final_third_per_90"),
                         _m("padj_tackles_per_90"), _m("ground_duel_win_rate", "pct"),
                         _m("padj_interceptions_per_90"),
                         _m("vaep_defensive_no_shots_per_90", decimals=3)]),
        ("carrying",    [_m("take_ons_per_90"), _m("take_on_success_rate", "pct"),
                         _m("progressive_carries_into_final_third_per_90"),
                         _m("carries_into_penalty_area_per_90"),
                         _m("progressive_receptions_per_90"), _m("dispossessed_per_90")]),
        ("creation",    [_m("crosses_per_90"), _m("cross_completion_rate", "pct"),
                         _m("passes_into_penalty_area_per_90"), _m("key_passes_per_90"),
                         _m("xa_per_90"), _m("shot_creating_actions_per_90")]),
        ("finishing",   [_m("npxg_per_90"), _m("goals_non_penalty_per_90"),
                         _m("shots_per_90"), _m("touches_in_box_per_90"),
                         _m("npxg_per_shot", decimals=3), _m("vaep_no_shots_per_90", decimals=3)]),
    ],
    "ST": [
        ("pressing",    [_m("padj_ball_recoveries_per_90"),
                         _m("def_actions_final_third_per_90"),
                         _m("aerials_won_per_90"), _m("aerial_win_rate", "pct"),
                         _m("aerials_won_att_third_per_90"), _m("fouls_won_per_90")]),
        ("link_play",   [_m("pass_completion_rate", "pct"),
                         _m("passes_received_per_90", decimals=1),
                         _m("key_passes_per_90"), _m("xa_per_90"),
                         _m("shot_creating_actions_per_90"),
                         _m("vaep_no_shots_per_90", decimals=3)]),
        ("movement",    [_m("receptions_in_box_per_90"),
                         _m("progressive_receptions_per_90"),
                         _m("touches_in_box_per_90"), _m("take_on_success_rate", "pct"),
                         _m("progressive_carries_per_90"), _m("dispossessed_per_90")]),
        ("finishing",   [_m("npxg_per_90"), _m("goals_non_penalty_per_90"),
                         _m("shots_per_90"), _m("npxg_per_shot", decimals=3),
                         _m("xg_overperformance_per_90"), _m("headed_shots_per_90")]),
    ],
}
# RB and LB share the full-back sheet; the peer set is still per side.
PLAYER_SPINE["RB"] = PLAYER_SPINE["FB"]
PLAYER_SPINE["LB"] = PLAYER_SPINE["FB"]


# ---------------------------------------------------------------------------
# Team profile: the 24 metrics of screen 01 block 5 (§5.1)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ProfileMetric:
    key: str                # also the column name on gold.team_season_stats
    card: str               # defensive | possession | progression | finishing
    kind: str               # "count" -> divide by matches_played; "rate" -> as is
    # gold stores every share as a 0-1 fraction (possession_pct 0.68 == 68%).
    # "pct" multiplies by 100 for display; "raw" is a real ratio like
    # xg_per_shot, which must not be scaled.
    scale: str = "raw"
    decimals: int = 1
    invert: bool = False    # percentile and rank reversed (lower is better)
    # A trait of style: it has a place in the league (1 = highest value) and no
    # verdict, so the page draws it in a neutral colour. The lab's `better: null`
    # (web/lib/lab/metrics.ts): a metric both pages print is a trait in both.
    neutral: bool = False


PROFILE_METRICS: list[ProfileMetric] = [
    # -- Defensive ----------------------------------------------------------
    # Mean x of the broad defensive actions, in metres: where the club defends,
    # not how well, hence neutral. It replaced PPDA on 29 Dec 2026 (the
    # author); PPDA stays in the lab.
    ProfileMetric("defensive_line_height",        "defensive",   "rate", neutral=True),
    ProfileMetric("aerials_won",                  "defensive",   "count"),
    ProfileMetric("aerial_win_rate",              "defensive",   "rate", scale="pct"),
    ProfileMetric("tackles_won",                  "defensive",   "count"),
    ProfileMetric("tackle_success_rate",          "defensive",   "rate", scale="pct"),
    ProfileMetric("fouls_committed",              "defensive",   "count", invert=True),
    # -- Possession ---------------------------------------------------------
    ProfileMetric("possession_pct",               "possession",  "rate", scale="pct", neutral=True),
    # Where a club passes is its style, not a merit (the author, 29 Dec 2026).
    ProfileMetric("pass_share_def_third",         "possession",  "rate", scale="pct", neutral=True),
    ProfileMetric("pass_share_mid_third",         "possession",  "rate", scale="pct", neutral=True),
    ProfileMetric("pass_share_att_third",         "possession",  "rate", scale="pct", neutral=True),
    ProfileMetric("touches_in_box",               "possession",  "count"),
    ProfileMetric("field_tilt",                   "possession",  "rate", scale="pct"),
    # -- Progression --------------------------------------------------------
    # Attempts without the goalkeeper's (db.SITE_COLUMNS): playing long adds to
    # them too, so a trait. The completed ones go with a better xG difference.
    ProfileMetric("progressive_passes",           "progression", "count", neutral=True),
    ProfileMetric("progressive_passes_completed", "progression", "count"),
    ProfileMetric("crosses",                      "progression", "count", neutral=True),
    ProfileMetric("progressive_carries",          "progression", "count"),
    ProfileMetric("take_ons",                     "progression", "count"),
    ProfileMetric("take_on_success_rate",         "progression", "rate", scale="pct"),
    # -- Finishing ----------------------------------------------------------
    ProfileMetric("shot_accuracy",                "finishing",   "rate", scale="pct"),
    # npxg_for is a count of expected goals, so it is per-match like any count.
    ProfileMetric("npxg_for",                     "finishing",   "count", decimals=2),
    # xg_per_shot is already a ratio on gold.team_season_stats -- dividing it
    # by matches_played would be meaningless.
    ProfileMetric("xg_per_shot",                  "finishing",   "rate",  decimals=3),
    ProfileMetric("xg_open_play",                 "finishing",   "count", decimals=2),
    ProfileMetric("xg_set_piece",                 "finishing",   "count", decimals=2),
    ProfileMetric("xg_fast_break",                "finishing",   "count", decimals=2),
]

PROFILE_CARDS = ["defensive", "possession", "progression", "finishing"]


# ---------------------------------------------------------------------------
# Season overview: KPI strip and player leaders (§6)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Kpi:
    key: str                   # column on gold.team_season_stats
    unit: str | None
    higher_is_better: bool     # drives the rank direction (1 = best)
    scale: str = "raw"         # "pct" for the 0-1 shares gold stores
    decimals: int = 1
    secondary: str | None = None   # key of the derived note value, if any
    # When set, the rank chip reads this column instead of ranking `key`.
    # Points needs it: ranking on points alone ties clubs that the standings
    # separate on goal difference, so the chip would disagree with the table
    # two rows below it.
    rank_from: str | None = None


KPIS: list[Kpi] = [
    Kpi("points",             "pts", True,  decimals=0,
        secondary="points_per_match", rank_from="league_position"),
    Kpi("xg_difference",      "xG",  True,  decimals=1,
        secondary="xg_difference_per_match"),
    Kpi("possession_pct",     "%",   True,  scale="pct", decimals=1),
    # Goals replaced PPDA in the strip on 11 Sep 2026; PPDA moved to the
    # Defensive profile card. Every strip metric now ranks descending.
    Kpi("goals_for",          None,  True,  decimals=0,
        secondary="goals_per_match"),
    Kpi("set_piece_goals_for", None, True,  decimals=0,
        secondary="set_piece_goal_share"),
]

@dataclass(frozen=True)
class LeaderMetric:
    key: str                   # column on gold.player_season_stats
    unit: str | None = None
    # Per-90 rates need the §3.6 minutes floor: without it a 98-minute
    # third keeper tops the box. Counts rank themselves by volume, so
    # they need no gate.
    gated: bool = False
    # VAEP credits keepers for every save and claim, so a GK per-90 reads
    # as the best outfield player's; GOLD_LAYER.md warns against reading
    # it that way. Leave keepers out of that box.
    exclude_gk: bool = False


# Four leader boxes, six rows each, in the design's order.
LEADER_METRICS: list[LeaderMetric] = [
    LeaderMetric("goals"),
    LeaderMetric("vaep_no_shots_per_90", gated=True, exclude_gk=True),
    # A goalkeeper headed this box in both seasons, on long balls (1 Jan 2027).
    LeaderMetric("progressive_passes", exclude_gk=True),
    LeaderMetric("carries_into_final_third"),
]
LEADER_ROWS = 6

# Screen 01's match filter (§6.1): any matchdays, home or away. The page sums
# the matches it is asked for, so it needs each metric as sums of match columns:
# value = sum(num) / sum(den), or per match where there is no `den`. The export
# checks that they give gold's season over every match (season_filter.py), so
# this copy of build_team_season_stats.sql cannot drift.
SEASON_FORMULAS: dict[str, dict[str, dict[str, int]]] = {
    # -- the figures --
    "xg_difference": {"num": {"xg_for": 1, "xg_against": -1}},
    "goals_for": {"num": {"goals_for": 1}},
    "set_piece_goals_for": {"num": {"set_piece_goals_for": 1}},
    # -- defence. Two columns of db.SEASON_MATCH_SQL: x summed over the actions --
    "defensive_line_height": {"num": {"line_x": 1}, "den": {"line_actions": 1}},
    "aerials_won": {"num": {"aerials_won": 1}},
    "aerial_win_rate": {"num": {"aerials_won": 1},
                        "den": {"aerials_won": 1, "aerials_lost": 1}},
    "tackles_won": {"num": {"tackles_won": 1}},
    "tackle_success_rate": {"num": {"tackles_won": 1}, "den": {"tackles": 1}},
    "fouls_committed": {"num": {"fouls_committed": 1}},
    # -- possession --
    "possession_pct": {"num": {"possession_duration_sec": 1},
                       "den": {"possession_duration_sec": 1,
                               "possession_duration_opp_sec": 1}},
    "pass_share_def_third": {"num": {"passes_def_third": 1}, "den": {"passes": 1}},
    "pass_share_mid_third": {"num": {"passes_mid_third": 1}, "den": {"passes": 1}},
    "pass_share_att_third": {"num": {"passes_att_third": 1}, "den": {"passes": 1}},
    "touches_in_box": {"num": {"touches_in_box": 1}},
    "field_tilt": {"num": {"touches_final_third": 1},
                   "den": {"touches_final_third": 1, "touches_final_third_opp": 1}},
    # -- progression --
    "progressive_passes": {"num": {"progressive_passes": 1}},
    "progressive_passes_completed": {"num": {"progressive_passes_completed": 1}},
    "crosses": {"num": {"crosses": 1}},
    "progressive_carries": {"num": {"progressive_carries": 1}},
    "take_ons": {"num": {"take_ons": 1}},
    "take_on_success_rate": {"num": {"take_ons_won": 1}, "den": {"take_ons": 1}},
    # -- finishing --
    "shot_accuracy": {"num": {"shots_on_target": 1}, "den": {"shots": 1}},
    "npxg_for": {"num": {"npxg_for": 1}},
    "xg_per_shot": {"num": {"xg_for": 1}, "den": {"shots": 1}},
    "xg_open_play": {"num": {"xg_open_play": 1}},
    "xg_set_piece": {"num": {"xg_set_piece": 1}},
    "xg_fast_break": {"num": {"xg_fast_break": 1}},
}

# Fewer matches than this and a place in the league is mostly chance
# (WEB_REVIEW_VF §1.3): the page gives the figure without one, and a coach
# with fewer is not offered.
FILTER_MIN_MATCHES = 5


# ---------------------------------------------------------------------------
# Club identity: colour and crest (§3.8, WEB_PLAN.md §10.1)
# ---------------------------------------------------------------------------
#
# Keyed on silver.teams.abbreviation, the code every file already ships as
# `abbr`. The colour marks the opponent on its match page (it replaces
# --color-rival there) and fills the chip that stands in for a missing crest.
# Approved by the author on 2 Nov 2026. Espanyol keeps the site's team blue
# (--color-team), not the club config's #2388C4.
#
# A club that plays a published season and is missing here fails the export:
# a page that silently fell back to the default red would look right and say
# nothing about who the opponent is.
CLUB_COLOURS: dict[str, str] = {
    "ESP": "#123e8c",
    "ALA": "#055e42",
    "ATH": "#ff0302",
    "ATM": "#e81422",
    "BAR": "#a50044",
    "BET": "#047c24",
    "CEL": "#e5254e",
    "DEP": "#57175e",
    "ELC": "#2e7d32",
    "GET": "#c43a2f",
    "GIR": "#cf0c29",
    "LEV": "#8e1b3e",
    "MAL": "#a74b55",
    "MLL": "#ed1b24",
    "OSA": "#d30a29",
    "OVI": "#e23627",
    "RAC": "#00703c",
    "RAY": "#eb3c34",
    "RMA": "#532c53",
    "RSO": "#d87722",
    "SEV": "#bf2a37",
    "VAL": "#e96c08",
    "VIL": "#a68400",
}

# Crests are served from here, one PNG per club, named by the lower-case
# abbreviation (`esp.png`). They are prepared from the originals in
# web/resources/crests/ by `python -m src.export.crests`. A club without a
# file ships `crest: null` and the site draws its colour chip instead.
CREST_DIR = PROJECT_ROOT / "web" / "public" / "brand" / "crests"
CREST_URL = "/brand/crests"


def club_identity(abbr: str) -> dict[str, str | None]:
    """`{"color", "crest"}` for one club. Raises on an unlisted club."""
    if abbr not in CLUB_COLOURS:
        raise KeyError(
            f"Club '{abbr}' has no colour in CLUB_COLOURS (src/export/config.py). "
            "Add one before exporting: every club on the site needs a colour."
        )
    name = f"{abbr.lower()}.png"
    crest = f"{CREST_URL}/{name}" if (CREST_DIR / name).is_file() else None
    return {"color": CLUB_COLOURS[abbr], "crest": crest}


# ---------------------------------------------------------------------------
# Shaping limits used by the match file (§7.1). Kept here so the exposure
# rules of WEB_PLAN.md §6 are visible in one place.
# ---------------------------------------------------------------------------

NETWORK_MIN_COMBINATIONS = 4
# Passing flows: an arrow needs this many completed open-play passes between
# two zones. 4 draws ~30 arrows on a typical match (Espanyol, match 3676:
# 165 directed pairs, 30 at >= 4, 18 at >= 5). Only those pairs ship.
PASS_FLOW_MIN_PASSES = 4
PROGRESSION_ARROWS = 30
# No cap on defensive actions: the block map exports all ~128 of them, so the
# dashed average line and the marks describe the same set (db.py DEFENCE_SQL).
MATCH_SEQUENCES = 12
SEQUENCE_MAX_WAYPOINTS = 6
SEQUENCE_MIN_EVENTS = 3     # sequences.json filter (GOLD_LAYER.md §4.1.9)


# ---------------------------------------------------------------------------
# Match file: the 20 stat rows of screen 02 block 3 (§7.2)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class MatchTotal:
    key: str                # what the site translates and renders
    column: str             # column on gold.team_match_stats, or of
                            # db.MATCH_OPEN_PLAY_SQL (the two gold lacks)
    scale: str = "raw"      # "pct" for the 0-1 shares gold stores
    decimals: int = 1
    attempts: str | None = None  # ships `home_of` / `away_of`: "3/12"


# Order is the design's, top to bottom, plus four rows added on 14 Sep 2026
# (pass completion, crosses, duels won, recoveries), each slotted next to the
# row it qualifies, and the open-play VAEP and the touches in the box on
# 29 Dec 2026, when the crosses became those into the box. Keys differ from their column where the row is
# labelled from the reader's side of the match, not the table's: `xg` is
# xg_for, `xt_created` is xt_for, `corners` is corners_for, `recoveries` is
# ball_recoveries, and `pass_completion_pct` is the 0-1 pass_completion_rate.
MATCH_TOTALS: list[MatchTotal] = [
    MatchTotal("possession_pct",      "possession_pct", scale="pct"),
    MatchTotal("xg",                  "xg_for",                decimals=2),
    MatchTotal("shots",               "shots",                 decimals=0),
    MatchTotal("shots_on_target",     "shots_on_target",       decimals=0),
    MatchTotal("big_chances",         "big_chances",           decimals=0),
    MatchTotal("passes_completed",    "passes_completed",      decimals=0),
    MatchTotal("pass_completion_pct", "pass_completion_rate", scale="pct"),
    MatchTotal("final_third_entries", "final_third_entries",   decimals=0),
    MatchTotal("touches_in_box",      "touches_in_box",        decimals=0),
    MatchTotal("crosses_into_box",    "crosses_into_box_completed", decimals=0,
               attempts="crosses_into_box"),
    MatchTotal("xt_created",          "xt_for",                decimals=2),
    MatchTotal("vaep_open_play",      "vaep_open_play",        decimals=2),
    MatchTotal("yellow_cards",        "yellow_cards",          decimals=0),
    MatchTotal("red_cards",           "red_cards",             decimals=0),
    MatchTotal("fouls_committed",     "fouls_committed",       decimals=0),
    MatchTotal("duels_won",           "duels_won",             decimals=0),
    MatchTotal("recoveries",          "ball_recoveries",       decimals=0),
    MatchTotal("corners",             "corners_for",           decimals=0),
    MatchTotal("xg_open_play",        "xg_open_play",          decimals=2),
    MatchTotal("xg_set_piece",        "xg_set_piece",          decimals=2),
]

# The four player boxes at the foot of screen 02. A box is a key plus the
# column(s) summed into its value; only the last one has two, and it ships its
# components as well so a reader can tell a finisher from a creator.
MATCH_PLAYER_BOXES: list[tuple[str, tuple[str, ...]]] = [
    ("recoveries", ("ball_recoveries",)),
    ("passes_completed", ("passes_completed",)),
    ("passes_into_final_third", ("passes_into_final_third",)),
    ("xg_xa", ("xg", "xa")),
]
MATCH_PLAYER_ROWS = 6


# ---------------------------------------------------------------------------
# Screen 03: squad.json and players/{player_id}.json (§8, §9, README-PLAYER)
# ---------------------------------------------------------------------------

# Tab-strip order: GK -> CB -> FB -> MID -> W -> ST, then minutes. `role_group`
# is the key, so an AM sits with the midfielders and RB precedes LB.
SQUAD_ROLE_ORDER = ["GK", "CB", "RB", "LB", "MID", "AM", "W", "ST"]


@dataclass(frozen=True)
class PlayerKpi:
    key: str                # column on gold.player_season_stats
    scale: str = "raw"      # "pct" for the 0-1 rates gold stores (shipped x100)
    decimals: int = 2
    # The line under the figure, rebuilt from the formula: "total" is sum(num)
    # ("9 en total"), "share" is num of den ("47 de 54"), "adjusted" says the
    # count is possession-adjusted (its sum is not a count of anything).
    sub: str = "total"
    total_decimals: int = 0


# The four headline KPIs of the profile card, per role (decided 16 Oct 2026,
# revised 30 Dec 2026). Per 90, or a rate, never a season total: every one is a
# metric of the role's percentile cards (PLAYER_SPINE), so its percentile is
# the one printed there. player.kpi_percentiles raises when one is not.
# VAEP, not xT, is the model value: it covers every on-ball action and charges
# losing the ball. Without shots since 28 Dec 2026: a goal is worth about +0.6,
# so a handful of them decided the figure, and goals and npxG say it better
# (GOLD_LAYER §4.6.11).
_VAEP90 = PlayerKpi("vaep_no_shots_per_90", decimals=3, total_decimals=2)
_GOALS90 = PlayerKpi("goals_non_penalty_per_90")
_NPXG90 = PlayerKpi("npxg_per_90", total_decimals=2)
_XA90 = PlayerKpi("xa_per_90", total_decimals=2)
_PROG90 = PlayerKpi("progressive_passes_per_90")
_GROUND = PlayerKpi("ground_duel_win_rate", "pct", 1, sub="share")
PLAYER_KPIS: dict[str, list[PlayerKpi]] = {
    "ST": [_GOALS90, _NPXG90, _XA90, _VAEP90],
    "AM": [_NPXG90, _XA90, PlayerKpi("key_passes_per_90"), _VAEP90],
    "MID": [_VAEP90, _PROG90,
            PlayerKpi("padj_ball_recoveries_per_90", sub="adjusted"),
            PlayerKpi("pass_completion_rate", "pct", 1, sub="share")],
    "CB": [_VAEP90, _GROUND,
           PlayerKpi("aerial_win_rate", "pct", 1, sub="share"), _PROG90],
    # A full-back's xA instead of the aerial duels (the author, 30 Dec 2026).
    "RB": [_VAEP90, _GROUND, _PROG90, _XA90],
    "GK": [PlayerKpi("goals_prevented_per_90", total_decimals=2),
           PlayerKpi("save_pct", "pct", 1, sub="share"),
           PlayerKpi("clean_sheet_rate", "pct", 1, sub="share"),
           PlayerKpi("gk_pass_completion_rate", "pct", 1, sub="share")],
}
PLAYER_KPIS["W"] = PLAYER_KPIS["ST"]
PLAYER_KPIS["LB"] = PLAYER_KPIS["RB"]

# The second position (31 Dec 2026, `positions.py`). Named from this share of
# his minutes, rounded; and from this share of the club's minutes, a few figures
# from those minutes alone beside La Liga's average in the position.
SECOND_POSITION_MIN_PCT = 20
SECOND_POSITION_CLUB_SHARE = 0.15

# Counts per 90 of the role's own cards, among its steadiest: a reliability of
# 0.6 or more (`player_reliability.py`), checked by tests/test_export_positions.py.
_FULL_BACK_SECOND = ["padj_ball_recoveries_per_90", "padj_tackles_per_90", "progressive_passes_per_90",
                     "progressive_carries_per_90", "crosses_per_90", "passes_into_penalty_area_per_90"]
SECOND_POSITION_METRICS: dict[str, list[str]] = {
    "CB": ["padj_clearances_per_90", "aerials_won_per_90", "padj_ball_recoveries_per_90",
           "passes_per_90", "progressive_passes_per_90", "progressive_carries_per_90"],
    "RB": _FULL_BACK_SECOND,
    "LB": _FULL_BACK_SECOND,
    "MID": ["padj_ball_recoveries_per_90", "padj_tackles_per_90", "passes_per_90",
            "progressive_passes_per_90", "key_passes_per_90", "xt_per_90"],
    "W": ["take_ons_per_90", "crosses_per_90", "key_passes_per_90",
          "shots_per_90", "touches_in_box_per_90", "padj_ball_recoveries_per_90"],
    "ST": ["shots_per_90", "touches_in_box_per_90", "progressive_receptions_per_90",
           "passes_received_per_90", "aerials_won_per_90", "padj_ball_recoveries_per_90"],
}

# How each headline KPI is rebuilt from gold.player_match_stats when the page
# filters to a match or a group of matches (16 Oct 2026). `num` and `den` are
# {column: coefficient}, summed over the selected matches; the value is
# sum(num) / sum(den), or sum(num) * 90 / minutes when `per90`. The export
# checks that the formula over every match reproduces the season value, so a
# gold definition that drifts from this table fails the run.
KPI_FORMULAS: dict[str, dict[str, Any]] = {
    "goals_non_penalty_per_90": {"num": {"goals_non_penalty": 1}, "per90": True},
    "npxg_per_90": {"num": {"npxg": 1}, "per90": True},
    "xa_per_90": {"num": {"xa": 1}, "per90": True},
    "key_passes_per_90": {"num": {"key_passes": 1}, "per90": True},
    "progressive_passes_per_90": {"num": {"progressive_passes": 1}, "per90": True},
    "padj_ball_recoveries_per_90": {"num": {"padj_ball_recoveries": 1}, "per90": True},
    "vaep_no_shots_per_90": {"num": {"vaep_no_shots": 1}, "per90": True},
    "pass_completion_rate": {"num": {"passes_completed": 1}, "den": {"passes": 1}},
    "ground_duel_win_rate": {"num": {"tackles": 1},
                             "den": {"tackles": 1, "tackles_missed": 1, "dribbled_past": 1}},
    "aerial_win_rate": {"num": {"aerials_won": 1},
                        "den": {"aerials_won": 1, "aerials_lost": 1}},
    "goals_prevented_per_90": {"num": {"xg_faced": 1, "goals_conceded": -1}, "per90": True},
    "save_pct": {"num": {"saves": 1}, "den": {"saves": 1, "goals_conceded": 1}},
    # Of the matches he played from start to end (gold's matches_full_90).
    "clean_sheet_rate": {"num": {"clean_sheet": 1}, "den": {"played_full_match": 1}},
    "gk_pass_completion_rate": {"num": {"gk_passes_completed": 1}, "den": {"gk_passes": 1}},
}

# The carries map (30 Dec 2026): every carry of 5 m or more, and the reader
# picks 5, 10 or 20 m. Progressive alone was too strict: the 25% rule asks a
# centre back at 80 m from goal for a 20 m run (Cabrera 2025/26: 60 carries of
# 10 m or more, 4 progressive). No cap: the best by xT would again be the
# progressive ones.
CARRY_LENGTHS_M = (5, 10, 20)

# The goal view (30 Dec 2026). Opta's goalmouth frame: posts at 45.2 and 54.8,
# bar at 38; HIGH y is the left post seen from the pitch, by the shooter
# (checked on Q76-Q81, "low left" ... "high right": 5,172 shots, no exception).
# Three equal thirds between the posts.
GOAL_THIRD_EDGES = (48.4, 51.6)

# "Jugadas muy peligrosas": the plays among the 10% of La Liga's with the
# highest peak danger, over possessions of SEQUENCE_MIN_EVENTS+ actions.
VERY_DANGEROUS_PCT = 90.0

# Exposure caps of the event map (WEB_PLAN §6 level B, README-PLAYER open
# decision 5). Shipping every pass of a season with coordinates is the
# per-player version of the "every pass" file §6 rules out; the note on the
# map states the cap ("150 DE 1,284 PASES").
PLAYER_PASS_MAP_MAX = 150          # the most recent passes
PLAYER_PROGRESSIVE_MAX = 60        # open-play progressive passes, top by VAEP

# Pass groups on the player map (pass_groups.py, WEB_DATA §9, 12 Nov 2026).
# Tuned on Cabrera (CB), Urko (MID) and Dolan (W), 2025/26: with direction
# weighted x2 the top-5 arrows keep 0.80-0.99 of their members' mean length;
# top 5 cover 55-65% of all open-play passes and 78-100% of progressive ones.
PASS_GROUPS_TOP = 5
PASS_GROUPS_DIRECTION_WEIGHT = 2.0
PASS_GROUPS_MIN_COHERENCE = 0.75
# A group under this is not a type of pass: Roberto Fernández's was one 74 m ball,
# with "0 %" on it. Six groups of 2026/27 fall, none of 2025/26 (1 Jan 2027).
PASS_GROUPS_MIN_SIZE = 10
PASS_GROUPS_SEED = 20261112
PASS_GROUPS_RESTARTS = 10
# All open-play passes: ~1 group per 60 passes, 6-12 groups, from 100 passes.
# Progressive ones: smaller samples, ~1 per 30, 4-8 groups, from 60 passes
# (13 of Espanyol's 24 passers in 2025/26 reach it).
PASS_GROUPS_SPEC = {
    "passes": {"min_passes": 100, "passes_per_group": 60, "k_range": (6, 12)},
    "progressive": {"min_passes": 60, "passes_per_group": 30, "k_range": (4, 8)},
}
# Key passes, assists, shots, defensive actions and progressive receptions
# ship in full: dozens a season, not thousands.

# A reception whose receiver first acted more than this far from the pass end
# is dropped from the DOTS (its first touch is not where the ball arrived),
# never from the heat (GOLD_LAYER §4.7).
RECEPTION_MAX_GAP_M = 5.0

# The sequence block: the ten best chains by xT and by peak danger.
PLAYER_TOP_SEQUENCES = 10


# ---------------------------------------------------------------------------
# VAEP files: the lab's value blocks and /metodologia (WEB_DATA §10b)
# ---------------------------------------------------------------------------

# The season whose 20 clubs carry the "net VAEP against points" check on the
# methodology page. It must be complete: half a season is not a table.
VAEP_CHECK_SEASON = 1

# The move /metodologia walks through action by action. Anchored on match,
# team and clock, never on sequence_id, which renumbers on every rebuild.
# Espanyol-Levante, matchday 1 of 2026/27: 18 valued actions, goalkeeper to goal.
VAEP_ANATOMY = {
    "match_id": 1543, "team_id": 8, "period": 1,
    "start_minute": 38, "start_second": 54,
}

# AUC of the model that ran before, goal actions excluded, over the 427 La Liga
# matches of the August 2026 extract (vaep-model PLAN.md, gate 4). The current
# model reads 0.7548 there and 0.7465 on the 64 held-out matches. The old
# bundle is not in this repo, so the figure is recorded, not recomputed.
VAEP_PREVIOUS_AUC_EXCL_GOALS = 0.5222


# ---------------------------------------------------------------------------
# The lab (WEB_DATA §10c)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NamedPeriod:
    """A stretch of a club's calendar with a name: a coach, an injury, a run.

    Not in any feed, so written by hand. Each end is (season slug, matchday),
    both included; a period may cross a summer.
    """
    label: str
    start: tuple[str, int]
    end: tuple[str, int]


# {team slug: [NamedPeriod, ...]}, in calendar order; the lab offers each one as
# a preset of the match list, and screen 01 as one of its filter (season_filter.py). Coaches from the author (24 Dec 2026): Manolo
# Gonzalez dismissed on 28 Oct 2026, Sergio Garcia for Villarreal away only.
# The current coach runs to matchday 38; close the period when they leave.
LAB_PERIODS: dict[str, list[NamedPeriod]] = {
    "espanyol": [
        NamedPeriod("Manolo González", ("2025-26", 1), ("2026-27", 10)),
        NamedPeriod("Sergio García", ("2026-27", 11), ("2026-27", 11)),
        NamedPeriod("Eder Sarabia", ("2026-27", 12), ("2026-27", 38)),
    ],
}

# Opta's formation code (Q130) as it is written. The slots of each code are in
# gold.formation_slot_positions.
FORMATION_LABELS = {
    "2": "4-4-2", "3": "4-1-2-1-2", "4": "4-3-3", "5": "4-5-1", "6": "4-4-1-1",
    "7": "4-1-4-1", "8": "4-2-3-1", "9": "4-3-2-1", "10": "5-3-2", "11": "5-4-1",
    "12": "3-5-2", "13": "3-4-3", "15": "4-2-2-2", "16": "3-5-1-1", "17": "3-4-2-1",
    "18": "3-4-1-2", "19": "3-1-4-2", "21": "4-1-3-2", "23": "4-3-1-2",
}
