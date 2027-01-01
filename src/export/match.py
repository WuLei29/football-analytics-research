"""
match.py
--------
Writes `teams/{team}/{season}/matches/{match_id}.json`: screen 02, and the
chain the sequence lab shows when a reader selects one.

Spec: md/WEB_DATA.md §7, with the shaping rules in §7.1, the twenty totals in
§7.2 and the action-level sequence block in §7.3.

Reads: silver.matches, silver.events, silver.players, silver.match_lineups,
gold.team_match_stats, gold.player_match_stats, gold.sequences.
Writes: teams/{team}/{season}/matches/{match_id}.json.

The shot, progression and defence rows carry `s`, the index into this file's
`sequences[]` of the chain the event belongs to, or null when the page cannot
draw that chain: an opponent's shot, or a chain under SEQUENCE_MIN_EVENTS. A
click on the mark opens the chain in the sequence block (22 Oct 2026, as on
the player page).

Two conventions carry most of the risk in this file, both from §3:

  - **The event frame is per attacking team.** Every team attacks towards
    x = 105, home and away alike, so a single-team figure ships as stored and
    the one both-team figure -- the shot map -- has the OPPONENT mirrored here
    (`x' = 105 - x`, `y' = 68 - y`). The site never flips anything.
  - **Order events by (json_index, event_id).** json_index alone is not unique
    (GOLD_SEQUENCES.md §6, Fix 0); a tie reorders a possession chain.
"""

from __future__ import annotations

import logging
import math
from collections import Counter
from datetime import datetime
from typing import Any, Callable

from . import db
from .config import (
    club_identity,
    MATCH_PLAYER_BOXES,
    MATCH_PLAYER_ROWS,
    MATCH_SEQUENCES,
    MATCH_TOTALS,
    NETWORK_MIN_COMBINATIONS,
    PASS_FLOW_MIN_PASSES,
    PROGRESSION_ARROWS,
    SEQUENCE_MAX_WAYPOINTS,
    SEQUENCE_MIN_EVENTS,
    TeamConfig,
)
from .io import Writer, as_int, r, r_coord, r_rate, r_value, r_xg
from .seasons import SeasonMeta

log = logging.getLogger("export")

PITCH_X = 105.0
PITCH_Y = 68.0

# The four Opta event types that are a shot at goal. Everything about a shot in
# this file -- the shot map, the `shot` action kind -- reads this set.
SHOT_TYPES = {"Goal", "Attempt Saved", "Miss", "Post"}

# An event row -> its chain's index in `sequences[]`, or None (`chain_index`).
ChainOf = Callable[[dict[str, Any]], int | None]
# An event row -> how its play ended after it (`play_endings`).
EndOf = Callable[[dict[str, Any]], dict[str, Any]]


def chain_index(sequences: list[dict[str, Any]]) -> ChainOf:
    """`s` for any event row: the position of its `sequence_id` among the
    sequences this file ships. Only the published team's chains are there, so
    an opponent's event, or one in a chain too short to list, gets None."""
    index = {seq["sequence_id"]: i for i, seq in enumerate(sequences)}
    return lambda row: index.get(row["sequence_id"])


def play_endings(plays: dict[str, Any], shots: list[dict[str, Any]]) -> EndOf:
    """`end` for a recovery or a pass: `goal` or `shot` when its team shoots
    LATER in the same play, else null. `end_later` is there, and true, when that
    shot is in another chain of the play (a rebound, a second ball): the chain a
    click opens does not show it. `plays` is {sequence_id: play_id} of the
    team's own chains, so an action inside the rival's possession ends in null.
    """
    by_play: dict[Any, list[dict[str, Any]]] = {}
    for shot in shots:
        by_play.setdefault(shot["play_id"], []).append(shot)

    def end(row: dict[str, Any]) -> dict[str, Any]:
        at = (row["json_index"], row["event_id"])
        after = [s for s in by_play.get(plays.get(row["sequence_id"]), [])
                 if (s["json_index"], s["event_id"]) > at]
        if not after:
            return {"end": None}
        goals = [s for s in after if s["goal"]]
        out: dict[str, Any] = {"end": "goal" if goals else "shot"}
        if all(s["sequence_id"] != row["sequence_id"] for s in goals or after):
            out["end_later"] = True
        return out
    return end


def danger_pct(value: float | None) -> float | None:
    """The share of La Liga's plays with less danger, floored to 0.1 and never
    100: "más peligro que el 100 %" would count the play itself."""
    return None if value is None else min(99.9, math.floor(value * 10) / 10)


# ---------------------------------------------------------------------------
# match (§7)
# ---------------------------------------------------------------------------

def _match_block(match: dict[str, Any], stats: dict[int, dict[str, Any]],
                 season: SeasonMeta, team_cfg: TeamConfig) -> dict[str, Any]:
    home_id = int(match["home_team_id"])
    away_id = int(match["away_team_id"])

    def side(team_id: int, short_name: str, abbr: str, goals: Any, goals_ht: Any):
        return {
            "team_id": team_id,
            "short_name": short_name,
            "abbr": abbr,
            # §3.8: the header crest, and the opponent's colour replaces
            # --color-rival in this page's charts.
            **club_identity(abbr),
            "goals": as_int(goals),
            "goals_ht": as_int(goals_ht),
            "xg": r_xg(stats[team_id]["xg_for"]),
        }

    return {
        "match_id": int(match["match_id"]),
        "matchday": as_int(match["matchday"]),
        "date": match["match_date"],
        "competition_name": season.competition_name,
        "season": season.slug,
        "venue": match["venue"],
        "match_length_min": as_int(match["match_length_min"]),
        # Which of the two sides the site has pages for, so no page has to
        # work it out from the team id.
        "team_side": "home" if team_cfg.team_id == home_id else "away",
        "home": side(home_id, match["home_short_name"], match["home_abbr"],
                     match["home_score"], match["home_score_ht"]),
        "away": side(away_id, match["away_short_name"], match["away_abbr"],
                     match["away_score"], match["away_score_ht"]),
    }


# ---------------------------------------------------------------------------
# momentum (§7.1)
# ---------------------------------------------------------------------------

def _momentum(rows: list[dict[str, Any]], markers: list[dict[str, Any]],
              home_id: int, away_id: int) -> dict[str, Any]:
    """One bin per (period, minute) in playing order, zero-filled, both sides
    positive.

    The site draws the away side below the axis and applies the 5-minute
    rolling window itself (handoff, screen 02 block 2), so the export ships
    the raw per-minute sum: a file that had already been smoothed could not be
    re-smoothed with a different window.

    Bins are keyed by period AND minute because the match clock restarts at
    45 for the second half: a first half that ran to 47' and a second half
    that starts at 45' both have minutes 45-47. The bins are laid out as the
    match was played — every first-half minute, then every second-half
    minute — and the site places them by position, so 47' of the first half
    is drawn before 45' of the second. `match_length_min` is deliberately not
    the axis: it is the SUM of the two halves (97 on a 47 + 50 match), and no
    single minute number on the clock ever reaches it.
    """
    by_key: dict[tuple[int, int], dict[str, float]] = {}
    for row in rows:
        key = (int(row["period"]), int(row["minute"]))
        bin_ = by_key.setdefault(key, {"home": 0.0, "away": 0.0})
        team = "home" if int(row["team_id"]) == home_id else "away"
        bin_[team] += float(row["xt"] or 0.0)

    # Each half runs at least its regulation length, and as far as its last
    # event if stoppage time carried the clock past it. The End event of the
    # half (typeId 30) is the authority when present; it is the last event of
    # the half, so an xT-less final minute still gets its bin.
    half_end = {1: 45, 2: 90}
    for (period, minute) in by_key:
        half_end[period] = max(half_end[period], minute)
    for row in markers:
        if row["type_id"] == 30 and int(row["period"]) in half_end:
            half_end[int(row["period"])] = max(half_end[int(row["period"])],
                                               int(row["minute"]))

    bins: list[dict[str, Any]] = []
    for period, first in ((1, 1), (2, 45)):
        for minute in range(first, half_end[period] + 1):
            values = by_key.get((period, minute), {})
            bins.append({
                "period": period,
                "minute": minute,
                "home": r_value(values.get("home", 0.0)),
                "away": r_value(values.get("away", 0.0)),
            })

    return {"bins": bins, "markers": _markers(markers, home_id, away_id)}


def _markers(rows: list[dict[str, Any]], home_id: int, away_id: int
             ) -> list[dict[str, Any]]:
    """Goals, cards, substitutions and half time, as vertical rules.

    `label_key` is a key, not a sentence: the Spanish lives in the site's
    labels file (§3.7).

    `side` of a goal is the side it COUNTS for. Opta logs an own goal (Q28)
    under its scorer's team, so it is flipped here and flagged `own_goal`;
    `player_id` and `name` stay the scorer's.
    """
    out: list[dict[str, Any]] = []
    for row in rows:
        type_id = row["type_id"]
        if row["event_type"] == "Goal":
            kind = "goal"
        elif type_id == 17:
            kind = "card"
        elif type_id == 19:
            kind = "sub"
        elif type_id == 30:
            # Only the end of the first half is a marker a reader wants; the
            # end of the second is the right-hand edge of the chart.
            if int(row["period"]) != 1:
                continue
            kind = "period"
        else:
            continue

        team_id = as_int(row["team_id"])
        side = None
        if team_id == home_id:
            side = "home"
        elif team_id == away_id:
            side = "away"
        own_goal = kind == "goal" and bool(row["own_goal"])
        if own_goal:
            side = "away" if side == "home" else "home"
        # Half time belongs to neither side, so it is drawn without one even
        # though the event carries a team.
        if kind == "period":
            side = None

        out.append({
            "period": as_int(row["period"]),
            "minute": as_int(row["minute"]),
            "type": kind,
            "side": side,
            "label_key": kind,
            "player_id": as_int(row["player_id"]) if kind != "period" else None,
            "name": row["player_name"] if kind != "period" else None,
            # The player a substitute replaced (db.MARKERS_SQL); null on
            # every other marker, and on a sub whose pair is not adjacent.
            "off_name": row["off_player_name"] if kind == "sub" else None,
            "own_goal": own_goal,
        })

    # Markers outside the two halves (period 14 is the post-match End event)
    # have no bin to sit on.
    out = [m for m in out if m["period"] in (1, 2)]

    # One half-time rule, even if both period-1 End events are present (there
    # is one per team).
    seen_period = False
    deduped: list[dict[str, Any]] = []
    for marker in out:
        if marker["type"] == "period":
            if seen_period:
                continue
            seen_period = True
        deduped.append(marker)
    return deduped


# ---------------------------------------------------------------------------
# network (§7.1)
# ---------------------------------------------------------------------------

def _network(nodes: list[dict[str, Any]], edges: list[dict[str, Any]],
             side: str) -> dict[str, Any]:
    """One team's starting XI, their mean positions and combinations.

    Deviation from §7.1 worth knowing: the nodes are the STARTING XI, not
    every player with a touch. The contract says "mean (x, y) of that player's
    on-ball events while on the pitch" without saying which players; drawing
    every substitute too puts fourteen nodes on a pitch that has eleven
    positions, and a 20-minute substitute's mean position is not a position.
    Edges are still counted over everyone, then filtered to pairs of nodes, so
    a combination with a substitute is dropped rather than drawn as an edge
    into empty space.
    """
    ids = {int(n["player_id"]) for n in nodes}

    return {
        "side": side,
        "min_combinations": NETWORK_MIN_COMBINATIONS,
        "nodes": [
            {
                "player_id": int(n["player_id"]),
                "surname": n["surname"],
                "shirt_number": as_int(n["shirt_number"]),
                "x": r_coord(n["x"]),
                "y": r_coord(n["y"]),
                # gold.player_match_stats.touches is the authority; the count
                # of on-ball events is the fallback for a row gold has not
                # computed (it never happens on a loaded match, but a null
                # radius would silently drop the node).
                "touches": as_int(n["touches"] if n["touches"] is not None
                                  else n["on_ball_events"]),
            }
            for n in nodes
        ],
        "edges": [
            {
                "from": int(e["player_a"]),
                "to": int(e["player_b"]),
                "passes": int(e["passes"]),
                # Per direction (1 Nov 2026, the edge hover): `ab` is
                # from -> to, `ba` to -> from.
                "passes_ab": int(e["passes_ab"]),
                "passes_ba": int(e["passes_ba"]),
                "key_passes_ab": int(e["key_passes_ab"]),
                "key_passes_ba": int(e["key_passes_ba"]),
                "assists_ab": int(e["assists_ab"]),
                "assists_ba": int(e["assists_ba"]),
            }
            for e in edges
            if int(e["player_a"]) in ids and int(e["player_b"]) in ids
        ],
    }


# ---------------------------------------------------------------------------
# totals (§7.2)
# ---------------------------------------------------------------------------

def _totals(stats: dict[int, dict[str, Any]], home_id: int, away_id: int
            ) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for total in MATCH_TOTALS:
        def value(team_id: int) -> float | None:
            raw = stats[team_id][total.column]
            if raw is None:
                return None
            # gold stores every share as a 0-1 fraction: possession_pct is
            # 0.531, and the row reads "53.1".
            scaled = float(raw) * 100 if total.scale == "pct" else float(raw)
            return r(scaled, total.decimals)

        row = {
            "key": total.key,
            "home": value(home_id),
            "away": value(away_id),
        }
        if total.attempts:
            row["home_of"] = int(stats[home_id][total.attempts])
            row["away_of"] = int(stats[away_id][total.attempts])
        out.append(row)
    return out


# ---------------------------------------------------------------------------
# shots (§7.1)
# ---------------------------------------------------------------------------

def _body_part(row: dict[str, Any]) -> str:
    if row["headed"]:
        return "head"
    if row["right_foot"]:
        return "right_foot"
    if row["left_foot"]:
        return "left_foot"
    return "other"


def _shot_outcome(row: dict[str, Any]) -> str:
    event_type = row["event_type"]
    if event_type == "Goal":
        return "goal"
    if event_type == "Post":
        return "woodwork"
    if event_type == "Miss":
        return "off_target"
    # 'Attempt Saved' is both a save and a block; Q82 is the only thing that
    # separates them, and the design's legend distinguishes the two.
    return "blocked" if row["blocked"] else "saved"


def _shots(rows: list[dict[str, Any]], team_id: int, home_id: int,
           s: ChainOf) -> list[dict[str, Any]]:
    """Both teams, with the OPPONENT mirrored into the published team's frame.

    This is the only both-team figure on the site, and the only place a
    coordinate is transformed (§3.1). The goalmouth pair is deliberately not
    mirrored: that frame is the goal itself and has no attacking direction.
    """
    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows, start=1):
        shooting_team = int(row["team_id"])
        mirror = shooting_team != team_id
        x = float(row["x"])
        y = float(row["y"])

        out.append({
            "shot_id": index,
            "side": "home" if shooting_team == home_id else "away",
            "player_id": as_int(row["player_id"]),
            "name": row["player_name"],
            "minute": as_int(row["minute"]),
            "x": r_coord(PITCH_X - x if mirror else x),
            "y": r_coord(PITCH_Y - y if mirror else y),
            "xg": r_value(row["xg"]),
            "body_part": _body_part(row),
            "outcome": _shot_outcome(row),
            "play_pattern": row["shot_play_pattern"],
            "first_time": row["first_time"],
            "big_chance": bool(row["big_chance"]),
            # Opta's own goalmouth frame: posts at 45.2 and 54.8, crossbar 38.
            "goal_mouth_y": r_rate(row["goal_mouth_y"]),
            "goal_mouth_z": r_rate(row["goal_mouth_z"]),
            "s": None if mirror else s(row),
        })
    return out


def _own_goals(rows: list[dict[str, Any]], team_id: int, home_id: int,
               s: ChainOf) -> list[dict[str, Any]]:
    """The own goals, for the shot maps only (§7.1). They are no shots, so they
    never enter `shots`. `side` is the team that BENEFITS; `x`, `y` arrive in
    its frame, so only the opponent's are mirrored, as in `_shots`."""
    out: list[dict[str, Any]] = []
    for row in rows:
        ours = int(row["scorer_team_id"]) != team_id
        x, y = float(row["x"]), float(row["y"])
        out.append({
            "side": "home" if (int(row["scorer_team_id"]) != home_id) else "away",
            "player_id": as_int(row["player_id"]),
            "name": row["player_name"],
            "minute": as_int(row["minute"]),
            "x": r_coord(x if ours else PITCH_X - x),
            "y": r_coord(y if ours else PITCH_Y - y),
            "s": s(row) if ours else None,
        })
    return out


# ---------------------------------------------------------------------------
# xt_grid, progression, defence (§7.1)
# ---------------------------------------------------------------------------

def _xt_grid(rows: list[dict[str, Any]], side: str) -> dict[str, Any]:
    return {
        "side": side,
        "cols": 12,
        "rows": 8,
        "cells": [
            {"cx": int(row["cx"]), "cy": int(row["cy"]), "xt": r_value(row["xt"])}
            for row in rows
        ],
    }


def _flows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Zone-to-zone completed open-play passes of one team (§7.1).

    Player-agnostic by design: a winger who switches flanks mid-match moves
    his passes to the other flank from that moment, instead of dragging a
    mean-position node into the middle. `edges` holds the directed pairs of
    different zones with n >= min_passes (all 165 pairs of a match would add
    ~36 KB to a ~480 KB file for arrows nobody draws); `origins`
    counts every open-play pass by start zone, same-zone ones included, for
    the faint underlay.
    """
    edges = [
        {"from": int(row["from_zone"]), "to": int(row["to_zone"]), "n": int(row["n"])}
        for row in rows
        if row["from_zone"] != row["to_zone"] and int(row["n"]) >= PASS_FLOW_MIN_PASSES
    ]
    origins: dict[int, int] = {}
    for row in rows:
        zone = int(row["from_zone"])
        origins[zone] = origins.get(zone, 0) + int(row["n"])
    return {
        "min_passes": PASS_FLOW_MIN_PASSES,
        "open_play_passes": sum(origins.values()),
        "same_zone": sum(int(row["n"]) for row in rows
                         if row["from_zone"] == row["to_zone"]),
        "edges": edges,
        "origins": [{"zone_id": z, "n": n} for z, n in sorted(origins.items())],
    }


def _xt_zones(rows: list[dict[str, Any]], side: str) -> dict[str, Any]:
    """`sum(xt)` per zone of `gold.pitch_zones`, for the `ZoneHeatmap`."""
    return {
        "side": side,
        "cells": [
            {"zone_id": int(row["zone_id"]), "value": r_value(row["xt"])}
            for row in rows
        ],
    }


def _progression(rows: list[dict[str, Any]], s: ChainOf, end: EndOf) -> list[dict[str, Any]]:
    return [
        {
            # 'Carry' is the synthesised type_id = -1 of carries.py.
            "kind": "carry" if row["event_type"] == "Carry" else "pass",
            "x": r_coord(row["x"]),
            "y": r_coord(row["y"]),
            "end_x": r_coord(row["end_x"]),
            "end_y": r_coord(row["end_y"]),
            "xt": r_value(row["xt"]),
            "vaep": r_value(row["vaep_value"]),
            "chipped": row["chipped"],
            "completed": row["outcome"] == "success",
            "minute": as_int(row["minute"]),
            "player": row["player_name"],
            "s": s(row),
            **end(row),
        }
        for row in rows
    ]


def _defence(rows: list[dict[str, Any]], line_x: Any, s: ChainOf, end: EndOf) -> dict[str, Any]:
    return {
        # In the attacking frame of §3.1, so a low value is a deep line and
        # the value is drawn on a pitch attacking right, unchanged.
        "line_x": r_coord(line_x),
        "actions": [
            {
                "type": row["event_type"].lower().replace(" ", "_"),
                "x": r_coord(row["x"]),
                "y": r_coord(row["y"]),
                # A Challenge only ever carries outcome='failure' -- it IS the
                # beaten player -- so it lands on the right side of this
                # without a special case (WEB_DATA.md §14 item 5).
                "outcome": "won" if row["outcome"] == "success" else "lost",
                "minute": as_int(row["minute"]),
                "player": row["player_name"],
                "s": s(row),
                **end(row),
            }
            for row in rows
        ],
    }


# ---------------------------------------------------------------------------
# sequences (§7.1, §7.3)
# ---------------------------------------------------------------------------

# Opta qualifier ids the sequence block reads (opta-events-reference §qualifiers).
Q_LONG_BALL, Q_CROSS, Q_HEAD_PASS, Q_THROUGH_BALL = 1, 2, 3, 4
Q_FREE_KICK, Q_CORNER, Q_THROW_IN, Q_GOAL_KICK, Q_KICK_OFF = 5, 6, 107, 124, 279
Q_OWN_GOAL = 28

# Opta's goalmouth frame (Q102) is the pitch-width 0-100 scale with the posts
# at 45.2 and 54.8, so 9.6 units span the 7.32 m goal. Low goal_mouth_y is the
# RIGHT flank -- the same side as low `y` in metres (GOLD_LAYER §4.6.0).
GOAL_MOUTH_M_PER_UNIT = 7.32 / 9.6
GOAL_CENTRE_Y = PITCH_Y / 2

# How a sequence-ending action lost the ball, by our LAST action, keyed for
# `lib/labels.ts`. Only shipped when gold's `outcome` is the coarse `turnover`
# (63 % of all sequences); every other outcome already says what happened.
END_ACTION_BY_TYPE = {
    "Clearance": "clearance",
    "Take On": "take_on",
    "Dispossessed": "dispossessed",
    "Ball touch": "touch",
    "Carry": "carry",
    # A duel or pick-up won, then the ball lost before a controlled action.
    "Interception": "loose_regain",
    "Blocked Pass": "loose_regain",
    "Aerial": "loose_regain",
    "Tackle": "loose_regain",
    "Ball recovery": "loose_regain",
    "Challenge": "loose_regain",
}

# The set-piece restarts hiding inside gold's `start_trigger = 'pass'` (28 % of
# all sequences), in precedence order -- a corner is also a "free kick taken"
# in some feeds, so the more specific qualifier is tested first.
RESTART_QUALIFIERS = (
    (Q_CORNER, "corner"),
    (Q_THROW_IN, "throw_in"),
    (Q_GOAL_KICK, "goal_kick"),
    (Q_KICK_OFF, "kick_off"),
    (Q_FREE_KICK, "free_kick"),
)

# The tipo de jugada values `gold.plays.play_type` can hold (its CHECK), so an
# eleventh value added in gold fails the export instead of reaching the site
# unlabelled.
PLAY_TYPES = frozenset({
    "penalty", "direct_free_kick", "corner", "free_kick", "throw_in",
    "counter_attack", "high_regain", "direct_long", "direct_attack",
    "positional", "no_arrival",
})


def action_kind(event_type: str, qualifier_ids: list[int]) -> str:
    """One of the seven kinds the detailed sequence view draws (§7.3)."""
    if event_type in SHOT_TYPES:
        # An own goal ends its scorer's chain and is not a shot at the far goal.
        return "other" if Q_OWN_GOAL in qualifier_ids else "shot"
    if event_type == "Carry":
        return "carry"
    if event_type == "Take On":
        return "take_on"
    if event_type in ("Pass", "Offside Pass"):
        return "cross" if Q_CROSS in qualifier_ids else "pass"
    if event_type == "Clearance":
        # The one non-pass action with a destination of its own (Q140/141). It
        # shipped as `other` until 19 Sep 2026, so a 32 m clearance drew as a
        # dot and the carry that picked it up started in mid-air.
        return "clearance"
    return "other"


def action_type(event_type: str) -> str:
    """`event_type` as a snake_case key the site can translate: `Ball recovery`
    -> `ball_recovery`. Every action ships one, so an `other` dot can be named
    in a tooltip rather than left as an unexplained point."""
    return event_type.lower().replace("-", " ").replace(" ", "_")


def simplify(points: list[list[float]], max_waypoints: int,
             keep: tuple[int, ...] = ()) -> list[list[float]]:
    """Start, end, and the `max_waypoints` inner points that carry the shape.

    The exposure rule of WEB_PLAN.md §6: a trace, not the chain's events. The
    full event list of a sequence ships separately in `actions`, which is
    scoped to one match and is what the detailed view reads.

    Ramer-Douglas-Peucker under a point budget (20 Sep 2026): the kept set
    starts as {start, end} and grows by the point furthest from the polyline
    through the points kept so far, until the budget is spent or nothing is
    further than `RDP_STOP_M` from it. Even sampling, which this replaced,
    spent its six points along a straight build-up and lost the switch of
    flank in a chain that turned; here a straight stretch costs nothing.

    `keep` forces indices into the result on top of the budget: the player
    page needs the player's own touch on the line so its gold dot sits on it
    (README-PLAYER §5). The default leaves the match file unchanged.
    """
    if len(points) <= max_waypoints + 2:
        return points
    kept = sorted({0, len(points) - 1, *(i for i in keep if 0 <= i < len(points))})
    # A forced index is extra, not part of the budget of inner waypoints.
    budget = max_waypoints + len(kept)
    while len(kept) < budget:
        best_d, best_i, best_slot = RDP_STOP_M, -1, -1
        for slot in range(len(kept) - 1):
            a, b = points[kept[slot]], points[kept[slot + 1]]
            for i in range(kept[slot] + 1, kept[slot + 1]):
                d = _point_to_segment(points[i], a, b)
                if d > best_d:
                    best_d, best_i, best_slot = d, i, slot
        if best_i < 0:
            break
        kept.insert(best_slot + 1, best_i)
    return [points[i] for i in kept]


# Below this distance from the simplified line a point adds nothing the eye
# can see at the traces' scale (a full pitch in ~600 px is ~0.2 m per px).
RDP_STOP_M = 0.25


def _point_to_segment(p: list[float], a: list[float], b: list[float]) -> float:
    """Perpendicular distance from `p` to segment `ab`, clamped to its ends."""
    ax, ay = a
    dx, dy = b[0] - ax, b[1] - ay
    length2 = dx * dx + dy * dy
    if length2 == 0:
        return ((p[0] - ax) ** 2 + (p[1] - ay) ** 2) ** 0.5
    t = max(0.0, min(1.0, ((p[0] - ax) * dx + (p[1] - ay) * dy) / length2))
    cx, cy = ax + t * dx, ay + t * dy
    return ((p[0] - cx) ** 2 + (p[1] - cy) ** 2) ** 0.5


def _sequence_points(events: list[dict[str, Any]]) -> list[list[float]]:
    points = [[r_coord(e["x"]), r_coord(e["y"])] for e in events]
    # End the polyline where the ball ended rather than at the last touch, so
    # a chain that finishes with a shot reaches the goal.
    tail = _action_end(events[-1])
    if tail is not None and tail != points[-1]:
        points.append(tail)
    return points


def _action_end(event: dict[str, Any]) -> list[float] | None:
    """Where the ball went: `end_x/end_y` for a pass, cross, carry or
    clearance; the goal line at `goal_mouth_y` for a shot (20 Sep 2026 --
    every shot used to be drawn to the goal centre, although Opta records
    where it crossed the line, on target or not); nothing for a point event."""
    kind = action_kind(event["event_type"], event["qualifier_ids"])
    if kind == "shot":
        gm = event["goal_mouth_y"]
        y = GOAL_CENTRE_Y if gm is None else GOAL_CENTRE_Y + (float(gm) - 50.0) * GOAL_MOUTH_M_PER_UNIT
        return [PITCH_X, r_coord(max(0.0, min(PITCH_Y, y)))]
    if kind in ("pass", "cross", "carry", "clearance"):
        if event["end_x"] is None or event["end_y"] is None:
            return None
        return [r_coord(event["end_x"]), r_coord(event["end_y"])]
    return None


def start_kind(start_trigger: str | None, first: dict[str, Any]) -> str | None:
    """`gold.sequences.start_trigger`, with a `pass` start refined into the
    restart it really is (corner, throw-in, goal kick, kick-off, free kick)
    from the first action's qualifiers. Open-play passes stay `pass`."""
    if start_trigger == "pass" and first["event_type"] == "Pass":
        ids = first["qualifier_ids"]
        for qualifier, kind in RESTART_QUALIFIERS:
            if qualifier in ids:
                return kind
    return start_trigger


def sequence_kind(row: dict[str, Any]) -> str:
    """The chain's title: the tipo de jugada of the PLAY it belongs to
    (§7.6, md/GOLD_PLAYS.md §3, since 6 Dec 2026).

    Until then the export walked its own ladder over the phase flags. The tree
    now lives in gold (`build_plays.sql`), once, so the match page, the player
    page and the lab cannot drift apart. A chain that continues a play (a
    rebound, a second ball) carries that play's type, plus `second_play`.
    """
    play_type = row["play_type"]
    if play_type is None:
        raise ValueError(
            f"sequence {row['sequence_id']} has no play: run "
            "`python -m src.gold.build_gold --step plays` before exporting"
        )
    if play_type not in PLAY_TYPES:
        raise ValueError(f"sequence {row['sequence_id']}: unmapped play_type {play_type!r}")
    return play_type


def end_action(outcome: str | None, last: dict[str, Any]) -> str | None:
    """How a `turnover` lost the ball, from our last action (§7.3). A failed
    pass is split by its sub-type; null on every other outcome."""
    if outcome != "turnover":
        return None
    event_type = last["event_type"]
    if event_type in ("Pass", "Offside Pass"):
        ids = last["qualifier_ids"]
        if Q_CROSS in ids:
            return "pass_cross"
        if Q_THROUGH_BALL in ids:
            return "pass_through"
        if Q_LONG_BALL in ids:
            return "pass_long"
        if Q_HEAD_PASS in ids:
            return "pass_head"
        return "pass"
    return END_ACTION_BY_TYPE.get(event_type, "other")


# The opponent's events a chain can hold without losing the ball, and the key
# the site words them by. `Ball touch` success is a deflection (it hit him).
RIVAL_KEYS = {
    ("Attempted Tackle", "failure"): "attempted_tackle",
    ("Challenge", "failure"): "challenge",
    ("Tackle", "failure"): "tackle",
    ("Aerial", "failure"): "aerial",
    ("Ball touch", "success"): "deflection",
    ("Ball touch", "failure"): "touch",
}


def tie_rivals(events: list[dict[str, Any]], rivals: list[dict[str, Any]]
               ) -> list[dict[str, Any]]:
    """Put each opponent event on the own action it explains, as `rivals`.

    That is the first action from it on, unless Opta names the player it was
    aimed at (Q399) and only the action before is his: a tackle that arrives
    after the pass. A carry synthesised around a missed tackle shares its
    `json_index`, hence the `>=`.
    """
    chains: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        chains.setdefault(event["sequence_id"], []).append(event)
    for rival in rivals:
        key = RIVAL_KEYS.get((rival["event_type"], rival["outcome"]))
        chain = chains.get(rival["sequence_id"])
        if key is None or not chain:
            continue
        at = rival["json_index"]
        after = next((e for e in chain if e["json_index"] >= at), None)
        before = next((e for e in reversed(chain) if e["json_index"] < at), None)
        victim = rival["victim_id"]
        target = after or before
        if (victim is not None and before is not None and before["player_id"] == victim
                and (after is None or after["player_id"] != victim)):
            target = before
        target.setdefault("rivals", []).append({"type": key, "surname": rival["surname"]})
    return events


def with_rivals(conn, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return tie_rivals(events, db.fetch_sequence_rivals(
        conn, sorted({e["sequence_id"] for e in events}),
        sorted({event_type for event_type, _ in RIVAL_KEYS})))


def _actions(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for event in events:
        kind = action_kind(event["event_type"], event["qualifier_ids"])
        # A point event (take-on, recovery, block) has no destination. A shot's
        # is the goal line at its goalmouth y, converted to metres.
        end = _action_end(event)

        result = event["spadl_result_id"]
        if result is not None:
            outcome = "success" if int(result) == 1 else "fail"
        else:
            outcome = "success" if event["outcome"] == "success" else "fail"

        action = {
            "kind": kind,
            "type": ("own_goal" if Q_OWN_GOAL in event["qualifier_ids"]
                     else action_type(event["event_type"])),
            "minute": as_int(event["minute"]),
            "second": as_int(event["second"]),
            "x": r_coord(event["x"]),
            "y": r_coord(event["y"]),
            "end_x": end[0] if end else None,
            "end_y": end[1] if end else None,
            "player_id": as_int(event["player_id"]),
            "surname": event["surname"],
            "shirt_number": as_int(event["shirt_number"]),
            "outcome": outcome,
        }
        if kind == "shot":
            action["xg"] = r_value(event["xg"])
        # Only where they say something: most actions have neither.
        if event.get("offside_surname"):
            action["offside"] = event["offside_surname"]
        if event.get("rivals"):
            action["rivals"] = event["rivals"]
        out.append(action)
    return out


def _sequences(rows: list[dict[str, Any]], events: list[dict[str, Any]]
               ) -> list[dict[str, Any]]:
    """Every sequence with at least SEQUENCE_MIN_EVENTS events, best xT first.

    `rank` is 1..12 on the twelve the design draws and null on the rest: the
    site takes the first twelve as they come and never re-sorts, so the pitch
    and the list beside it cannot disagree.
    """
    by_sequence: dict[str, list[dict[str, Any]]] = {}
    for event in events:
        by_sequence.setdefault(event["sequence_id"], []).append(event)

    out: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        sequence_id = row["sequence_id"]
        chain = by_sequence.get(sequence_id, [])
        if not chain:
            # A sequence whose events all lack coordinates cannot be drawn;
            # shipping it would put an empty row in the list beside the pitch.
            log.warning("sequence %s has no drawable events; skipped", sequence_id)
            continue

        out.append({
            "sequence_id": sequence_id,
            "rank": index + 1 if index < MATCH_SEQUENCES else None,
            "period": as_int(row["period"]),
            "minute": as_int(row["start_minute"]),
            "second": as_int(row["start_second"]),
            "duration_s": r_rate(row["duration_seconds"]),
            "events": as_int(row["event_count"]),
            "passes": as_int(row["pass_count"]),
            "xt": r_value(row["xt"]),
            "xg": r_value(row["xg"]),
            # The highest chance of scoring it reached before a shot, 0-1.
            "danger": r_value(row["peak_p_score"]),
            "start_zone": as_int(row["start_zone"]),
            "start_trigger": row["start_trigger"],
            "start_kind": start_kind(row["start_trigger"], chain[0]),
            "outcome": row["outcome"],
            "end_action": end_action(row["outcome"], chain[-1]),
            "primary_phase": row["primary_phase"],
            "kind": sequence_kind(row),
            # The segunda jugada flag: this chain continues an earlier chain
            # of the same play (GOLD_PLAYS.md §2).
            "second_play": bool(row["is_second_play"]),
            "final_third_entry": bool(row["final_third_entry"]),
            "penalty_box_entry": bool(row["penalty_box_entry"]),
            "ends_in_shot": int(row["shot_count"] or 0) > 0,
            "points": simplify(_sequence_points(chain), SEQUENCE_MAX_WAYPOINTS),
            "actions": _actions(chain),
        })
    return out


# ---------------------------------------------------------------------------
# players (§7.1)
# ---------------------------------------------------------------------------

def _players(rows: list[dict[str, Any]], home_id: int) -> list[dict[str, Any]]:
    """Four boxes of six rows, both teams, ranked here rather than in SQL.

    One query feeds all four boxes: ranking four columns in Postgres would be
    four round trips for twenty-two rows.
    """
    out: list[dict[str, Any]] = []
    for key, columns in MATCH_PLAYER_BOXES:
        def total(row: dict[str, Any]) -> float:
            return sum(float(row[c] or 0.0) for c in columns)

        ranked = sorted(
            (row for row in rows if any(row[c] is not None for c in columns)),
            # Ties break on minutes then name, so a refresh that changes
            # nothing does not reshuffle the box.
            key=lambda row: (-total(row), -(row["minutes_played"] or 0), row["name"]),
        )[:MATCH_PLAYER_ROWS]

        box_rows: list[dict[str, Any]] = []
        for row in ranked:
            entry = {
                "player_id": int(row["player_id"]),
                "name": row["name"],
                "side": "home" if int(row["team_id"]) == home_id else "away",
                "abbr": row["abbr"],
                "value": r_value(total(row)) if len(columns) > 1
                         or columns[0] in ("xg", "xa") else as_int(total(row)),
            }
            # The xG + xA box shows the sum but has to name its parts, or a
            # reader cannot tell a finisher from a creator.
            if len(columns) > 1:
                entry["components"] = {c: r_value(row[c]) for c in columns}
            box_rows.append(entry)

        out.append({"key": key, "rows": box_rows})
    return out


# ---------------------------------------------------------------------------

def build(conn, writer: Writer, team_cfg: TeamConfig, season: SeasonMeta,
          match_id: int, ranks: dict[str, float], danger_scale: list[float],
          generated_at: datetime) -> None:
    """`ranks` and `danger_scale` are season-wide (db.fetch_danger_ranks,
    db.fetch_danger_scale): read once by the caller, not once per match."""
    match = db.fetch_match(conn, match_id)
    home_id = int(match["home_team_id"])
    away_id = int(match["away_team_id"])
    team_id = team_cfg.team_id

    if team_id not in (home_id, away_id):
        raise LookupError(
            f"match {match_id} is {home_id} v {away_id}; team {team_id} did not "
            "play in it"
        )

    stats = {int(row["team_id"]): row for row in db.fetch_match_team_stats(conn, match_id)}
    for row in db.fetch_match_open_play(conn, match_id):
        stats[int(row["team_id"])].update(row)
    side, rival_side = ("home", "away") if team_id == home_id else ("away", "home")
    rival_id = away_id if team_id == home_id else home_id

    sequence_rows = db.fetch_sequences(conn, match_id, team_id, SEQUENCE_MIN_EVENTS)
    sequence_events = with_rivals(conn, db.fetch_sequence_events(
        conn, match_id, team_id, [row["sequence_id"] for row in sequence_rows]
    ))
    # The chain list first: the map rows point into it (`s`).
    sequences = _sequences(sequence_rows, sequence_events)
    s = chain_index(sequences)
    for seq in sequences:
        seq["danger_pct"] = danger_pct(ranks.get(seq["sequence_id"]))
    end = play_endings(*db.fetch_play_endings(conn, match_id, team_id))
    # The 1-2 action chains of the sequence lab's plays, in a list of their
    # own: `s` indexes `sequences` and must not move.
    short_rows = db.fetch_short_chains(conn, match_id, team_id, SEQUENCE_MIN_EVENTS)
    short_chains = _sequences(short_rows, with_rivals(conn, db.fetch_sequence_events(
        conn, match_id, team_id, [row["sequence_id"] for row in short_rows])))
    for chain in short_chains:
        del chain["rank"], chain["points"]

    momentum = _momentum(
        db.fetch_momentum(conn, match_id),
        db.fetch_match_markers(conn, match_id),
        home_id, away_id,
    )
    goals = Counter(m["side"] for m in momentum["markers"] if m["type"] == "goal")
    if (goals["home"], goals["away"]) != (match["home_score"], match["away_score"]):
        raise ValueError(
            f"match {match_id}: goal markers add up to {goals['home']}-{goals['away']}, "
            f"the score is {match['home_score']}-{match['away_score']}"
        )

    totals = _totals(stats, home_id, away_id)
    shots = _shots(db.fetch_shots(conn, match_id), team_id, home_id, s)
    drawn = Counter(shot["side"] for shot in shots)
    counted = next(row for row in totals if row["key"] == "shots")
    if (drawn["home"], drawn["away"]) != (counted["home"], counted["away"]):
        raise ValueError(
            f"match {match_id}: the map draws {drawn['home']}-{drawn['away']} shots, "
            f"the totals say {counted['home']}-{counted['away']}"
        )

    payload = {
        "match": _match_block(match, stats, season, team_cfg),
        "momentum": momentum,
        "network": _network(
            db.fetch_network_nodes(conn, match_id, team_id),
            db.fetch_network_edges(conn, match_id, team_id, NETWORK_MIN_COMBINATIONS),
            side,
        ),
        "flows": _flows(db.fetch_pass_flows(conn, match_id, team_id)),
        "totals": totals,
        "shots": shots,
        "own_goals": _own_goals(db.fetch_own_goals(conn, match_id=match_id),
                                team_id, home_id, s),
        "xt_grid": _xt_grid(db.fetch_xt_grid(conn, match_id, team_id), side),
        "xt_zones": _xt_zones(db.fetch_xt_zones(conn, match_id, team_id), side),
        # The switch on the network, the flows and the xT surface. In the rival's OWN
        # attacking frame, as stored: each shows one team, attacking up.
        "rival": {
            "network": _network(
                db.fetch_network_nodes(conn, match_id, rival_id),
                db.fetch_network_edges(conn, match_id, rival_id, NETWORK_MIN_COMBINATIONS),
                rival_side,
            ),
            "flows": _flows(db.fetch_pass_flows(conn, match_id, rival_id)),
            "xt_zones": _xt_zones(db.fetch_xt_zones(conn, match_id, rival_id), rival_side),
        },
        "progression": _progression(
            db.fetch_progression(conn, match_id, team_id, PROGRESSION_ARROWS), s, end
        ),
        "defence": _defence(
            db.fetch_defensive_actions(conn, match_id, team_id),
            stats[team_id]["defensive_line_height"],
            s,
            end,
        ),
        "danger_scale": [r_rate(cut) for cut in danger_scale],
        "sequences": sequences,
        "short_chains": short_chains,
        "players": _players(db.fetch_match_players(conn, match_id), home_id),
    }

    writer.write(
        f"teams/{team_cfg.slug}/{season.slug}/matches/{match_id}.json",
        payload,
        generated_at,
    )
