"""
plays.py
--------
The sequence lab's files: every club's plays as zones and action types, and
the published club's own plays with their match, clock and players.

Spec: md/SEQUENCE_LAB.md §6, md/WEB_DATA.md §10.

    league/{season}/plays.bin          all clubs, anonymous (zones, no players,
                                       no coordinates, no clock, no match)
    league/{season}/plays.json         how to read it, and the denominators
    teams/{team}/{season}/plays.json   the club's plays, in the order of its
                                       rows in the .bin

`sequence_id` and `play_id` renumber on every rebuild, so these and the match
files (`short_chains`) are always one export run.
"""

from __future__ import annotations

import gzip
import logging
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from . import db
from .config import TeamConfig, club_identity
from .io import Writer, r_rate, r_value
from .match import PLAY_TYPES
from .seasons import SeasonMeta

log = logging.getLogger("export")

# Bumped when the byte layout changes; the site refuses another version.
BIN_VERSION = 1

# Positions in these lists are the codes in the .bin, and the lists ship in
# plays.json: append, never reorder.
TYPES = ["penalty", "direct_free_kick", "corner", "free_kick", "throw_in",
         "counter_attack", "high_regain", "direct_long", "direct_attack",
         "positional", "no_arrival"]
OUTCOMES = ["goal", "shot_saved", "shot_blocked", "shot_off_target",
            "shot_woodwork", "corner_won", "foul_won", "offside", "ball_out",
            "keeper_collected", "corner_conceded", "foul_committed",
            "period_end", "interrupted", "retained", "turnover",
            "own_goal", "own_goal_for"]
PHASES = ["buildup", "fast_buildup", "midblock", "fast_midblock", "attacking",
          "fast_attacking", "set_piece", "counter_attack", "high_transition",
          "direct_long", "direct_fk_pk"]
KINDS = ["pass", "carry", "take_on", "shot", "regain"]
# Opta's own pass tags, as bits: Q1, Q2, Q4, Q196, Q195.
TAGS = ["long", "cross", "through", "switch", "pull_back"]
STATES = ["losing", "drawing", "winning"]

KIND_OF = {
    "Pass": 0, "Offside Pass": 0, "Carry": 1, "Take On": 2,
    "Goal": 3, "Miss": 3, "Attempt Saved": 3, "Post": 3,
    "Ball recovery": 4, "Interception": 4, "Tackle": 4,
}
GK_BIT = 32
NO_END = 31

# One byte per value, a column after another (columns compress better than
# rows): first one value per play, then one per action.
PLAY_COLUMNS = ["actions", "club", "type", "outcome", "flags", "phases_lo",
                "phases_hi", "xg_lo", "xg_hi", "shots", "goals"]
ACTION_COLUMNS = ["start", "end", "tags"]
XG_SCALE = 10_000

assert set(TYPES) == PLAY_TYPES


def zone_index(zone_id: Any) -> int:
    """`gold.zone_id` (11..65) -> 0..29, strip by strip, right flank first."""
    z = int(zone_id)
    strip, channel = divmod(z, 10)
    if not (1 <= strip <= 6 and 1 <= channel <= 5):
        raise ValueError(f"{z} is not a zone_id")
    return (strip - 1) * 5 + channel - 1


def encode_actions(events: pd.DataFrame) -> pd.DataFrame:
    """The action bytes of ordered events. Drops carries that stay in a zone."""
    e = events
    kind = e["event_type"].map(KIND_OF)
    if kind.isna().any():
        raise ValueError(f"unmapped events: {e.loc[kind.isna(), 'event_type'].unique()}")
    zones = {z: zone_index(z) for z in
             pd.unique(pd.concat([e["zone"], e["end_zone"]]).dropna())}
    start = e["zone"].map(zones)
    end = e["end_zone"].map(zones)
    # Only passes and carries travel; the rest are points.
    end = end.where(kind.isin([0, 1])).fillna(NO_END)
    tags = sum(e[t].astype(int) * (1 << i) for i, t in enumerate(TAGS))
    out = pd.DataFrame({
        "play_id": e["play_id"],
        "start": (start + e["is_gk"].astype(int) * GK_BIT).astype(np.uint8),
        "end": (end + kind * 32).astype(np.uint8),
        "tags": tags.astype(np.uint8),
    })
    return out[~((kind == 1) & (start == end))]


def _checked(values: pd.Series, codes: list[str], what: str) -> pd.Series:
    out = values.map({k: i for i, k in enumerate(codes)})
    if out.isna().any():
        raise ValueError(f"unmapped {what}: {values[out.isna()].unique()}")
    return out.astype(int)


def build_columns(plays: pd.DataFrame, events: pd.DataFrame, clubs: list[int]
                  ) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Plays in file order with their byte columns, and the action bytes.

    Within a club the plays are sorted by CONTENT, not by date: a file that
    names no match should not give one away by its order. `play_id` breaks the
    ties, so a run is reproducible.
    """
    acts = encode_actions(events)
    raw = acts[ACTION_COLUMNS].to_numpy(np.uint8)
    ids = acts["play_id"].to_numpy()
    cuts = np.flatnonzero(ids[1:] != ids[:-1]) + 1
    bounds = np.concatenate([[0], cuts, [len(ids)]]) if len(ids) else np.array([0])
    content = {ids[a]: raw[a:b].tobytes() for a, b in zip(bounds[:-1], bounds[1:])}
    if len(content) != len(bounds) - 1:
        raise ValueError("a play's events are not contiguous; check the ORDER BY")

    p = plays.copy()
    # No valued action in the play: gold holds NULL, pandas reads NaN.
    p["xt"] = p["xt"].astype(float).fillna(0.0)
    p["content"] = p["play_id"].map(content)
    p["content"] = p["content"].where(p["content"].notna(), b"")
    p["actions"] = p["content"].str.len() // len(ACTION_COLUMNS)
    p["club"] = _checked(p["team_id"], clubs, "team")
    p["type"] = _checked(p["play_type"], TYPES, "play_type")
    p["outcome_code"] = _checked(p["outcome"], OUTCOMES, "outcome")
    state = np.sign(p["goal_diff"]).astype(int) + 1
    p["flags"] = p["is_home"].astype(int) + state * 2
    phases = sum(p[f"has_{k}"].astype(int) * (1 << i) for i, k in enumerate(PHASES)).to_numpy()
    xg = (p["xg_play"].astype(float) * XG_SCALE).round().astype(int).to_numpy()
    p["phases_lo"], p["phases_hi"] = phases & 255, phases >> 8
    p["xg_lo"], p["xg_hi"] = xg & 255, xg >> 8
    p["shots"], p["goals"] = p["shot_count"], p["goal_count"]
    p = p.sort_values(["club", "content", "play_id"], kind="stable").reset_index(drop=True)
    actions = np.frombuffer(b"".join(p["content"]), np.uint8).reshape(-1, len(ACTION_COLUMNS))
    return p, pd.DataFrame(actions, columns=ACTION_COLUMNS)


def pack(p: pd.DataFrame, actions: pd.DataFrame) -> bytes:
    names = {"outcome": "outcome_code"}
    parts: list[bytes] = []
    for c in PLAY_COLUMNS:
        col = p[names.get(c, c)].to_numpy()
        if col.min(initial=0) < 0 or col.max(initial=0) > 255:
            raise ValueError(f"column {c} does not fit a byte: {col.min()}..{col.max()}")
        parts.append(col.astype(np.uint8).tobytes())
    parts += [actions[c].to_numpy(np.uint8).tobytes() for c in ACTION_COLUMNS]
    # Compressed here, not left to the host: a CDN does not gzip a .bin.
    # mtime=0 keeps the bytes the same from run to run.
    return gzip.compress(b"".join(parts), 9, mtime=0)


def _reconcile(p: pd.DataFrame, totals: list[dict[str, Any]], slug: str) -> None:
    """Shots, goals and xG per club against ALL of gold.plays (§6)."""
    got = p.groupby("team_id")[["shot_count", "goal_count", "xg_play"]].sum()
    for row in totals:
        mine = got.loc[int(row["team_id"])]
        for c, tol in (("shot_count", 0), ("goal_count", 0), ("xg_play", 0.02)):
            if abs(float(mine[c]) - float(row[c])) > tol:
                raise ValueError(f"{slug} plays: club {row['team_id']} {c} is {mine[c]}, "
                                 f"gold.plays says {row[c]}")


def _own(p: pd.DataFrame, chains: list[dict[str, Any]], actors: list[dict[str, Any]],
         matches: list[dict[str, Any]]) -> dict[str, Any]:
    """The published club's side of the rows: positional arrays, `PLAY_ROW`."""
    match_index = {int(m["match_id"]): i for i, m in enumerate(matches)}
    chain_ids: dict[str, list[str]] = {}
    for c in chains:
        chain_ids.setdefault(c["play_id"], []).append(c["sequence_id"])
    names: dict[int, str] = {}
    order: dict[str, list[int]] = {}
    last: dict[str, int] = {}
    for a in actors:
        pid = int(a["player_id"])
        names[pid] = a["name"]
        seen = order.setdefault(a["play_id"], [])
        if pid not in seen:
            seen.append(pid)
        last[a["play_id"]] = pid
    players = sorted(names, key=lambda i: (names[i], i))
    index = {pid: i for i, pid in enumerate(players)}

    rows = []
    for r in p.itertuples():
        who = [index[i] for i in order.get(r.play_id, [])]
        rows.append([
            match_index[r.match_id], int(r.period), int(r.start_minute), int(r.start_second),
            r_rate(r.duration_seconds), int(r.event_count),
            r_value(r.xt), None if pd.isna(r.peak_p_score) else r_value(r.peak_p_score),
            who, index[last[r.play_id]] if who else None, chain_ids[r.play_id],
        ])
    return {
        "row": ["match", "period", "minute", "second", "duration_s", "events", "xt", "danger",
                "players", "finisher", "sequence_ids"],
        "matches": [{
            "match_id": int(m["match_id"]), "matchday": int(m["matchday"]),
            "opponent_abbr": m["opponent_abbr"], "opponent": m["opponent_short_name"],
            "is_home": bool(m["is_home"]),
        } for m in matches],
        "players": [{"player_id": i, "name": names[i]} for i in players],
        "plays": rows,
    }


def build(conn, writer: Writer, teams: list[TeamConfig], season: SeasonMeta,
          generated_at: datetime) -> None:
    cs_id = season.competition_season_id
    frames = db.fetch_lab_plays(conn, cs_id)
    clubs = db.fetch_play_clubs(conn, cs_id)
    p, actions = build_columns(frames["plays"], frames["events"],
                               [int(c["team_id"]) for c in clubs])
    _reconcile(p, db.fetch_play_totals(conn, cs_id), season.slug)

    minutes: dict[int, dict[str, float]] = {}
    for m in db.fetch_play_minutes(conn, cs_id):
        key = f"{'home' if m['is_home'] else 'away'}_{m['score_state']}"
        minutes.setdefault(int(m["team_id"]), {})[key] = r_rate(m["minutes"])

    writer.write_bytes(f"league/{season.slug}/plays.bin", pack(p, actions))
    writer.write(f"league/{season.slug}/plays.json", {
        "bin_version": BIN_VERSION,
        "season": {"slug": season.slug, "label": season.label},
        "plays": len(p), "actions": len(actions),
        "play_columns": PLAY_COLUMNS, "action_columns": ACTION_COLUMNS,
        "xg_scale": XG_SCALE,
        "types": TYPES, "outcomes": OUTCOMES, "phases": PHASES, "kinds": KINDS,
        "tags": TAGS, "states": STATES,
        "clubs": [{
            "team_id": int(c["team_id"]), "name": c["short_name"], "abbr": c["abbr"],
            **club_identity(c["abbr"]),
            "matches_home": int(c["matches_home"]), "matches_away": int(c["matches_away"]),
            "minutes": minutes[int(c["team_id"])],
        } for c in clubs],
    }, generated_at)

    for team in teams:
        mine = p[p["team_id"] == team.team_id]
        writer.write(f"teams/{team.slug}/{season.slug}/plays.json", {
            "team": {"slug": team.slug, "team_id": team.team_id},
            "season": {"slug": season.slug, "label": season.label},
            **_own(mine, db.fetch_play_chains(conn, cs_id, team.team_id),
                   db.fetch_play_actors(conn, cs_id, team.team_id),
                   db.fetch_team_matches(conn, cs_id, team.team_id)),
        }, generated_at, compact=True)
    log.info("%s plays: %d plays, %d actions, %d clubs", season.slug, len(p),
             len(actions), len(clubs))
