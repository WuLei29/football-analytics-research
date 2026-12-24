"""
lab.py
------
The Laboratorio's data. Spec: md/WEB_DATA.md §10c, blocks in md/DATA_LAB.md.

    teams/{team}/lab.json                     every published season: each of
                                              the club's matches as additive
                                              sums (`lab_totals`), its slot
                                              network and its set pieces; the
                                              same sums per league club, for
                                              the ranks and the league marks
    teams/{team}/{season}/lab-set-pieces.json the chains of those set pieces,
                                              fetched when the explorer
                                              (block 4.7) opens

One step for both: they share play ids, which a gold rebuild renumbers.
"""

from __future__ import annotations

import logging
from datetime import datetime
from itertools import combinations
from typing import Any

import pandas as pd

from . import db, lab_totals
from .config import EXPORT_TEAMS, FORMATION_LABELS, LAB_PERIODS, club_identity
from .io import Writer, r
from .match import _actions, end_action
from .seasons import SeasonMeta

log = logging.getLogger(__name__)

SLOTS = range(1, 12)
SLOT_PAIRS = list(combinations(SLOTS, 2))   # 55, undirected
Q_CORNER, Q_IN_SWING, Q_OUT_SWING = 6, 223, 224


def _networks(conn, cs_id: int, team_id: int, events: pd.DataFrame) -> dict[int, dict[str, Any]]:
    """Block 1.6 per match: mean touch position, touches and pass pairs by slot."""
    slots, passes = db.fetch_lab_slots(conn, cs_id, team_id)
    own = events[(events["team_id"] == team_id) & events["event_type"].isin(lab_totals.TOUCHES)]
    touches = own.groupby(["match_id", "player_id"]).agg(
        x=("x", "mean"), y=("y", "mean"), n=("x", "size"))
    passes = passes.set_index(["match_id", "passer_id", "receiver_id"])["n"]

    out: dict[int, dict[str, Any]] = {}
    previous: set[int] | None = None
    for match_id, xi in slots.groupby("match_id", sort=False):
        player = dict(zip(xi["slot"], xi["player_id"]))
        if sorted(player) != list(SLOTS):
            raise ValueError(f"lab: match {match_id} has starting slots {sorted(player)}")
        spots = [touches.loc[(match_id, player[s])] for s in SLOTS]
        eleven = set(player.values())
        out[int(match_id)] = {
            "formation": str(xi["team_formation"].iloc[0]),
            "x": [r(p["x"], 1) for p in spots],
            "y": [r(p["y"], 1) for p in spots],
            "touches": [int(p["n"]) for p in spots],
            "pairs": [int(passes.get((match_id, player[a], player[b]), 0)
                          + passes.get((match_id, player[b], player[a]), 0))
                      for a, b in SLOT_PAIRS],
            # Against the club's previous match of the season; null on the first.
            "changes": None if previous is None else len(eleven - previous),
        }
        previous = eleven
    return out


def _set_pieces(conn, cs_id: int, team_id: int
                ) -> tuple[dict[int, list[dict[str, Any]]], dict[str, Any]]:
    """({match: rows}, {play id: chain}). A row is what the lists and the
    corner maps read; the chain is only for drawing it."""
    plays, events = db.fetch_lab_set_pieces(conn, cs_id, team_id, lab_totals.SET_PIECES)
    by_play: dict[Any, list[dict[str, Any]]] = {}
    for e in events:
        by_play.setdefault(e["play_id"], []).append(e)

    rows: dict[int, list[dict[str, Any]]] = {}
    chains: dict[str, Any] = {}
    for p in plays:
        chain = by_play[p["play_id"]]
        corner = p["play_type"] == "corner"
        at = next((i for i, e in enumerate(chain) if Q_CORNER in e["qualifier_ids"]), None) if corner else 0
        if at is None:
            raise ValueError(f"lab: corner play {p['play_id']} has no corner pass")
        taken = chain[at]
        after = chain[at + 1] if at + 1 < len(chain) else None
        # A failed delivery reached the opponent first, whatever came later.
        contact = after["surname"] if after and taken["outcome"] == "success" else None
        row = {
            "id": str(p["play_id"]),
            "type": p["play_type"],
            "f": p["team_id"] == team_id,
            "minute": int(p["start_minute"]), "second": int(p["start_second"]),
            "taker": taken["surname"], "contact": contact,
            "shots": int(p["shot_count"]), "xg": r(p["xg"] or 0, 3), "goals": int(p["goal_count"]),
        }
        if corner:
            ids = taken["qualifier_ids"]
            # From the taking team's view: low y is the right flank.
            row["side"] = "left" if taken["y"] > 34 else "right"
            row["swing"] = "in" if Q_IN_SWING in ids else "out" if Q_OUT_SWING in ids else None
            row["end"] = [r(taken["end_x"], 1), r(taken["end_y"], 1)]
        rows.setdefault(p["match_id"], []).append(row)
        chains[row["id"]] = {
            "outcome": p["outcome"], "end_action": end_action(p["outcome"], chain[-1]),
            "duration": r(p["duration_seconds"], 1),
            "xt": r(p["xt"] or 0, 3), "vaep": r(p["vaep"] or 0, 3),
            "actions": _actions(chain),
        }
    return rows, chains


def _reconcile(season: SeasonMeta, bag: lab_totals.Bag, frames: dict[str, pd.DataFrame]) -> None:
    """Sums built from events must land on gold's own totals, or nothing is written."""
    d, tm = bag.data, frames["team_matches"]
    ev = frames["events"]
    shots = (ev["event_type"].isin(lab_totals.SHOTS) & ~ev["own_goal"]).sum()
    pairs = {
        "pass length bins = passes": (d["lenBins"].sum(), tm["passes"].sum()),
        "zPassLen = zPass": (d["zPassLen"].sum(), d["zPass"].sum()),
        "zPassDir = zPass": (d["zPassDir"].sum(), d["zPass"].sum()),
        "passes completed by length": (sum(d[f"lenCompleted.{k}"].sum() for k in ("short", "medium", "long")),
                                       tm["passes_completed"].sum()),
        "defensive actions by zone": (d["zDef"].sum(), tm["defensive_actions"].sum())
        if "defensive_actions" in tm else (0, 0),
        "shots by tipo de jugada": (d["playTypeShots"].sum(), shots),
        "shots by scoreline": (sum(d[f"st.{s}.shots"].sum() for s in "wdl"), shots),
        "minutes by scoreline": (sum(d[f"st.{s}.min"].sum() for s in "wdl"), d["minutes"].sum()),
        "goals by band": (d["goalBandsF"].sum(), tm["goals_for"].sum()),
        "xG by band": (d["xgBandsF"].sum(), tm["xg_for"].sum()),
        "possession by scoreline": (sum(d[f"st.{s}.possSec"].sum() for s in "wdl"),
                                    tm["possession_duration_sec"].sum()),
        "xG for = xG against": (d["xg"].sum(), d["xga"].sum()),
    }
    for name, (got, want) in pairs.items():
        gap = abs(float(got) - float(want))
        if gap > 0.002 * max(1.0, float(want)):
            raise ValueError(f"lab {season.slug}: {name}: {float(got):.2f} against {float(want):.2f}")
        if gap > 0.5:
            log.warning("lab %s: %s: %.2f against %.2f", season.slug, name, got, want)


def build(conn, writer: Writer, seasons: list[SeasonMeta], generated_at: datetime) -> None:
    formations: dict[str, dict[str, Any]] = {}
    for row in db.fetch_formation_slots(conn):
        formations.setdefault(str(row["team_formation"]), {
            "label": FORMATION_LABELS[str(row["team_formation"])], "slots": [],
        })["slots"].append(row["position"])

    out: dict[str, dict[str, Any]] = {t.slug: {} for t in EXPORT_TEAMS}
    for season in seasons:
        cs_id = season.competition_season_id
        frames = db.fetch_lab_frames(conn, cs_id)
        tm = frames["team_matches"]
        if tm.empty:
            continue
        goals = frames["goals"] = lab_totals.goal_lists(frames["events"], tm)
        bag = lab_totals.season_bag(frames)
        _reconcile(season, bag, frames)
        row_of = {k: i for i, k in enumerate(bag.index)}

        clubs = []
        for t in db.fetch_league_table(conn, cs_id):
            rows = [i for (_, team), i in row_of.items() if team == t["team_id"]]
            if rows:
                clubs.append({
                    "abbr": t["team_abbreviation"], "name": t["team_short_name"],
                    "crest": club_identity(t["team_abbreviation"])["crest"],
                    "t": bag.summed(rows),
                })
        league = {"clubs": clubs, **lab_totals.league_scorelines(tm, goals)}

        for team in EXPORT_TEAMS:
            networks = _networks(conn, cs_id, team.team_id, frames["events"])
            pieces, chains = _set_pieces(conn, cs_id, team.team_id)
            matches = []
            for m in db.fetch_team_matches(conn, cs_id, team.team_id):
                key = (m["match_id"], team.team_id)
                matches.append({
                    "match_id": m["match_id"], "matchday": int(m["matchday"]),
                    "date": m["match_date"].isoformat(), "is_home": m["is_home"],
                    "opponent": m["opponent_short_name"], "opponent_abbr": m["opponent_abbr"],
                    "goals": goals[key],
                    "net": networks[m["match_id"]],
                    "set_pieces": pieces.get(m["match_id"], []),
                    "t": bag.match_row(row_of[key]),
                })
            # Played order: a postponed matchday belongs where it was played.
            matches.sort(key=lambda m: (m["date"], m["match_id"]))
            out[team.slug][season.slug] = {
                "label": season.label, "complete": season.league_complete,
                "matches": matches, "league": league,
            }
            writer.write(f"teams/{team.slug}/{season.slug}/lab-set-pieces.json",
                         {"chains": chains}, generated_at, compact=True)

    for team in EXPORT_TEAMS:
        writer.write(f"teams/{team.slug}/lab.json", {
            "seasons": out[team.slug],
            "formations": formations,
            "periods": [{"label": p.label,
                         "from": {"season": p.start[0], "matchday": p.start[1]},
                         "to": {"season": p.end[0], "matchday": p.end[1]}}
                        for p in LAB_PERIODS.get(team.slug, [])],
        }, generated_at, compact=True)
