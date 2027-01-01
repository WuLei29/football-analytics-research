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
    teams/{team}/{season}/lab-open-plays.json the same for the club's open-play
                                              plays with a shot and its
                                              counter-attacks (1.14, 3.4)
    league/{season}/lab-matches.json          every club's sums match by match:
                                              what a sample shorter than the
                                              season is ranked against

One step for all: they share play ids, which a gold rebuild renumbers.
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
from .match import _actions, _body_part, _shot_outcome, end_action, start_kind, with_rivals
from .seasons import SeasonMeta

log = logging.getLogger(__name__)

SLOTS = range(1, 12)
SLOT_PAIRS = list(combinations(SLOTS, 2))   # 55, undirected
# Set pieces with a delivery and someone who finishes it (block 4.8): not the
# penalty nor the direct free kick, where the taker is the shooter.
DELIVERED = ["corner", "free_kick", "throw_in"]
AERIAL_AFTER_S = 5      # a lost duel comes after the play it ends; the next ones are > 10 s away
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
    plays, by_play = _drawn_plays(conn, cs_id, team_id, db.LAB_SET_PIECE_PLAYS)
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
        chains[row["id"]] = _chain(p, chain)
    return rows, chains


def _open_plays(conn, cs_id: int, team_id: int
                ) -> tuple[dict[int, list[dict[str, Any]]], dict[str, Any]]:
    """({match: counter-attacks}, {play id: chain}), the chains also of every
    other open-play play with a shot."""
    plays, by_play = _drawn_plays(conn, cs_id, team_id, db.LAB_OPEN_PLAYS)
    rows: dict[int, list[dict[str, Any]]] = {}
    chains: dict[str, Any] = {}
    for p in plays:
        chain = by_play[p["play_id"]]
        # A set piece's start is its type; an open play's has to be said.
        chains[str(p["play_id"])] = {**_chain(p, chain),
                                     "start_kind": start_kind(p["start_trigger"], chain[0])}
        if p["play_type"] == "counter_attack":
            rows.setdefault(p["match_id"], []).append({
                "id": str(p["play_id"]),
                "minute": int(p["start_minute"]), "second": int(p["start_second"]),
                "starter": chain[0]["surname"], "finisher": chain[-1]["surname"],
                "duration": r(p["duration_seconds"], 1),
                "shots": int(p["shot_count"]), "xg": r(p["xg"] or 0, 3),
                "goals": int(p["goal_count"]), "xt": r(p["xt"] or 0, 3),
            })
    return rows, chains


def _drawn_plays(conn, cs_id: int, team_id: int, which: str
                 ) -> tuple[list[dict[str, Any]], dict[Any, list[dict[str, Any]]]]:
    plays, events = db.fetch_lab_drawn_plays(conn, cs_id, team_id, lab_totals.SET_PIECES, which)
    by_play: dict[Any, list[dict[str, Any]]] = {}
    for e in with_rivals(conn, events):
        by_play.setdefault(e["play_id"], []).append(e)
    return plays, by_play


def _chain(p: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "outcome": p["outcome"], "end_action": end_action(p["outcome"], events[-1]),
        "duration": r(p["duration_seconds"], 1),
        "xt": r(p["xt"] or 0, 3), "danger": r(p["peak_p_score"], 3),
        "actions": _actions(events),
    }


def _shots(rows: list[dict[str, Any]], drawn: set[str]) -> dict[int, list[dict[str, Any]]]:
    """Block 1.14's marks (and 4.8's sums) per match; each opens its play's chain."""
    out: dict[int, list[dict[str, Any]]] = {}
    for s in rows:
        play = str(s["play_id"])
        if play not in drawn:
            raise ValueError(f"lab: the play {play} of a shot has no chain")
        out.setdefault(s["match_id"], []).append({
            "play": play, "type": s["play_type"], "minute": int(s["minute"]),
            "player_id": int(s["player_id"]), "name": s["player_name"],
            "x": r(s["x"], 1), "y": r(s["y"], 1), "xg": r(s["xg"], 3),
            "outcome": _shot_outcome(s), "body_part": _body_part(s),
        })
    return out


def _own_goals(rows: list[dict[str, Any]], team_id: int, drawn: set[str]
               ) -> dict[int, list[dict[str, Any]]]:
    """Block 1.14's other marks: the rivals' own goals, in the club's frame. No
    shots, so a list apart; each opens the club's play that forced it."""
    out: dict[int, list[dict[str, Any]]] = {}
    for g in rows:
        if g["scorer_team_id"] == team_id:
            continue
        if str(g["play_id"]) not in drawn:
            raise ValueError(f"lab: the play of the own goal in match {g['match_id']} has no chain")
        out.setdefault(g["match_id"], []).append({
            "play": str(g["play_id"]), "type": g["play_type"], "minute": int(g["minute"]),
            "name": g["player_name"], "x": r(g["x"], 1), "y": r(g["y"], 1)})
    return out


def _aerials(rows: list[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    out: dict[int, list[dict[str, Any]]] = {}
    for a in rows:
        out.setdefault(a["match_id"], []).append({
            "player_id": int(a["player_id"]), "name": a["player_name"],
            "won": int(a["won"]), "total": int(a["total"])})
    return out


def _triples(flows: pd.DataFrame) -> list[int]:
    """Zone pairs as one flat list: from, to, passes, from, to, passes…"""
    return flows[["from_zone", "to_zone", "n"]].to_numpy().ravel().tolist()


def _reconcile(season: SeasonMeta, bag: lab_totals.Bag, frames: dict[str, pd.DataFrame],
               table: list[dict[str, Any]]) -> None:
    """Sums built from events must land on gold's own totals, and on the figures
    Temporada prints under the same name, or nothing is written."""
    d, tm = bag.data, frames["team_matches"]
    ev = frames["events"]
    temporada = {c: sum(float(row[c]) for row in table) for c in ("progressive_passes", "xg_set_piece", "xg_open_play")}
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
        "corners with a delivery = corner plays": (d["corners"][:, 0, 0].sum(),
                                                   (frames["plays"]["play_type"] == "corner").sum()),
        "progressive passes = Temporada": (d["prog"].sum(), temporada["progressive_passes"]),
        "set-piece xG = Temporada": (d["sp"][:, :4, 2].sum(), temporada["xg_set_piece"]),
        "open-play xG = Temporada": (
            d["playTypeXg"][:, [i for i, t in enumerate(lab_totals.PLAY_TYPES)
                                if t not in lab_totals.SET_PIECES]].sum(), temporada["xg_open_play"]),
    }
    for name, (got, want) in pairs.items():
        gap = abs(float(got) - float(want))
        if gap > 0.002 * max(1.0, float(want)):
            raise ValueError(f"lab {season.slug}: {name}: {float(got):.2f} against {float(want):.2f}")
        if gap > 0.5:
            log.warning("lab %s: %s: %.2f against %.2f", season.slug, name, got, want)


def _check_corners(match_id: int, pieces: list[dict[str, Any]], sums: Any) -> None:
    """The corners listed one by one are the ones block 4.3's shares count."""
    for side, own in enumerate([True, False]):
        rows = [p for p in pieces if p["type"] == "corner" and p["f"] == own]
        listed = {
            "n": len(rows), "left": sum(p["side"] == "left" for p in rows),
            "shot": sum(p["shots"] > 0 for p in rows),
        }
        counted = dict(zip(lab_totals.CORNER_COUNTS, sums[side]))
        if any(counted[k] != v for k, v in listed.items()):
            raise ValueError(f"lab: match {match_id} lists the corners {listed}, sums {counted}")


def league_rows(tm: pd.DataFrame, clubs: list[dict[str, Any]]) -> dict[str, list[int]]:
    """Whose row it is, its matchday and its venue: how a rank picks the same
    stretch of the season for every club. `club` indexes the league table."""
    position = {c["team_id"]: i for i, c in enumerate(clubs)}
    return {
        "club": [position[t] for t in tm["team_id"]],
        "matchday": [int(m) for m in tm["matchday"]],
        "home": [int(h) for h in tm["is_home"]],
    }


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
        table = db.fetch_league_table(conn, cs_id)
        _reconcile(season, bag, frames, table)
        row_of = {k: i for i, k in enumerate(bag.index)}

        writer.write(f"league/{season.slug}/lab-matches.json", {
            "clubs": [t["team_abbreviation"] for t in table],
            **league_rows(tm, table),
            "t": bag.columns(lab_totals.RANK_KEYS),
        }, generated_at, compact=True)

        clubs = []
        for t in table:
            rows = [i for (_, team), i in row_of.items() if team == t["team_id"]]
            if rows:
                clubs.append({
                    "abbr": t["team_abbreviation"], "name": t["team_short_name"],
                    "crest": club_identity(t["team_abbreviation"])["crest"],
                    "t": bag.summed(rows),
                })
        flows = db.fetch_lab_pass_flows(conn, cs_id)
        by_match = {k: _triples(v) for k, v in flows.groupby(["match_id", "team_id"])}
        league = {
            "clubs": clubs, **lab_totals.league_scorelines(tm, goals),
            "flows": _triples(flows.groupby(["from_zone", "to_zone"], as_index=False)["n"].sum()),
        }

        for team in EXPORT_TEAMS:
            networks = _networks(conn, cs_id, team.team_id, frames["events"])
            pieces, chains = _set_pieces(conn, cs_id, team.team_id)
            counters, open_chains = _open_plays(conn, cs_id, team.team_id)
            shots = _shots(db.fetch_lab_shots(conn, cs_id, team.team_id), {*chains, *open_chains})
            club_matches = db.fetch_team_matches(conn, cs_id, team.team_id)
            ids = {m["match_id"] for m in club_matches}
            own_goals = _own_goals([g for g in db.fetch_own_goals(conn, cs_id=cs_id) if g["match_id"] in ids],
                                   team.team_id, {*chains, *open_chains})
            aerials = _aerials(db.fetch_lab_box_aerials(
                conn, cs_id, team.team_id, DELIVERED, AERIAL_AFTER_S))
            matches = []
            for m in club_matches:
                key = (m["match_id"], team.team_id)
                taken, counted = shots.get(m["match_id"], []), bag.data["playTypeShots"][row_of[key]].sum()
                if len(taken) != counted:
                    raise ValueError(f"lab: match {m['match_id']} lists {len(taken)} shots, sums {counted}")
                _check_corners(m["match_id"], pieces.get(m["match_id"], []), bag.data["corners"][row_of[key]])
                matches.append({
                    "match_id": m["match_id"], "matchday": int(m["matchday"]),
                    "date": m["match_date"].isoformat(), "is_home": m["is_home"],
                    "opponent": m["opponent_short_name"], "opponent_abbr": m["opponent_abbr"],
                    "goals": goals[key],
                    "net": networks[m["match_id"]],
                    "set_pieces": pieces.get(m["match_id"], []),
                    "shots": taken,
                    "own_goals": own_goals.get(m["match_id"], []),
                    "counters": counters.get(m["match_id"], []),
                    "aerials": aerials.get(m["match_id"], []),
                    "flows": by_match[key],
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
            writer.write(f"teams/{team.slug}/{season.slug}/lab-open-plays.json",
                         {"chains": open_chains}, generated_at, compact=True)

    for team in EXPORT_TEAMS:
        writer.write(f"teams/{team.slug}/lab.json", {
            "seasons": out[team.slug],
            "formations": formations,
            "periods": [{"label": p.label,
                         "from": {"season": p.start[0], "matchday": p.start[1]},
                         "to": {"season": p.end[0], "matchday": p.end[1]}}
                        for p in LAB_PERIODS.get(team.slug, [])],
        }, generated_at, compact=True)
