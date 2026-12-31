"""
vaep.py
-------
The two VAEP files: what the lab's value blocks read, and what /metodologia
says about the model.

Spec: md/WEB_DATA.md §10b.

    teams/{team}/vaep.json   per match, every sum the lab's value blocks add
                             up over a sample, plus each league club's totals
                             for the ranks
    league/{season}/vaep-matches.json
                             the same sums for every club and match: what a
                             sample shorter than the season is ranked against
    model/vaep.json          the model's facts and tests (read from
                             models/vaep/metrics.json, never retyped), the
                             20-club check, and one move scored action by
                             action

No SQL here. The probabilities behind the anatomy are not stored in silver
(only their differences are), so they are recomputed with the production
functions of src/silver/events/vaep.py and checked against the stored values.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from . import db
from .config import (
    PROJECT_ROOT, VAEP_ANATOMY, VAEP_CHECK_SEASON, VAEP_PREVIOUS_AUC_EXCL_GOALS,
    TeamConfig, club_identity,
)
from .io import Writer, r
from .lab import league_rows
from .match import _actions
from .seasons import SeasonMeta

METRICS_PATH = PROJECT_ROOT / "models" / "vaep" / "metrics.json"

# The order of every per-family array in teams/{team}/vaep.json.
FAMILIES = [
    "pass", "cross", "carry", "take_on", "touch", "set_piece", "restart",
    "shot", "tackle", "interception", "clearance", "keeper", "foul", "deflection",
]
# Left out of the 20-club check: shots (they would count the goals), the
# keeper (his saves are the other side's shots) and the two logging artefacts.
CHECK_EXCLUDES = {"shot", "keeper", "foul", "deflection"}

# The order of every array under `types`: the tipos de jugada of block 0.8
# (GOLD_PLAYS §3). Penalties and direct free kicks are only a shot, which this
# count leaves out, and "no_arrival" is what is left when nothing happened.
# Own plays only: what a club CONCEDES by type is mostly luck (split-half under
# 0.25 for all but one of them, DATA_LAB §8.6).
PLAY_TYPES = ["positional", "direct_attack", "counter_attack", "high_regain",
              "direct_long", "corner", "free_kick", "throw_in"]

DELIVERY_TYPES = {3: "free_kick", 5: "corner", 6: "corner_short"}

ZONE_IDS = [s * 10 + c for s in range(1, 7) for c in range(1, 6)]
ZONE_KEYS = ["play_n", "play_v", "defend_n", "defend_v", "loss_n", "loss_chance", "loss_risk"]

# Re-scoring rows read back from Postgres drifts by a few ten-thousandths
# (coordinates are stored rounded, and a tree can fall on the other side of a
# split). More than this means the artifact and the column are out of step.
MAX_DRIFT = 0.002


def _family_totals(rows: list[dict[str, Any]]) -> dict[tuple[int, int], dict[str, Any]]:
    """(match_id, team_id) -> {"v": {family: value}, "n": ..., "loss": [n, chance, risk], "f3": value}."""
    out: dict[tuple[int, int], dict[str, Any]] = {}
    for row in rows:
        family = row["family"]
        if family not in FAMILIES:
            raise ValueError(f"SPADL type with no VAEP family in match {row['match_id']}: {family}")
        side = out.setdefault((row["match_id"], row["team_id"]),
                              {"v": {}, "n": {}, "loss": [0, 0.0, 0.0], "f3": 0.0})
        side["v"][family] = float(row["v"])
        side["n"][family] = int(row["n"])
        side["f3"] += float(row["final_third"] or 0)
        for i, key in enumerate(("loss_n", "loss_chance", "loss_risk")):
            side["loss"][i] += float(row[key] or 0)
    return out


def _play_types(rows: list[dict[str, Any]]) -> dict[tuple[int, int], dict[str, list[float]]]:
    """(match_id, team_id) -> {"n": plays, "v": VAEP}, in `PLAY_TYPES` order."""
    out: dict[tuple[int, int], dict[str, list[float]]] = {}
    for row in rows:
        side = out.setdefault((row["match_id"], row["team_id"]), _no_plays())
        i = PLAY_TYPES.index(row["play_type"])
        side["n"][i] = int(row["n"])
        side["v"][i] = r(row["v"], 4)
    return out


def _no_plays() -> dict[str, list[float]]:
    return {"n": [0] * len(PLAY_TYPES), "v": [0.0] * len(PLAY_TYPES)}


def _values(side: dict[str, Any]) -> list[float]:
    return [r(side["v"].get(f, 0.0), 4) for f in FAMILIES]


def _counts(side: dict[str, Any]) -> list[int]:
    return [side["n"].get(f, 0) for f in FAMILIES]


def _loss(loss: list[float]) -> list[float]:
    return [int(loss[0]), r(loss[1], 4), r(loss[2], 4)]


def _league(conn, season: SeasonMeta, totals: dict, plays: dict, pairs: list[dict[str, Any]]
            ) -> list[dict[str, Any]]:
    """Each club's season sums, for and against, in league-position order."""
    clubs = {}
    for club in db.fetch_league_table(conn, season.competition_season_id):
        clubs[club["team_id"]] = {
            "abbr": club["team_abbreviation"], "name": club["team_short_name"],
            **club_identity(club["team_abbreviation"]),
            "matches": 0, "f": np.zeros(len(FAMILIES)), "a": np.zeros(len(FAMILIES)),
            "loss": np.zeros(3), "f3": 0.0,
            "types": {k: np.zeros(len(PLAY_TYPES)) for k in ("n", "v")},
        }
    for p in pairs:
        club = clubs[p["team_id"]]
        own = totals[p["match_id"], p["team_id"]]
        opp = totals[p["match_id"], p["opponent_team_id"]]
        club["matches"] += 1
        club["f"] += [own["v"].get(f, 0.0) for f in FAMILIES]
        club["a"] += [opp["v"].get(f, 0.0) for f in FAMILIES]
        club["loss"] += own["loss"]
        club["f3"] += own["f3"]
        for k, row in plays.get((p["match_id"], p["team_id"]), _no_plays()).items():
            club["types"][k] += row
    return [{**c,
             "f": [r(v, 4) for v in c["f"]], "a": [r(v, 4) for v in c["a"]],
             "loss": _loss(list(c["loss"])), "f3": r(c["f3"], 4),
             "types": {k: [int(x) if k == "n" else r(x, 4) for x in v]
                       for k, v in c["types"].items()}} for c in clubs.values()]


def build_league(conn, writer: Writer, seasons: list[SeasonMeta], generated_at: datetime) -> None:
    """Every club's match rows, indexed like `lab-matches.json` (lab.py)."""
    for season in seasons:
        cs_id = season.competition_season_id
        totals = _family_totals(db.fetch_vaep_families(conn, cs_id))
        pairs = db.fetch_league_opponents(conn, cs_id)
        table = db.fetch_league_table(conn, cs_id)
        plays = _play_types(db.fetch_vaep_play_types(conn, cs_id, PLAY_TYPES))
        types = [plays.get((p["match_id"], p["team_id"]), _no_plays()) for p in pairs]
        own = [totals[p["match_id"], p["team_id"]] for p in pairs]
        opp = [totals[p["match_id"], p["opponent_team_id"]] for p in pairs]
        writer.write(f"league/{season.slug}/vaep-matches.json", {
            "clubs": [t["team_abbreviation"] for t in table],
            **league_rows(pd.DataFrame(pairs), table),
            "f": [_values(s) for s in own],
            "a": [_values(s) for s in opp],
            "loss": [_loss(s["loss"]) for s in own],
            "f3": [r(s["f3"], 4) for s in own],
            "types": {k: [t[k] for t in types] for k in ("n", "v")},
        }, generated_at, compact=True)


def build_team(conn, writer: Writer, team_cfg: TeamConfig, seasons: list[SeasonMeta],
               generated_at: datetime) -> None:
    team_id = team_cfg.team_id
    out: dict[str, Any] = {}
    surnames: dict[str, str] = {}

    for season in seasons:
        cs_id = season.competition_season_id
        totals = _family_totals(db.fetch_vaep_families(conn, cs_id))
        pairs = db.fetch_league_opponents(conn, cs_id)
        plays = _play_types(db.fetch_vaep_play_types(conn, cs_id, PLAY_TYPES))

        zones: dict[int, dict[int, dict[str, Any]]] = {}
        for row in db.fetch_vaep_zones(conn, cs_id, team_id):
            zones.setdefault(row["match_id"], {})[int(row["zone_id"])] = row

        takers: dict[int, list[list[Any]]] = {}
        for row in db.fetch_vaep_takers(conn, cs_id, team_id):
            surnames[str(row["player_id"])] = row["surname"]
            takers.setdefault(row["match_id"], []).append(
                [row["player_id"], DELIVERY_TYPES[row["type_id"]], int(row["n"]), r(row["v"], 4)])

        matches = []
        for m in db.fetch_team_matches(conn, cs_id, team_id):
            own = totals[m["match_id"], team_id]
            opp = totals[m["match_id"], m["opponent_team_id"]]
            by_zone = zones[m["match_id"]]
            f3 = sum(float(row["play_v"] or 0) for z, row in by_zone.items() if z >= 50)
            if abs(f3 - own["f3"]) > 0.001:
                raise ValueError(f"vaep: match {m['match_id']}: final third {f3:.4f} by zone, {own['f3']:.4f} by family")
            matches.append({
                "match_id": m["match_id"],
                "matchday": int(m["matchday"]),
                "is_home": m["is_home"],
                "f": _values(own), "fn": _counts(own),
                "a": _values(opp), "an": _counts(opp),
                "loss": _loss(own["loss"]),
                "types": plays.get((m["match_id"], team_id), _no_plays()),
                "zones": {
                    key: [r(by_zone.get(z, {}).get(key) or 0, 0 if key.endswith("_n") else 4)
                          for z in ZONE_IDS]
                    for key in ZONE_KEYS
                },
                "takers": takers.get(m["match_id"], []),
            })

        out[season.slug] = {
            "matches": matches,
            "league": _league(conn, season, totals, plays, pairs),
            "delivery_means": {
                DELIVERY_TYPES[d["type_id"]]: r(d["mean"], 5)
                for d in db.fetch_vaep_delivery_means(conn, cs_id)
            },
        }

    writer.write(f"teams/{team_cfg.slug}/vaep.json", {
        "families": FAMILIES,
        "play_types": PLAY_TYPES,
        "seasons": out,
        "takers": surnames,
    }, generated_at, compact=True)


# ---------------------------------------------------------------------------
# model/vaep.json
# ---------------------------------------------------------------------------

def _check(conn, season: SeasonMeta) -> dict[str, Any]:
    """Net VAEP without shots against the table: 20 clubs, three correlations."""
    if not season.league_complete:
        raise ValueError(f"VAEP_CHECK_SEASON {season.slug} is not a complete season")
    cs_id = season.competition_season_id
    totals = _family_totals(db.fetch_vaep_families(conn, cs_id))

    def value(match_id: int, team_id: int) -> float:
        side = totals[match_id, team_id]["v"]
        return sum(v for f, v in side.items() if f not in CHECK_EXCLUDES)

    net: dict[int, float] = {}
    for p in db.fetch_league_opponents(conn, cs_id):
        diff = value(p["match_id"], p["team_id"]) - value(p["match_id"], p["opponent_team_id"])
        net[p["team_id"]] = net.get(p["team_id"], 0.0) + diff

    table = db.fetch_league_table(conn, cs_id)
    xt_rows = {t["team_id"]: float(t["value"]) for t in db.fetch_kpi_column(conn, cs_id, "xt_net")}
    frame = pd.DataFrame([{
        "net": net[t["team_id"]], "points": float(t["points"]),
        "xgd": float(t["xg_difference"]), "xt": xt_rows[t["team_id"]],
    } for t in table])
    corr = frame.corr()
    return {
        "season": season.slug,
        "season_label": season.label,
        "matches": len(totals) // 2,
        "clubs": [{
            "abbr": t["team_abbreviation"], "name": t["team_short_name"],
            **club_identity(t["team_abbreviation"]),
            "points": int(t["points"]), "net": r(net[t["team_id"]], 1),
        } for t in table],
        "corr_points": {"vaep": r(corr.loc["net", "points"], 2),
                        "xg": r(corr.loc["xgd", "points"], 2),
                        "xt": r(corr.loc["xt", "points"], 2)},
        "corr_vaep_xg": r(corr.loc["net", "xgd"], 2),
    }


def _anatomy(conn, seasons: list[SeasonMeta]) -> dict[str, Any]:
    """One move with P(score) and P(concede) after every action."""
    # Imported here: xgboost is only needed by this step.
    from src.silver.events import vaep as model

    cfg = VAEP_ANATOMY
    match_id, team_id = cfg["match_id"], cfg["team_id"]
    sequence_id = db.fetch_sequence_at(conn, match_id, team_id, cfg["period"],
                                       cfg["start_minute"], cfg["start_second"])

    frame = pd.DataFrame(db.fetch_match_spadl(conn, match_id))
    scores, concedes, names, mirror, calibration = model._load_models()
    features = model._build_features(frame, names, mirror)
    frame["p_score"] = model._apply_calibration(
        scores.predict_proba(features)[:, 1], calibration["scores"])
    frame["p_concede"] = model._apply_calibration(
        concedes.predict_proba(features)[:, 1], calibration["concedes"])

    fresh = model.calculate_vaep(frame)["vaep_value"]
    chain = frame[(frame["sequence_id"] == sequence_id) & (frame["team_id"] == team_id)]
    drift = float((fresh - frame["vaep_value"].astype(float)).abs()[chain.index].max())
    if not drift <= MAX_DRIFT:
        raise ValueError(f"anatomy: recomputed VAEP is {drift:.4f} away from silver.events")
    if chain.index[-1] - chain.index[0] + 1 != len(chain):
        raise ValueError("anatomy: the opponent acts inside the move; choose another")

    scored = chain.set_index("event_id")
    events = [e for e in db.fetch_sequence_events(conn, match_id, team_id, [sequence_id])
              if e["event_id"] in scored.index]
    actions = []
    for event, action in zip(events, _actions(events)):
        row = scored.loc[event["event_id"]]
        actions.append({
            **action,
            "p_score": r(row["p_score"], 4), "p_concede": r(row["p_concede"], 4),
            "vaep": r(row["vaep_value"], 4),
            "xt": None if pd.isna(row["xt"]) else r(row["xt"], 4),
        })

    found = [(season, m) for season in seasons
             for m in db.fetch_team_matches(conn, season.competition_season_id, team_id)
             if m["match_id"] == match_id]
    if not found:
        raise ValueError(f"anatomy: match {match_id} is not in a published season")
    season, listed = found[0]
    return {
        "match_id": match_id,
        "season": season.slug,
        "matchday": int(listed["matchday"]),
        "opponent": listed["opponent_short_name"],
        "is_home": listed["is_home"],
        "actions": actions,
    }


def build_model(conn, writer: Writer, seasons: list[SeasonMeta], generated_at: datetime) -> None:
    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    config = metrics["config"]
    if not metrics["evaluation"]["accepted"]:
        raise ValueError("models/vaep/metrics.json is not an accepted run")
    gates = {(g["gate"], g["head"]): g["value"] for g in metrics["evaluation"]["gates"]}
    splits = ("train", "val", "test")

    check_season = next(s for s in seasons if s.competition_season_id == VAEP_CHECK_SEASON)
    coverage = db.fetch_coverage(conn)

    writer.write("model/vaep.json", {
        "coverage": {k: int(v) for k, v in coverage.items()},
        "training": {
            "matches": sum(config[f"n_{s}_games"] for s in splits),
            "actions": sum(config[f"n_{s}_samples"] for s in splits),
            "matches_fitted": config["n_train_games"],
            "features": config["n_features"],
            "state_actions": config["nb_prev_actions"],
            "horizon_actions": config["nr_actions"],
            "calibration_matches": config["calibration"]["n_matches"],
        },
        "tests": {
            "matches": metrics["evaluation"]["n_matches"],
            "actions": metrics["evaluation"]["n_actions"],
            "auc_score": r(metrics["scores"]["roc_auc_excl_goals"], 2),
            "auc_score_previous": r(VAEP_PREVIOUS_AUC_EXCL_GOALS, 2),
            "auc_concede": r(metrics["concedes"]["roc_auc_excl_goals"], 2),
            "calibration_score": r(metrics["scores"]["calibration_ratio"], 2),
            "calibration_concede": r(metrics["concedes"]["calibration_ratio"], 2),
            "failed_pass_negative_pct": r(100 * gates[7, "both"], 0),
            "interception_positive_pct": r(100 * gates[8, "both"], 0),
        },
        "check": _check(conn, check_season),
        "anatomy": _anatomy(conn, seasons),
    }, generated_at)
