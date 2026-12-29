"""
season_filter.py
----------------
Writes `teams/{team}/{season}/filter.json`: what screen 01 needs to rebuild
itself over any group of the club's matches (matchdays, a coach, home or away).

The page sums; this file decides what a metric is. It ships, next to the match
rows, the formula of every metric (config.SEASON_FORMULAS), and checks here
that over a whole season they give gold's own figures.

What each block is compared with is the author's decision (29 Dec 2026):

  * the TABLE is of the chosen matchdays, from `results`;
  * figures and profile are placed against the WHOLE season of the other clubs
    (`reference`), because a few matches of them would be mostly noise. With
    home or away chosen, against their whole season at home or away: playing at
    home lifts every club, so against all matches the place would be inflated;
  * the PLAYER boxes hold only the chosen matches.

Spec: md/WEB_DATA.md §6.1.

Reads: gold.team_match_stats, gold.player_match_stats, gold.player_season_stats,
silver.players. Writes: teams/{team}/{season}/filter.json.
"""

from __future__ import annotations

import logging
import math
import unicodedata
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Any

from . import db
from .config import (FILTER_MIN_MATCHES, KPIS, LAB_PERIODS, LEADER_METRICS, LEADER_ROWS,
                     PROFILE_METRICS, SEASON_FORMULAS, NamedPeriod, TeamConfig,
                     min_minutes_for)
from .io import Writer, as_int, r
from .seasons import SeasonMeta

log = logging.getLogger("export")

Row = dict[str, Any]

# KPIs the page sums from the formulas; points come from `results`.
_KPIS = [k for k in KPIS if k.key != "points"]
_COLUMNS = sorted({c for f in SEASON_FORMULAS.values()
                   for part in f.values() for c in part})
_VENUES = {"all": None, "home": True, "away": False}


def evaluate(rows: list[Row], key: str) -> float | None:
    """One metric over some matches of one club, unscaled (shares 0-1)."""
    formula = SEASON_FORMULAS[key]

    def total(part: dict[str, int]) -> float:
        return sum(w * float(row[c]) for row in rows for c, w in part.items())

    den = total(formula["den"]) if "den" in formula else len(rows)
    return total(formula["num"]) / den if den else None


# ---------------------------------------------------------------------------
# Presets
# ---------------------------------------------------------------------------

def _slug(name: str) -> str:
    plain = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return "-".join(plain.lower().split())


def presets(periods: list[NamedPeriod], season_slug: str, played: list[int],
            matchdays_scheduled: int, minimum: int = FILTER_MIN_MATCHES) -> list[Row]:
    """The groups offered by name, given the matchdays the club has played.

    Dropped: one under `minimum` matches, and one that is the whole season so
    far. The halves come as a pair or not at all: until the second has enough
    matches, the first is the season.
    """
    def row(key: str, kind: str, label: str | None, matchdays: list[int]) -> Row:
        return {"key": key, "kind": kind, "label": label, "matchdays": matchdays}

    # Slugs sort as the seasons do, so (slug, matchday) is a calendar date.
    found = [row(_slug(p.label), "period", p.label,
                 [md for md in played if p.start <= (season_slug, md) <= p.end])
             for p in periods]
    middle = matchdays_scheduled // 2
    halves = [row("primera-vuelta", "half", None, [md for md in played if md <= middle]),
              row("segunda-vuelta", "half", None, [md for md in played if md > middle])]
    if all(len(h["matchdays"]) >= minimum for h in halves):
        found += halves
    return [p for p in found if minimum <= len(p["matchdays"]) < len(played)]


# ---------------------------------------------------------------------------
# The checks against gold
# ---------------------------------------------------------------------------

def _same(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is b
    # gold sums REALs, so the last digits differ.
    return math.isclose(float(a), float(b), rel_tol=1e-4, abs_tol=1e-4)


def check_teams(by_team: dict[int, list[Row]], season_rows: list[Row], slug: str) -> None:
    """The formulas over every match must give gold.team_season_stats."""
    if set(by_team) != {row["team_id"] for row in season_rows}:
        raise ValueError(f"season {slug}: the match rows and gold.team_season_stats "
                         "disagree on the clubs")
    kinds = {m.key: m.kind for m in PROFILE_METRICS}
    for gold in season_rows:
        rows = by_team[gold["team_id"]]
        ours = {c: sum(float(row[c]) for row in rows)
                for c in ("points", "goals_for", "goals_against", "xg_for", "xg_against")}
        ours["matches_played"] = len(rows)
        for key in SEASON_FORMULAS:
            if key in gold and key not in ours:
                value = evaluate(rows, key)
                # gold keeps the season total of a count.
                per_match = "den" not in SEASON_FORMULAS[key]
                if per_match != (kinds.get(key, "count") == "count"):
                    raise ValueError(f"{key}: SEASON_FORMULAS and PROFILE_METRICS "
                                     "disagree on whether it is per match")
                ours[key] = value * len(rows) if per_match else value
        for key, value in ours.items():
            if not _same(value, gold[key]):
                raise ValueError(f"season {slug}, {gold['team_name']}: {key} is {value} "
                                 f"from the match rows and {gold[key]} in gold")


def _leader_base(key: str) -> str:
    return key.removesuffix("_per_90")


def check_leaders(conn, cs_id: int, team_id: int, rows: list[Row], matches: int) -> None:
    """The boxes over every match must be the ones overview.json ships."""
    by_player: dict[int, list[Row]] = defaultdict(list)
    for row in rows:
        by_player[row["player_id"]].append(row)
    for metric in LEADER_METRICS:
        base, floor = _leader_base(metric.key), min_minutes_for(matches) if metric.gated else 0
        gold = db.fetch_leaders(conn, cs_id, team_id, metric.key, LEADER_ROWS,
                                min_minutes=floor, exclude_gk=metric.exclude_gk)
        ours = {}
        for pid, played in by_player.items():
            minutes = sum(x["minutes_played"] for x in played)
            if minutes < floor or (metric.exclude_gk
                                   and played[0]["primary_position_group"] == "GK"):
                continue
            total = sum(float(x[base]) for x in played)
            ours[pid] = total if base == metric.key else total * 90 / minutes if minutes else None
        best = sorted((v for v in ours.values() if v is not None), reverse=True)
        for place, row in enumerate(gold):
            if not (_same(ours.get(row["player_id"]), row["value"])
                    and _same(best[place], row["value"])):
                raise ValueError(f"team {team_id}: {metric.key} of {row['player_name']} is "
                                 f"{ours.get(row['player_id'])} from the match rows and "
                                 f"{row['value']} in gold")


# ---------------------------------------------------------------------------

def _num(value: Any) -> float | int:
    """Counts as integers, everything else to 4 decimals: the page rounds."""
    v = round(float(value), 4)
    return int(v) if v.is_integer() else v


def _reference(others: Iterable[list[Row]]) -> Row:
    """Each metric for each of the other clubs, per venue, as the card prints it."""
    spec = {m.key: (m.scale, m.decimals) for m in PROFILE_METRICS}
    clubs = list(others)
    out: Row = {}
    for venue, home in _VENUES.items():
        rows = [[x for x in club if home is None or x["is_home"] == home] for club in clubs]
        out[venue] = {}
        for key in SEASON_FORMULAS:
            # A figure that is not on a card has no printed form: 4 decimals.
            scale, decimals = spec.get(key, ("raw", 4))
            values = [v for v in (evaluate(club, key) for club in rows) if v is not None]
            out[venue][key] = [r(v * 100 if scale == "pct" else v, decimals) for v in values]
    return out


def _leaders(rows: list[Row]) -> Row:
    players: dict[int, int] = {}
    who = []
    for row in rows:
        if row["player_id"] not in players:
            players[row["player_id"]] = len(who)
            who.append({
                "player_id": as_int(row["player_id"]),
                "name": row["player_name"],
                "shirt_number": as_int(row["shirt_number"]),
                "position_group": row["primary_position_group"],
            })
    return {
        "size": LEADER_ROWS,
        "metrics": [{"key": m.key, "unit": m.unit, "per_90": m.key != _leader_base(m.key),
                     "gated": m.gated, "exclude_gk": m.exclude_gk} for m in LEADER_METRICS],
        "players": who,
        # [matchday, index in players, minutes, then one value per metric]
        "rows": [[as_int(row["matchday"]), players[row["player_id"]],
                  as_int(row["minutes_played"]),
                  *(_num(row[_leader_base(m.key)]) for m in LEADER_METRICS)]
                 for row in rows],
    }


def build(conn, writer: Writer, teams: list[TeamConfig], season: SeasonMeta,
          generated_at: datetime) -> None:
    cs_id = season.competition_season_id
    rows = db.fetch_season_matches(conn, cs_id, _COLUMNS)
    by_team: dict[int, list[Row]] = defaultdict(list)
    for row in rows:
        by_team[row["team_id"]].append(row)
    check_teams(by_team, db.fetch_league_table(conn, cs_id), season.slug)

    away = {(x["match_id"], x["team_id"]): x for x in rows if not x["is_home"]}
    results = []
    for h in rows:
        if h["is_home"]:
            a = away[h["match_id"], h["opponent_team_id"]]
            results.append([as_int(h["matchday"]), h["team_id"], a["team_id"],
                            h["goals_for"], a["goals_for"], _num(h["xg_for"]), _num(a["xg_for"])])

    for team in teams:
        mine = by_team[team.team_id]
        players = db.fetch_season_player_matches(
            conn, cs_id, team.team_id, [_leader_base(m.key) for m in LEADER_METRICS])
        check_leaders(conn, cs_id, team.team_id, players, len(mine))
        named = presets(LAB_PERIODS.get(team.slug, []), season.slug,
                        [as_int(m["matchday"]) for m in mine], season.matchdays_scheduled)
        log.info("%s %s: filter presets %s", team.slug, season.slug,
                 ", ".join(f"{p['key']} ({len(p['matchdays'])})" for p in named) or "none")
        writer.write(
            f"teams/{team.slug}/{season.slug}/filter.json",
            {
                "season": season.slug,
                "min_matches": FILTER_MIN_MATCHES,
                "min_minutes_per_match": min_minutes_for(1),
                "presets": named,
                "formulas": {key: {"num": f["num"], "den": f.get("den")}
                             for key, f in SEASON_FORMULAS.items()},
                "kpis": [{"key": k.key, "scale": k.scale, "decimals": k.decimals}
                         for k in _KPIS],
                "columns": _COLUMNS,
                # [matchday, 1 at home / 0 away, then one value per column]
                "matches": [[as_int(m["matchday"]), int(m["is_home"]),
                             *(_num(m[c]) for c in _COLUMNS)] for m in mine],
                "reference": _reference(v for k, v in by_team.items() if k != team.team_id),
                # [matchday, home id, away id, goals h, goals a, xG h, xG a]
                "results": results,
                "leaders": _leaders(players),
            },
            generated_at,
            compact=True,
        )
