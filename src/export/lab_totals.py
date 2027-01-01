"""
lab_totals.py
-------------
The lab's additive ingredients (md/DATA_LAB.md §5.2, md/WEB_DATA.md §10c):
one bag of sums per club and match, never a rate. Pure transform, no SQL.

The browser adds the bags of whatever matches a sample holds and forms every
ratio from the sums. The league reference is the same bag summed per club, so
a rank always compares like with like.

Keys mirror `LabTotals` in web/lib/data/types.ts;
the metric built on it is defined in web/lib/lab/metrics.ts. Definitions that
were still open when the lab was a demo are settled here and written down in
DATA_LAB §9.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

PLAY_TYPES = ["penalty", "direct_free_kick", "corner", "free_kick", "throw_in", "counter_attack",
              "high_regain", "direct_long", "direct_attack", "positional", "no_arrival"]
PHASE_GRID = ["buildup", "fast_buildup", "midblock", "fast_midblock", "attacking", "fast_attacking"]
# Set-piece rows, in the order the lab's table prints them.
SET_PIECES = ["corner", "free_kick", "direct_free_kick", "throw_in", "penalty"]
# Block 4.3: what is counted of the corners, in the order of `corners[0]` (taken) and
# `corners[1]` (faced). Mirrored by CORNER_COUNTS in web/lib/lab/data.ts.
CORNER_COUNTS = ["n", "short", "in", "out", "six", "near", "left", "shot"]
STATES = ["w", "d", "l"]
# Of a scoreline, what block 5.7's labels read (and the minutes).
STATE_RANK_KEYS = ["min", "xg", "xga", "shots", "seqN", "startXSum", "f3N", "passN", "longN", "lineSum", "lineN"]

SHOTS = ["Goal", "Attempt Saved", "Miss", "Post"]
DEFENSIVE = ["Tackle", "Interception", "Clearance", "Blocked Pass", "Ball recovery"]
TOUCHES = ["Pass", "Carry", "Take On", "Ball touch", "Clearance", "Ball recovery",
           "Keeper pick-up", "Claim", "Punch", "Smother", *SHOTS]
REGAINS = ["recovery", "tackle", "interception"]

SEC_EDGES = [0, 5, 10, 15, 20, 30]      # last bin open (45 s cap in the browser)
LEN_EDGES = [0, 5, 10, 15, 20, 25, 30, 35]
REGAIN_EDGES = [0, 5, 10, 20]
CB_BINS = 21                            # 5 m each, 0-105

STYLE_MIN_EVENTS = 3    # GOLD_LAYER §4.1.9
WINDOW_S = 15           # what followed a regain or a loss: the counter-attack window
NEAR_M, NEAR_S = 5, 10  # won back on the spot
DIRECT_M = 20           # a possession that counts for direct speed
# Outcomes of a possession cut short in which the team still has the ball.
# What `league/{season}/lab-matches.json` ships per club and match: every sum a
# ranked metric of the lab reads, and nothing else. Mirrored by RANK_KEYS in
# web/lib/data/types.ts, whose type stops a metric from reading any other.
RANK_KEYS = [
    "matches", "pts", "xp", "gf", "ga", "xg", "xga", "possSec", "oppPossSec",
    "passes", "passesCompleted", "len", "lenBins", "switches", "prog", "crosses",
    "opPoss", "opPasses", "f3Touches", "f3TouchesOpp", "seqDistance", "seqProgression",
    "directProgM", "directSec", "regainShotBins", "boxSecBins", "entries", "entriesShot",
    "entriesXg", "entryCh", "boxEntries", "boxTouches", "errors", "opSeqs", "directLongSeqs", "goalKicks",
    "goalKicksShort", "buildup", "flow", "unsettled", "phaseSec", "phaseVia",
    "playTypeShots", "playTypeXg", "ppdaPasses", "ppdaActs",
    "lineSum", "lineN", "cbBins", "highTO", "highTOShots", "shotsAg", "boxEntriesAg",
    "oppBuildup", "aerialW", "aerialL", "tackles", "tacklesW", "clearances", "counters",
    "counterXg", "highTrans", "turnovers", "regainBins", "oppXgAfterLoss", "regains",
    "regainsForward", "regainsLong", "regainOutcome", "lossesNear", "sp", "corners", "spSecondXg",
    "zDef", *(f"st.{s}.{k}" for s in STATES for k in STATE_RANK_KEYS), "led", "leadKept", "trailed", "recovered", "ptsDroppedWinning",
    "ptsGainedLosing", "leadMinutes", "leadSpells",
]

KEPT = ["foul_won", "corner_won", "retained", "interrupted", "period_end"]

MIDDLE_X, FINAL_X = 35.0, 70.0


class Bag:
    """Named arrays, one row per (match, team)."""

    def __init__(self, index: pd.MultiIndex) -> None:
        self.index = index
        self.data: dict[str, np.ndarray] = {}

    def rows(self, frame: pd.DataFrame) -> np.ndarray:
        at = self.index.get_indexer(pd.MultiIndex.from_frame(frame[["match_id", "team_id"]]))
        if (at < 0).any():
            raise ValueError("lab: a row belongs to no club of its match")
        return at

    def put(self, key: str, values: Any) -> None:
        if key in self.data:
            raise KeyError(f"lab: {key} written twice")
        self.data[key] = np.asarray(values)

    def count(self, key: str, frame: pd.DataFrame, *dims: tuple[Any, int],
              weight: Any = None) -> None:
        """Counts rows, or sums `weight`, over (match, team) and each (codes, size) of `dims`."""
        shape = (len(self.index), *(size for _, size in dims))
        out = np.zeros(shape, dtype=float if weight is not None else int)
        if len(frame):
            at = (self.rows(frame), *(np.asarray(codes, dtype=int) for codes, _ in dims))
            np.add.at(out, at, 1 if weight is None else np.asarray(weight, dtype=float))
        self.put(key, out)

    def nested(self, reduce, only: list[str] | None = None) -> dict[str, Any]:
        """`{"a.b": array}` -> `{"a": {"b": reduce(array)}}`, rounded. `only`
        keeps the named keys: a whole branch ("a") or one leaf ("a.b")."""
        data = self.data
        if only is not None:
            data = {k: v for k, v in data.items() if k in only or k.split(".")[0] in only}
            missing = [k for k in only if not any(d == k or d.startswith(f"{k}.") for d in data)]
            if missing:
                raise KeyError(f"lab: no such sums: {', '.join(missing)}")
        out: dict[str, Any] = {}
        for key, array in data.items():
            node = out
            *parents, leaf = key.split(".")
            for p in parents:
                node = node.setdefault(p, {})
            node[leaf] = _plain(reduce(array))
        return out

    def match_row(self, i: int) -> dict[str, Any]:
        return self.nested(lambda a: a[i])

    def summed(self, rows: list[int]) -> dict[str, Any]:
        return self.nested(lambda a: a[rows].sum(axis=0))

    def columns(self, only: list[str]) -> dict[str, Any]:
        """Every row, one array per key: a third smaller than a list of rows."""
        return self.nested(lambda a: a, only)


def _plain(v: Any) -> Any:
    v = np.asarray(v)
    if np.issubdtype(v.dtype, np.floating):
        if not np.isfinite(v).all():
            raise ValueError("lab: a sum is not finite")
        v = np.round(v, 3)
    return v.tolist()


def expected_points(own: list[float], opp: list[float]) -> float:
    """3·P(win) + P(draw), each shot an independent chance of xG: the exact
    distribution of the scoreline, by convolution."""
    def goals(xgs: list[float]) -> np.ndarray:
        dist = np.array([1.0])
        for p in xgs:
            dist = np.convolve(dist, [1 - p, p])
        return dist
    joint = np.outer(goals(own), goals(opp))
    return float(3 * np.tril(joint, -1).sum() + np.trace(joint))


def _state(goal_diff: pd.Series) -> np.ndarray:
    return np.where(goal_diff > 0, 0, np.where(goal_diff == 0, 1, 2))


def _bin(values: Any, edges: list[float]) -> np.ndarray:
    return np.clip(np.searchsorted(edges, np.asarray(values, dtype=float), side="right") - 1,
                   0, len(edges) - 1)


def _zone(zone_id: pd.Series) -> np.ndarray:
    """gold.zone_id (11…65) -> 0…29, the order of ZONE_IDS on the site."""
    z = zone_id.astype(int)
    return ((z // 10 - 1) * 5 + z % 10 - 1).to_numpy()


def _channel(y: Any) -> np.ndarray:
    """gold.y_channel, 0-based. Low y is the right flank."""
    return np.searchsorted([13.84, 24.84, 43.16, 54.16], np.asarray(y, dtype=float), side="right")


def _in_box(x: pd.Series, y: pd.Series) -> pd.Series:
    return (x >= 88.5) & y.between(13.84, 54.16)


def _goals(events: pd.DataFrame, team_matches: pd.DataFrame) -> pd.DataFrame:
    """Every goal on the match clock, `for_team` credited (own goals flipped).

    Minute as printed: 1-90, first-half stoppage held at 45 so a goal at 45+3
    stays before the second half; second-half stoppage runs past 90.
    """
    opponent = team_matches.set_index(["match_id", "team_id"])["opponent_team_id"]
    g = events[events["event_type"] == "Goal"].copy()
    g["for_team"] = np.where(
        g["own_goal"], [opponent[k] for k in zip(g["match_id"], g["team_id"])], g["team_id"])
    g["m"] = _printed_minute(g)
    for (match_id, team_id), n in g.groupby(["match_id", "for_team"]).size().items():
        score = team_matches.loc[(team_matches["match_id"] == match_id)
                                 & (team_matches["team_id"] == team_id), "goals_for"].iloc[0]
        if n != score:
            raise ValueError(f"lab: match {match_id} has {n} goal events for team {team_id}, score {score}")
    if len(g) != team_matches["goals_for"].sum():
        raise ValueError("lab: a scoreline has goals with no event")
    return g[["match_id", "for_team", "m"]]


def _printed_minute(events: pd.DataFrame) -> pd.Series:
    m = events["minute"] + 1
    return m.where(events["period"] != 1, m.clip(upper=45)).astype(int)


def goal_lists(events: pd.DataFrame, team_matches: pd.DataFrame) -> dict[tuple[int, int], list[dict]]:
    """(match, team) -> [{m, f}], in the order they were scored."""
    goals = _goals(events, team_matches)
    by_match = {k: list(zip(v["for_team"], v["m"])) for k, v in goals.groupby("match_id", sort=False)}
    return {(m, t): [{"m": int(minute), "f": bool(who == t)} for who, minute in by_match.get(m, [])]
            for m, t in zip(team_matches["match_id"], team_matches["team_id"])}


def _crossings(own: pd.DataFrame, line: float) -> pd.DataFrame:
    """The first pass or carry that takes each possession's ball over `line`.

    The ball has to arrive (a failed pass enters nothing) and the action has
    to be open play: a goal kick or a free kick that flies over the line is a
    restart, not a way of progressing.
    """
    c = own[own["event_type"].isin(["Pass", "Carry"]) & own["ok"] & ~own["restart"]
            & (own["x"] < line) & (own["end_x"] >= line)].drop_duplicates("sequence_id").copy()
    c["cross_y"] = c["y"] + (c["end_y"] - c["y"]) * (line - c["x"]) / (c["end_x"] - c["x"])
    return c


def _box_entries(own: pd.DataFrame) -> pd.DataFrame:
    """The same rule for the penalty area."""
    return own[own["event_type"].isin(["Pass", "Carry"]) & own["ok"] & ~own["restart"]
               & ~_in_box(own["x"], own["y"]) & _in_box(own["end_x"], own["end_y"])
               ].drop_duplicates("sequence_id")


# ---------------------------------------------------------------------------

def season_bag(f: dict[str, pd.DataFrame]) -> Bag:
    tm = f["team_matches"]
    bag = Bag(pd.MultiIndex.from_frame(tm[["match_id", "team_id"]]))
    ev, seq = f["events"], f["sequences"]
    owner = seq.set_index("sequence_id")
    # A possession's own events: a chain also carries the rival's failed duels.
    own = ev[ev["sequence_id"].notna()].join(
        owner[["team_id", "t0", "shot_count", "xg", "sequence_type", "event_count", "start_third"]]
        .rename(columns={"team_id": "owner_id", "xg": "seq_xg"}), on="sequence_id")
    own = own[own["team_id"] == own["owner_id"]]
    opponent = pd.Series(tm["opponent_team_id"].to_numpy(), index=bag.index)

    def flip(frame: pd.DataFrame) -> pd.DataFrame:
        """The same rows, booked to the other club."""
        keys = pd.MultiIndex.from_frame(frame[["match_id", "team_id"]])
        return frame.assign(team_id=opponent.reindex(keys).to_numpy())

    _results(bag, tm, ev, f["states"], f["goals"])
    _passing(bag, tm, ev)
    _possessions(bag, seq, own)
    _phases(bag, seq, f["segments"], own, flip)
    _entries(bag, own, flip)
    _shots(bag, ev, f["sequence_play"], f["plays"], flip)
    _corners(bag, f["corners"], flip)
    _defence(bag, tm, ev, f["centre_backs"])
    _errors(bag, f["errors"])
    _transitions(bag, seq, own, ev, opponent)
    _by_state(bag, ev, seq, own, f["states"], f["sequence_play"], flip)
    return bag


def _results(bag: Bag, tm: pd.DataFrame, ev: pd.DataFrame, states: pd.DataFrame,
             goals: dict) -> None:
    home = tm["is_home"].to_numpy().astype(int)
    pts, xgd = tm["points"].to_numpy(), (tm["xg_for"] - tm["xg_against"]).to_numpy()
    bag.put("matches", np.ones(len(tm), dtype=int))
    bag.count("minutes", states, weight=states["duration_sec"] / 60)
    bag.put("pts", pts)
    for key, col in [("gf", "goals_for"), ("ga", "goals_against"), ("xg", "xg_for"), ("xga", "xg_against")]:
        bag.put(key, tm[col].to_numpy())
    for key, value in [("wins", 3), ("draws", 1), ("losses", 0)]:
        bag.put(key, (pts == value).astype(int))
    for side, on in [("home", home), ("away", 1 - home)]:
        bag.put(f"{side}M", on)
        bag.put(f"{side}Pts", pts * on)
        bag.put(f"{side}Xgd", xgd * on)

    shots = ev[ev["xg"].notna() & ~ev["own_goal"]]
    xgs = {k: v.tolist() for k, v in shots.groupby(["match_id", "team_id"])["xg"]}
    bag.put("xp", [expected_points(xgs.get((m, t), []), xgs.get((m, o), []))
                   for m, t, o in zip(tm["match_id"], tm["team_id"], tm["opponent_team_id"])])

    # Block 5.3: who led, who trailed, and how it ended.
    led, trailed = [], []
    for k in bag.index:
        diff = np.cumsum([1 if g["f"] else -1 for g in goals[k]])
        led.append(int((diff > 0).any()))
        trailed.append(int((diff < 0).any()))
    led, trailed = np.array(led), np.array(trailed)
    bag.put("led", led)
    bag.put("leadKept", led * (pts == 3))
    bag.put("trailed", trailed)
    bag.put("recovered", trailed * (pts > 0))
    bag.put("ptsDroppedWinning", led * (3 - pts))
    bag.put("ptsGainedLosing", trailed * pts)
    ahead = states["goal_diff"] > 0
    before = states.groupby(["match_id", "team_id"])["goal_diff"].shift(fill_value=0) > 0
    bag.count("leadMinutes", states[ahead], weight=states.loc[ahead, "duration_sec"] / 60)
    bag.count("leadSpells", states[ahead & ~before])

    for key, man in [("Adv", states["player_diff"] > 0), ("Dis", states["player_diff"] < 0)]:
        bag.count(f"min{key}", states[man], weight=states.loc[man, "duration_sec"] / 60)
    # An event carries its own team's player difference, so the rival's shots
    # while we are a man up are the ones taken a man down.
    sides = pd.concat([shots.assign(value=shots["xg"], man=shots["player_diff"]),
                       _rival(shots, tm).assign(value=-shots["xg"], man=-shots["player_diff"])])
    bag.count("xgdAdv", sides[sides["man"] > 0], weight=sides.loc[sides["man"] > 0, "value"])
    bag.count("xgdDis", sides[sides["man"] < 0], weight=sides.loc[sides["man"] < 0, "value"])

    # Block 5.5, 15-minute bands.
    band = lambda m: np.minimum(5, (np.asarray(m) - 1) // 15)
    rows = [(m, t, g["m"], g["f"]) for (m, t) in bag.index for g in goals[m, t]]
    gl = pd.DataFrame(rows, columns=["match_id", "team_id", "m", "f"])
    for key, on in [("goalBandsF", gl["f"].astype(bool)), ("goalBandsA", ~gl["f"].astype(bool))]:
        bag.count(key, gl[on], (band(gl.loc[on, "m"]), 6))
    for key, frame in [("xgBandsF", shots), ("xgBandsA", _rival(shots, tm))]:
        bag.count(key, frame, (band(_printed_minute(frame)), 6), weight=frame["xg"])


def _rival(frame: pd.DataFrame, tm: pd.DataFrame) -> pd.DataFrame:
    opp = tm.set_index(["match_id", "team_id"])["opponent_team_id"]
    return frame.assign(team_id=opp.reindex(
        pd.MultiIndex.from_frame(frame[["match_id", "team_id"]])).to_numpy())


def _passing(bag: Bag, tm: pd.DataFrame, ev: pd.DataFrame) -> None:
    for key, col in [
        ("possSec", "possession_duration_sec"), ("oppPossSec", "possession_duration_opp_sec"),
        ("passes", "passes"), ("passesCompleted", "passes_completed"),
        ("len.short", "passes_short"), ("len.medium", "passes_medium"), ("len.long", "passes_long"),
        ("dir.forward", "passes_forward"), ("dir.sideways", "passes_sideways"), ("dir.backward", "passes_backward"),
        ("crosses", "crosses"),
        ("f3Touches", "touches_final_third"), ("f3TouchesOpp", "touches_final_third_opp"),
        ("seqDistance", "sequence_distance_total"), ("seqProgression", "field_progression_total"),
    ]:
        bag.put(key, tm[col].to_numpy())

    p = ev[ev["event_type"] == "Pass"]
    # Without the goalkeeper's, as in Temporada (db.SITE_COLUMNS).
    p = p.assign(progressive=p["progressive"].astype(bool) & ~p["keeper"].astype(bool))
    bag.count("prog", p[p["progressive"]])
    length = _bin(p["length"], [0, 15, 30])
    dx = p["end_x"] - p["x"]
    direction = np.where(dx > 2, 0, np.where(dx < -2, 2, 1))
    ok = p["ok"].to_numpy(dtype=bool)
    bag.count("lenBins", p, (_bin(p["length"], LEN_EDGES), len(LEN_EDGES)))
    for i, name in enumerate(["short", "medium", "long"]):
        bag.count(f"lenCompleted.{name}", p[ok & (length == i)])
    for i, name in enumerate(["forward", "sideways", "backward"]):
        bag.count(f"dirCompleted.{name}", p[ok & (direction == i)])
    bag.count("switches", p[(p["end_y"] - p["y"]).abs() >= 30])

    # Block 1.4 is open play: no kick-off, corner, throw-in, goal kick or free kick.
    op = (~p["restart"]).to_numpy(dtype=bool)
    q, zone = p[op], _zone(p["zone_id"][op])
    bag.count("zPass", q, (zone, 30))
    bag.count("zPassLen", q, (length[op], 3), (zone, 30))
    bag.count("zPassDir", q, (direction[op], 3), (zone, 30))
    prog = q["progressive"].to_numpy(dtype=bool)
    bag.count("zPassProg", q[prog], (zone[prog], 30))

    gk = p[p["goal_kick"]]
    bag.count("goalKicks", gk)
    bag.count("goalKicksShort", gk[gk["end_x"] < MIDDLE_X])


def _possessions(bag: Bag, seq: pd.DataFrame, own: pd.DataFrame) -> None:
    op = seq[seq["sequence_type"] == "open_play"]
    style = op[op["event_count"] >= STYLE_MIN_EVENTS]
    bag.count("opSeqs", op)
    bag.count("directLongSeqs", op[op["has_direct_long"]])
    bag.count("opPoss", style)
    bag.count("opPasses", style, weight=style["pass_count"])
    direct = style[style["field_progression"] >= DIRECT_M]
    bag.count("directProgM", direct, weight=direct["field_progression"])
    bag.count("directSec", direct, weight=direct["duration_seconds"])

    # Seconds to the first shot of a possession won by a regain, and to the
    # first touch in the box of an open-play possession that starts outside it.
    regain = op.loc[op["start_trigger"].isin(REGAINS), "sequence_id"]
    s = own[own["event_type"].isin(SHOTS) & own["sequence_id"].isin(regain)].drop_duplicates("sequence_id")
    bag.count("regainShotBins", s, (_bin(s["clock"] - s["t0"], SEC_EDGES), len(SEC_EDGES)))
    outside = style.loc[~_in_box(style["start_x"], style["start_y"]), "sequence_id"]
    b = own[own["event_type"].isin(TOUCHES) & _in_box(own["x"], own["y"])
            & own["sequence_id"].isin(outside)].drop_duplicates("sequence_id")
    bag.count("boxSecBins", b, (_bin(b["clock"] - b["t0"], SEC_EDGES), len(SEC_EDGES)))


def _phases(bag: Bag, seq: pd.DataFrame, segments: pd.DataFrame, own: pd.DataFrame,
            flip) -> None:
    seg = segments[segments["phase_type"].isin(PHASE_GRID)].copy()
    seg["phase"] = seg["phase_type"].map(PHASE_GRID.index)
    head = seq.set_index("sequence_id")[["match_id", "team_id", "shot_count", "xg"]]
    seg = seg.join(head, on="sequence_id")
    bag.count("phaseSec", seg, (seg["phase"], 6), weight=seg["duration_seconds"])

    seg["third"], seg["tempo"] = seg["phase"] // 2, seg["phase"] % 2
    first = seg.drop_duplicates(["sequence_id", "third"])
    shot = first["shot_count"] > 0
    bag.count("phaseVia.n", first, (first["phase"], 6))
    bag.count("phaseVia.shot", first[shot], (first.loc[shot, "phase"], 6))
    bag.count("phaseVia.xg", first, (first["phase"], 6), weight=first["xg"].fillna(0))

    # The Sankey: each third's first visit, left to right from where the
    # possession starts. A long ball that skips the middle third goes through
    # it as "rápida" (tempo 1), so every column adds up.
    start = seg.drop_duplicates("sequence_id").set_index("sequence_id")["third"]
    tempo = first.pivot(index="sequence_id", columns="third", values="tempo").reindex(columns=[0, 1, 2])
    path = head.loc[tempo.index].reset_index().assign(
        start=start.reindex(tempo.index).to_numpy(),
        own=tempo[0].to_numpy(), mid=tempo[1].to_numpy(), fin=tempo[2].to_numpy())
    skips = (path["start"] == 0) & path["mid"].isna() & path["fin"].notna()
    path.loc[skips, "mid"] = 1
    end = 2
    from_own = path[path["start"] == 0]
    bag.count("flow.ownTo", from_own, (from_own["own"], 2), (from_own["mid"].fillna(end), 3))
    from_mid = path[path["start"] == 1]
    bag.count("flow.midStart", from_mid, (from_mid["mid"], 2))
    in_mid = path[(path["start"] < 2) & path["mid"].notna()]
    bag.count("flow.midTo", in_mid, (in_mid["mid"], 2), (in_mid["fin"].fillna(end), 3))
    from_fin = path[path["start"] == 2]
    bag.count("flow.finalStart", from_fin, (from_fin["fin"], 2))
    in_fin = path[path["fin"].notna()]
    bag.count("flow.finalTo", in_fin, (in_fin["fin"], 2), ((in_fin["shot_count"] == 0), 2))

    # The same possessions whole: those that settle in no third (a return to an
    # earlier one counts), and the route of each, 9 · own + 3 · middle + final,
    # with 0 settled, 1 fast, 2 not visited, as the Sankey draws it.
    fast = path[(path[["own", "mid", "fin"]] != 0).all(axis=1)]
    bag.count("unsettled.n", fast)
    bag.count("unsettled.shot", fast[fast["shot_count"] > 0])
    route = (9 * path["own"].where(path["start"] == 0, end).fillna(end)
             + 3 * path["mid"].where(path["start"] < 2, end).fillna(end)
             + path["fin"].fillna(end))
    bag.count("routes", path, (route, 27))

    # The build-up rows beside it: the same possessions, from their own third.
    bag.count("buildup.starts", from_own)
    bag.count("buildup.mid", from_own[from_own["mid"].notna()])
    bag.count("buildup.final", from_own[from_own["fin"].notna()])
    bag.count("buildup.shot", from_own[from_own["shot_count"] > 0])
    # Block 2.4, the same build-up seen by the side that stops it.
    theirs = flip(from_own)
    bag.count("oppBuildup.starts", theirs)
    bag.count("oppBuildup.stopped", theirs[theirs["mid"].isna()])
    chain = own[own["sequence_id"].isin(from_own["sequence_id"])]
    for key, line in [("buildMidCh", MIDDLE_X), ("buildF3Ch", FINAL_X)]:
        c = _crossings(chain, line)
        bag.count(key, c, (_channel(c["cross_y"]), 5))


def _entries(bag: Bag, own: pd.DataFrame, flip) -> None:
    e = _crossings(own, FINAL_X)
    shot = (e["shot_count"] > 0).to_numpy()
    method = np.where(e["event_type"] == "Carry", "carry", np.where(e["length"] >= 30, "long", "short"))
    for m in ["short", "long", "carry"]:
        bag.count(f"entries.{m}", e[method == m])
        bag.count(f"entriesShotBy.{m}", e[(method == m) & shot])
    bag.count("entriesShot", e[shot])
    bag.count("entriesXg", e, weight=e["seq_xg"].fillna(0))
    channel = _channel(e["cross_y"])
    bag.count("entryCh", e, (channel, 5))
    bag.count("entryChShot", e[shot], (channel[shot], 5))

    b = _box_entries(own)
    shot = (b["shot_count"] > 0).to_numpy()
    method = np.where(b["event_type"] == "Carry", "carry", np.where(b["is_cross"], "cross", "pass"))
    for m in ["pass", "cross", "carry"]:
        bag.count(f"boxEntries.{m}", b[method == m])
        bag.count(f"boxEntriesShot.{m}", b[(method == m) & shot])
    bag.count("boxEntriesAg", flip(b))


def _typed_shots(ev: pd.DataFrame, sequence_play: pd.DataFrame) -> pd.DataFrame:
    """Shots with the tipo de jugada of their play (own goals are not shots)."""
    s = ev[ev["event_type"].isin(SHOTS) & ~ev["own_goal"]].join(
        sequence_play.set_index("sequence_id")["play_type"], on="sequence_id")
    s = s[s["play_type"].notna()]
    return s.assign(kind=s["play_type"].map(PLAY_TYPES.index), xg=s["xg"].fillna(0))


def _shots(bag: Bag, ev: pd.DataFrame, sequence_play: pd.DataFrame, plays: pd.DataFrame, flip) -> None:
    s = _typed_shots(ev, sequence_play)
    for prefix, frame in [("playType", s), ("oppPlayType", flip(s))]:
        bag.count(f"{prefix}Shots", frame, (frame["kind"], len(PLAY_TYPES)))
        bag.count(f"{prefix}Xg", frame, (frame["kind"], len(PLAY_TYPES)), weight=frame["xg"])
    bag.count("shotsAg", flip(s))

    # sp: per type [taken, shots, xg, goals] for, then the same against.
    p = plays[plays["play_type"].isin(SET_PIECES)]
    size = len(SET_PIECES)
    out = np.zeros((len(bag.index), size, 8))
    for offset, frame in [(0, p), (4, flip(p))]:
        at, kind = bag.rows(frame), frame["play_type"].map(SET_PIECES.index).to_numpy()
        for i, value in enumerate([np.ones(len(frame)), frame["shot_count"], frame["xg"], frame["goal_count"]]):
            np.add.at(out, (at, kind, offset + i), np.asarray(value, dtype=float))
    bag.put("sp", out)
    second = p[p["play_type"] != "penalty"]
    bag.count("spSecondXg", second, weight=second["second_play_xg"].fillna(0))


def corner_marks(c: pd.DataFrame) -> pd.DataFrame:
    """One true / false per corner and CORNER_COUNTS. The zones are those of
    `cornerZoneOf` in web/lib/lab/data.ts, on the end point as published (one
    decimal), so the sums and the page's own corner list never disagree."""
    left = c["y"] > 34          # the taker's view: low y is the right flank
    end_x, end_y = c["end_x"].astype(float).round(1), c["end_y"].astype(float).round(1)
    across = end_y.where(~left, 68 - end_y)     # metres from the corner's own touchline
    out = 105 - end_x                           # metres from the goal line
    short = across < 13.84
    goal_area = (across >= 24.84) & (across <= 43.16)
    return pd.DataFrame({
        "n": True, "short": short,
        "in": c["swing_in"] & ~short, "out": c["swing_out"] & ~c["swing_in"] & ~short,
        "six": goal_area & (out <= 5.5),
        "near": goal_area & (across < 34) & (out <= 11),
        "left": left, "shot": c["shot_count"] > 0,
    }, index=c.index)[CORNER_COUNTS]


def _corners(bag: Bag, corners: pd.DataFrame, flip) -> None:
    out = np.zeros((len(bag.index), 2, len(CORNER_COUNTS)), dtype=int)
    marks = corner_marks(corners).to_numpy(dtype=int)
    for side, frame in enumerate([corners, flip(corners)]):
        np.add.at(out, (bag.rows(frame), side), marks)
    bag.put("corners", out)


def _recovered(ev: pd.DataFrame) -> pd.DataFrame:
    """Block 2.3's set: recoveries, interceptions and tackles won."""
    return ev[ev["event_type"].isin(["Ball recovery", "Interception"])
              | ((ev["event_type"] == "Tackle") & ev["ok"])]


def _errors(bag: Bag, errors: pd.DataFrame) -> None:
    """Block 2.5's line: [led to a shot, led to a goal]. Opta marks one or the other."""
    led = errors[errors["to_shot"] | errors["to_goal"]]
    bag.count("errors", led, (led["to_goal"].astype(int), 2))


def _defence(bag: Bag, tm: pd.DataFrame, ev: pd.DataFrame, centre_backs: pd.DataFrame) -> None:
    for key, col in [
        ("ppdaPasses", "ppda_opp_passes"), ("ppdaActs", "ppda_def_actions"),
        ("highTO", "high_turnovers"), ("highTOShots", "high_turnover_shots"),
        ("aerialW", "aerials_won"), ("aerialL", "aerials_lost"),
        ("tackles", "tackles"), ("tacklesW", "tackles_won"), ("clearances", "clearances"),
        ("counters", "counter_attack_sequences"), ("highTrans", "high_transition_sequences"),
        ("boxTouches", "touches_in_box"),
    ]:
        bag.put(key, tm[col].to_numpy())
    d = ev[ev["event_type"].isin(DEFENSIVE)]
    bag.count("lineSum", d, weight=d["x"])
    bag.count("lineN", d)
    bag.count("zDef", d, (_zone(d["zone_id"]), 30))
    cb = d.merge(centre_backs, on=["match_id", "player_id"])
    bag.count("cbBins", cb, (np.minimum(CB_BINS - 1, cb["x"] // 5), CB_BINS))
    off = ev[ev["event_type"] == "Offside provoked"]
    bag.count("offsideSum", off, weight=off["x"])
    bag.count("offsideN", off)
    r = _recovered(ev)
    bag.count("zRecov", r, (_zone(r["zone_id"]), 30))


def _transitions(bag: Bag, seq: pd.DataFrame, own: pd.DataFrame, ev: pd.DataFrame,
                 opponent: pd.Series) -> None:
    counter = seq[seq["has_counter_attack"]]
    bag.count("counterXg", counter, weight=counter["xg"].fillna(0))

    # ── after losing it: open-play possessions of 3+ actions that end in a
    # turnover, and our next possession of the same half.
    s = seq.copy()
    by_team = s.groupby(["match_id", "team_id", "period"], sort=False)
    for col, name in [("t0", "next_t0"), ("start_x", "next_x"), ("start_y", "next_y")]:
        s[name] = by_team[col].shift(-1)
    loss = s[(s["sequence_type"] == "open_play") & (s["event_count"] >= STYLE_MIN_EVENTS)
             & (s["outcome"] == "turnover")]
    located = loss[loss["end_x"].notna()]
    bag.count("zLoss", located, (_strip_channel(located["end_x"], located["end_y"]), 30))
    # A half that ends before we get it back is neither a slow nor a fast regain.
    back = loss[loss["next_t0"].notna()]
    wait = (back["next_t0"] - back["t1"]).clip(lower=0)
    bag.count("turnovers", back)
    bag.count("regainBins", back, (_regain_bin(wait), len(REGAIN_EDGES)))
    near = (wait <= NEAR_S) & (np.hypot(back["next_x"] - back["end_x"],
                                        # the next start is ours too: same frame
                                        back["next_y"] - back["end_y"]) <= NEAR_M)
    bag.count("lossesNear", back[near])

    # The rival's shots within 15 s of any of those losses, each counted once.
    shots = ev[ev["event_type"].isin(SHOTS) & ev["xg"].notna()][["match_id", "team_id", "period", "clock", "xg"]]
    shots = shots.assign(rival=opponent.reindex(
        pd.MultiIndex.from_frame(shots[["match_id", "team_id"]])).to_numpy())
    last = pd.merge_asof(
        shots.sort_values("clock"),
        loss[["match_id", "team_id", "period", "t1"]].rename(columns={"team_id": "rival"}).sort_values("t1"),
        left_on="clock", right_on="t1", by=["match_id", "rival", "period"], tolerance=WINDOW_S)
    last = last[last["t1"].notna()].assign(team_id=lambda d: d["rival"])
    bag.count("oppXgAfterLoss", last, weight=last["xg"])

    # ── after winning it: open-play possessions that start with a regain.
    r = seq[(seq["sequence_type"] == "open_play") & seq["start_trigger"].isin(REGAINS)].copy()
    chain = own[own["sequence_id"].isin(r["sequence_id"])]
    ids = lambda frame: r["sequence_id"].isin(frame["sequence_id"])
    soon = chain[chain["clock"] - chain["t0"] <= WINDOW_S]
    shot = ids(soon[soon["event_type"].isin(SHOTS) & ~soon["own_goal"]])
    entry = ids(_crossings(soon, FINAL_X)) & ~shot
    followed_by = seq.groupby(["match_id", "period"], sort=False)["team_id"].shift(-1).reindex(r.index)
    kept = ((r["duration_seconds"] > WINDOW_S) | r["outcome"].isin(KEPT)
            | ((r["outcome"] == "ball_out") & (followed_by == r["team_id"]))) & ~shot & ~entry
    bag.count("regains", r)
    for name, on in [("shot", shot), ("entry", entry), ("kept", kept), ("lost", ~(shot | entry | kept))]:
        bag.count(f"regainOutcome.{name}", r[on])
    on_ball = chain[chain["event_type"].isin(["Pass", "Carry"])].drop_duplicates("sequence_id")
    bag.count("regainsForward", r[ids(on_ball[on_ball["end_x"] - on_ball["x"] > 2])])
    first_pass = chain[chain["event_type"] == "Pass"].drop_duplicates("sequence_id")
    bag.count("regainsLong", r[ids(first_pass[first_pass["length"] >= 30])])


def _regain_bin(wait: pd.Series) -> np.ndarray:
    """Upper edges included: "en 5 s" means 5 s or less, as in counterpress_recoveries."""
    return np.searchsorted(REGAIN_EDGES[1:], wait, side="left")


def _strip_channel(x: Any, y: Any) -> np.ndarray:
    strip = np.searchsorted([16.5, 35, 52.5, 70, 88.5], np.asarray(x, dtype=float), side="right")
    return strip * 5 + _channel(y)


def _by_state(bag: Bag, ev: pd.DataFrame, seq: pd.DataFrame, own: pd.DataFrame,
              states: pd.DataFrame, sequence_play: pd.DataFrame, flip) -> None:
    """The Marcador chapter: the same sums, split by the club's scoreline.

    An event counts in the state it happened in, a possession in the state it
    started in. A rival's event is booked to the club facing it, whose state
    is the opposite one.
    """
    shots = ev[ev["event_type"].isin(SHOTS) & ~ev["own_goal"]]
    typed = _typed_shots(ev, sequence_play)
    passes = ev[ev["event_type"] == "Pass"]
    tilt = ev[ev["event_type"].isin(TOUCHES) & (ev["x"] >= FINAL_X)]
    press = ev[(ev["x"] >= 42) & (ev["event_type"].isin(["Tackle", "Interception", "Challenge"])
                                  | ((ev["event_type"] == "Foul") & ~ev["ok"]))]
    defence = ev[ev["event_type"].isin(DEFENSIVE)]
    won = _recovered(ev)
    # Long passes as a choice of style: only possessions of 3+ actions, so a
    # hoofed clearance logged as a pass does not read as a way of playing.
    played = own[(own["event_type"] == "Pass") & (own["event_count"] >= STYLE_MIN_EVENTS)]
    held = seq
    style = seq[seq["event_count"] >= STYLE_MIN_EVENTS]
    direct = style[(style["sequence_type"] == "open_play") & (style["field_progression"] >= DIRECT_M)]
    against = lambda frame: flip(frame).assign(goal_diff=-frame["goal_diff"])

    for i, s in enumerate(STATES):
        def add(key: str, frame: pd.DataFrame, weight: str | None = None, zones: bool = False) -> None:
            part = frame[_state(frame["goal_diff"]) == i]
            dims = [(_zone(part["zone_id"]), 30)] if zones else []
            bag.count(f"st.{s}.{key}", part, *dims,
                      weight=None if weight is None else part[weight].fillna(0))
        add("min", states.assign(minutes=states["duration_sec"] / 60), "minutes")
        add("xg", shots, "xg")
        add("xga", against(shots), "xg")
        add("shots", shots)
        add("possSec", held, "held_sec")
        add("clockSec", pd.concat([held, against(held)]), "held_sec")
        add("tiltF", tilt)
        add("tiltA", against(tilt))
        add("ppdaP", against(passes[passes["x"] <= 63]))
        add("ppdaA", press)
        add("lineSum", defence, "x")
        add("lineN", defence)
        add("dirM", direct, "field_progression")
        add("dirSec", direct, "duration_seconds")
        add("seqN", style)
        add("startXSum", style, "start_x")
        add("f3N", style[style["final_third_entry"]])
        add("passN", played)
        add("longN", played[played["length"] >= 30])
        add("zDef", defence, zones=True)
        add("zRecov", won, zones=True)
        add("clearances", ev[ev["event_type"] == "Clearance"])
        part = typed[_state(typed["goal_diff"]) == i]
        bag.count(f"st.{s}.playShots", part, (part["kind"], len(PLAY_TYPES)))


# ---------------------------------------------------------------------------
# League lines that are not club sums (blocks 5.8 and 5.9)
# ---------------------------------------------------------------------------

LAST_MINUTE = 90


def league_scorelines(tm: pd.DataFrame, goals: dict) -> dict[str, Any]:
    """Per minute, the matches in which a club is ahead; and how the matches
    of the club that scores first end. Counts, so seasons add up."""
    ahead = np.zeros(LAST_MINUTE + 1, dtype=int)
    first = {"w": 0, "d": 0, "l": 0}
    for m, t, pts in zip(tm["match_id"], tm["team_id"], tm["points"]):
        listed = goals[m, t]
        for minute in range(LAST_MINUTE + 1):
            diff = sum(1 if g["f"] else -1 for g in listed if g["m"] < minute)
            ahead[minute] += diff > 0
        if listed and listed[0]["f"]:
            first[{3: "w", 1: "d", 0: "l"}[int(pts)]] += 1
    return {"team_matches": len(tm), "ahead_at": ahead.tolist(), "first_goal": first}
