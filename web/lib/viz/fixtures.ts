/**
 * fixtures.ts — invented data for `/demo`, and nothing else.
 *
 * The Phase 4 primitives exist before the exporters that will feed them
 * (`md/WEB_PLAN.md` §5: the match file lands with screen 02). So that they can
 * be built and looked at now, this file produces one plausible payload per
 * block, shaped exactly like the real thing in `md/WEB_DATA.md` §7.
 *
 * Two rules keep this honest:
 *
 *   1. **Nothing outside `/demo` imports this file.** A page that renders
 *      fixture numbers looks exactly like a page that renders real ones, which
 *      is the worst failure mode this site has.
 *   2. **The numbers are seeded, not random.** The same build produces the
 *      same picture, so a visual change is a code change and not noise.
 *
 * When the match exporter lands, `/demo` can switch to a real file and this
 * file can go. Until then it is also the spec check: if a shape here does not
 * fit a component's props, one of the two is wrong about the contract.
 */

import type { MomentumBin, MomentumMarker } from "@/components/viz/Momentum";
import type { NetworkEdge, NetworkNode } from "@/components/viz/PassNetwork";
import type { FlowEdge, FlowOrigin } from "@/components/viz/PassFlows";
import type { MapDefence, MapProgression, MapShot } from "@/components/match/MatchMap";
import type { GoalMark } from "@/components/player/GoalView";
import type { TrendRow } from "@/components/season/SeasonTrend";
import type { SequenceAction } from "@/components/viz/SequenceDetail";
import type { ZoneCell } from "@/components/viz/ZoneHeatmap";
import type { SequenceEntry } from "@/lib/data/sequences";
import type { MatchOwnGoal } from "@/lib/data/types";
import { ZONE_IDS, ZONE_X_BOUNDARIES, ZONE_Y_BOUNDARIES, type XtCell } from "@/lib/viz/pitch";
import { kpiOver } from "@/lib/data/playerFilter";
import {
  SCHEMA_VERSION,
  type CarryRow,
  type DefenceRow,
  type GoalMap,
  type KpiFormula,
  type PassGroupSet,
  type PassRow,
  type PlayerFile,
  type PlayerKpi,
  type PlayerMatch,
  type PlayerSequenceEntry,
  type ReceptionRow,
  type SequenceIndexRow,
  type Squad,
  type TouchRow,
  type ZoneRow,
} from "@/lib/data/types";

/**
 * mulberry32 — a 32-bit seeded PRNG. Four lines, uniform enough for fake
 * coordinates, and deterministic, which is the only property that matters here.
 */
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export const demoMatch = {
  teamSide: "home" as const,
  team: { abbr: "ESP", name: "Espanyol" },
  opponent: { abbr: "VAL", name: "Valencia" },
  lengthMin: 96,
};

/* --------------------------------------------------------------------------
 * Shots — both teams, opponent already mirrored by the export (§3.1)
 * ------------------------------------------------------------------------ */

export const demoShots: MapShot[] = (() => {
  const random = rng(7717);
  const espShooters = ["Puado", "Roberto Fernández", "Milla", "Dolan", "Kike García"];
  const valShooters = ["Hugo Duro", "Diego López", "Rioja", "Pepelu"];

  return Array.from({ length: 24 }, (_, i) => {
    const isTeam = i < 15;
    const xg = Math.pow(random(), 2.2) * 0.42 + 0.02;
    const along = 2 + random() * 26;
    const y = 34 + (random() - 0.5) * (18 + random() * 24);
    const goal = isTeam ? i < 2 : i === 15;
    const onTarget = goal || random() > 0.6;

    // Opta's goalmouth frame: posts at 45.2 and 54.8, crossbar at 38. Only a
    // shot on target gets a pair — off target the qualifiers run to 0-100.
    const mouthY = 46.4 + random() * 7.2;
    const mouthZ = Math.pow(random(), 1.6) * 34;

    return {
      shot_id: i + 1,
      side: isTeam ? ("home" as const) : ("away" as const),
      name: isTeam
        ? espShooters[i % espShooters.length]
        : valShooters[i % valShooters.length],
      minute: 2 + Math.floor(random() * 92),
      x: Number((isTeam ? 105 - along : along).toFixed(1)),
      y: Number(y.toFixed(1)),
      xg: Number(xg.toFixed(3)),
      body_part: random() > 0.75 ? "head" : random() > 0.4 ? "right_foot" : "left_foot",
      outcome: goal ? "goal" : onTarget ? "saved" : "off_target",
      goal_mouth_y: onTarget ? Number(mouthY.toFixed(1)) : null,
      goal_mouth_z: onTarget ? Number(mouthZ.toFixed(1)) : null,
    };
  });
})();

/** One each way: the rival's, that counts for Espanyol, and Espanyol's. */
export const demoOwnGoals: MatchOwnGoal[] = [
  { side: demoMatch.teamSide, player_id: null, name: "Copete", minute: 78, x: 90.5, y: 41.8, s: null },
  { side: demoMatch.teamSide === "home" ? "away" : "home", player_id: null, name: "Cabrera", minute: 85, x: 7.2, y: 30.4, s: null },
];

/* --------------------------------------------------------------------------
 * xT surface — the 12 x 8 grid of `xt.py`
 * ------------------------------------------------------------------------ */

export const demoXtCells: XtCell[] = (() => {
  const random = rng(4242);
  const cells: XtCell[] = [];
  for (let cx = 0; cx < 12; cx++) {
    for (let cy = 0; cy < 8; cy++) {
      // Threat rises towards the opponent's goal and towards the centre.
      const forward = Math.pow(cx / 11, 1.7);
      const central = 0.55 + 0.45 * Math.exp(-Math.pow((cy - 3.5) / 3.2, 2));
      const xt = forward * central * (0.55 + random() * 0.6);
      if (xt > 0.02) cells.push({ cx, cy, xt: Number(xt.toFixed(3)) });
    }
  }
  return cells;
})();

/* --------------------------------------------------------------------------
 * Zone heatmap — the 30 zones of `gold.pitch_zones`
 *
 * Shaped like a right-back's season: heavy in the low-y half (the RIGHT
 * flank), heavy in his own and the middle third. If this ever renders along
 * the top of the pitch, the vertical flip in `lib/viz/pitch.ts` has been lost.
 * ------------------------------------------------------------------------ */

export const demoZoneCells: ZoneCell[] = (() => {
  const random = rng(1310);
  return ZONE_IDS.map((zoneId) => {
    const strip = Math.floor(zoneId / 10);
    const channel = zoneId % 10;
    const alongPitch = Math.exp(-Math.pow((strip - 3) / 1.9, 2));
    const rightFlank = channel <= 2 ? 1 : channel === 3 ? 0.35 : 0.12;
    return {
      zone_id: zoneId,
      value: Number((alongPitch * rightFlank * (60 + random() * 40)).toFixed(0)),
    };
  });
})();

/* --------------------------------------------------------------------------
 * Pass network — eleven starters, mean position, vertical pitch
 * ------------------------------------------------------------------------ */

export const demoNetworkNodes: NetworkNode[] = [
  { player_id: 1, surname: "DMITROVIĆ", x: 9, y: 34, touches: 38 },
  { player_id: 2, surname: "EL HILALI", x: 22, y: 12, touches: 54 },
  { player_id: 3, surname: "CABRERA", x: 24, y: 27, touches: 61 },
  { player_id: 4, surname: "CALERO", x: 24, y: 42, touches: 66 },
  { player_id: 5, surname: "ROMERO", x: 22, y: 56, touches: 57 },
  { player_id: 6, surname: "LOZANO", x: 44, y: 22, touches: 48 },
  { player_id: 7, surname: "EXPÓSITO", x: 46, y: 40, touches: 72 },
  { player_id: 8, surname: "DOLAN", x: 62, y: 11, touches: 41 },
  { player_id: 9, surname: "TERRATS", x: 64, y: 34, touches: 45 },
  { player_id: 10, surname: "MILLA", x: 66, y: 57, touches: 36 },
  { player_id: 11, surname: "PUADO", x: 82, y: 34, touches: 33 },
];

export const demoNetworkEdges: NetworkEdge[] = (() => {
  const random = rng(909);
  const pairs: [number, number][] = [
    [1, 3], [1, 4], [2, 3], [3, 4], [4, 5], [3, 6], [4, 7], [6, 7],
    [6, 8], [7, 9], [7, 10], [9, 11], [8, 11], [10, 11], [2, 6], [5, 10], [9, 10],
  ];
  return pairs.map(([from, to]) => ({
    from,
    to,
    passes: 4 + Math.round(random() * 14),
  }));
})();

/* --------------------------------------------------------------------------
 * Passing flows — hand-written, not seeded: random pairs of zones are not a
 * build-up. A right-sided team (low y = channel 1-2): centre-backs to the
 * pivot, out to the right, up the right flank, a switch, some recycling.
 * ------------------------------------------------------------------------ */

export const demoFlowEdges: FlowEdge[] = [
  { from: 23, to: 22, n: 14 }, { from: 22, to: 23, n: 9 }, { from: 23, to: 24, n: 11 },
  { from: 24, to: 23, n: 8 }, { from: 22, to: 31, n: 10 }, { from: 31, to: 41, n: 9 },
  { from: 41, to: 31, n: 6 }, { from: 23, to: 33, n: 12 }, { from: 33, to: 32, n: 8 },
  { from: 32, to: 42, n: 10 }, { from: 42, to: 41, n: 7 }, { from: 41, to: 51, n: 8 },
  { from: 51, to: 52, n: 5 }, { from: 42, to: 52, n: 6 }, { from: 33, to: 43, n: 7 },
  { from: 43, to: 42, n: 5 }, { from: 24, to: 34, n: 7 }, { from: 34, to: 35, n: 5 },
  { from: 35, to: 45, n: 4 }, { from: 33, to: 23, n: 6 }, { from: 43, to: 54, n: 4 },
  { from: 13, to: 23, n: 6 }, { from: 32, to: 22, n: 5 }, { from: 42, to: 44, n: 4 },
];

export const demoFlowOrigins: FlowOrigin[] = (() => {
  const counts = new Map<number, number>();
  for (const e of demoFlowEdges) counts.set(e.from, (counts.get(e.from) ?? 0) + e.n);
  return [...counts].map(([zone_id, n]) => ({ zone_id, n })).sort((a, b) => a.zone_id - b.zone_id);
})();

/**
 * Pass groups for the fixture player. Not the export's k-means (that lives in
 * Python, src/export/pass_groups.py): a fixed bucketing by start half and
 * direction quadrant is enough to give /demo/jugador five plausible arrows
 * with the same shape of data (`of` aligned with the rows, -1 for the rest).
 */
function fixtureGroups(rows: PassRow[], eligible: (r: PassRow) => boolean): PassGroupSet {
  const key = (r: PassRow) =>
    `${r[0] < 52.5 ? 0 : 1}:${Math.round(Math.atan2(r[3] - r[1], r[2] - r[0]) / (Math.PI / 2)) & 3}`;
  const buckets = new Map<string, number[]>();
  rows.forEach((r, i) => {
    if (!eligible(r)) return;
    const k = key(r);
    buckets.set(k, [...(buckets.get(k) ?? []), i]);
  });
  const top = [...buckets.entries()].sort((a, b) => b[1].length - a[1].length || (a[0] < b[0] ? -1 : 1)).slice(0, 5);
  const of: (number | null)[] = rows.map((r) => (eligible(r) ? -1 : null));
  const mean = (ids: number[], c: 0 | 1 | 2 | 3) => Math.round((ids.reduce((a, i) => a + rows[i][c], 0) / ids.length) * 10) / 10;
  const groups = top.map(([, ids], g) => {
    ids.forEach((i) => (of[i] = g));
    return { x: mean(ids, 0), y: mean(ids, 1), end_x: mean(ids, 2), end_y: mean(ids, 3), n: ids.length };
  });
  return { min_passes: 20, groups, of };
}

/* --------------------------------------------------------------------------
 * Progression, defence, sequences
 * ------------------------------------------------------------------------ */

export const demoProgression: MapProgression[] = (() => {
  const random = rng(555);
  return Array.from({ length: 30 }, (_, i) => {
    const carry = i % 3 === 0;
    const x = 12 + random() * 62;
    const y = 5 + random() * 58;
    const length = carry ? 8 + random() * 16 : 12 + random() * 30;
    return {
      kind: carry ? ("carry" as const) : ("pass" as const),
      x: Number(x.toFixed(1)),
      y: Number(y.toFixed(1)),
      end_x: Number(Math.min(103, x + length).toFixed(1)),
      end_y: Number(Math.max(2, Math.min(66, y + (random() - 0.5) * 24)).toFixed(1)),
      completed: random() > 0.18,
      vaep: Number((0.12 - i * 0.003).toFixed(3)),
      end: i === 4 ? ("goal" as const) : i % 6 === 1 ? ("shot" as const) : null,
      chipped: !carry && i % 3 === 1,
      minute: 3 + i * 3,
      player: null,
    };
  });
})();

/**
 * Every action carries a type, a minute and a player, because the tooltip
 * reads them. The type mix is roughly what the export's six-type selection
 * gives on a real match: recoveries and duels dominate, blocks are rare.
 */
export const demoDefence: { line_x: number; actions: MapDefence[] } = (() => {
  const random = rng(31337);
  const types = [
    "ball_recovery",
    "ball_recovery",
    "tackle",
    "tackle",
    "interception",
    "challenge",
    "aerial",
    "clearance",
    "block",
  ];
  const defenders = [
    "Cabrera",
    "Calero",
    "El Hilali",
    "Romero",
    "Expósito",
    "Lozano",
    "Terrats",
    "Milla",
  ];

  return {
    line_x: 41.6,
    actions: Array.from({ length: 34 }, (_, i) => ({
      type: types[Math.floor(random() * types.length)],
      x: Number((24 + Math.pow(random(), 0.8) * 66).toFixed(1)),
      y: Number((3 + random() * 62).toFixed(1)),
      outcome: random() > 0.42 ? ("won" as const) : ("lost" as const),
      minute: 1 + Math.floor(random() * 95),
      player: defenders[Math.floor(random() * defenders.length)],
      end: i === 9 ? ("goal" as const) : i % 8 === 3 ? ("shot" as const) : null,
    })).sort((a, b) => a.minute - b.minute),
  };
})();

/* --------------------------------------------------------------------------
 * The two charts
 * ------------------------------------------------------------------------ */

/** A 38-match season for `SeasonTrend`: each match's score and xG both ways. */
export const demoTrendRows: TrendRow[] = (() => {
  const random = rng(2451);
  const rivals = ["VAL", "SEV", "BET", "RSO", "ATH", "VIL", "GIR", "CEL", "OSA", "RAY"];
  return Array.from({ length: 38 }, (_, i) => {
    const swing = Math.sin(i / 4.4) * 0.5;
    const xgFor = Number(Math.max(0.2, 1.25 + swing + (random() - 0.5) * 0.9).toFixed(2));
    const xgAgainst = Number(Math.max(0.2, 1.3 - swing + (random() - 0.5) * 0.9).toFixed(2));
    const goalsFor = Math.round(xgFor + (random() - 0.5) * 1.4);
    const goalsAgainst = Math.round(xgAgainst + (random() - 0.5) * 1.4);
    const gf = Math.max(0, goalsFor);
    const ga = Math.max(0, goalsAgainst);
    return {
      matchday: i + 1,
      opponent: rivals[i % rivals.length],
      isHome: i % 2 === 0,
      goalsFor: gf,
      goalsAgainst: ga,
      result: (gf > ga ? "W" : gf < ga ? "L" : "D") as TrendRow["result"],
      xgFor,
      xgAgainst,
    };
  });
})();

/**
 * A 47 + 49 minute match, laid out as the export does: first half 1–47, then
 * second half 45–93. The overlap (45, 46, 47 appear in both halves) is the
 * point — it is what the chart has to place correctly.
 */
export const demoMomentumBins: MomentumBin[] = (() => {
  const random = rng(60613);
  const halves: { period: 1 | 2; first: number; last: number }[] = [
    { period: 1, first: 1, last: 47 },
    { period: 2, first: 45, last: 93 },
  ];
  return halves.flatMap(({ period, first, last }) =>
    Array.from({ length: last - first + 1 }, (_, i) => {
      const minute = first + i;
      const played = period === 1 ? minute : minute + 3; // running clock, for the shape only
      const swing = Math.sin(played / 11) * 0.5 + 0.5;
      return {
        period,
        minute,
        home: Number((random() * 0.09 * (0.5 + swing)).toFixed(4)),
        away: Number((random() * 0.09 * (1.5 - swing)).toFixed(4)),
      };
    }),
  );
})();

export const demoMomentumMarkers: Omit<MomentumMarker, "label">[] = [
  { period: 1, minute: 23, type: "goal", side: "home" },
  { period: 1, minute: 46, type: "goal", side: "away" }, // first-half stoppage
  { period: 1, minute: 47, type: "period", side: null },
  { period: 2, minute: 58, type: "goal", side: "away" },
  { period: 2, minute: 64, type: "sub", side: "home" },
  { period: 2, minute: 64, type: "sub", side: "home" },
  { period: 2, minute: 88, type: "goal", side: "home" },
  { period: 2, minute: 88, type: "sub", side: "home" },
];

/* --------------------------------------------------------------------------
 * One sequence in full detail — the action-level shape (WEB_DATA §7,
 * `sequences[].actions`) that `SequenceDetail` reads.
 *
 * Hand-written rather than generated: it has to be a plausible *move*, and a
 * seeded random walk is not one. This is a right-flank build-up that ends in a
 * cross and a shot, and it exercises every mark the component draws, including
 * the consecutive-block rule — Lozano carries then passes (one node), Dolan
 * beats his man, carries and crosses (one node).
 *
 * Low `y` is the RIGHT flank, so `y` around 8-15 is the right touchline.
 * ------------------------------------------------------------------------ */

export const demoSequenceActions: SequenceAction[] = [
  { kind: "pass", type: "pass", x: 38, y: 22, end_x: 48, end_y: 15, player_id: 3, surname: "Cabrera", shirt_number: 4, outcome: "success" },
  { kind: "carry", type: "carry", x: 48, y: 15, end_x: 56, end_y: 18, player_id: 6, surname: "Lozano", shirt_number: 21, outcome: "success" },
  { kind: "pass", type: "pass", x: 56, y: 18, end_x: 64, end_y: 34, player_id: 6, surname: "Lozano", shirt_number: 21, outcome: "success" },
  { kind: "pass", type: "pass", x: 64, y: 34, end_x: 72, end_y: 11, player_id: 7, surname: "Expósito", shirt_number: 8, outcome: "success" },
  { kind: "take_on", type: "take_on", x: 72, y: 11, end_x: null, end_y: null, player_id: 8, surname: "Dolan", shirt_number: 11, outcome: "success" },
  { kind: "carry", type: "carry", x: 72, y: 11, end_x: 84, end_y: 8, player_id: 8, surname: "Dolan", shirt_number: 11, outcome: "success" },
  { kind: "cross", type: "pass", x: 84, y: 8, end_x: 95, end_y: 33, player_id: 8, surname: "Dolan", shirt_number: 11, outcome: "success" },
  { kind: "shot", type: "goal", x: 95, y: 33, end_x: null, end_y: null, player_id: 11, surname: "Puado", shirt_number: 10, outcome: "success" },
];

/**
 * The list the browser selects from: seven plays of one match, each with its
 * `gold.sequences` header and its actions.
 *
 * `primary_phase` and `outcome` are the real column values (GOLD_LAYER §4.1.6
 * and §4.1.3), not Spanish — the component translates them. The seven are
 * chosen to cover the range a reader will actually meet: a worked attack, a
 * counter, a corner that scores, a build-up that is given away, a long ball
 * that goes out, a regain that wins a foul, and a quick attack that is saved.
 *
 * Low `y` is the RIGHT flank throughout.
 */
export const demoSequenceEntries: SequenceEntry[] = [
  {
    sequence_id: "S-1042",
    primary_phase: "attacking",
    outcome: "shot_saved",
    start_minute: 37,
    start_second: 12,
    duration_s: 14.6,
    event_count: demoSequenceActions.length,
    xt: 0.087,
    danger: 0.121,
    actions: demoSequenceActions,
  },
  // Every mark of the stretches between actions (28 Dec 2026): a loose ball
  // after the tackle, a carry past a missed tackle, an unlogged move before
  // the last pass, and an offside.
  {
    sequence_id: "S-0977",
    primary_phase: "high_transition",
    outcome: "offside",
    start_minute: 61,
    start_second: 20,
    duration_s: 12.4,
    event_count: 5,
    xt: 0.052,
    danger: 0.071,
    actions: [
      { kind: "other", type: "tackle", x: 52, y: 20, end_x: null, end_y: null, player_id: 23, surname: "El Hilali", shirt_number: 23, outcome: "success" },
      { kind: "other", type: "ball_recovery", x: 58, y: 33, end_x: null, end_y: null, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success", rivals: [{ type: "deflection", surname: "Rioja" }] },
      { kind: "carry", type: "carry", x: 58, y: 33, end_x: 71, end_y: 38, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success", rivals: [{ type: "attempted_tackle", surname: "Guerra" }] },
      { kind: "pass", type: "pass", x: 71, y: 38, end_x: 82, end_y: 52, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success" },
      { kind: "pass", type: "offside_pass", x: 88, y: 49, end_x: 97, end_y: 36, player_id: 7, surname: "Expósito", shirt_number: 8, outcome: "fail", offside: "Riedel" },
    ],
  },
  {
    sequence_id: "S-0118",
    primary_phase: "counter_attack",
    outcome: "shot_off_target",
    start_minute: 9,
    start_second: 41,
    duration_s: 8.2,
    event_count: 4,
    xt: 0.062,
    danger: 0.094,
    actions: [
      { kind: "pass", type: "pass", x: 41, y: 47, end_x: 57, end_y: 44, player_id: 7, surname: "Expósito", shirt_number: 8, outcome: "success" },
      { kind: "carry", type: "carry", x: 57, y: 44, end_x: 71, end_y: 47, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success" },
      { kind: "pass", type: "pass", x: 71, y: 47, end_x: 89, end_y: 38, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success" },
      { kind: "shot", type: "goal", x: 89, y: 38, end_x: null, end_y: null, player_id: 11, surname: "Puado", shirt_number: 10, outcome: "fail" },
    ],
  },
  {
    sequence_id: "S-0603",
    primary_phase: "set_piece",
    outcome: "goal",
    start_minute: 23,
    start_second: 4,
    duration_s: 6.1,
    event_count: 3,
    xt: 0.041,
    danger: 0.263,
    actions: [
      { kind: "cross", type: "pass", x: 105, y: 68, end_x: 94, end_y: 31, player_id: 10, surname: "Milla", shirt_number: 24, outcome: "success" },
      { kind: "pass", type: "pass", x: 94, y: 31, end_x: 98, end_y: 36, player_id: 4, surname: "Calero", shirt_number: 5, outcome: "success" },
      { kind: "shot", type: "goal", x: 98, y: 36, end_x: null, end_y: null, player_id: 12, surname: "Kike García", shirt_number: 9, outcome: "success" },
    ],
  },
  {
    sequence_id: "S-0271",
    primary_phase: "buildup",
    outcome: "turnover",
    start_minute: 14,
    start_second: 55,
    duration_s: 11.3,
    event_count: 4,
    xt: 0.004,
    danger: 0.021,
    actions: [
      { kind: "pass", type: "pass", x: 8, y: 34, end_x: 21, end_y: 25, player_id: 1, surname: "Dmitrović", shirt_number: 1, outcome: "success" },
      { kind: "carry", type: "carry", x: 21, y: 25, end_x: 27, end_y: 22, player_id: 3, surname: "Cabrera", shirt_number: 4, outcome: "success" },
      { kind: "pass", type: "pass", x: 27, y: 22, end_x: 34, end_y: 12, player_id: 3, surname: "Cabrera", shirt_number: 4, outcome: "success" },
      { kind: "pass", type: "pass", x: 34, y: 12, end_x: 52, end_y: 9, player_id: 2, surname: "El Hilali", shirt_number: 2, outcome: "fail" },
    ],
  },
  {
    sequence_id: "S-0844",
    primary_phase: "direct_long",
    outcome: "ball_out",
    start_minute: 31,
    start_second: 18,
    duration_s: 4.4,
    event_count: 2,
    xt: 0.011,
    danger: 0.012,
    actions: [
      { kind: "pass", type: "pass", x: 12, y: 34, end_x: 62, end_y: 58, player_id: 1, surname: "Dmitrović", shirt_number: 1, outcome: "success" },
      { kind: "pass", type: "pass", x: 62, y: 58, end_x: 78, end_y: 67, player_id: 9, surname: "Terrats", shirt_number: 14, outcome: "fail" },
    ],
  },
  {
    sequence_id: "S-1187",
    primary_phase: "high_transition",
    outcome: "foul_won",
    start_minute: 52,
    start_second: 30,
    duration_s: 5.8,
    event_count: 3,
    xt: 0.033,
    danger: 0.048,
    actions: [
      { kind: "carry", type: "carry", x: 68, y: 20, end_x: 74, end_y: 24, player_id: 6, surname: "Lozano", shirt_number: 21, outcome: "success" },
      { kind: "pass", type: "pass", x: 74, y: 24, end_x: 82, end_y: 30, player_id: 6, surname: "Lozano", shirt_number: 21, outcome: "success" },
      { kind: "take_on", type: "take_on", x: 82, y: 30, end_x: null, end_y: null, player_id: 11, surname: "Puado", shirt_number: 10, outcome: "fail" },
    ],
  },
  {
    sequence_id: "S-1355",
    primary_phase: "fast_attacking",
    outcome: "shot_saved",
    start_minute: 71,
    start_second: 8,
    duration_s: 9.7,
    event_count: 5,
    xt: 0.096,
    danger: 0.134,
    actions: [
      { kind: "pass", type: "pass", x: 55, y: 40, end_x: 66, end_y: 52, player_id: 7, surname: "Expósito", shirt_number: 8, outcome: "success" },
      { kind: "take_on", type: "take_on", x: 66, y: 52, end_x: null, end_y: null, player_id: 13, surname: "Roberto Fernández", shirt_number: 19, outcome: "success" },
      { kind: "carry", type: "carry", x: 66, y: 52, end_x: 79, end_y: 56, player_id: 13, surname: "Roberto Fernández", shirt_number: 19, outcome: "success" },
      { kind: "cross", type: "pass", x: 79, y: 56, end_x: 93, end_y: 36, player_id: 13, surname: "Roberto Fernández", shirt_number: 19, outcome: "success" },
      { kind: "shot", type: "goal", x: 93, y: 36, end_x: null, end_y: null, player_id: 12, surname: "Kike García", shirt_number: 9, outcome: "success" },
    ],
  },
];

/* --------------------------------------------------------------------------
 * Screen 03 — one whole player file and its squad, for /demo/jugador.
 *
 * A right back on purpose: his touches, passes and defensive actions belong
 * in the LOWER half of a horizontal pitch (low y = right flank), which is
 * the first thing to check on a real file (README-PLAYER §3b). Shaped
 * exactly like `players/{player_id}.json`; if a field here stops fitting
 * `PlayerFile`, one of the two is wrong about the contract.
 * ------------------------------------------------------------------------ */

const DEMO_SURNAMES: [string, string, string, number, number][] = [
  // first, last, role, shirt, minutes
  ["Joan", "García", "GK", 13, 3240],
  ["Fernando", "Calero", "CB", 5, 2980],
  ["Leandro", "Cabrera", "CB", 6, 2710],
  ["Marash", "Kumbulla", "CB", 4, 1220],
  ["Omar", "El Hilali", "RB", 23, 2860],
  ["Rubén", "Sánchez", "RB", 2, 640],
  ["Carlos", "Romero", "LB", 22, 2590],
  ["Pol", "Lozano", "MID", 10, 2410],
  ["Edu", "Expósito", "MID", 8, 2950],
  ["Urko", "González", "MID", 15, 1710],
  ["Álvaro", "Tejero", "AM", 12, 1580],
  ["Jofre", "Carreras", "W", 17, 1890],
  ["Pere", "Milla", "W", 11, 2120],
  ["Antoniu", "Roca", "W", 30, 420],
  ["Javi", "Puado", "ST", 7, 2470],
  ["Roberto", "Fernández", "ST", 9, 1510],
];

export const demoSquad: Squad = {
  schema_version: SCHEMA_VERSION,
  generated_at: "2026-10-16T00:00:00Z",
  team: "espanyol",
  season: "2025-26",
  min_minutes: 855,
  players: DEMO_SURNAMES.map(([first, last, role, shirt, minutes], i) => ({
    player_id: 900 + i,
    name: { first, last, full: `${first} ${last}` },
    shirt_number: shirt,
    position: role === "MID" ? "CM" : role === "W" ? "RW" : role,
    position_group: role === "AM" ? "MID" : role,
    role,
    matches: Math.round(minutes / 80),
    starts: Math.round(minutes / 92),
    minutes,
  })),
};

/** La Liga's thirds, near the real 2025/26 rates (sides 37%, centre 16%). */
export const demoGoalLeague: GoalMap["league"] = {
  all: [[381, 1017], [198, 1227], [317, 857]],
  foot: [[318, 851], [150, 960], [262, 701]],
  head: [[60, 160], [46, 260], [52, 150]],
  first: [[170, 420], [80, 440], [140, 340]],
};

/** A goalkeeper's goal: what the shots he faced look like, invented. */
export const demoFacedMarks: GoalMark[] = (() => {
  const random = rng(77);
  return Array.from({ length: 46 }, (_, i): GoalMark => {
    const y = Math.round((45.5 + random() * 9) * 10) / 10;
    const third = y > 51.6 ? 0 : y < 48.4 ? 2 : 1;
    const saved = random() < (third === 1 ? 0.84 : 0.63);
    const kind = (["foot", "first", "head", "foot"] as const)[i % 4];
    return { y, z: Math.round(random() * 340) / 10, third, kind, result: saved ? "saved" : "goal", title: saved ? "Parada" : "Gol encajado", line: `J${1 + (i % 17)} · ${10 + i}'`, s: null };
  });
})();

export const demoPlayerFile: PlayerFile = (() => {
  const random = rng(3003);
  const gauss = () => (random() + random() + random() - 1.5) / 1.5;
  const clamp = (v: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, v));
  const r1 = (v: number) => Math.round(v * 10) / 10;
  const r3 = (v: number) => Math.round(v * 1000) / 1000;
  const isProgressive = (x: number, y: number, ex: number, ey: number) =>
    Math.hypot(105 - ex, 34 - ey) <= 0.75 * Math.hypot(105 - x, 34 - y);
  const PLAYER_ID = 904;

  // 34 matches in date order; the filter selects among these.
  const opponents: [string, string][] = [
    ["GIR", "Girona"], ["VAL", "Valencia"], ["BET", "Betis"], ["SEV", "Sevilla"],
    ["ATM", "Atlético"], ["CEL", "Celta"], ["OSA", "Osasuna"], ["RAY", "Rayo"],
    ["MLL", "Mallorca"], ["ALA", "Alavés"], ["GET", "Getafe"], ["VIL", "Villarreal"],
  ];
  const matches: PlayerMatch[] = Array.from({ length: 34 }, (_, i) => {
    const [abbr, name] = opponents[i % opponents.length];
    const started = i % 9 !== 4;
    const minutes = started ? (i % 4 === 0 ? 72 : 94) : 21;
    return {
      match_id: 4 + i,
      matchday: i + 1 + (i > 20 ? 4 : 0),
      // Four a month from August 2025: month 8 + i/4, rolling into 2026.
      date: (() => {
        const month = 7 + Math.floor(i / 4); // 0-based from January 2025
        const y = 2025 + Math.floor(month / 12);
        return `${y}-${String((month % 12) + 1).padStart(2, "0")}-${String(3 + (i % 4) * 7).padStart(2, "0")}`;
      })(),
      is_home: i % 2 === 0,
      opponent_abbr: abbr,
      opponent_short_name: name,
      goals_for: Math.floor(random() * 3),
      goals_against: Math.floor(random() * 3),
      started,
      subbed_off: started && minutes < 90,
      minutes,
      yellow_cards: i % 5 === 1 ? 1 : 0,
      red_cards: i === 17 ? 1 : 0,
      penalties_taken: 0,
      penalties_scored: 0,
      kpi_parts: {
        vaep_no_shots: r3(0.05 + random() * 0.4),
        tackles: Math.floor(random() * 4),
        tackles_missed: Math.floor(random() * 2),
        dribbled_past: Math.floor(random() * 2),
        aerials_won: Math.floor(random() * 3),
        aerials_lost: Math.floor(random() * 3),
        progressive_passes: Math.floor(1 + random() * 8),
        xa: r3(random() * 0.12),
      },
    };
  });
  const m = () => Math.floor(random() * matches.length);

  // A right back's pass: from the right flank (low y), mostly forward.
  function pass(match: number, flags = 0): PassRow {
    const x = clamp(52 + gauss() * 26, 4, 100);
    const y = clamp(9 + Math.abs(gauss()) * 14, 1, 40);
    const ex = clamp(x + 4 + gauss() * 22, 1, 104);
    const ey = clamp(y + 6 + gauss() * 16, 1, 67);
    const completed = random() < 0.8 ? 1 : 0;
    const prog = isProgressive(x, y, ex, ey) ? 2 : 0;
    // minute and chain (the last two) are filled once the chains exist.
    return [r1(x), r1(y), r1(ex), r1(ey), completed | prog | flags, match, r3(random() * 0.05), null, null, r3(random() * 0.05)];
  }
  const passes: PassRow[] = matches
    .flatMap((_, i) => Array.from({ length: 24 }, () => pass(i)))
    .concat(
      Array.from({ length: 21 }, (_, i) => {
        const x = clamp(70 + random() * 30, 60, 102);
        const y = clamp(6 + random() * 14, 1, 30);
        return [r1(x), r1(y), r1(92 + random() * 10), r1(26 + random() * 16), 1 | (i < 4 ? 8 : 4), m(), r3(random() * 0.1), null, null, r3(random() * 0.1)] as PassRow;
      }),
    )
    .sort((a, b) => a[5] - b[5]);
  const carries: CarryRow[] = Array.from({ length: 120 }, () => {
    const x = clamp(30 + random() * 55, 5, 95);
    const y = clamp(5 + random() * 15, 1, 40);
    const [ex, ey] = [clamp(x + 5 + Math.pow(random(), 2) * 24, 0, 105), clamp(y + gauss() * 6, 1, 67)];
    const metres = Math.hypot(ex - x, ey - y);
    const flags = (random() < 0.9 ? 1 : 0) | (isProgressive(x, y, ex, ey) ? 2 : 0) | (metres >= 10 ? 4 : 0) | (metres >= 20 ? 8 : 0);
    return [r1(x), r1(y), r1(ex), r1(ey), flags, m(), r3(random() * 0.06), null, null] as CarryRow;
  }).sort((a, b) => a[5] - b[5]);

  // Zone heat: strongest on the right channel (y_channel 1 = low y).
  const zoneWeight = (zone: number, peakStrip: number) => {
    const strip = Math.floor(zone / 10);
    const channel = zone % 10;
    return Math.exp(-((channel - 1) ** 2) / 1.2) * Math.exp(-((strip - peakStrip) ** 2) / 3);
  };
  const zones = (perMatch: number, peak: number): ZoneRow[] => {
    const w = ZONE_IDS.map((z) => zoneWeight(z, peak));
    const sum = w.reduce((a, b) => a + b, 0);
    return matches.flatMap((_, mi) =>
      ZONE_IDS.flatMap((zone_id, i): ZoneRow[] => {
        const count = Math.round((w[i] / sum) * perMatch * (0.6 + random() * 0.8));
        return count > 0 ? [[mi, zone_id, count]] : [];
      }),
    );
  };
  // The same events one by one: each zone's count, scattered in the zone.
  const inZone = (zone: number): [number, number] => {
    const [s, c] = [Math.floor(zone / 10), zone % 10];
    const lerp = (b: number[], i: number) => b[i - 1] + random() * (b[i] - b[i - 1]);
    return [r1(lerp(ZONE_X_BOUNDARIES, s)), r1(lerp(ZONE_Y_BOUNDARIES, c))];
  };
  const touchTypes = ["pass", "carry", "ball_recovery", "take_on", "clearance", "ball_touch"];
  const touchZones = zones(58, 3.4);
  const receptionZones = zones(32, 4.1);
  const touches: TouchRow[] = touchZones.flatMap(([mi, zone, count]) =>
    Array.from({ length: count }, (): TouchRow => [...inZone(zone), Math.floor(random() * touchTypes.length), mi, null, null]),
  );
  const receptions: ReceptionRow[] = receptionZones.flatMap(([mi, zone, count]) =>
    Array.from({ length: count }, (): ReceptionRow => {
      const [x, y] = inZone(zone);
      const progressive = x > 60 && random() < 0.3 ? 1 : 0;
      const inBox = x >= 88.5 && y >= 13.84 && y <= 54.16 ? 2 : 0;
      return [x, y, progressive | inBox, mi, null, null];
    }),
  );

  const shots = Array.from({ length: 34 }, (_, i) => {
    const x = r1(84 + random() * 18);
    const y = r1(clamp(34 + gauss() * 10, 14, 54));
    const outcome = i % 6 === 0 ? "goal" : i === 9 ? "woodwork" : ["saved", "off_target", "blocked", "saved"][i % 4];
    const onTarget = outcome === "goal" || outcome === "saved";
    const [gy, gz] = onTarget ? [45.6 + random() * 8.8, random() * 34] : outcome === "woodwork" ? [54.8, 21] : [random() < 0.5 ? 41 + random() * 4 : 55.5 + random() * 5, random() * 50];
    const match = matches[(i * 5) % matches.length];
    return {
      shot_id: i + 1,
      match_id: match.match_id,
      matchday: match.matchday,
      minute: Math.floor(random() * 90) + 1,
      x,
      y,
      xg: r3(Math.pow(random(), 2) * 0.3 + 0.02),
      body_part: random() < 0.7 ? "right_foot" : "head",
      outcome,
      play_pattern: "regular_play",
      first_time: random() < 0.4,
      big_chance: i === 0,
      goal_mouth_y: r1(gy),
      goal_mouth_z: r1(gz),
      third: onTarget ? (gy > 51.6 ? 0 : gy < 48.4 ? 2 : 1) : null,
      s: null as number | null,
    };
  });

  const defTypes = ["ball_recovery", "ball_recovery", "interception", "tackle", "clearance", "challenge", "blocked_pass", "attempted_tackle"];
  const defence: DefenceRow[] = Array.from({ length: 118 }, (): DefenceRow => {
    const type = defTypes[Math.floor(random() * defTypes.length)];
    const lost = type === "challenge" || type === "attempted_tackle" || (type === "tackle" && random() < 0.35);
    return [type, r1(clamp(38 + gauss() * 26, 2, 100)), r1(clamp(10 + Math.abs(gauss()) * 13, 1, 45)), lost ? 0 : 1, Math.floor(random() * 92) + 1, m(), null];
  });

  // Chains: every one ships in full, so /demo never needs a match file.
  const teammates: [number, string, number][] = [[910, "Lozano", 10], [911, "Expósito", 8], [912, "Puado", 7], [913, "Milla", 11]];
  const kinds = ["positional", "counter_attack", "high_regain", "direct_attack", "direct_long", "corner"];
  const entries: PlayerSequenceEntry[] = Array.from({ length: 40 }, (_, i) => {
    const n = 4 + Math.floor(random() * 4);
    const touch = 1 + Math.floor(random() * (n - 2));
    let x = 20 + random() * 30;
    let y = 8 + random() * 10;
    const pts: [number, number][] = [];
    for (let k = 0; k <= n; k++) {
      pts.push([r1(x), r1(y)]);
      x = clamp(x + 6 + random() * 16, 0, 104);
      y = clamp(y + gauss() * 14 + (k > n / 2 ? 5 : 0), 1, 67);
    }
    const shot = i % 3 === 0;
    const match = (i * 7) % matches.length;
    const minute = 5 + ((i * 17) % 85);
    const actions: SequenceAction[] = pts.slice(0, -1).map(([ax, ay], k) => {
      const last = k === n - 1;
      const who: [number, string, number] = k === touch ? [PLAYER_ID, "El Hilali", 23] : teammates[(k + i) % teammates.length];
      const [ex, ey] = last && shot ? [105, r1(30 + random() * 8)] : pts[k + 1];
      return {
        kind: last && shot ? "shot" : k % 3 === 2 ? "carry" : "pass",
        type: last && shot ? "attempt_saved" : k % 3 === 2 ? "carry" : "pass",
        minute,
        second: (k * 4) % 60,
        x: ax,
        y: ay,
        end_x: ex,
        end_y: ey,
        player_id: who[0],
        surname: who[1],
        shirt_number: who[2],
        outcome: "success",
        ...(last && shot ? { xg: r3(0.05 + random() * 0.2) } : {}),
      };
    });
    const xt = r3(0.02 + Math.pow(random(), 3) * 0.4);
    return {
      sequence_id: `${matches[match].match_id}_home_${String(i).padStart(3, "0")}`,
      match_id: matches[match].match_id,
      period: minute > 45 ? 2 : 1,
      minute,
      second: (i * 23) % 60,
      duration_s: r1(6 + random() * 20),
      events: actions.length,
      passes: actions.filter((a) => a.kind === "pass").length,
      xt,
      xg: null,
      danger: r3(xt * (0.4 + random())),
      start_zone: null,
      start_trigger: "recovery",
      start_kind: "recovery",
      outcome: shot ? "shot_saved" : "turnover",
      end_action: shot ? null : "pass",
      primary_phase: "attacking",
      kind: kinds[i % kinds.length],
      second_play: i % 7 === 3,
      final_third_entry: true,
      penalty_box_entry: shot,
      ends_in_shot: shot,
      points: pts,
      actions,
    } as PlayerSequenceEntry;
  });
  const index: SequenceIndexRow[] = entries
    .map((e): SequenceIndexRow => [
      matches.findIndex((mm) => mm.match_id === e.match_id),
      e.sequence_id,
      e.xt,
      e.danger,
      e.ends_in_shot ? 1 : 0,
      e.passes,
      null,
    ])
    .sort((a, b) => a[0] - b[0]);
  // An invented league: the more danger, the higher the place.
  const byDanger = [...index].sort((a, b) => (a[3] ?? 0) - (b[3] ?? 0));
  byDanger.forEach((row, i) => (row[6] = Math.min(99.9, 40 + i * 1.55)));

  // Minutes and chain links, now the chains exist: about two marks in three
  // open a chain of their own match (as in the real files, where defensive
  // actions in the opponent's possession open none). Demo chains all ship
  // in `entries`, so a click there needs no fetch.
  const chainIn = (mi: number): number | null => {
    const own = index.flatMap((r, i) => (r[0] === mi ? [i] : []));
    return own.length && random() < 0.66 ? own[Math.floor(random() * own.length)] : null;
  };
  const minute = () => Math.floor(random() * 92) + 1;
  for (const r of [...passes, ...carries]) [r[7], r[8]] = [minute(), chainIn(r[5])];
  for (const r of [...touches, ...receptions]) [r[4], r[5]] = [minute(), chainIn(r[3])];
  for (const r of defence) r[6] = chainIn(r[5]);
  for (const s of shots) s.s = chainIn(matches.findIndex((mm) => mm.match_id === s.match_id));

  const metric = (key: string, value: number | null, percentile: number | null, decimals: 0 | 1 | 2 | 3 = 2, scale: "raw" | "pct" = "raw", higher = true) =>
    ({
      key, value, percentile, higher_is_better: higher, scale, decimals,
      // An invented league: a percentile of 50 sits on the mean.
      ...(percentile === null || value === null ? {} : { versus: { z: (percentile - 50) / 26, mean: value * (1 - (higher ? 1 : -1) * (percentile - 50) / 200), minutes: 1900 } }),
    });

  // The season KPIs are the formulas over every match, as the export checks.
  const kpi = (key: string, percentile: number | null, formula: KpiFormula, shape: Partial<PlayerKpi> = {}): PlayerKpi => {
    const base: PlayerKpi = { key, value: null, percentile, scale: "raw", decimals: 2, sub: "total", total_decimals: 0, formula, ...shape };
    return { ...base, value: kpiOver(base, matches) };
  };
  const sum = (f: (mm: PlayerMatch) => number) => matches.reduce((a, mm) => a + f(mm), 0);

  return {
    schema_version: SCHEMA_VERSION,
    generated_at: "2026-10-16T00:00:00Z",
    team: { slug: "espanyol", team_id: 8, short_name: "Espanyol", abbr: "ESP" },
    season: { slug: "2025-26", label: "2025/2026", competition_name: "Primera División", through_matchday: 38 },
    player: {
      player_id: PLAYER_ID,
      name: { first: "Omar", last: "El Hilali", full: "Omar El Hilali" },
      shirt_number: 23,
      nationality: "Marruecos",
      preferred_foot: "right",
      height_cm: 180,
      date_of_birth: "2003-09-12",
      age: 22,
      position: "RB",
      position_group: "RB",
      role: "RB",
      is_utility: false,
      primary_position_pct: 91,
      matches: matches.length,
      starts: sum((mm) => (mm.started ? 1 : 0)),
      minutes: sum((mm) => mm.minutes),
      subbed_off: sum((mm) => (mm.subbed_off ? 1 : 0)),
      yellow_cards: sum((mm) => mm.yellow_cards),
      red_cards: sum((mm) => mm.red_cards),
      penalties_taken: 0,
      penalties_scored: 0,
    },
    matches,
    kpis: [
      // One of each verdict, and one without a percentile.
      kpi("vaep_no_shots_per_90", 82, { num: { vaep_no_shots: 1 }, den: null, per90: true }, { decimals: 3, total_decimals: 2 }),
      kpi("ground_duel_win_rate", 57, { num: { tackles: 1 }, den: { tackles: 1, tackles_missed: 1, dribbled_past: 1 }, per90: false }, { scale: "pct", decimals: 1, sub: "share" }),
      kpi("progressive_passes_per_90", 21, { num: { progressive_passes: 1 }, den: null, per90: true }),
      kpi("xa_per_90", null, { num: { xa: 1 }, den: null, per90: true }, { total_decimals: 2 }),
    ],
    maps: {
      caps: { passes: 150, progressive: 60 },
      passes,
      pass_groups: {
        top: 5,
        passes: fixtureGroups(passes, () => true),
        progressive: fixtureGroups(passes, (r) => (r[4] & 2) !== 0),
      },
      carries,
      touch_zones: touchZones,
      touch_types: touchTypes,
      touches,
      reception_zones: receptionZones,
      receptions,
      shots,
      goal: { league: demoGoalLeague, faced_kinds: ["foot", "first", "head", "other", "penalty"], faced: null },
      defence,
    },
    percentiles: {
      eligible: true,
      role: "RB",
      peer_group: "RB",
      peer_n: 31,
      pooled_fb: false,
      pooled_am: false,
      min_minutes: 855,
      cards: [
        { key: "defending", metrics: [
          metric("padj_interceptions_per_90", 1.62, 58), metric("padj_ball_recoveries_per_90", 5.31, 74),
          metric("padj_clearances_per_90", 1.95, 33), metric("shots_blocked_per_90", 0.28, 47),
          metric("def_actions_final_third_per_90", 1.12, 81), metric("vaep_defensive_no_shots_per_90", 0.061, 66, 3) ] },
        { key: "duels", metrics: [
          metric("padj_tackles_per_90", 2.41, 69), metric("ground_duel_win_rate", 61.8, 57, 1, "pct"),
          metric("dribbled_past_per_90", 0.84, 41, 2, "raw", false), metric("aerials_won_per_90", 1.06, 38),
          metric("aerial_win_rate", 48.2, 44, 1, "pct"), metric("fouls_committed_per_90", 1.21, 29, 2, "raw", false) ] },
        { key: "progression", metrics: [
          metric("pass_completion_rate", 81.4, 52, 1, "pct"), metric("progressive_passes_per_90", 4.66, 21),
          metric("progressive_carries_per_90", 1.29, 64), metric("progressive_carries_into_final_third_per_90", 0.57, 70),
          metric("receptions_final_third_per_90", 9.84, 85), metric("take_on_success_rate", 44.0, null, 1, "pct") ] },
        { key: "creation", metrics: [
          metric("crosses_per_90", 3.02, 88), metric("cross_completion_rate", 26.1, 61, 1, "pct"),
          metric("passes_into_penalty_area_per_90", 1.88, 79), metric("xa_per_90", 0.091, null, 3),
          metric("shot_creating_actions_per_90", 2.31, 76), metric("vaep_no_shots_per_90", 0.214, 82, 3) ] },
      ],
    },
    positions: {
      main: { group: "RB", minutes: 700, pct: 70 },
      second: { group: "CB", minutes: 300, pct: 30 },
      other_minutes: 300,
      as_second: {
        matches: 4,
        metrics: [
          { key: "padj_clearances_per_90", value: 5.49, league: 4.81, decimals: 2 },
          { key: "aerials_won_per_90", value: 1.6, league: 1.46, decimals: 2 },
          { key: "padj_ball_recoveries_per_90", value: 2.38, league: 3.61, decimals: 2 },
          { key: "passes_per_90", value: 75.6, league: 53.3, decimals: 1 },
          { key: "progressive_passes_per_90", value: 9.26, league: 7.33, decimals: 2 },
          { key: "progressive_carries_per_90", value: 3.51, league: 0.82, decimals: 2 },
        ],
      },
    },
    sequences: { min_events: 3, top: 10, league: { sequences: 72820, shot_share: 9.1, very_dangerous_from: 90 }, index, entries },
  };
})();
