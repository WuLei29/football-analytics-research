/**
 * demo.ts — invented, deterministic data for /demo/laboratorio.
 *
 * Spec: md/DATA_LAB.md. Nothing here reads the database or `public/data/`.
 *
 * The shape is the point, not the numbers. Each match carries `t`, a bag of
 * ADDITIVE ingredients only (counts, sums, histogram bins, never a rate), and
 * the page forms every ratio from the sums of the matches in a sample
 * (`sumTotals`). That is the export model DATA_LAB §5.2 proposes, so the demo
 * also checks that every block of the page can be drawn from sums alone.
 *
 * The invented story: in 2025/26 the team is good in the first half of the
 * season and poor in the second; "Entrenador A" coaches all of 2025/26 and
 * matchdays 1-6 of 2026/27, "Entrenador B" (more direct, presses higher)
 * from matchday 7: a coaching spell that crosses a summer, so a sample can
 * span two seasons.
 */

import type { SequenceAction } from "@/components/viz/SequenceDetail";

export type StateKey = "w" | "d" | "l";
export const STATES: StateKey[] = ["w", "d", "l"];

/**
 * The tipo de jugada, in the tree's order (md/GOLD_PLAYS.md §3): the keys of
 * `gold.plays.play_type`, named by `sequenceKind` in lib/labels.ts. Blocks
 * 1.13 and 2.5 count shots by it (6 Dec 2026; they listed the raw phases).
 */
export const PLAY_TYPES = [
  "penalty",
  "direct_free_kick",
  "corner",
  "free_kick",
  "throw_in",
  "counter_attack",
  "high_regain",
  "direct_long",
  "direct_attack",
  "positional",
  "no_arrival",
] as const;
export type PlayType = (typeof PLAY_TYPES)[number];

/**
 * The six zone × tempo phases of `phases-of-play` §2.1, the keys of
 * `gold.sequence_phase_segments.phase_type`, as a 3 × 2 grid: index
 * 2 · third + tempo (third 0 = own, 1 = middle, 2 = final; tempo 0 =
 * asentada, 3+ passes or carries in the third; 1 = rápida). Fases del juego,
 * never the tipo de jugada (md/GOLD_PLAYS.md §1).
 */
export const PHASE_GRID = ["buildup", "fast_buildup", "midblock", "fast_midblock", "attacking", "fast_attacking"] as const;

/**
 * Block 1.7, the phase Sankey: counts of open-play possessions with 3+
 * actions (the style filter), by link. A possession's tempo in a third is
 * that of its FIRST zone × tempo segment there, so a ball played back to an
 * earlier third is not a second visit and every path runs left to right.
 * Rows of a `…To` table are the tempo it comes from (0 asentada, 1 rápida);
 * columns are where it goes: [asentada, rápida, ends in this third] into the
 * next third, or [shot, no shot] out of the final third.
 */
export interface PhaseFlow {
  /** Starts in its own third, then: */
  ownTo: number[][];
  /** Starts in the middle third (a regain, mostly): [asentada, rápida] there. */
  midStart: number[];
  midTo: number[][];
  /** Starts in the final third: [asentada, rápida] there. */
  finalStart: number[];
  finalTo: number[][];
}

/** The node totals of a `PhaseFlow`: what the Sankey's columns and the 1.7 rows read. */
export function flowNodes(f: PhaseFlow) {
  const sum = (r: number[]) => r.reduce((a, b) => a + b, 0);
  const own = [sum(f.ownTo[0]), sum(f.ownTo[1])];
  const mid = [0, 1].map((k) => f.ownTo[0][k] + f.ownTo[1][k] + f.midStart[k]);
  const fin = [0, 1].map((k) => f.midTo[0][k] + f.midTo[1][k] + f.finalStart[k]);
  return {
    n: sum(own) + sum(f.midStart) + sum(f.finalStart),
    own,
    mid,
    fin,
    midStart: sum(f.midStart),
    finalStart: sum(f.finalStart),
    endOwn: f.ownTo[0][2] + f.ownTo[1][2],
    endMid: f.midTo[0][2] + f.midTo[1][2],
    shot: f.finalTo[0][0] + f.finalTo[1][0],
    noShot: f.finalTo[0][1] + f.finalTo[1][1],
  };
}

export const SP_TYPES = ["corner", "fk_indirect", "fk_direct", "throw_box", "penalty"] as const;
export type SpType = (typeof SP_TYPES)[number];

/**
 * Where a corner's delivery ends: ten zones aligned to the box markings
 * (md/DATA_LAB.md §4.4, agreed 16 Dec 2026). "Near" and "far" are relative
 * to the corner it is taken from, so the near post is always the taker's.
 * Geometry in `CORNER_ZONE_RECT`.
 */
export const CORNER_ZONES = [
  "short", "near_side", "six_near", "six_far", "spot_near", "spot_far", "edge", "far_side", "rechace", "far_out",
] as const;
export type CornerZone = (typeof CORNER_ZONES)[number];
export type CornerSide = "left" | "right";
export type Swing = "in" | "out";

/**
 * Each zone as a rectangle in the corner's NEAR frame: `u` metres across
 * from the touchline the corner is taken on, `d` metres out from the goal
 * line. Box 13.84-54.16 across and 16.5 deep, six-yard box 24.84-43.16 and
 * 5.5, penalty spot at 11 (pitch-guide). The outer zones stop at `d` = 30,
 * the bottom of the drawing.
 */
export const CORNER_ZONE_RECT: Record<CornerZone, { u0: number; u1: number; d0: number; d1: number }> = {
  short: { u0: 0, u1: 13.84, d0: 0, d1: 30 },
  near_side: { u0: 13.84, u1: 24.84, d0: 0, d1: 16.5 },
  six_near: { u0: 24.84, u1: 34, d0: 0, d1: 5.5 },
  six_far: { u0: 34, u1: 43.16, d0: 0, d1: 5.5 },
  spot_near: { u0: 24.84, u1: 34, d0: 5.5, d1: 11 },
  spot_far: { u0: 34, u1: 43.16, d0: 5.5, d1: 11 },
  edge: { u0: 24.84, u1: 43.16, d0: 11, d1: 16.5 },
  far_side: { u0: 43.16, u1: 54.16, d0: 0, d1: 16.5 },
  rechace: { u0: 13.84, u1: 54.16, d0: 16.5, d1: 30 },
  far_out: { u0: 54.16, u1: 68, d0: 0, d1: 30 },
};

/** The zone of a delivery's end point, given in the near frame. */
export function cornerZoneOf(u: number, d: number): CornerZone {
  if (u < 13.84) return "short";
  if (u > 54.16) return "far_out";
  if (d > 16.5) return "rechace";
  if (u < 24.84) return "near_side";
  if (u > 43.16) return "far_side";
  if (d > 11) return "edge";
  const near = u < 34;
  if (d > 5.5) return near ? "spot_near" : "spot_far";
  return near ? "six_near" : "six_far";
}

/**
 * A pitch point (attacking frame of the team that takes the set piece) in
 * the near frame of a corner taken from `side`. From the attacker's view a
 * corner from the LEFT is taken at high y (low y is the right flank).
 */
export function nearFrame(side: CornerSide, x: number, y: number): { u: number; d: number } {
  return { u: side === "left" ? 68 - y : y, d: 105 - x };
}

/** The inverse of `nearFrame`: back to pitch metres. */
export function fromNearFrame(side: CornerSide, u: number, d: number): { x: number; y: number } {
  return { x: 105 - d, y: side === "left" ? 68 - u : u };
}

/**
 * One set piece, as the explorer (block 4.7) and the corner blocks (4.3,
 * 4.6) read it. Not additive, so it lives beside `t`, like `net`: the real
 * export ships one row per set-piece play (`gold.plays` with play_type in
 * corner / free_kick / direct_free_kick / throw_in / penalty), with its
 * chain. xG, shots and goals are the whole play's, until the opponent has
 * the ball (`gold.plays.xg`, decision of 16 Dec 2026): that includes its
 * segunda jugada, which block 4.5 also shows on its own.
 */
export interface SpPlay {
  id: string;
  type: SpType;
  /** Taken by the team (`true`) or by the opponent against it. */
  f: boolean;
  minute: number;
  second: number;
  /** Corners only: which corner, from the taking team's view. */
  side: CornerSide | null;
  /** Corners only: Opta Q223 (in) / Q224 (out). Null on a short corner or an untagged one. */
  swing: Swing | null;
  /** Corners only: where the delivery ended. */
  zone: CornerZone | null;
  /** Who took it, and the first player of the taking team on the ball after it (null: the opponent got there first). */
  taker: string;
  contact: string | null;
  shots: number;
  xg: number;
  goals: number;
  /** `gold.sequences.outcome` key of the play's last chain. */
  outcome: string;
  end_action: string | null;
  duration: number;
  xt: number;
  vaep: number;
  /** In the taking team's attacking frame (an opponent's corner attacks x = 105 too). */
  actions: SequenceAction[];
}

/** Seconds bins shared by the regain-to-shot and to-the-box histograms. */
export const SEC_EDGES = [0, 5, 10, 15, 20, 30, 45];
/** Pass-length bins, 5 m each; the last is 35 m and over (capped at 50). */
export const LEN_EDGES = [0, 5, 10, 15, 20, 25, 30, 35, 50];
/** Time-to-regain bins after a loss (the first is the counter-press window). */
export const REGAIN_EDGES = [0, 5, 10, 20, 40];

interface StateBase {
  min: number;
  xg: number;
  xga: number;
  shots: number;
  possSec: number;
  clockSec: number;
  tiltF: number;
  tiltA: number;
  ppdaP: number;
  ppdaA: number;
  lineSum: number;
  lineN: number;
  dirM: number;
  dirSec: number;
}

/** What the sample did while at one scoreline (chapter Marcador). All of it adds. */
export interface StateTotals extends StateBase {
  /** Block 5.7: possessions of 3+ actions, the sum of their start x, and those reaching the final third. */
  seqN: number;
  startXSum: number;
  f3N: number;
  /** Block 5.7: passes, and those of 30 m or longer. */
  passN: number;
  longN: number;
  /** Block 5.10: shots by tipo de jugada, `PLAY_TYPES` order; over the three states they sum to `playTypeShots`. */
  playShots: number[];
  /** Block 5.11: `zDef` and `zRecov` cut by state; zone by zone the three states sum to the whole. */
  zDef: number[];
  zRecov: number[];
  clearances: number;
}

/** Everything a match contributes to a sample. All of it adds. */
export interface Totals {
  matches: number;
  minutes: number;
  pts: number;
  xp: number;
  gf: number;
  ga: number;
  xg: number;
  xga: number;
  wins: number;
  draws: number;
  losses: number;
  homeM: number;
  homePts: number;
  homeXgd: number;
  awayM: number;
  awayPts: number;
  awayXgd: number;
  possSec: number;
  oppPossSec: number;
  passes: number;
  passesCompleted: number;
  len: { short: number; medium: number; long: number };
  dir: { forward: number; sideways: number; backward: number };
  lenBins: number[];
  /** Completed passes by length / direction bucket (block 1.2's accuracy bars). */
  lenCompleted: { short: number; medium: number; long: number };
  dirCompleted: { forward: number; sideways: number; backward: number };
  switches: number;
  prog: number;
  crosses: number;
  throughBalls: number;
  opPoss: number;
  opPasses: number;
  f3Touches: number;
  f3TouchesOpp: number;
  seqDistance: number;
  seqProgression: number;
  directPoss: number;
  directProgM: number;
  directSec: number;
  regainShotBins: number[];
  boxSecBins: number[];
  entries: { short: number; long: number; carry: number };
  entriesShot: number;
  entriesXg: number;
  entryCh: number[];
  entryChShot: number[];
  /** Entries whose possession ends in a shot, by the action that entered. */
  entriesShotBy: { short: number; long: number; carry: number };
  boxEntries: { pass: number; cross: number; carry: number };
  boxEntriesShot: { pass: number; cross: number; carry: number };
  /** Open-play possessions (any length) and those with a direct-long-play phase. */
  opSeqs: number;
  directLongSeqs: number;
  /** Goal kicks, and those ending before x = 35 m. */
  goalKicks: number;
  goalKicksShort: number;
  buildup: { starts: number; mid: number; final: number; shot: number };
  /** Block 1.7: the links of the phase Sankey (fases del juego). */
  flow: PhaseFlow;
  /** Block 1.15: seconds of possession in each zone × tempo phase, `PHASE_GRID` order. */
  phaseSec: number[];
  /**
   * Block 1.15, second grid: per phase (`PHASE_GRID` order) the possessions
   * that pass through it (their first visit to that third, as in the
   * Sankey), those that end in a shot, and the xG of those shots. A
   * possession counts in every phase it passes through.
   */
  phaseVia: { n: number[]; shot: number[]; xg: number[] };
  buildMidCh: number[];
  buildF3Ch: number[];
  playTypeShots: number[];
  playTypeXg: number[];
  oppPlayTypeShots: number[];
  oppPlayTypeXg: number[];
  ppdaPasses: number;
  ppdaActs: number;
  lineSum: number;
  lineN: number;
  cbBins: number[];
  offsideSum: number;
  offsideN: number;
  highTO: number;
  highTOShots: number;
  shotsAg: number;
  boxEntriesAg: number;
  oppBuildEnded: number;
  aerialW: number;
  aerialL: number;
  tackles: number;
  tacklesW: number;
  clearances: number;
  blocks: number;
  counters: number;
  counterXg: number;
  highTrans: number;
  highTransXg: number;
  turnovers: number;
  regainBins: number[];
  oppXgAfterLoss: number;
  oppCounters: number;
  oppCounterXg: number;
  regains: number;
  regainsForward: number;
  regainOutcome: { shot: number; entry: number; kept: number; lost: number };
  /** Per SP_TYPES: [taken, shots, xg, goals, conceded, shots against, xg against, goals against]. */
  sp: number[][];
  spSecondXg: number;
  spSecondXgA: number;
  zPass: number[];
  /** zPass split by length (short, medium, long) and direction (forward, sideways, backward); each set sums to zPass zone by zone. */
  zPassLen: number[][];
  zPassDir: number[][];
  /** Progressive passes by origin zone (a subset of zPass). */
  zPassProg: number[];
  zRecov: number[];
  /** Defensive actions (broad set: tackle, interception, clearance, blocked pass, recovery) by zone. Zones 1-3 (first strip, channels 1-3) are exactly the own box. */
  zDef: number[];
  /** Won possessions whose first pass is 30 m or longer. */
  regainsLong: number;
  /** Open-play losses won back within 5 m of the loss point and 10 s. */
  lossesNear: number;
  zLoss: number[];
  st: Record<StateKey, StateTotals>;
  led: number;
  leadKept: number;
  trailed: number;
  recovered: number;
  ptsDroppedWinning: number;
  ptsGainedLosing: number;
  leadMinutes: number;
  leadSpells: number;
  minAdv: number;
  minDis: number;
  xgdAdv: number;
  xgdDis: number;
  goalBandsF: number[];
  goalBandsA: number[];
  xgBandsF: number[];
  xgBandsA: number[];
}

export interface LabMatch {
  id: string;
  season: string;
  md: number;
  date: string;
  opp: string;
  home: boolean;
  gf: number;
  ga: number;
  xg: number;
  xga: number;
  pts: number;
  xp: number;
  /** Minute of each goal; `f` = scored by the team. */
  goals: { m: number; f: boolean }[];
  /** The match's mean defensive-action x (was block 2.2's per-match strip, removed 16 Nov 2026; kept for a later per-match view). */
  line: number;
  /** Block 1.6: the slot network of this match. Not in `t`: it only sums over matches in the same formation. */
  net: SlotNet;
  /** Every set piece of the match, both teams: blocks 4.3, 4.6 and the explorer 4.7. Agrees with `t.sp`. */
  setPieces: SpPlay[];
  t: Totals;
}

/**
 * One match's pass network by formation slot, never by player: the mean
 * position of each slot's touches (team frame, low y = right flank), its
 * touches, the passes along each edge of the formation's edge list, and how
 * many of the starting XI changed from the club's previous league match.
 */
export interface SlotNet {
  formation: string;
  x: number[];
  y: number[];
  touches: number[];
  pairs: number[];
  changes: number;
}

/**
 * The two invented systems: Entrenador A plays 4-2-3-1, Entrenador B 4-3-3.
 * `slots` are the roles in Spanish abbreviation; `base` the mean positions;
 * `edges` [slot, slot, completed passes per match]. Receiver is inferred
 * (gold.pass_receptions), so an edge is "passes from one slot whose next
 * same-team action is by the other", both directions summed.
 */
export const FORMATIONS: Record<string, { slots: string[]; base: [number, number][]; edges: [number, number, number][] }> = {
  "4-2-3-1": {
    slots: ["POR", "LD", "DFC", "DFC", "LI", "MCD", "MCD", "ED", "MP", "EI", "DC"],
    base: [[8, 34], [42, 10], [26, 24], [26, 44], [42, 58], [44, 28], [44, 41], [68, 11], [64, 34], [68, 57], [80, 35]],
    edges: [[0, 2, 4], [0, 3, 4], [2, 3, 9], [1, 2, 7], [3, 4, 7], [2, 5, 7], [3, 6, 7], [5, 6, 6], [1, 5, 5], [4, 6, 5], [1, 7, 9], [4, 9, 9],
      [5, 8, 6], [6, 8, 6], [7, 8, 5], [8, 9, 5], [8, 10, 5], [7, 10, 3], [9, 10, 3], [0, 1, 2], [0, 4, 2], [5, 7, 4], [6, 9, 4]],
  },
  "4-3-3": {
    slots: ["POR", "LD", "DFC", "DFC", "LI", "MCD", "MC", "MC", "ED", "DC", "EI"],
    base: [[10, 34], [48, 9], [30, 23], [30, 45], [48, 59], [48, 34], [60, 24], [60, 45], [78, 10], [86, 34], [78, 58]],
    edges: [[0, 2, 5], [0, 3, 5], [2, 3, 7], [1, 2, 6], [3, 4, 6], [2, 5, 7], [3, 5, 7], [5, 6, 6], [5, 7, 6], [1, 6, 6], [4, 7, 6],
      [1, 8, 8], [4, 10, 8], [6, 8, 6], [7, 10, 6], [6, 9, 3], [7, 9, 3], [8, 9, 4], [10, 9, 4], [0, 1, 3], [0, 4, 3]],
  },
};

/** A point in the club's calendar: season slug and matchday. */
export interface MatchRef {
  season: string;
  md: number;
}

/** DATA_LAB §2.2: hand-authored periods. They may span seasons (a coach). */
export interface NamedPeriod {
  label: string;
  from: MatchRef;
  to: MatchRef;
}

export const SEASONS = [
  { slug: "2025-26", label: "2025/26" },
  { slug: "2026-27", label: "2026/27" },
];

/** DATA_LAB §2.2: hand-authored periods, shown as presets of the match list.
    Entrenador A coaches the whole of 2025/26 and the first six of 2026/27,
    the shape of a real coaching spell that crosses a summer. */
export const NAMED_PERIODS: NamedPeriod[] = [
  { label: "Con Entrenador A", from: { season: "2025-26", md: 1 }, to: { season: "2026-27", md: 6 } },
  { label: "Con Entrenador B", from: { season: "2026-27", md: 7 }, to: { season: "2026-27", md: 12 } },
];

export const MATCH_LENGTH = 94;

// ─── deterministic randomness ───────────────────────────────────────────────

function mulberry32(seed: number) {
  let a = seed;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

type Rng = () => number;

function normal(rng: Rng, mean = 0, sd = 1): number {
  const u = Math.max(rng(), 1e-9);
  const v = rng();
  return mean + sd * Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
}

function poisson(rng: Rng, lambda: number): number {
  const l = Math.exp(-lambda);
  let k = 0;
  let p = 1;
  do {
    k++;
    p *= rng();
  } while (p > l);
  return k - 1;
}

const pos = (v: number, floor = 0) => Math.max(floor, v);
const r1 = (v: number) => Math.round(v * 100) / 100;

/** Split a total over weights, rounding each part. */
function split(total: number, weights: number[], round = true): number[] {
  const s = weights.reduce((a, b) => a + b, 0);
  return weights.map((w) => (round ? Math.round((total * w) / s) : (total * w) / s));
}

function jitter(rng: Rng, weights: number[], amount = 0.15): number[] {
  return weights.map((w) => w * (1 + normal(rng, 0, amount)) + 1e-6).map((w) => Math.max(w, 1e-6));
}

function poissonPmf(lambda: number, k: number): number {
  let f = 1;
  for (let i = 2; i <= k; i++) f *= i;
  return (Math.exp(-lambda) * lambda ** k) / f;
}

/** Expected points from the two xG totals (the real build uses per-shot xG). */
function expectedPoints(xg: number, xga: number): number {
  let w = 0;
  let d = 0;
  for (let i = 0; i <= 10; i++) {
    for (let j = 0; j <= 10; j++) {
      const p = poissonPmf(xg, i) * poissonPmf(xga, j);
      if (i > j) w += p;
      else if (i === j) d += p;
    }
  }
  return 3 * w + d;
}

function zonePattern(rng: Rng, strips: number[], channels: number[], total: number): number[] {
  const out: number[] = [];
  for (let i = 0; i < 30; i++) {
    const s = strips[Math.floor(i / 5)];
    const c = channels[i % 5];
    out.push(s * c * (1 + normal(rng, 0, 0.12)));
  }
  return split(total, out.map((v) => Math.max(v, 1e-6)));
}

/**
 * Split each zone's count over types so that BOTH margins hold: the zone
 * totals and the type totals (iterative proportional fitting from a prior).
 * Returns one 30-zone map per type.
 */
function rake(zone: number[], typeTotals: number[], prior: (zone: number, type: number) => number): number[][] {
  const m = typeTotals.map((_, k) => zone.map((_, i) => Math.max(prior(i, k), 1e-6)));
  for (let it = 0; it < 40; it++) {
    m.forEach((row, k) => {
      const s = row.reduce((a, b) => a + b, 0) || 1;
      row.forEach((v, i) => (row[i] = (v * typeTotals[k]) / s));
    });
    zone.forEach((z, i) => {
      const s = m.reduce((a, row) => a + row[i], 0) || 1;
      m.forEach((row) => (row[i] = (row[i] * z) / s));
    });
  }
  return m;
}

function binsFromNormal(rng: Rng, edges: number[], mean: number, sd: number, n: number): number[] {
  const bins = new Array(edges.length - 1).fill(0);
  for (let i = 0; i < n; i++) {
    const v = normal(rng, mean, sd);
    let b = edges.findIndex((e, k) => k > 0 && v < e) - 1;
    if (b < 0) b = v < edges[0] ? 0 : bins.length - 1;
    bins[b] += 1;
  }
  return bins;
}

// ─── a match cut by scoreline (blocks 5.7, 5.10, 5.11; 22 Dec 2026) ─────────

/**
 * How play leans at each scoreline, relative to level: the measured La Liga
 * 2025/26 pattern (`LEAGUE_BY_STATE`), a little stronger when ahead, as the
 * real Espanyol of that season was. By tipo de jugada in `PLAY_TYPES` order;
 * defensive actions by strip, own goal first.
 */
const STATE_LEAN: Record<StateKey, { play: number[]; def: number[]; defVol: number; recVol: number; clear: number; start: number; f3: number; long: number }> = {
  w: { play: [0.7, 0.8, 0.8, 0.75, 0.4, 2, 1.1, 1.5, 1.1, 0.9, 1.3], def: [1.4, 1.1, 0.85, 0.75, 0.7, 0.8], defVol: 1.12, recVol: 0.88, clear: 1.8, start: -3.8, f3: -0.045, long: 1.22 },
  d: { play: [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1], def: [1, 1, 1, 1, 1, 1], defVol: 1, recVol: 1, clear: 1, start: 0, f3: 0, long: 1 },
  l: { play: [0.85, 1, 1.2, 1.05, 0.6, 0.65, 0.95, 0.7, 0.95, 1.1, 0.35], def: [0.75, 1, 1.08, 1.15, 1.3, 1.15], defVol: 0.85, recVol: 0.99, clear: 0.6, start: 2.8, f3: 0.055, long: 0.92 },
};

type Whole = Pick<Totals, "passes" | "opPoss" | "clearances" | "playTypeShots" | "zDef" | "zRecov"> & { st: Record<StateKey, StateBase> };

function cutByState(t: Whole, style: number, longShare: number, rng: Rng): Record<StateKey, StateTotals> {
  const shareOf = (s: StateKey) => t.st[s].min / MATCH_LENGTH;
  const total = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
  /** `sum` over the three states by minutes × lean. */
  const over = (sum: number, lean: (s: StateKey) => number) => split(sum, STATES.map((s) => shareOf(s) * lean(s)), false);
  const lean = STATES.map((s) => STATE_LEAN[s]);
  const strip = (i: number) => Math.floor(i / 5);
  const play = rake(t.playTypeShots, over(total(t.playTypeShots), (s) => t.st[s].shots / Math.max(shareOf(s), 1e-9)), (i, k) => lean[k].play[i]);
  const zDef = rake(t.zDef, over(total(t.zDef), (s) => STATE_LEAN[s].defVol), (i, k) => lean[k].def[strip(i)] * (i >= 1 && i <= 3 ? lean[k].def[0] : 1));
  const zRecov = rake(t.zRecov, over(total(t.zRecov), (s) => STATE_LEAN[s].recVol), (i, k) => Math.sqrt(lean[k].def[strip(i)]));
  const clearances = over(t.clearances, (s) => STATE_LEAN[s].clear);
  return Object.fromEntries(STATES.map((s, k) => {
    const seqN = t.opPoss * shareOf(s);
    const passN = t.passes * shareOf(s);
    return [s, {
      ...t.st[s],
      seqN,
      startXSum: seqN * (41.8 + 1.5 * style + lean[k].start + normal(rng, 0, 1.2)),
      f3N: seqN * Math.min(0.9, pos(0.6 + 0.03 * style + lean[k].f3 + normal(rng, 0, 0.03))),
      passN,
      longN: passN * pos(longShare + 0.015) * lean[k].long,
      playShots: play[k],
      zDef: zDef[k],
      zRecov: zRecov[k],
      clearances: clearances[k],
    }];
  })) as Record<StateKey, StateTotals>;
}

// ─── one match ──────────────────────────────────────────────────────────────

const OPPONENTS = [
  "Barcelona", "Real Madrid", "Atlético", "Athletic", "Villarreal", "Betis", "Real Sociedad",
  "Sevilla", "Valencia", "Girona", "Celta", "Osasuna", "Getafe", "Mallorca", "Rayo",
  "Alavés", "Levante", "Elche", "Oviedo",
];

/** Crest file of each club (`public/brand/crests/{abbr}.png`). */
export const CLUB_ABBR: Record<string, string> = {
  Espanyol: "esp", Barcelona: "bar", "Real Madrid": "rma", Atlético: "atm", Athletic: "ath", Villarreal: "vil",
  Betis: "bet", "Real Sociedad": "rso", Sevilla: "sev", Valencia: "val", Girona: "gir", Celta: "cel",
  Osasuna: "osa", Getafe: "get", Mallorca: "mll", Rayo: "ray", Alavés: "ala", Levante: "lev", Elche: "elc", Oviedo: "ovi",
};

export const crestHref = (club: string) => `/brand/crests/${CLUB_ABBR[club] ?? "esp"}.png`;

function makeMatch(season: string, md: number, form: number, style: number, home: boolean, opp: string, start: string, rng: Rng): LabMatch {
  const f = form + normal(rng, 0, 0.35);
  const ha = home ? 0.12 : -0.12;
  const xg = r1(pos(1.2 + 0.45 * f + ha + normal(rng, 0, 0.3), 0.15));
  const xga = r1(pos(1.35 - 0.4 * f - ha + normal(rng, 0, 0.3), 0.15));
  // Goals track xG more tightly than real football does, so the invented
  // story (good first half, poor second) reads in the points as well.
  const gf = Math.max(0, Math.round(xg + normal(rng, 0, 0.55)));
  const ga = Math.max(0, Math.round(xga + normal(rng, 0, 0.55)));
  const pts = gf > ga ? 3 : gf === ga ? 1 : 0;
  const xp = expectedPoints(xg, xga);

  // Goals on the clock, then the state segments between them.
  const goals = [
    ...Array.from({ length: gf }, () => ({ m: 1 + Math.floor(rng() * 92), f: true })),
    ...Array.from({ length: ga }, () => ({ m: 1 + Math.floor(rng() * 92), f: false })),
  ].sort((a, b) => a.m - b.m);
  const stMin: Record<StateKey, number> = { w: 0, d: 0, l: 0 };
  let g = 0;
  let prev = 0;
  let wasWinning = false;
  let led = 0;
  let trailed = 0;
  let leadSpells = 0;
  const stateOf = (diff: number): StateKey => (diff > 0 ? "w" : diff < 0 ? "l" : "d");
  for (const goal of [...goals, { m: MATCH_LENGTH, f: true, end: true }]) {
    const s = stateOf(g);
    stMin[s] += goal.m - prev;
    prev = goal.m;
    if ("end" in goal) break;
    g += goal.f ? 1 : -1;
    if (g > 0 && !wasWinning) leadSpells++;
    wasWinning = g > 0;
    if (g > 0) led = 1;
    if (g < 0) trailed = 1;
  }

  const p = Math.min(0.68, Math.max(0.28, 0.44 - 0.07 * style + 0.03 * f + normal(rng, 0, 0.03)));
  const passes = Math.round(pos(400 * (p / 0.44) * (1 - 0.1 * style) + normal(rng, 0, 25), 180));
  const longShare = 0.11 + 0.05 * style + normal(rng, 0, 0.01);
  const [lShort, lMed] = [0.52 - 0.04 * style, 0.37];
  const len = split(passes, [lShort, lMed, longShare]);
  const fwdShare = 0.37 + 0.05 * style;
  const dir = split(passes, [fwdShare, 1 - fwdShare - 0.17, 0.17]);
  const lenBins = split(passes, jitter(rng, [0.1, 0.21, 0.21 - 0.02 * style, 0.15, 0.1, 0.08, 0.06, 0.09 + 0.05 * style], 0.08));
  const opPoss = Math.round(pos(46 + normal(rng, 0, 4), 25));
  const opPasses = Math.round(opPoss * pos(4.7 - 1.1 * style + normal(rng, 0, 0.3), 2));
  const f3Touches = Math.round(pos(98 + 28 * f + normal(rng, 0, 10), 40));
  const f3TouchesOpp = Math.round(pos(108 - 24 * f + normal(rng, 0, 10), 40));
  const directPoss = Math.round(pos(21 + 4 * style + normal(rng, 0, 3), 6));
  const directProgM = directPoss * pos(34 + normal(rng, 0, 3), 22);
  const directSec = directProgM / pos(1.5 + 0.35 * style + normal(rng, 0, 0.12), 0.8);
  const seqDistance = passes * 17;
  const seqProgression = seqDistance * pos(0.26 + 0.07 * style + normal(rng, 0, 0.02), 0.1);

  const entriesN = Math.round(pos(37 + 8 * f + normal(rng, 0, 4), 12));
  const entries = split(entriesN, [0.56 - 0.13 * style, 0.18 + 0.1 * style, 0.26 + 0.03 * style]);
  const entryCh = split(entriesN, jitter(rng, [0.25, 0.17, 0.19, 0.16, 0.23]));
  const entryChShot = entryCh.map((n, i) => Math.round(n * pos([0.1, 0.16, 0.2, 0.15, 0.09][i] + 0.03 * f, 0.02)));
  const entriesShot = entryChShot.reduce((a, b) => a + b, 0);
  const boxEntries = { pass: Math.round(pos(9 + 2 * f + normal(rng, 0, 2))), cross: Math.round(pos(5 - style + normal(rng, 0, 1.5))), carry: Math.round(pos(3 + normal(rng, 0, 1))) };

  const starts = Math.round(pos(28 - 4 * style + normal(rng, 0, 3), 8));
  const mid = Math.round(starts * pos(0.6 + 0.05 * style + normal(rng, 0, 0.05), 0.2));
  const fin = Math.round(mid * pos(0.45 + 0.05 * f + normal(rng, 0, 0.05), 0.1));
  const bShot = Math.round(fin * pos(0.25 + normal(rng, 0, 0.06), 0));
  const buildMidCh = split(mid, jitter(rng, [0.27, 0.18, 0.14, 0.16, 0.25]));
  const buildF3Ch = split(fin, jitter(rng, [0.3, 0.17, 0.12, 0.15, 0.26]));

  const shotsN = Math.round(xg / 0.105);
  // Shares of shots and xG per shot by tipo de jugada, PLAY_TYPES order: the
  // measured La Liga 2025/26 values (GOLD_PLAYS.md §6), a direct style moving
  // shots from positional play to direct attacks, counters and long balls.
  const playW = [0.015, 0.029, 0.166, 0.043, 0.02, 0.032 + 0.02 * style, 0.072, 0.037 + 0.02 * style, 0.266 + 0.05 * style, 0.314 - 0.09 * style, 0.008];
  const xgPerShot = [0.76, 0.067, 0.091, 0.089, 0.082, 0.117, 0.088, 0.1, 0.096, 0.102, 0.012];
  const playTypeShots = split(shotsN, jitter(rng, playW, 0.3));
  const playTypeXg = playTypeShots.map((s, i) => r1(s * xgPerShot[i] * (1 + normal(rng, 0, 0.2))));
  const shotsAg = Math.round(xga / 0.11);
  const oppPlayTypeShots = split(shotsAg, jitter(rng, [0.015, 0.029, 0.166, 0.043, 0.02, 0.04 + 0.015 * style, 0.072, 0.037, 0.266, 0.304, 0.008], 0.3));
  const oppPlayTypeXg = oppPlayTypeShots.map((s, i) => r1(s * xgPerShot[i] * (1 + normal(rng, 0, 0.2))));

  const lineMean = 38 + 1.5 * f + 3.5 * style + normal(rng, 0, 1.5);
  const lineN = Math.round(pos(92 + normal(rng, 0, 8), 50));
  const cbBins = binsFromNormal(rng, Array.from({ length: 22 }, (_, i) => i * 5), lineMean - 12, 8, 38);
  const ppdaPasses = Math.round(pos(150 * ((1 - p) / 0.56) + normal(rng, 0, 12), 60));
  const ppdaActs = Math.round(ppdaPasses / pos(11.5 - 2.5 * style - f + normal(rng, 0, 1), 5));

  const turnovers = Math.round(pos(47 + 3 * style + normal(rng, 0, 4), 25));
  const regainBins = split(turnovers, jitter(rng, [0.15 + 0.06 * style, 0.22 + 0.03 * style, 0.31, 0.32 - 0.09 * style], 0.1));
  const regains = Math.round(pos(49 + 4 * style + normal(rng, 0, 4), 25));
  const rShot = Math.round(pos(3 + 1.2 * style + normal(rng, 0, 1)));
  const rEntry = Math.round(pos(9 + 2 * style + normal(rng, 0, 2)));
  const rKept = Math.round(pos(19 - 3 * style + normal(rng, 0, 3)));
  const counters = Math.round(pos(3 + 1.3 * style + normal(rng, 0, 1)));
  const highTrans = Math.round(pos(2 + 1.5 * style + normal(rng, 0, 1)));

  const sp = SP_TYPES.map((type, i) => {
    const n = [5.2, 7, 1.2, 2.4, 0.15][i];
    const xpS = [0.075, 0.08, 0.06, 0.07, 0.79][i];
    const shotRate = [0.32, 0.18, 1, 0.22, 1][i];
    const taken = type === "penalty" ? (rng() < 0.15 ? 1 : 0) : Math.round(pos(n + normal(rng, 0, n * 0.3)));
    const conceded = type === "penalty" ? (rng() < 0.13 ? 1 : 0) : Math.round(pos(n * 1.05 + normal(rng, 0, n * 0.3)));
    const shots = Math.round(taken * shotRate);
    const shotsA = Math.round(conceded * shotRate * 1.05);
    const sxg = r1(shots * xpS * (1 + normal(rng, 0, 0.25)));
    const sxgA = r1(shotsA * xpS * 1.1 * (1 + normal(rng, 0, 0.25)));
    return [taken, shots, pos(sxg), Math.min(shots, poisson(rng, pos(sxg))), conceded, shotsA, pos(sxgA), Math.min(shotsA, poisson(rng, pos(sxgA)))];
  });
  // The old five-cell corner split (replaced by `setPieces`, 16 Dec 2026)
  // drew these two; they stay so every number after them keeps its value.
  jitter(rng, [0.3, 0.27, 0.2, 0.08, 0.15], 0.25);
  jitter(rng, [0.33, 0.25, 0.2, 0.08, 0.14], 0.25);

  const stMult = { w: [0.8, 1.2, -0.06], d: [1, 1, 0], l: [1.25, 0.85, 0.07] } as const;
  const st = Object.fromEntries(
    STATES.map((s) => {
      const share = stMin[s] / MATCH_LENGTH;
      const [mf, ma, dp] = stMult[s];
      const sx = xg * share * mf;
      return [
        s,
        {
          min: stMin[s],
          xg: sx,
          xga: xga * share * ma,
          shots: sx / 0.105,
          possSec: (p + dp) * stMin[s] * 60,
          clockSec: stMin[s] * 60,
          tiltF: f3Touches * share * (1 + dp * 2),
          tiltA: f3TouchesOpp * share * (1 - dp * 2),
          ppdaP: ppdaPasses * share * (1 - dp),
          ppdaA: ppdaActs * share * (1 - dp * 3),
          lineSum: (lineMean + dp * 40) * lineN * share,
          lineN: lineN * share,
          dirM: directProgM * share,
          dirSec: directSec * share * (1 + dp),
        },
      ];
    }),
  ) as Record<StateKey, StateBase>;

  const red = rng() < 0.12 ? (rng() < 0.5 ? 1 : -1) : 0;
  const redMin = red ? Math.round(10 + rng() * 40) : 0;
  const bands = (list: number[]) => {
    const out = [0, 0, 0, 0, 0, 0];
    for (const m of list) out[Math.min(5, Math.floor((m - 1) / 15))] += 1;
    return out;
  };

  // ── review of 16 Nov 2026: new ingredients, from their OWN random stream
  // so every number drawn above stays exactly as it was. ──────────────────
  const rng2 = mulberry32(104729 * (season === "2025-26" ? 1 : 2) + 7919 * md);
  const passesCompleted = Math.round(passes * (0.81 - 0.04 * style + 0.01 * f));
  const fitTo = (counts: number[], rates: number[], total: number) => split(total, counts.map((n, k) => n * rates[k] * (1 + normal(rng2, 0, 0.02))));
  const lenDone = fitTo(len, [0.91, 0.8, 0.5 - 0.05 * style], passesCompleted);
  const dirDone = fitTo(dir, [0.66 - 0.04 * style, 0.9, 0.95], passesCompleted);
  const entriesShotBy = split(entriesShot, entries.map((n, k) => n * [0.17, 0.09, 0.15][k] * (1 + normal(rng2, 0, 0.15)) + 1e-6));
  const boxEntriesShot = {
    pass: Math.min(boxEntries.pass, Math.round(boxEntries.pass * pos(0.36 + normal(rng2, 0, 0.06)))),
    cross: Math.min(boxEntries.cross, Math.round(boxEntries.cross * pos(0.2 + normal(rng2, 0, 0.05)))),
    carry: Math.min(boxEntries.carry, Math.round(boxEntries.carry * pos(0.42 + normal(rng2, 0, 0.08)))),
  };
  const opSeqs = Math.round(pos(96 + normal(rng2, 0, 6), 50));
  const directLongSeqs = Math.round(opSeqs * pos(0.12 + 0.05 * style + normal(rng2, 0, 0.015), 0.02));
  const goalKicks = Math.round(pos(8 - 2 * f + normal(rng2, 0, 2), 2));
  const goalKicksShort = Math.round(goalKicks * Math.min(0.95, Math.max(0.05, 0.6 - 0.3 * style + normal(rng2, 0, 0.1))));
  const formation = season === "2026-27" && md >= 7 ? "4-3-3" : "4-2-3-1";
  const fm = FORMATIONS[formation];
  const scale = passes / 430;
  const wide = (k: number) => (fm.slots[k] === "ED" || fm.slots[k] === "EI" || fm.slots[k] === "LD" || fm.slots[k] === "LI");
  const net: SlotNet = {
    formation,
    x: fm.base.map(([bx], k) => bx + (k === 0 ? 0 : 3 * style + 1.5 * f) + normal(rng2, 0, k === 0 ? 1.5 : wide(k) ? 4 : 3)),
    y: fm.base.map(([, by], k) => by + normal(rng2, 0, k === 0 ? 1 : wide(k) ? 3.5 : 2.5)),
    touches: fm.base.map((_, k) => Math.round(pos([38, 55, 60, 60, 55, 66, 62, 46, 50, 46, 30][k] * scale * (1 + normal(rng2, 0, 0.15)), 5))),
    pairs: fm.edges.map(([, , w]) => Math.round(pos(w * scale * (1 + normal(rng2, 0, 0.3))))),
    changes: Math.max(0, Math.round(normal(rng2, 1.6, 1.1))) + (md === 1 ? 2 : 0) + (formation === "4-3-3" && md === 7 ? 3 : 0),
  };

  // The original literal, untouched (its draws on `rng` keep their order);
  // the new fields are added after it.
  const core = {
    matches: 1,
    minutes: MATCH_LENGTH,
    pts, xp, gf, ga, xg, xga,
    wins: pts === 3 ? 1 : 0,
    draws: pts === 1 ? 1 : 0,
    losses: pts === 0 ? 1 : 0,
    homeM: home ? 1 : 0,
    homePts: home ? pts : 0,
    homeXgd: home ? xg - xga : 0,
    awayM: home ? 0 : 1,
    awayPts: home ? 0 : pts,
    awayXgd: home ? 0 : xg - xga,
    possSec: p * MATCH_LENGTH * 60,
    oppPossSec: (1 - p) * MATCH_LENGTH * 60,
    passes,
    passesCompleted: Math.round(passes * (0.81 - 0.04 * style + 0.01 * f)),
    len: { short: len[0], medium: len[1], long: len[2] },
    dir: { forward: dir[0], sideways: dir[1], backward: dir[2] },
    lenBins,
    switches: Math.round(pos(7 + normal(rng, 0, 2))),
    prog: Math.round(pos(33 + 4 * f + normal(rng, 0, 4))),
    crosses: Math.round(pos(15 - 2 * style + normal(rng, 0, 3))),
    throughBalls: Math.round(pos(1.5 + style + normal(rng, 0, 1))),
    opPoss, opPasses, f3Touches, f3TouchesOpp, seqDistance, seqProgression,
    directPoss, directProgM, directSec,
    regainShotBins: binsFromNormal(rng, SEC_EDGES, 13 - 3 * style, 7, Math.round(pos(4 + style + normal(rng, 0, 1), 1))),
    boxSecBins: binsFromNormal(rng, SEC_EDGES, 17 - 4 * style, 8, Math.round(pos(9 + normal(rng, 0, 2), 2))),
    entries: { short: entries[0], long: entries[1], carry: entries[2] },
    entriesShot,
    entriesXg: xg * 0.72,
    entryCh,
    entryChShot,
    boxEntries,
    buildup: { starts, mid, final: fin, shot: bShot },
    buildMidCh, buildF3Ch,
    playTypeShots, playTypeXg, oppPlayTypeShots, oppPlayTypeXg,
    ppdaPasses, ppdaActs,
    lineSum: lineMean * lineN,
    lineN,
    cbBins,
    offsideSum: (lineMean + 4) * 2,
    offsideN: 2,
    highTO: Math.round(pos(5 + 2 * style + normal(rng, 0, 1.5))),
    highTOShots: Math.round(pos(1 + 0.5 * style + normal(rng, 0, 0.6))),
    shotsAg,
    boxEntriesAg: Math.round(pos(17 - 3 * f + normal(rng, 0, 3))),
    oppBuildEnded: Math.round(pos(6 + 2 * style + normal(rng, 0, 1.5))),
    aerialW: Math.round(pos(17 + normal(rng, 0, 3))),
    aerialL: Math.round(pos(16 + normal(rng, 0, 3))),
    tackles: Math.round(pos(17 + normal(rng, 0, 3))),
    tacklesW: Math.round(pos(11 + normal(rng, 0, 2))),
    clearances: Math.round(pos(21 - 4 * f + normal(rng, 0, 4))),
    blocks: Math.round(pos(4 + normal(rng, 0, 1.5))),
    counters,
    counterXg: counters * 0.12 * (1 + normal(rng, 0, 0.3)),
    highTrans,
    highTransXg: highTrans * 0.1 * (1 + normal(rng, 0, 0.3)),
    turnovers, regainBins,
    oppXgAfterLoss: pos(0.24 - 0.06 * style - 0.05 * f + normal(rng, 0, 0.07)),
    oppCounters: Math.round(pos(3 - 0.4 * style + normal(rng, 0, 1))),
    oppCounterXg: pos(0.3 + normal(rng, 0, 0.1)),
    regains,
    regainsForward: Math.round(regains * (0.44 + 0.1 * style)),
    regainOutcome: { shot: rShot, entry: rEntry, kept: rKept, lost: Math.max(0, regains - rShot - rEntry - rKept) },
    sp,
    spSecondXg: pos(0.08 + normal(rng, 0, 0.04)),
    spSecondXgA: pos(0.09 + normal(rng, 0, 0.04)),
    zPass: zonePattern(rng, [0.1 + 0.03 * style, 0.19, 0.22, 0.22, 0.17 - 0.02 * style, 0.06], [1.15, 0.9, 1.1, 0.9, 1.05], passes),
    zRecov: zonePattern(rng, [0.16, 0.27, 0.25, 0.17 + 0.05 * style, 0.1 + 0.04 * style, 0.05], [1, 1.05, 1.1, 1.05, 1], regains),
    zLoss: zonePattern(rng, [0.07, 0.12, 0.18, 0.24, 0.27, 0.12], [1.15, 0.95, 1, 0.95, 1.05], turnovers),
    st,
    led,
    leadKept: led && pts === 3 ? 1 : 0,
    trailed,
    recovered: trailed && pts > 0 ? 1 : 0,
    ptsDroppedWinning: led ? 3 - pts : 0,
    ptsGainedLosing: trailed ? pts : 0,
    leadMinutes: stMin.w,
    leadSpells,
    minAdv: red === -1 ? MATCH_LENGTH - redMin : 0,
    minDis: red === 1 ? MATCH_LENGTH - redMin : 0,
    xgdAdv: red === -1 ? 0.4 : 0,
    xgdDis: red === 1 ? -0.5 : 0,
    goalBandsF: bands(goals.filter((x) => x.f).map((x) => x.m)),
    goalBandsA: bands(goals.filter((x) => !x.f).map((x) => x.m)),
    xgBandsF: split(xg, [0.15, 0.16, 0.17, 0.16, 0.17, 0.19], false),
    xgBandsA: split(xga, [0.14, 0.16, 0.17, 0.17, 0.17, 0.19], false),
  };

  const strip = (i: number) => Math.floor(i / 5);
  const noisy = (v: number) => v * (1 + normal(rng2, 0, 0.1));
  const zp = core.zPass;
  const progW = zp.map((n, i) => n * noisy([0.08, 0.14, 0.16, 0.14, 0.08, 0.04][strip(i)]));

  // ── fases del juego (16 Dec 2026), a third stream so nothing above moves.
  // Shares start from the measured La Liga 2025/26 values (open play, 3+
  // actions: 47 / 48 / 42 % asentada in the own / middle / final third;
  // possession time 27 / 9 / 38 / 6 / 15 / 4 % in PHASE_GRID order); a direct
  // style settles less and spends more time in the fast phases. ────────────
  const rng3 = mulberry32(15485863 * (season === "2025-26" ? 1 : 2) + 104723 * md);
  const unit = (v: number) => Math.min(0.95, Math.max(0.05, v));
  const settle = (base: number) => unit(base - 0.1 * style + normal(rng3, 0, 0.04));
  /** `total` over two parts in proportion to `w`, neither above its cap (total ≤ capA + capB). */
  const capSplit = (total: number, capA: number, capB: number, w: [number, number]) => {
    let a = Math.min(capA, Math.round((total * (w[0] + 1e-6)) / (w[0] + w[1] + 2e-6)));
    let b = total - a;
    if (b > capB) { b = capB; a = total - b; }
    return [a, b];
  };
  const tempo = (n: number, e: number) => { const a = Math.round(n * unit(e)); return [a, n - a]; };
  // Own third: the 1.7 funnel's own numbers, so the Sankey and its rows agree.
  const est1 = Math.round(starts * settle(0.47));
  const fast1 = starts - est1;
  const [mE, mF] = capSplit(Math.min(mid, starts), est1, fast1, [est1 * 0.68, fast1 * 0.56]);
  const e2 = settle(0.48);
  const fromE1 = tempo(mE, e2 + 0.06);
  const fromF1 = tempo(mF, e2 - 0.06);
  const midStart = tempo(Math.round(pos(15 + 3 * style + normal(rng3, 0, 3), 4)), e2 - 0.1);
  const midE = fromE1[0] + fromF1[0] + midStart[0];
  const midF = fromE1[1] + fromF1[1] + midStart[1];
  const reachF = Math.min(midE + midF, Math.min(fin, mid) + Math.round((midStart[0] + midStart[1]) * pos(0.42 + 0.04 * f + normal(rng3, 0, 0.05), 0.1)));
  const [fE, fF] = capSplit(reachF, midE, midF, [midE * 0.42, midF * 0.62]);
  const e3 = settle(0.42) + 0.03 * f;
  const fromE2 = tempo(fE, e3 + 0.05);
  const fromF2 = tempo(fF, e3 - 0.08);
  const finalStart = tempo(Math.round(pos(5 + normal(rng3, 0, 1.5), 1)), e3);
  const finE = fromE2[0] + fromF2[0] + finalStart[0];
  const finF = fromE2[1] + fromF2[1] + finalStart[1];
  const [shE, shF] = capSplit(Math.round((finE + finF) * pos(0.19 + 0.03 * f + normal(rng3, 0, 0.03), 0.05)), finE, finF, [finE * 0.22, finF * 0.17]);
  const flow: PhaseFlow = {
    ownTo: [[fromE1[0], fromE1[1], est1 - mE], [fromF1[0], fromF1[1], fast1 - mF]],
    midStart,
    midTo: [[fromE2[0], fromE2[1], midE - fE], [fromF2[0], fromF2[1], midF - fF]],
    finalStart,
    finalTo: [[shE, finE - shE], [shF, finF - shF]],
  };
  const phaseSec = split(p * MATCH_LENGTH * 60 * 0.72, jitter(rng3, [
    0.27 - 0.04 * style - 0.01 * f, 0.09 + 0.05 * style,
    0.38 - 0.03 * style, 0.06 + 0.02 * style,
    0.15 + 0.02 * f - 0.02 * style, 0.04 + 0.01 * style,
  ], 0.08), false);
  // What follows each phase (measured league: 5.2 / 4.6 / 9.4 / 8.1 / 21.0 /
  // 19.2 % to a shot). The final third reads the Sankey's own shots; a
  // direct style gets more out of the fast phases.
  const fn = flowNodes(flow);
  const via = [fn.own[0], fn.own[1], fn.mid[0], fn.mid[1], fn.fin[0], fn.fin[1]];
  const viaRate = [0.052 * (1 - 0.1 * style), 0.046 * (1 + 0.3 * style), 0.094 * (1 - 0.1 * style), 0.081 * (1 + 0.3 * style)];
  const viaShot = via.map((n, i) => (i === 4 ? shE : i === 5 ? shF : Math.min(n, Math.round(n * pos(viaRate[i] * (1 + 0.1 * f) + normal(rng3, 0, 0.012))))));
  const viaXgPerShot = [0.102, 0.117, 0.096, 0.099, 0.109, 0.088 * (1 + 0.25 * style)];
  const phaseVia = { n: via, shot: viaShot, xg: viaShot.map((n, i) => r1(n * viaXgPerShot[i] * (1 + normal(rng3, 0, 0.15)))) };

  const whole = {
    flow, phaseSec, phaseVia,
    ...core,
    lenCompleted: { short: lenDone[0], medium: lenDone[1], long: lenDone[2] },
    dirCompleted: { forward: dirDone[0], sideways: dirDone[1], backward: dirDone[2] },
    entriesShotBy: { short: entriesShotBy[0], long: entriesShotBy[1], carry: entriesShotBy[2] },
    boxEntriesShot,
    opSeqs, directLongSeqs, goalKicks, goalKicksShort,
    zDef: split(lineN, Array.from({ length: 30 }, (_, i) => {
      const cx = [8.25, 25.75, 43.75, 61.25, 79.25, 96.75][strip(i)];
      const box = strip(i) === 0 && i % 5 >= 1 && i % 5 <= 3 ? 1.7 : 1;
      return box * [0.9, 1.05, 1.15, 1.05, 0.9][i % 5] * Math.exp(-((cx - lineMean) ** 2) / (2 * 20 ** 2)) * (1 + normal(rng2, 0, 0.1));
    }), false),
    regainsLong: Math.round(regains * pos(0.15 + 0.07 * style + normal(rng2, 0, 0.02), 0.03)),
    lossesNear: Math.min(regainBins[0] + regainBins[1], Math.round(turnovers * pos(0.08 + 0.03 * style + normal(rng2, 0, 0.015), 0.01))),
    zPassLen: rake(zp, len, (i, k) => noisy([[0.5, 0.55, 0.55, 0.55, 0.6, 0.65], [0.3, 0.35, 0.37, 0.37, 0.32, 0.3], [0.35, 0.15, 0.08, 0.06, 0.05, 0.04]][k][strip(i)])),
    zPassDir: rake(zp, dir, (i, k) => noisy([[0.6, 0.5, 0.4, 0.33, 0.25, 0.15], [0.25, 0.35, 0.42, 0.45, 0.45, 0.45], [0.08, 0.12, 0.16, 0.2, 0.3, 0.4]][k][strip(i)])),
    zPassProg: split(core.prog, progW, false).map((v, i) => Math.min(v, zp[i])),
  };

  const t: Totals = {
    ...whole,
    st: cutByState(whole, style, longShare, mulberry32(49979687 * (season === "2025-26" ? 1 : 2) + 7919 * md)),
  };

  const date = new Date(start);
  date.setDate(date.getDate() + 7 * (md - 1));
  return {
    id: `${season}-${md}`,
    season,
    md,
    date: date.toISOString().slice(0, 10),
    opp,
    home,
    gf, ga, xg, xga, pts, xp,
    goals,
    line: lineMean,
    net,
    setPieces: makeSetPieces(`${season}-${md}`, sp, style, mulberry32(32452843 * (season === "2025-26" ? 1 : 2) + 7919 * md)),
    t,
  };
}

// ─── set pieces, one by one (blocks 4.3, 4.6, 4.7; 16 Dec 2026) ─────────────

/** Invented names: no real player is given invented numbers. */
const SP_PEOPLE = {
  f: { takers: { left: "Soler", right: "Vidal" }, spare: "Roig", targets: ["Ferrer", "Puig", "Serra", "Mas", "Albà", "Roca"], targetW: [5, 4, 3, 2, 2, 1] },
  a: { takers: { left: "Navarro", right: "Ortega" }, spare: "Rubio", targets: ["Molina", "Castro", "Ibáñez", "Vega", "Prieto", "Cano"], targetW: [4, 4, 3, 2, 2, 1] },
};
const SP_SHIRTS: Record<string, number> = {
  Soler: 10, Vidal: 7, Roig: 8, Ferrer: 4, Puig: 5, Serra: 9, Mas: 22, "Albà": 3, Roca: 18,
  Navarro: 11, Ortega: 14, Rubio: 6, Molina: 2, Castro: 15, "Ibáñez": 9, Vega: 21, Prieto: 5, Cano: 19,
};
const SP_IDS: Record<string, number> = Object.fromEntries(Object.keys(SP_SHIRTS).map((k, i) => [k, 9000 + i]));

/** The in-box zones a delivery can reach, with how a team's corners spread over them by swing. */
const DELIVERED: CornerZone[] = ["near_side", "six_near", "six_far", "spot_near", "spot_far", "edge", "far_side", "rechace", "far_out"];
const ZONE_W: Record<Swing, number[]> = {
  in: [0.08, 0.24, 0.14, 0.2, 0.12, 0.08, 0.05, 0.05, 0.04],
  out: [0.05, 0.08, 0.08, 0.16, 0.2, 0.17, 0.1, 0.1, 0.06],
};
/** How likely a corner to each zone is to bring a shot (relative), and the xG of such a shot. */
const ZONE_SHOT: Record<CornerZone, number> = {
  short: 0.6, near_side: 0.6, six_near: 1.6, six_far: 1.4, spot_near: 1.5, spot_far: 1.3, edge: 1, far_side: 0.8, rechace: 0.6, far_out: 0.4,
};
const ZONE_XG: Record<CornerZone, number> = {
  short: 0.05, near_side: 0.05, six_near: 0.16, six_far: 0.14, spot_near: 0.11, spot_far: 0.1, edge: 0.06, far_side: 0.06, rechace: 0.04, far_out: 0.04,
};
/** Where the sampled end point of a delivery may fall inside its zone (tighter than the zone for the outer ones). */
const ZONE_SAMPLE: Partial<Record<CornerZone, { u0: number; u1: number; d0: number; d1: number }>> = {
  short: { u0: 3, u1: 13, d0: 2, d1: 16 },
  rechace: { u0: 20, u1: 48, d0: 17, d1: 24 },
  far_out: { u0: 55, u1: 63, d0: 1, d1: 16 },
};

const KIND_OF: Record<SpType, string> = {
  corner: "corner", fk_indirect: "free_kick", fk_direct: "direct_free_kick", throw_box: "throw_in", penalty: "penalty",
};

function pick<T>(rng: Rng, items: readonly T[], weights: readonly number[]): T {
  const total = weights.reduce((a, b) => a + b, 0);
  let r = rng() * total;
  for (let i = 0; i < items.length; i++) {
    r -= weights[i];
    if (r <= 0) return items[i];
  }
  return items[items.length - 1];
}

/**
 * Every set piece of one match, both teams, drawn so the counts agree with
 * `t.sp` (4.2): per type and side, `taken` plays carrying exactly `shots`
 * shots, `xg` and `goals` between them. A corner gets a side, a swing (the
 * team's left-side taker is an in-swinger, the right-side one mostly
 * out-swings; 3 % of deliveries carry no tag, as in the real data) and a
 * delivery zone; shots favour the dangerous zones.
 */
function makeSetPieces(matchId: string, sp: number[][], style: number, rng: Rng): SpPlay[] {
  const out: SpPlay[] = [];
  SP_TYPES.forEach((type, ti) => {
    for (const f of [true, false]) {
      const row = sp[ti];
      const [n, shots, xg, goals] = f ? row.slice(0, 4) : row.slice(4, 8);
      const who = f ? SP_PEOPLE.f : SP_PEOPLE.a;
      const plays = Array.from({ length: n }, () => {
        const side: CornerSide = rng() < 0.5 ? "left" : "right";
        if (type !== "corner") return { side: null, swing: null, zone: null, w: 1, q: 0.08, side0: side };
        const short = rng() < (f ? 0.2 + 0.05 * style : 0.18);
        if (short) return { side, swing: null, zone: "short" as CornerZone, w: ZONE_SHOT.short, q: ZONE_XG.short, side0: side };
        const pIn = f ? (side === "left" ? 0.72 : 0.38) : side === "left" ? 0.55 : 0.5;
        const swing: Swing = rng() < pIn ? "in" : "out";
        const zone = pick(rng, DELIVERED, ZONE_W[swing]);
        const tagged = rng() > 0.03;
        return { side, swing: tagged ? swing : null, zone, w: ZONE_SHOT[zone] * (f && side === "left" && swing === "in" ? 1.3 : 1), q: ZONE_XG[zone], side0: side };
      });
      // Shots, at most two per play; xG over the shots by zone; goals to the biggest chances first.
      const nShots = new Array(n).fill(0);
      for (let k = 0; k < shots && n > 0; k++) {
        const open = plays.map((p, i) => (nShots[i] < 2 ? p.w * (nShots[i] ? 0.25 : 1) : 0));
        if (open.every((w) => w === 0)) break;
        nShots[pick(rng, plays.map((_, i) => i), open)]++;
      }
      const raw = plays.map((p, i) => nShots[i] * p.q * (0.5 + rng()));
      const rawSum = raw.reduce((a, b) => a + b, 0);
      const pxg = raw.map((v) => (rawSum ? (xg * v) / rawSum : 0));
      const pGoals = new Array(n).fill(0);
      for (let g = 0; g < goals; g++) {
        const open = pxg.map((v, i) => (pGoals[i] < nShots[i] ? v + 1e-6 : 0));
        if (open.every((w) => w === 0)) break;
        pGoals[pick(rng, plays.map((_, i) => i), open)]++;
      }
      plays.forEach((p, i) => {
        const minute = 1 + Math.floor(rng() * (MATCH_LENGTH - 1));
        const second = Math.floor(rng() * 60);
        const side = p.side0;
        const taker = rng() < 0.1 ? who.spare : who.takers[side];
        const target = pick(rng, who.targets, who.targetW);
        const contact = nShots[i] > 0 || type === "fk_direct" || type === "penalty" ? (type === "fk_direct" || type === "penalty" ? taker : target) : rng() < 0.4 ? target : null;
        const play = spChain(rng, type, p.side, p.zone, side, taker, contact, nShots[i], pxg[i], pGoals[i], minute, second);
        out.push({
          id: `${matchId}-${f ? "f" : "a"}-${type}-${i}`,
          type, f, minute, second,
          side: p.side, swing: p.swing, zone: p.zone,
          taker, contact,
          shots: nShots[i], xg: pxg[i], goals: pGoals[i],
          ...play,
        });
      });
    }
  });
  return out.sort((a, b) => a.minute - b.minute || a.second - b.second);
}

function spAction(kind: SequenceAction["kind"], type: string, who: string | null, x: number, y: number, ex: number | null, ey: number | null, ok: boolean, minute: number, second: number, xg?: number): SequenceAction {
  return {
    kind, type, minute, second, x, y, end_x: ex, end_y: ey,
    player_id: who ? SP_IDS[who] : null,
    surname: who,
    shirt_number: who ? SP_SHIRTS[who] : null,
    outcome: ok ? "success" : "fail",
    ...(xg !== undefined ? { xg } : {}),
  };
}

/** The chain of one set piece: the restart, the delivery, then the shots, in the taking team's frame. */
function spChain(
  rng: Rng, type: SpType, cornerSide: CornerSide | null, zone: CornerZone | null, side: CornerSide,
  taker: string, contact: string | null, shots: number, xg: number, goals: number, minute: number, second: number,
): Pick<SpPlay, "outcome" | "end_action" | "duration" | "xt" | "vaep" | "actions"> {
  const acts: SequenceAction[] = [];
  let t = second;
  const tick = (s: number) => { t += s; return [minute + Math.floor(t / 60), t % 60] as const; };
  const inZone = (z: CornerZone, s: CornerSide) => {
    const r = ZONE_SAMPLE[z] ?? CORNER_ZONE_RECT[z];
    return fromNearFrame(s, r.u0 + rng() * (r.u1 - r.u0), r.d0 + rng() * (r.d1 - r.d0));
  };
  let from: { x: number; y: number };
  if (type === "corner" && cornerSide && zone) {
    const flag = fromNearFrame(cornerSide, 0.4, 0.4);
    const end = inZone(zone, cornerSide);
    if (zone === "short") {
      const [m1, s1] = tick(0);
      acts.push(spAction("pass", "pass", taker, flag.x, flag.y, end.x, end.y, true, m1, s1));
      const cross = inZone(pick(rng, ["six_near", "spot_near", "spot_far", "six_far", "edge"] as CornerZone[], [2, 3, 3, 2, 1]), cornerSide);
      const [m2, s2] = tick(4);
      acts.push(spAction("cross", "pass", contact ?? taker, end.x, end.y, cross.x, cross.y, contact !== null, m2, s2));
      from = cross;
    } else {
      const [m1, s1] = tick(0);
      acts.push(spAction("cross", "pass", taker, flag.x, flag.y, end.x, end.y, contact !== null, m1, s1));
      from = end;
    }
  } else if (type === "penalty") {
    from = { x: 94, y: 34 };
  } else if (type === "fk_direct") {
    from = { x: 78 + rng() * 10, y: 18 + rng() * 32 };
  } else {
    const start = type === "throw_box"
      ? { x: 86 + rng() * 14, y: side === "left" ? 67.8 : 0.2 }
      : { x: 70 + rng() * 18, y: side === "left" ? 46 + rng() * 18 : 4 + rng() * 18 };
    const end = inZone(pick(rng, ["six_near", "spot_near", "spot_far", "six_far", "edge"] as CornerZone[], [2, 3, 3, 2, 1]), side);
    const [m1, s1] = tick(0);
    acts.push(spAction(type === "throw_box" ? "pass" : "cross", "pass", taker, start.x, start.y, end.x, end.y, contact !== null, m1, s1));
    from = end;
  }
  let outcome = contact === null ? "turnover" : "ball_out";
  let endAction: string | null = contact === null ? "pass_cross" : null;
  const shooter = contact ?? taker;
  for (let k = 0; k < shots; k++) {
    const last = k === shots - 1;
    const scored = last && goals > 0;
    const saved = !scored && rng() < 0.5;
    const [m, s] = tick(k === 0 ? 2 : 3);
    const sx = k === 0 ? from.x : Math.max(88, from.x - 2 - rng() * 6);
    const sy = k === 0 ? from.y : from.y + (rng() - 0.5) * 8;
    acts.push(spAction("shot", scored ? "goal" : saved ? "attempt_saved" : "miss", shooter, sx, sy, 105, 30.8 + rng() * 6.4, scored, m, s, shots ? xg / shots : 0));
    outcome = scored ? "goal" : saved ? "shot_saved" : "shot_off_target";
    endAction = null;
  }
  if (shots === 0 && contact !== null && type !== "fk_direct" && type !== "penalty") {
    const [m, s] = tick(2);
    acts.push(spAction("other", "ball_touch", contact, from.x, from.y, null, null, false, m, s));
  }
  const xt = Math.round((0.01 + 0.02 * rng() + 0.25 * xg) * 1000) / 1000;
  return {
    outcome, end_action: endAction,
    duration: Math.round((2 + acts.length * 1.8 + rng() * 2) * 10) / 10,
    xt,
    vaep: Math.round((0.6 * xg + (goals ? 0.3 : 0) + normal(rng, 0, 0.01)) * 1000) / 1000,
    actions: acts,
  };
}

function makeSeasons(): LabMatch[] {
  const rng = mulberry32(20261111);
  const out: LabMatch[] = [];
  for (let md = 1; md <= 38; md++) {
    const first = md <= 19;
    const i = first ? md - 1 : 38 - md;
    const home = first ? md % 2 === 1 : md % 2 === 0;
    out.push(makeMatch("2025-26", md, first ? 0.55 : -0.55, -0.3 + normal(rng, 0, 0.12), home, OPPONENTS[i], "2025-08-17", rng));
  }
  for (let md = 1; md <= 12; md++) {
    const coachB = md >= 7;
    out.push(
      makeMatch("2026-27", md, coachB ? 0.15 : -0.25, (coachB ? 0.55 : -0.3) + normal(rng, 0, 0.12), md % 2 === 0, OPPONENTS[(md * 7) % 19], "2026-08-16", rng),
    );
  }
  return out;
}

export const LAB_MATCHES: LabMatch[] = makeSeasons();

// ─── summing a sample ───────────────────────────────────────────────────────

type Additive = number | Additive[] | { [k: string]: Additive };

function add(a: Additive, b: Additive): Additive {
  if (typeof a === "number") return a + (b as number);
  if (Array.isArray(a)) return a.map((v, i) => add(v, (b as Additive[])[i]));
  const out: { [k: string]: Additive } = {};
  const bo = b as { [k: string]: Additive };
  for (const k of Object.keys(a)) out[k] = add(a[k], bo[k]);
  return out;
}

/** The whole sample as one row of sums: the only thing a metric reads. */
export function sumTotals(matches: LabMatch[]): Totals | null {
  if (matches.length === 0) return null;
  let acc = matches[0].t as unknown as Additive;
  for (const m of matches.slice(1)) acc = add(acc, m.t as unknown as Additive);
  return acc as unknown as Totals;
}

// ─── corners of a sample (blocks 4.3 and 4.6) ───────────────────────────────

/** What a group of set pieces produced: count, shots, xG and goals of the whole plays. */
export interface SpCell {
  n: number;
  shots: number;
  xg: number;
  goals: number;
}

export interface CornerSideSummary {
  /** Every corner from this side. */
  n: number;
  short: SpCell;
  /** Delivered with no swing tag: in `n` and in `zones`, in neither swing panel. */
  untagged: number;
  /** Delivery end points in the near frame, for the trajectories. */
  swing: Record<Swing, SpCell & { ends: { u: number; d: number }[] }>;
  zones: Record<CornerZone, SpCell>;
}

const cell = (): SpCell => ({ n: 0, shots: 0, xg: 0, goals: 0 });
const addTo = (c: SpCell, p: SpPlay) => {
  c.n += 1;
  c.shots += p.shots;
  c.xg += p.xg;
  c.goals += p.goals;
};

/** The sample's corners for (`f`) or against, by the side they were taken from. */
export function cornerSummary(matches: LabMatch[], f: boolean): Record<CornerSide, CornerSideSummary> {
  const make = (): CornerSideSummary => ({
    n: 0,
    short: cell(),
    untagged: 0,
    swing: { in: { ...cell(), ends: [] }, out: { ...cell(), ends: [] } },
    zones: Object.fromEntries(CORNER_ZONES.map((z) => [z, cell()])) as Record<CornerZone, SpCell>,
  });
  const out: Record<CornerSide, CornerSideSummary> = { left: make(), right: make() };
  for (const m of matches) {
    for (const p of m.setPieces) {
      if (p.type !== "corner" || p.f !== f || !p.side || !p.zone) continue;
      const s = out[p.side];
      s.n += 1;
      addTo(s.zones[p.zone], p);
      if (p.zone === "short") addTo(s.short, p);
      else if (!p.swing) s.untagged += 1;
      else {
        addTo(s.swing[p.swing], p);
        const a = p.actions[0];
        s.swing[p.swing].ends.push(nearFrame(p.side, a.end_x ?? a.x, a.end_y ?? a.y));
      }
    }
  }
  return out;
}

/** The median of a histogram, interpolated inside its bin. */
export function binMedian(bins: number[], edges: number[]): number | null {
  const total = bins.reduce((a, b) => a + b, 0);
  if (total === 0) return null;
  let cum = 0;
  for (let i = 0; i < bins.length; i++) {
    if (cum + bins[i] >= total / 2) {
      const within = bins[i] === 0 ? 0 : (total / 2 - cum) / bins[i];
      return edges[i] + within * (edges[i + 1] - edges[i]);
    }
    cum += bins[i];
  }
  return edges[edges.length - 1];
}

// ─── samples ────────────────────────────────────────────────────────────────

export type Venue = "all" | "home" | "away";

export interface SampleSpec {
  /** One or more season slugs; the sample is read across all of them. */
  seasons: string[];
  /** A preset key (`all`, `first`, `second`, `last5`, `last10`, `period:<label>`) or `custom`. */
  preset: string;
  venue: Venue;
  /** Match ids, used only when `preset` is `custom`. */
  picked: string[];
}

export const seasonLabel = (slug: string) => SEASONS.find((s) => s.slug === slug)?.label ?? slug;

export function seasonMatches(season: string): LabMatch[] {
  return LAB_MATCHES.filter((m) => m.season === season);
}

/** The selected seasons' matches, in calendar order. */
export function selectionMatches(seasons: string[]): LabMatch[] {
  return LAB_MATCHES.filter((m) => seasons.includes(m.season));
}

const orderOf = (r: MatchRef) => LAB_MATCHES.findIndex((m) => m.season === r.season && m.md === r.md);

function periodMatches(p: NamedPeriod, pool: LabMatch[]): LabMatch[] {
  const [lo, hi] = [orderOf(p.from), orderOf(p.to)];
  return pool.filter((m) => {
    const i = LAB_MATCHES.indexOf(m);
    return i >= lo && i <= hi;
  });
}

export function presetOptions(seasons: string[]): { key: string; label: string }[] {
  const pool = selectionMatches(seasons);
  const one = seasons.length === 1;
  const n = pool.length;
  const half = Math.ceil(n / 2);
  return [
    { key: "all", label: "Todos los partidos" },
    ...(one
      ? [
          { key: "first", label: n >= 38 ? "Primera vuelta" : `Jornadas 1–${half}` },
          { key: "second", label: n >= 38 ? "Segunda vuelta" : `Jornadas ${half + 1}–${n}` },
        ]
      : []),
    { key: "last5", label: "Últimos 5" },
    { key: "last10", label: "Últimos 10" },
    ...NAMED_PERIODS.filter((p) => periodMatches(p, pool).length > 0).map((p) => ({ key: `period:${p.label}`, label: p.label })),
    { key: "custom", label: "Elegir partidos…" },
  ];
}

export function resolveSample(spec: SampleSpec): LabMatch[] {
  const all = selectionMatches(spec.seasons);
  const half = Math.ceil(all.length / 2);
  let ms: LabMatch[];
  if (spec.preset === "first") ms = all.slice(0, half);
  else if (spec.preset === "second") ms = all.slice(half);
  else if (spec.preset === "last5") ms = all.slice(-5);
  else if (spec.preset === "last10") ms = all.slice(-10);
  else if (spec.preset.startsWith("period:")) {
    const p = NAMED_PERIODS.find((x) => `period:${x.label}` === spec.preset);
    ms = p ? periodMatches(p, all) : all;
  } else if (spec.preset === "custom") ms = all.filter((m) => spec.picked.includes(m.id));
  else ms = all;
  if (spec.venue === "home") ms = ms.filter((m) => m.home);
  if (spec.venue === "away") ms = ms.filter((m) => !m.home);
  return ms;
}

/** A new season set keeps the preset when it still exists, else falls back to
    all; a hand-picked list gains every match of a season just added. */
export function withSeasons(spec: SampleSpec, seasons: string[]): SampleSpec {
  const ordered = SEASONS.map((s) => s.slug).filter((s) => seasons.includes(s));
  const keep = presetOptions(ordered).some((o) => o.key === spec.preset);
  const pool = selectionMatches(ordered);
  const ids = new Set(pool.map((m) => m.id));
  const added = pool.filter((m) => !spec.seasons.includes(m.season)).map((m) => m.id);
  return {
    ...spec,
    seasons: ordered,
    preset: keep ? spec.preset : "all",
    picked: [...spec.picked.filter((id) => ids.has(id)), ...added],
  };
}

export function describeSample(spec: SampleSpec): string {
  const seasons = spec.seasons.map(seasonLabel).join(" + ");
  const preset = presetOptions(spec.seasons).find((p) => p.key === spec.preset)?.label ?? "";
  const venue = spec.venue === "home" ? " · en casa" : spec.venue === "away" ? " · fuera" : "";
  return `${seasons} · ${spec.preset === "custom" ? "partidos elegidos" : preset.toLowerCase()}${venue}`;
}

const mk = (seasons: string[], preset = "all", venue: Venue = "all"): SampleSpec => ({ seasons, preset, venue, picked: [] });

/** DATA_LAB §2.2 "ready-made comparisons". */
export const COMPARISON_PRESETS: { label: string; a: SampleSpec; b: SampleSpec }[] = [
  { label: "Primera vs segunda vuelta", a: mk(["2025-26"], "first"), b: mk(["2025-26"], "second") },
  { label: "En casa vs fuera", a: mk(["2025-26", "2026-27"], "all", "home"), b: mk(["2025-26", "2026-27"], "all", "away") },
  {
    label: "Entrenador B vs Entrenador A",
    a: mk(["2026-27"], "period:Con Entrenador B"),
    b: mk(["2025-26", "2026-27"], "period:Con Entrenador A"),
  },
  { label: "2026/27 vs 2025/26", a: mk(["2026-27"]), b: mk(["2025-26"]) },
];

// ─── the league reference (invented) ────────────────────────────────────────

/** The nineteen other clubs as points for the two scatters (real names and
    crests, invented numbers). */
export const LEAGUE_DOTS = (() => {
  const rng = mulberry32(7);
  return OPPONENTS.map((club) => {
    const q = normal(rng);
    const s = normal(rng);
    return {
      club,
      xg: pos(1.3 + 0.35 * q + normal(rng, 0, 0.1), 0.6),
      xga: pos(1.3 - 0.3 * q + normal(rng, 0, 0.1), 0.6),
      ppp: pos(4.6 + 1.0 * q - 0.6 * s + normal(rng, 0, 0.2), 2.5),
      dirSpeed: pos(1.6 + 0.25 * s + normal(rng, 0, 0.05), 1),
    };
  });
})();

/** League reference by venue (invented), for the home / away matrix. */
export const LEAGUE_VENUE = { home: { pts: 1.6, xgd: 0.3 }, away: { pts: 1.12, xgd: -0.3 } };

/** League share of minutes per state, for the ticks on block 5.1. */
export const LEAGUE_STATE_SHARE: Record<StateKey, number> = { w: 0.3, d: 0.4, l: 0.3 };

/**
 * La Liga 2025/26 by scoreline, MEASURED (22 Dec 2026, read-only; all 380
 * matches; 19,503 team-minutes ahead, 36,452 level, 19,503 behind). The team
 * figures on the page are still invented; these are only the reference marks.
 * Possession figures: possessions of 3+ actions, state at their start.
 * Defensive figures: the broad set of `football-metrics` §2, per 90 in the state;
 * `recov` is block 2.3's set (recoveries, interceptions, tackles won).
 */
export const LEAGUE_BY_STATE: Record<StateKey, {
  xgd: number; shots: number; startX: number; longPct: number; f3Pct: number; lineX: number;
  def: number; box: number; clearances: number; recov: number; highRecov: number;
}> = {
  w: { xgd: 0.01, shots: 9.8, startX: 38.9, longPct: 11.5, f3Pct: 56.5, lineX: 32.1, def: 94.5, box: 23.2, clearances: 29.0, recov: 52.3, highRecov: 4.9 },
  d: { xgd: 0, shots: 11.4, startX: 42.0, longPct: 11.4, f3Pct: 60.1, lineX: 34.3, def: 90.0, box: 19.5, clearances: 23.9, recov: 53.7, highRecov: 5.2 },
  l: { xgd: -0.01, shots: 12.7, startX: 44.4, longPct: 10.4, f3Pct: 65.2, lineX: 36.5, def: 79.0, box: 14.0, clearances: 16.2, recov: 51.2, highRecov: 5.6 },
};

/** Share of each state's plays with a shot by tipo de jugada, `PLAY_TYPES` order, %. Measured, as above. */
export const LEAGUE_PLAY_BY_STATE: Record<StateKey, number[]> = {
  w: [1.2, 2.4, 13.3, 3.4, 1.0, 5.7, 7.8, 5.6, 29.3, 28.9, 1.3],
  d: [1.7, 2.9, 16.0, 4.5, 2.6, 3.0, 7.3, 3.8, 26.9, 30.3, 1.0],
  l: [1.5, 2.8, 18.6, 4.7, 1.6, 1.9, 6.9, 2.6, 25.3, 33.7, 0.3],
};

/** % of matches a La Liga team is ahead at a minute (= behind: every lead is someone's deficit). Measured, as above. */
export const LEAGUE_AHEAD_AT: [number, number][] = [[0, 0], [10, 8.3], [20, 15.9], [30, 20.7], [44, 27.9], [50, 30.3], [60, 32.9], [70, 34.2], [80, 36.3], [89, 38.2]];

/** La Liga: % of matches won / drawn / lost by the team that scored first (365 of 380 matches had a goal). Measured. */
export const LEAGUE_FIRST_GOAL: Record<StateKey, number> = { w: 66, d: 21.4, l: 12.6 };

/** State of a match at minute `m`: a goal counts from the minute after it. */
export function stateAt(match: LabMatch, m: number): StateKey {
  let g = 0;
  for (const goal of match.goals) if (goal.m < m) g += goal.f ? 1 : -1;
  return g > 0 ? "w" : g < 0 ? "l" : "d";
}
