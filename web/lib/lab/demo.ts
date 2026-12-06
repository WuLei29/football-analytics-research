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

export const SP_TYPES = ["corner", "fk_indirect", "fk_direct", "throw_box", "penalty"] as const;
export type SpType = (typeof SP_TYPES)[number];

/** Corner delivery targets, in the order the half-pitch draws them. */
export const CORNER_ZONES = ["near", "centre", "far", "edge", "short"] as const;

/** Seconds bins shared by the regain-to-shot and to-the-box histograms. */
export const SEC_EDGES = [0, 5, 10, 15, 20, 30, 45];
/** Pass-length bins, 5 m each; the last is 35 m and over (capped at 50). */
export const LEN_EDGES = [0, 5, 10, 15, 20, 25, 30, 35, 50];
/** Time-to-regain bins after a loss (the first is the counter-press window). */
export const REGAIN_EDGES = [0, 5, 10, 20, 40];

export interface StateTotals {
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
  cornerFor: number[];
  cornerForShots: number[];
  cornerForXg: number[];
  cornerAg: number[];
  cornerAgShots: number[];
  cornerAgXg: number[];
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
  const cornerFor = split(sp[0][0], jitter(rng, [0.3, 0.27, 0.2, 0.08, 0.15], 0.25));
  const cornerAg = split(sp[0][4], jitter(rng, [0.33, 0.25, 0.2, 0.08, 0.14], 0.25));
  const shotsSplit = (n: number) => split(n, [0.35, 0.4, 0.15, 0.1, 0]);
  const cornerForShots = shotsSplit(sp[0][1]);
  const cornerAgShots = shotsSplit(sp[0][5]);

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
  ) as Record<StateKey, StateTotals>;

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
    cornerFor,
    cornerForShots,
    cornerForXg: cornerForShots.map((s) => s * 0.075),
    cornerAg,
    cornerAgShots,
    cornerAgXg: cornerAgShots.map((s) => s * 0.08),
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
  const t: Totals = {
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
    t,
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
