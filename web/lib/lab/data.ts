/**
 * data.ts — the lab's samples and its league reference (DATA_LAB §2, §5.2).
 *
 * Reads `teams/{team}/lab.json` (WEB_DATA §10c, written by src/export/lab.py).
 * A match carries `t`, a bag of ADDITIVE ingredients only; every ratio on the
 * page is formed from the sums of the matches in a sample (`sumTotals`). The
 * league is the same bag per club, so a sample's place among the clubs comes
 * out of the same formula as its own figure (`rank`, lib/lab/metrics.ts).
 *
 * Until 23 Dec 2026 this file was `demo.ts`, a generator of invented matches.
 */

import type {
  LabClub, LabMatchRow, LabNetwork, LabPhaseFlow, LabSetPiece, LabSetPieceType, LabStateTotals, LabTotals, TeamLab,
} from "@/lib/data/types";

export type Totals = LabTotals;
export type StateTotals = LabStateTotals;
export type PhaseFlow = LabPhaseFlow;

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

/** Set-piece plays (`gold.plays.play_type`), in the order of `Totals.sp`. */
export const SP_TYPES = ["corner", "free_kick", "direct_free_kick", "throw_in", "penalty"] as const satisfies readonly LabSetPieceType[];
export type SpType = LabSetPieceType;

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
 * What `Totals.corners` counts, for every club: all, short, in-swing, out-swing,
 * ended in the six-yard box, ended in the near half of the goal area out to the
 * penalty spot (`six_near` + `spot_near`), taken from the left, ended in a shot.
 * Mirrors CORNER_COUNTS in src/export/lab_totals.py, whose `corner_marks` reads
 * the zones as `cornerZoneOf` does.
 */
export const CORNER_COUNTS = ["n", "short", "in", "out", "six", "near", "left", "shot"] as const;
export type CornerCount = (typeof CORNER_COUNTS)[number];

/** Seconds bins shared by the regain-to-shot and to-the-box histograms. */
export const SEC_EDGES = [0, 5, 10, 15, 20, 30, 45];
/** Pass-length bins, 5 m each; the last is 35 m and over (capped at 50). */
export const LEN_EDGES = [0, 5, 10, 15, 20, 25, 30, 35, 50];
/** Time-to-regain bins after a loss (the first is the counter-press window). */
export const REGAIN_EDGES = [0, 5, 10, 20, 40];

// ─── the file, opened ───────────────────────────────────────────────────────

/** A set piece with its delivery zone (corners only; null on the rest). */
export type SpPlay = LabSetPiece & { zone: CornerZone | null };

export interface LabMatch {
  id: string;
  matchId: number;
  season: string;
  md: number;
  opp: string;
  oppAbbr: string;
  home: boolean;
  gf: number;
  ga: number;
  xg: number;
  xga: number;
  pts: number;
  xp: number;
  /** Minute of each goal; `f` = scored by the team. */
  goals: LabMatchRow["goals"];
  /** Block 1.6. Not in `t`: it only sums over matches in the same formation. */
  net: LabNetwork;
  /** Every set piece of the match, both teams: blocks 4.3, 4.6 and 4.7. */
  setPieces: SpPlay[];
  shots: LabMatchRow["shots"];
  ownGoals: LabMatchRow["own_goals"];
  counters: LabMatchRow["counters"];
  aerials: LabMatchRow["aerials"];
  /** Zone pairs, flat triples; `sumFlows` reads them. */
  flows: number[];
  t: Totals;
}

export interface Lab {
  /** Oldest first. */
  seasons: { slug: string; label: string; complete: boolean }[];
  /** Every match of every season, in the order they were played. */
  matches: LabMatch[];
  periods: TeamLab["periods"];
  formations: TeamLab["formations"];
  file: TeamLab;
}

function openMatch(season: string, m: LabMatchRow): LabMatch {
  const { gf, ga, xg, xga, pts, xp } = m.t;
  return {
    id: String(m.match_id), matchId: m.match_id, season, md: m.matchday, opp: m.opponent, oppAbbr: m.opponent_abbr, home: m.is_home,
    gf, ga, xg, xga, pts, xp, goals: m.goals, net: m.net, t: m.t,
    shots: m.shots, ownGoals: m.own_goals, counters: m.counters, aerials: m.aerials, flows: m.flows,
    setPieces: m.set_pieces.map((p) => {
      if (!p.side || !p.end) return { ...p, zone: null };
      const { u, d } = nearFrame(p.side, p.end[0], p.end[1]);
      return { ...p, zone: cornerZoneOf(u, d) };
    }),
  };
}

export function openLab(file: TeamLab): Lab {
  const slugs = Object.keys(file.seasons).sort();
  return {
    seasons: slugs.map((slug) => ({ slug, label: seasonLabel(slug), complete: file.seasons[slug].complete })),
    matches: slugs.flatMap((slug) => file.seasons[slug].matches.map((m) => openMatch(slug, m))),
    periods: file.periods,
    formations: file.formations,
    file,
  };
}

// ─── the league ─────────────────────────────────────────────────────────────

export interface League {
  /** Every club of the chosen seasons, each over its own matches. A club
      counts for the seasons it was there, so two seasons give more than 20. */
  clubs: LabClub[];
  /** The clubs added up: the league average of anything. */
  all: Totals;
  /** % of matches a club is ahead at minute 0-90 (= behind: every lead is someone's deficit). */
  aheadAt: number[];
  /** Results of the club that scores first, %. */
  firstGoal: Record<StateKey, number>;
  /** Passes between zones, all clubs: the usual share of each pair (block 1.5). */
  flows: ZoneFlows;
}

/** The club the lab is about; the rest of `clubs` are who it is ranked against. */
export const CLUB = "ESP";

export function leagueOf(lab: Lab, seasons: string[]): League {
  const parts = seasons.map((s) => lab.file.seasons[s].league);
  const clubs = new Map<string, LabClub>();
  for (const club of parts.flatMap((p) => p.clubs)) {
    const seen = clubs.get(club.abbr);
    clubs.set(club.abbr, seen ? { ...seen, t: sumBags([seen.t, club.t]) } : club);
  }
  const played = parts.reduce((s, p) => s + p.team_matches, 0);
  const firsts = Object.fromEntries(STATES.map((s) => [s, parts.reduce((n, p) => n + p.first_goal[s], 0)])) as Record<StateKey, number>;
  const scored = firsts.w + firsts.d + firsts.l;
  return {
    clubs: [...clubs.values()],
    all: sumBags([...clubs.values()].map((c) => c.t)),
    flows: sumFlows(parts),
    aheadAt: parts[0].ahead_at.map((_, m) => (100 * parts.reduce((s, p) => s + p.ahead_at[m], 0)) / played),
    firstGoal: { w: (100 * firsts.w) / scored, d: (100 * firsts.d) / scored, l: (100 * firsts.l) / scored },
  };
}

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

const sumBags = (bags: Totals[]) => bags.slice(1).reduce((acc, t) => add(acc as unknown as Additive, t as unknown as Additive) as unknown as Totals, bags[0]);

/** The sums of a sample; null when it holds no match. */
export function sumTotals(matches: LabMatch[]): Totals | null {
  return matches.length ? sumBags(matches.map((m) => m.t)) : null;
}

// ─── passes between zones (block 1.5) ───────────────────────────────────────

export interface ZoneFlows {
  /** Keyed "from-to", zone_ids of gold.pitch_zones. */
  pairs: Map<string, { from: number; to: number; n: number }>;
  total: number;
}

export function sumFlows(parts: { flows: number[] }[]): ZoneFlows {
  const pairs: ZoneFlows["pairs"] = new Map();
  let total = 0;
  for (const { flows } of parts) {
    for (let i = 0; i < flows.length; i += 3) {
      const [from, to, n] = [flows[i], flows[i + 1], flows[i + 2]];
      const seen = pairs.get(`${from}-${to}`);
      if (seen) seen.n += n;
      else pairs.set(`${from}-${to}`, { from, to, n });
      total += n;
    }
  }
  return { pairs, total };
}

/** A match in the lists of plays: "2025/26 J9 · Oviedo (F)". */
export const matchContext = (m: LabMatch) => `${seasonLabel(m.season)} J${m.md} · ${m.opp} (${m.home ? "C" : "F"})`;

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
      if (p.f !== f || !p.side || !p.zone || !p.end) continue;
      const s = out[p.side];
      s.n += 1;
      addTo(s.zones[p.zone], p);
      if (p.zone === "short") addTo(s.short, p);
      else if (!p.swing) s.untagged += 1;
      else {
        addTo(s.swing[p.swing], p);
        s.swing[p.swing].ends.push(nearFrame(p.side, p.end[0], p.end[1]));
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
  /**
   * `all`, `last5`, `last10`, `period:<label>`, `custom`; `first:<season>` and
   * `second:<season>`, the vueltas of a complete season; `first` and `second`,
   * the halves of the one chosen season while it is being played.
   */
  preset: string;
  venue: Venue;
  /** Match ids, used only when `preset` is `custom`. */
  picked: string[];
}

export const seasonLabel = (slug: string) => slug.replace("-", "/");

/** The selected seasons' matches, in calendar order. */
export function selectionMatches(lab: Lab, seasons: string[]): LabMatch[] {
  return lab.matches.filter((m) => seasons.includes(m.season));
}

function periodMatches(lab: Lab, p: Lab["periods"][number], pool: LabMatch[]): LabMatch[] {
  const at = (season: string, md: number) => 100 * lab.seasons.findIndex((s) => s.slug === season) + md;
  const [lo, hi] = [at(p.from.season, p.from.matchday), at(p.to.season, p.to.matchday)];
  return pool.filter((m) => at(m.season, m.md) >= lo && at(m.season, m.md) <= hi);
}

/** "first:2025-26" -> that season and which half; null for any other preset. */
function vueltaOf(preset: string): { half: "first" | "second"; season: string } | null {
  const [half, season] = preset.split(":");
  return season && (half === "first" || half === "second") ? { half, season } : null;
}

/** The seasons a preset has matches in: a coach of one season is not read against two, and a vuelta brings its own season. */
export function presetSeasons(lab: Lab, spec: SampleSpec): string[] {
  const vuelta = vueltaOf(spec.preset);
  if (vuelta) return [vuelta.season];
  if (!spec.preset.startsWith("period:")) return spec.seasons;
  const ms = resolveSample(lab, { ...spec, venue: "all" });
  return spec.seasons.filter((s) => ms.some((m) => m.season === s));
}

export function presetOptions(lab: Lab, seasons: string[]): { key: string; label: string }[] {
  const pool = selectionMatches(lab, seasons);
  const half = Math.ceil(pool.length / 2);
  const only = seasons.length === 1 ? lab.seasons.find((s) => s.slug === seasons[0]) : undefined;
  return [
    { key: "all", label: "Todos los partidos" },
    ...(only && !only.complete
      ? [
          { key: "first", label: `Primeros ${half} partidos` },
          { key: "second", label: `Los ${pool.length - half} siguientes` },
        ]
      : []),
    // Always offered (1 Jan 2027): behind "one season only" nobody found them.
    ...lab.seasons.filter((s) => s.complete).flatMap((s) => (["first", "second"] as const).map((h) => ({
      key: `${h}:${s.slug}`, label: `${h === "first" ? "Primera" : "Segunda"} vuelta${s === only ? "" : ` ${s.label}`}`,
    }))),
    { key: "last5", label: "Últimos 5" },
    { key: "last10", label: "Últimos 10" },
    ...lab.periods.filter((p) => periodMatches(lab, p, pool).length > 0).map((p) => ({ key: `period:${p.label}`, label: p.label })),
    { key: "custom", label: "Elegir partidos…" },
  ];
}

export function resolveSample(lab: Lab, spec: SampleSpec): LabMatch[] {
  const vuelta = vueltaOf(spec.preset);
  const all = selectionMatches(lab, vuelta ? [vuelta.season] : spec.seasons);
  const half = Math.ceil(all.length / 2);
  let ms: LabMatch[];
  // A vuelta is matchdays 1-19, not the first 19 played: a postponed match
  // belongs to its matchday. A season in progress has no vuelta: split by order.
  if (vuelta) ms = all.filter((m) => m.md <= half === (vuelta.half === "first"));
  else if (spec.preset === "first") ms = all.slice(0, half);
  else if (spec.preset === "second") ms = all.slice(half);
  else if (spec.preset === "last5") ms = all.slice(-5);
  else if (spec.preset === "last10") ms = all.slice(-10);
  else if (spec.preset.startsWith("period:")) {
    const p = lab.periods.find((x) => `period:${x.label}` === spec.preset);
    ms = p ? periodMatches(lab, p, all) : all;
  } else if (spec.preset === "custom") ms = all.filter((m) => spec.picked.includes(m.id));
  else ms = all;
  if (spec.venue === "home") ms = ms.filter((m) => m.home);
  if (spec.venue === "away") ms = ms.filter((m) => !m.home);
  return ms;
}

/** A new season set keeps the preset when it still exists, else falls back to
    all; a hand-picked list gains every match of a season just added. */
export function withSeasons(lab: Lab, spec: SampleSpec, seasons: string[]): SampleSpec {
  const ordered = lab.seasons.map((s) => s.slug).filter((s) => seasons.includes(s));
  const vuelta = vueltaOf(spec.preset);
  const keep = vuelta ? ordered.join() === vuelta.season : presetOptions(lab, ordered).some((o) => o.key === spec.preset);
  const pool = selectionMatches(lab, ordered);
  const ids = new Set(pool.map((m) => m.id));
  const added = pool.filter((m) => !spec.seasons.includes(m.season)).map((m) => m.id);
  return {
    ...spec,
    seasons: ordered,
    preset: keep ? spec.preset : "all",
    picked: [...spec.picked.filter((id) => ids.has(id)), ...added],
  };
}

export function describeSample(lab: Lab, spec: SampleSpec): string {
  const seasons = spec.seasons.map(seasonLabel).join(" + ");
  const preset = presetOptions(lab, spec.seasons).find((p) => p.key === spec.preset)?.label ?? "";
  const venue = spec.venue === "home" ? " · en casa" : spec.venue === "away" ? " · fuera" : "";
  return `${seasons} · ${spec.preset === "custom" ? "partidos elegidos" : spec.preset.startsWith("period:") ? preset : preset.toLowerCase()}${venue}`;
}

export const sampleOf = (seasons: string[], preset = "all", venue: Venue = "all"): SampleSpec => ({ seasons, preset, venue, picked: [] });

/** DATA_LAB §2.2 "ready-made comparisons", from the seasons the file holds. */
export type ComparisonKey = "vueltas" | "campo" | "temporadas" | "entrenadores";

/** The comparison page opens on one of them from its address: `?comparar=entrenadores`. */
export const COMPARISON_PARAM = "comparar";

export interface ComparisonPreset {
  key: ComparisonKey;
  label: string;
  a: SampleSpec;
  b: SampleSpec;
}

export function comparisonPresets(lab: Lab): ComparisonPreset[] {
  const slugs = lab.seasons.map((s) => s.slug);
  const [previous, latest] = slugs.slice(-2);
  const whole = lab.seasons.filter((s) => s.complete).at(-1);
  // The last two coaches with enough matches to read (a one-match caretaker is skipped).
  const [before, now] = lab.periods.filter((p) => periodMatches(lab, p, lab.matches).length >= 5).slice(-2);
  const during = (p: Lab["periods"][number]) => {
    const spec = sampleOf(slugs, `period:${p.label}`);
    return { ...spec, seasons: presetSeasons(lab, spec) };
  };
  return [
    ...(whole ? [{ key: "vueltas" as const, label: `Primera vs segunda vuelta ${whole.label}`, a: sampleOf([whole.slug], `first:${whole.slug}`), b: sampleOf([whole.slug], `second:${whole.slug}`) }] : []),
    { key: "campo", label: "En casa vs fuera", a: sampleOf(slugs, "all", "home"), b: sampleOf(slugs, "all", "away") },
    ...(latest ? [{ key: "temporadas" as const, label: `${seasonLabel(latest)} vs ${seasonLabel(previous)}`, a: sampleOf([latest]), b: sampleOf([previous]) }] : []),
    ...(now ? [{ key: "entrenadores" as const, label: `${now.label} vs ${before.label}`, a: during(now), b: during(before) }] : []),
  ];
}

/** State of a match at minute `m`: a goal counts from the minute after it. */
export function stateAt(match: LabMatch, m: number): StateKey {
  let g = 0;
  for (const goal of match.goals) if (goal.m < m) g += goal.f ? 1 : -1;
  return g > 0 ? "w" : g < 0 ? "l" : "d";
}
