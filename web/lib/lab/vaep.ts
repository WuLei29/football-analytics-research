/**
 * vaep.ts — the VAEP of a lab sample (teams/{team}/vaep.json, WEB_DATA §10b).
 *
 * The figures live in their own file, matched to the sample by `match_id`;
 * the clubs it is compared with come from `lib/lab/reference.ts`.
 */

import type { TeamVaep, VaepDelivery, VaepFamily, VaepPlayTypes, VaepZones } from "@/lib/data/types";

import type { LabMatch } from "./data";
import { readAgainst, type Direction, type Reading } from "./zones";

/** Tackles are `noisy`: split-half 0.20 per 100 actions, both seasons together. */
export const DEFEND_GROUPS: readonly (ActionGroup & { label: string })[] = [
  { key: "clearance", label: "Despejes", families: ["clearance"] },
  { key: "tackle", label: "Entradas", families: ["tackle"], noisy: true },
  { key: "interception", label: "Intercepciones y bloqueos", families: ["interception"] },
];

export const DEFEND_TOTAL: ActionGroup & { label: string } = { key: "all", label: "Total", families: DEFEND_GROUPS.flatMap((g) => g.families) };

/**
 * Block 0.8's rows: the tipos de jugada, set pieces folded into one.
 * `steady`: whether the value per match tells clubs apart. Split-half, both
 * seasons together (DATA_LAB §9.9): 0.89 positional, 0.64 direct attack, 0.59 set
 * pieces together, 0.48 counter, 0.38 direct play. High regains (0.49) fall to
 * 0.03 without Barcelona and Real Madrid, so they have no zone.
 */
export const PLAY_ROWS: readonly PlayRow[] = [
  { key: "positional", types: ["positional"], steady: true },
  { key: "direct_attack", types: ["direct_attack"], steady: true },
  { key: "counter_attack", types: ["counter_attack"], steady: true },
  { key: "direct_long", types: ["direct_long"], steady: true },
  { key: "high_regain", types: ["high_regain"], steady: false },
  { key: "set_piece", types: ["corner", "free_kick", "throw_in"], steady: true },
];

/** What the set pieces row opens into; a corner's value is mostly luck (0.28), the other two's is not (0.54, 0.69). */
export const SET_PIECE_ROWS: readonly PlayRow[] = [
  { key: "corner", types: ["corner"], steady: false },
  { key: "free_kick", types: ["free_kick"], steady: true },
  { key: "throw_in", types: ["throw_in"], steady: true },
];

export interface PlayTypeValue extends Valued {
  /** Plays per match. */
  count: number;
  /**
   * VAEP per 100 plays over what the league makes of the same plays, type by
   * type: a club is not credited for having more free kicks than corners. Null
   * with no play, and until the league is loaded. Swings too much for a zone.
   */
  over: number | null;
}

export interface Valued {
  /** Per match, unless its user says otherwise. */
  value: number;
  /** Null under the sample floor and with nobody to compare with. */
  reading: Reading | null;
}

/** A club's sums over the matches it is compared on. */
export interface VaepPeer {
  abbr: string;
  matches: number;
  f: number[];
  fn: number[];
  loss: number[];
  /** VAEP of the passes, crosses, carries and take-ons that start in the final third. */
  f3: number;
  types: VaepPlayTypes;
}

export interface TakerRow {
  id: number;
  name: string;
  n: Record<VaepDelivery, number>;
  total: number;
  /** VAEP over the league's mean for the same deliveries, per 100. */
  over: number;
}

/** One of `DEFEND_GROUPS`. */
export interface ActionGroup {
  key: string;
  families: readonly VaepFamily[];
  noisy?: boolean;
}

export interface ValueSample {
  matches: number;
  /** Block 2.7: VAEP per 100 actions of the group; `count` and `total`, per match. */
  defend: (group: ActionGroup) => Valued & { count: number; total: number };
  /** `rate`: the cost of 100 losses, so losing the ball often does not count twice. */
  loss: { count: number } & Record<LossFigure, Valued>;
  plays: (row: PlayRow) => PlayTypeValue;
  /** Block 1.10: value created in the final third, per match. */
  finalThird: Valued;
  /** Sums over the sample, in `ZONE_IDS` order. */
  zones: VaepZones;
  takers: TakerRow[];
}

// ─── the figures, shared with scripts/lab-reliability.mjs ───────────────────

export type LossFigure = "rate" | "total" | "chance" | "risk";

/** Block 3.5's costs from [losses, chance given up, danger opened]. */
export const LOSS_FIGURES: Record<LossFigure, (loss: number[], matches: number) => number> = {
  rate: ([n, chance, risk]) => (n ? (100 * (chance + risk)) / n : 0),
  total: ([, chance, risk], matches) => (chance + risk) / matches,
  chance: ([, chance], matches) => chance / matches,
  risk: ([, , risk], matches) => risk / matches,
};

/**
 * Only the danger opened has a better side. The other three grow with how close to
 * the rival's goal a team loses the ball: over a season the best clubs pay the
 * most (r = 0.89 between cost per 100 losses and points, DATA_LAB §9.9).
 */
const LOSS_BETTER: Record<LossFigure, Direction> = { rate: null, total: null, chance: null, risk: "down" };

export interface PlayRow {
  key: string;
  types: readonly string[];
  steady: boolean;
}

/** VAEP per 100 actions of some families (block 2.7), from the sums by family. */
export function perHundred(v: number[], n: number[], idx: number[]): number | null {
  const all = idx.reduce((s, i) => s + n[i], 0);
  return all ? (100 * idx.reduce((s, i) => s + v[i], 0)) / all : null;
}

/** VAEP per match of some tipos de jugada (block 0.8), shots left out. */
export const perMatch = ({ v }: VaepPlayTypes, idx: number[], matches: number): number => idx.reduce((s, i) => s + v[i], 0) / matches;

/** What the league makes of one play of each type. */
export function playMeans(clubs: VaepPlayTypes[]): number[] {
  return clubs[0].n.map((_, i) => {
    const total = (k: "n" | "v") => clubs.reduce((s, c) => s + c[k][i], 0);
    return total("n") ? total("v") / total("n") : 0;
  });
}

/** VAEP per 100 plays over the league's mean of the same plays; `idx`: which types. */
export function overMean({ n, v }: VaepPlayTypes, idx: number[], means: number[]): number {
  const all = idx.reduce((s, i) => s + n[i], 0);
  return all ? (100 * idx.reduce((s, i) => s + v[i] - n[i] * means[i], 0)) / all : 0;
}

const SMALL_SAMPLE = 5;

export function valueSample(data: TeamVaep, sample: LabMatch[], seasons: string[], peers: VaepPeer[]): ValueSample | null {
  const wanted = new Set(sample.map((m) => m.matchId));
  const picked = seasons.flatMap((slug) =>
    (data.seasons[slug]?.matches ?? []).filter((m) => wanted.has(m.match_id)).map((m) => ({ slug, m })));
  const n = picked.length;
  if (n === 0) return null;

  const read = (key: string, better: Direction, noisy: boolean, value: number | null, of: (club: VaepPeer) => number | null) =>
    (n < SMALL_SAMPLE ? null : readAgainst({ key, better, noisy }, value, n, peers.map((c) => ({ abbr: c.abbr, v: of(c) }))));

  const at = (families: readonly VaepFamily[]) => families.map((f) => data.families.indexOf(f));
  const sumAt = (row: number[], idx: number[]) => idx.reduce((s, i) => s + row[i], 0);
  const lost = [0, 1, 2].map((i) => picked.reduce((s, { m }) => s + m.loss[i], 0));
  const lossFigure = (key: LossFigure): Valued => {
    const value = LOSS_FIGURES[key](lost, n);
    return { value, reading: read(`3.5 ${key}`, LOSS_BETTER[key], false, value, (c) => LOSS_FIGURES[key](c.loss, c.matches)) };
  };

  const own: VaepPlayTypes = {
    n: data.play_types.map((_, i) => picked.reduce((s, { m }) => s + m.types.n[i], 0)),
    v: data.play_types.map((_, i) => picked.reduce((s, { m }) => s + m.types.v[i], 0)),
  };
  const means = peers.length ? playMeans(peers.map((c) => c.types)) : null;

  const zones = Object.fromEntries(
    (Object.keys(picked[0].m.zones) as (keyof VaepZones)[]).map((k) => [
      k, picked[0].m.zones[k].map((_, z) => picked.reduce((s, { m }) => s + m.zones[k][z], 0)),
    ]),
  ) as unknown as VaepZones;

  const finalThird = zones.play_v.slice(20).reduce((s, x) => s + x, 0) / n;

  const takers = new Map<number, { n: Record<VaepDelivery, number>; total: number; over: number }>();
  for (const { slug, m } of picked)
    for (const [id, type, count, v] of m.takers) {
      const row = takers.get(id) ?? { n: { corner: 0, corner_short: 0, free_kick: 0 }, total: 0, over: 0 };
      row.n[type] += count;
      row.total += count;
      row.over += v - count * data.seasons[slug].delivery_means[type];
      takers.set(id, row);
    }

  return {
    matches: n,
    defend: ({ key, families, noisy = false }) => {
      const idx = at(families);
      const [v, count] = (["f", "fn"] as const).map((k) => data.families.map((_, i) => picked.reduce((s, { m }) => s + m[k][i], 0)));
      const value = perHundred(v, count, idx);
      return {
        value: value ?? 0, count: sumAt(count, idx) / n, total: sumAt(v, idx) / n,
        reading: read(`2.7 ${key}`, "up", noisy, value, (c) => perHundred(c.f, c.fn, idx)),
      };
    },
    loss: {
      count: lost[0] / n,
      rate: lossFigure("rate"), total: lossFigure("total"), chance: lossFigure("chance"), risk: lossFigure("risk"),
    },
    plays: ({ key, types, steady }) => {
      const idx = types.map((t) => data.play_types.indexOf(t));
      const count = sumAt(own.n, idx);
      const value = perMatch(own, idx, n);
      return {
        count: count / n, value,
        reading: read(`0.8 ${key}`, "up", !steady, value, (c) => perMatch(c.types, idx, c.matches)),
        over: count && means ? overMean(own, idx, means) : null,
      };
    },
    finalThird: { value: finalThird, reading: read("1.10 final third", "up", false, finalThird, (c) => c.f3 / c.matches) },
    zones,
    takers: [...takers.entries()]
      .map(([id, t]) => ({ id, name: data.takers[String(id)] ?? "—", n: t.n, total: t.total, over: (100 * t.over) / t.total }))
      .sort((x, y) => y.total - x.total || x.id - y.id),
  };
}
