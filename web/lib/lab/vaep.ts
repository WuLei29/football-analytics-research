/**
 * vaep.ts — the VAEP of a lab sample (teams/{team}/vaep.json, WEB_DATA §10b).
 *
 * The figures live in their own file, matched to the sample by `match_id`;
 * the clubs it is ranked against come from `lib/lab/reference.ts`.
 */

import type { TeamVaep, VaepDelivery, VaepFamily, VaepPlayTypes, VaepZones } from "@/lib/data/types";

import { CLUB, type LabMatch } from "./data";

/**
 * What the reader sees: SPADL families merged into nine football ones.
 * `noisy`: the sides whose place among the clubs is mostly luck, split-half
 * under 0.3 (DATA_LAB §9.6). They keep the figure and lose the place.
 */
export const VALUE_GROUPS: readonly { key: string; label: string; families: readonly VaepFamily[]; noisy?: readonly ("f" | "a")[] }[] = [
  { key: "pass", label: "Pases y centros", families: ["pass", "cross"] },
  { key: "carry", label: "Conducciones", families: ["carry"] },
  { key: "take_on", label: "Regates", families: ["take_on"], noisy: ["a"] },
  { key: "touch", label: "Controles fallidos", families: ["touch"] },
  { key: "set_piece", label: "Córners y faltas (el envío)", families: ["set_piece"], noisy: ["a"] },
  { key: "restart", label: "Saques de banda y de puerta", families: ["restart"] },
  { key: "shot", label: "Tiros", families: ["shot"], noisy: ["a"] },
  { key: "defend", label: "Entradas, cortes y despejes", families: ["tackle", "interception", "clearance"] },
  { key: "keeper", label: "Portero", families: ["keeper"] },
];

export const DEFEND_GROUPS = [
  { key: "clearance", label: "Despejes", families: ["clearance"] },
  { key: "tackle", label: "Entradas", families: ["tackle"] },
  { key: "interception", label: "Intercepciones y bloqueos", families: ["interception"] },
] as const satisfies readonly { key: string; label: string; families: readonly VaepFamily[] }[];

/**
 * Block 0.8's rows: the tipos de jugada, set pieces folded into one.
 * `steady`: whether the figure tells clubs apart. Split-half over 2025/26, 20
 * clubs (DATA_LAB §8.6): 0.72 direct attack, 0.60 positional, 0.52 counter,
 * 0.42 direct play, 0.40 set pieces together; under 0.3 for the rest, whose
 * rank would be luck.
 */
export const PLAY_ROWS = [
  { key: "positional", types: ["positional"], steady: true },
  { key: "direct_attack", types: ["direct_attack"], steady: true },
  { key: "counter_attack", types: ["counter_attack"], steady: true },
  { key: "direct_long", types: ["direct_long"], steady: true },
  { key: "high_regain", types: ["high_regain"], steady: false },
  { key: "set_piece", types: ["corner", "free_kick", "throw_in"], steady: true },
] as const;

export interface PlayTypeValue {
  /** Plays per match. */
  count: number;
  /** VAEP per 100 plays, shots left out; null with no play. */
  value: number | null;
  /**
   * The same minus what the league makes of the same plays, type by type: a
   * club is not credited for having more free kicks than corners. Null until
   * the league is loaded. Ranked on this.
   */
  over: number | null;
  rank: number | null;
  of: number;
}

export interface Ranked {
  /** Per match, unless its user says otherwise. */
  value: number;
  /** 1 = best of `of` clubs; null under the sample floor and with nobody to rank against. */
  rank: number | null;
  of: number;
}

/** A club's sums over the matches it is ranked with. */
export interface VaepPeer {
  abbr: string;
  matches: number;
  f: number[];
  a: number[];
  loss: number[];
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

export interface ValueSample {
  matches: number;
  side: (side: "f" | "a", families: readonly VaepFamily[]) => Ranked & { count: number };
  /** `rate`: the cost of 100 losses, so losing the ball often does not count twice. */
  loss: { count: number; total: Ranked; chance: Ranked; risk: Ranked; rate: Ranked };
  plays: (types: readonly string[], steady: boolean) => PlayTypeValue;
  /** Sums over the sample, in `ZONE_IDS` order. */
  zones: VaepZones;
  takers: TakerRow[];
}

const SMALL_SAMPLE = 5;

export function valueSample(data: TeamVaep, sample: LabMatch[], seasons: string[], peers: VaepPeer[]): ValueSample | null {
  const wanted = new Set(sample.map((m) => m.matchId));
  const picked = seasons.flatMap((slug) =>
    (data.seasons[slug]?.matches ?? []).filter((m) => wanted.has(m.match_id)).map((m) => ({ slug, m })));
  const n = picked.length;
  if (n === 0) return null;

  const rivals = peers.filter((c) => c.abbr !== CLUB);
  const ranked = (total: number, of: (club: VaepPeer) => number, better: "up" | "down"): Ranked => {
    const value = total / n;
    return { value, ...place(value, (c) => of(c) / c.matches, better) };
  };

  const place = (value: number, of: (club: VaepPeer) => number, better: "up" | "down") => {
    const ahead = rivals.map(of).filter((v) => (better === "up" ? v > value : v < value)).length;
    return { rank: n < SMALL_SAMPLE || rivals.length === 0 ? null : ahead + 1, of: rivals.length + 1 };
  };

  const at = (families: readonly VaepFamily[]) => families.map((f) => data.families.indexOf(f));
  const sumAt = (row: number[], idx: number[]) => idx.reduce((s, i) => s + row[i], 0);
  const lossSum = (i: 0 | 1 | 2) => picked.reduce((s, { m }) => s + m.loss[i], 0);

  const lossCost = (loss: number[]) => (loss[0] ? (100 * (loss[1] + loss[2])) / loss[0] : 0);
  const lossRate = lossCost([lossSum(0), lossSum(1), lossSum(2)]);

  const own: VaepPlayTypes = {
    n: data.play_types.map((_, i) => picked.reduce((s, { m }) => s + m.types.n[i], 0)),
    v: data.play_types.map((_, i) => picked.reduce((s, { m }) => s + m.types.v[i], 0)),
  };
  const leagueMean = data.play_types.map((_, i) => {
    const total = (k: "n" | "v") => peers.reduce((s, c) => s + c.types[k][i], 0);
    return total("n") ? total("v") / total("n") : 0;
  });

  const zones = Object.fromEntries(
    (Object.keys(picked[0].m.zones) as (keyof VaepZones)[]).map((k) => [
      k, picked[0].m.zones[k].map((_, z) => picked.reduce((s, { m }) => s + m.zones[k][z], 0)),
    ]),
  ) as unknown as VaepZones;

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
    side: (side, families) => {
      const idx = at(families);
      return {
        ...ranked(picked.reduce((s, { m }) => s + sumAt(m[side], idx), 0),
          (c) => sumAt(c[side], idx), side === "f" ? "up" : "down"),
        count: picked.reduce((s, { m }) => s + sumAt(side === "f" ? m.fn : m.an, idx), 0) / n,
      };
    },
    loss: {
      count: lossSum(0) / n,
      total: ranked(lossSum(1) + lossSum(2), (c) => c.loss[1] + c.loss[2], "down"),
      chance: ranked(lossSum(1), (c) => c.loss[1], "down"),
      risk: ranked(lossSum(2), (c) => c.loss[2], "down"),
      rate: { value: lossRate, ...place(lossRate, (c) => lossCost(c.loss), "down") },
    },
    plays: (types, steady) => {
      const idx = types.map((t) => data.play_types.indexOf(t));
      const count = sumAt(own.n, idx);
      const over = ({ n: plays, v }: VaepPlayTypes) => {
        const all = sumAt(plays, idx);
        return all ? (100 * idx.reduce((s, i) => s + v[i] - plays[i] * leagueMean[i], 0)) / all : 0;
      };
      const known = count > 0 && peers.length > 0;
      return {
        count: count / n,
        value: count ? (100 * sumAt(own.v, idx)) / count : null,
        over: known ? over(own) : null,
        ...(known && steady ? place(over(own), (c) => over(c.types), "up") : { rank: null, of: rivals.length + 1 }),
      };
    },
    zones,
    takers: [...takers.entries()]
      .map(([id, t]) => ({ id, name: data.takers[String(id)] ?? "—", n: t.n, total: t.total, over: (100 * t.over) / t.total }))
      .sort((x, y) => y.total - x.total || x.id - y.id),
  };
}
