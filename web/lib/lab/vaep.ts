/**
 * vaep.ts — the lab's real VAEP samples (teams/{team}/vaep.json, WEB_DATA §10b).
 *
 * The rest of the lab runs on invented matches (`demo.ts`); these figures are
 * real. A sample picks the SAME matchdays the page's controls picked, and the
 * venue filter uses the real venue, so the count can differ by a few matches
 * from the invented one. When the lab is built for real both come from one
 * list and this mapping goes away.
 */

import type { TeamVaep, VaepClub, VaepDelivery, VaepFamily, VaepZones } from "@/lib/data/types";

import { resolveSample, type SampleSpec } from "./demo";

/** What the reader sees: SPADL families merged into nine football ones. */
export const VALUE_GROUPS = [
  { key: "pass", label: "Pases y centros", families: ["pass", "cross"] },
  { key: "carry", label: "Conducciones", families: ["carry"] },
  { key: "take_on", label: "Regates", families: ["take_on"] },
  { key: "touch", label: "Controles fallidos", families: ["touch"] },
  { key: "set_piece", label: "Córners y faltas (el envío)", families: ["set_piece"] },
  { key: "restart", label: "Saques de banda y de puerta", families: ["restart"] },
  { key: "shot", label: "Tiros", families: ["shot"] },
  { key: "defend", label: "Entradas, cortes y despejes", families: ["tackle", "interception", "clearance"] },
  { key: "keeper", label: "Portero", families: ["keeper"] },
] as const satisfies readonly { key: string; label: string; families: readonly VaepFamily[] }[];

export const DEFEND_GROUPS = [
  { key: "clearance", label: "Despejes", families: ["clearance"] },
  { key: "tackle", label: "Entradas", families: ["tackle"] },
  { key: "interception", label: "Intercepciones y bloqueos", families: ["interception"] },
] as const satisfies readonly { key: string; label: string; families: readonly VaepFamily[] }[];

export interface Ranked {
  /** Per match. */
  value: number;
  /** 1 = best of `of` clubs; null under the sample floor. */
  rank: number | null;
  of: number;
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
  loss: { count: number; total: Ranked; chance: Ranked; risk: Ranked };
  /** Sums over the sample, in `ZONE_IDS` order. */
  zones: VaepZones;
  takers: TakerRow[];
}

const SMALL_SAMPLE = 5;
const CLUB = "ESP";

export function valueSample(data: TeamVaep, spec: SampleSpec): ValueSample | null {
  const wanted = new Set(resolveSample({ ...spec, venue: "all" }).map((m) => `${m.season}-${m.md}`));
  const picked = spec.seasons.flatMap((slug) =>
    (data.seasons[slug]?.matches ?? [])
      .filter((m) => wanted.has(`${slug}-${m.matchday}`))
      .filter((m) => spec.venue === "all" || m.is_home === (spec.venue === "home"))
      .map((m) => ({ slug, m })));
  const n = picked.length;
  if (n === 0) return null;

  // The other clubs, over the chosen seasons. A promoted club counts for the
  // seasons it was there, so two seasons give more than 20 clubs.
  const rivals = new Map<string, VaepClub[]>();
  for (const slug of spec.seasons)
    for (const club of data.seasons[slug]?.league ?? [])
      if (club.abbr !== CLUB) rivals.set(club.abbr, [...(rivals.get(club.abbr) ?? []), club]);

  const ranked = (total: number, of: (club: VaepClub) => number, better: "up" | "down"): Ranked => {
    const value = total / n;
    const others = [...rivals.values()].map((rows) =>
      rows.reduce((s, c) => s + of(c), 0) / rows.reduce((s, c) => s + c.matches, 0));
    const ahead = others.filter((v) => (better === "up" ? v > value : v < value)).length;
    return { value, rank: n < SMALL_SAMPLE ? null : ahead + 1, of: others.length + 1 };
  };

  const at = (families: readonly VaepFamily[]) => families.map((f) => data.families.indexOf(f));
  const sumAt = (row: number[], idx: number[]) => idx.reduce((s, i) => s + row[i], 0);
  const lossSum = (i: 0 | 1 | 2) => picked.reduce((s, { m }) => s + m.loss[i], 0);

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
    },
    zones,
    takers: [...takers.entries()]
      .map(([id, t]) => ({ id, name: data.takers[String(id)] ?? "—", n: t.n, total: t.total, over: (100 * t.over) / t.total }))
      .sort((x, y) => y.total - x.total || x.id - y.id),
  };
}
