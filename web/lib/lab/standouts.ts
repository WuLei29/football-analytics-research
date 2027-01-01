/**
 * standouts.ts — what a sample does best and worst, for the lab's readings and
 * the two cards of Temporada.
 *
 * Only metrics with a verdict. One per `TOPIC` goes first, or three ways of
 * counting the same shots would fill the list.
 */

import { isNoisy, METRICS, type Chapter, type LabMetric } from "./metrics";
import type { ZoneReading } from "./zones";

export interface Standout {
  m: LabMetric;
  r: ZoneReading;
}

/** Shots by tipo de jugada and the xG of each phase: too small a thing to sum up a team. */
const MINOR = /^shots_(?!ag)|^phase_xg_/;

/** The metrics that can stand out: a chapter's or, with none, those of how the team plays. */
export const candidates = (chapter: Chapter | null = null): LabMetric[] =>
  METRICS.filter((m) => m.better !== null && !m.part && !isNoisy(m)
    && (chapter ? m.chapter === chapter : m.chapter !== "resumen" && m.chapter !== "marcador" && !MINOR.test(m.key)));

/** Metrics that say nearly the same thing count as one. */
const TOPIC: [string, RegExp][] = [
  ["fases", /^(phase_|settled_|fast_|unsettled_|buildup_)/],
  ["tiros", /^open_xg|^shots_(?!ag|corner|free|throw|direct_free|penalty)/],
  ["entradas", /^(ft_entries|entries_|box_entries_pm|box_touches|field_tilt)/],
  ["concede", /^(xga_pm|shots_ag|box_entries_ag)/],
  ["presion", /^(ppda|high_to|opp_build)/],
  ["recuperar", /^(regain_secs|counterpress)/],
  ["contras", /^(counter|regain_shot)/],
  ["estrategia", /^(sp_xg_pm|corners_pm)|^shots_(corner|free|throw|direct_free|penalty)/],
];
const topicOf = (key: string) => TOPIC.find(([, re]) => re.test(key))?.[0] ?? key;

/** One side of the mean (1 better, -1 worse), furthest first, one per topic. */
export function bySide(read: Standout[], side: 1 | -1): { first: Standout[]; repeated: Standout[] } {
  const seen = new Set<string>();
  const first: Standout[] = [];
  const repeated: Standout[] = [];
  for (const x of read.filter(({ r }) => side * r.distance > 0).sort((a, b) => side * (b.r.distance - a.r.distance))) {
    const topic = topicOf(x.m.key);
    (seen.has(topic) ? repeated : first).push(x);
    seen.add(topic);
  }
  return { first, repeated };
}

/**
 * Up to `most` of one side, never from the other, so there can be fewer: one
 * per topic, then a second of a topic until the list is full. In order of
 * distance.
 */
export function fullSide(read: Standout[], side: 1 | -1, most: number): Standout[] {
  const { first, repeated } = bySide(read, side);
  return [...first, ...repeated].slice(0, most).sort((a, b) => side * (b.r.distance - a.r.distance));
}
