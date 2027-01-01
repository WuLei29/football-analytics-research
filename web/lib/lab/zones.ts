/**
 * zones.ts — how far a figure is from the league's mean, as a zone of the
 * table (md/DATA_LAB.md §9.7; the author's decision of 29 Dec 2026).
 *
 *   distance = (figure − mean) / s × n / (n + k),   k = 19 × (1 − r) / r
 *
 * `mean` is that of the clubs it is compared with, `n` the sample's matches,
 * `r` and `s` the metric's reliability and the real spread between clubs
 * (`reliability.ts`, written by `npm run lab:reliability -- --write`). The
 * second factor pulls a short sample, or a metric that swings by chance,
 * toward the mean: few figures stand out when little is known.
 *
 * A zone is a distance, not a place: two clubs, or twelve, can share one.
 */

import { HALF, RELIABILITY } from "./reliability";

/** Which way is better; null = a style trait, no verdict. */
export type Direction = "up" | "down" | null;

/** -2 "Nivel descenso" … 2 "Nivel Champions"; on a trait, much less … much more. */
export type ZoneBand = -2 | -1 | 0 | 1 | 2;

/** Distances where a zone starts, in real standard deviations between clubs. */
const NEAR = 0.5;
const FAR = 1.25;

export interface ClubFigure {
  abbr: string;
  v: number | null;
}

/** A sample's figure read against the clubs of its reference. */
export interface Reading {
  value: number;
  mean: number;
  better: Direction;
  /** Mostly luck: no zone and no bar, only the figure. */
  noisy: boolean;
  /** Adjusted distance to the mean; positive = better, or more on a trait. */
  distance: number;
  band: ZoneBand;
  /** The figures between which this sample would be "Media tabla"; null when noisy. */
  middle: [number, number] | null;
  /** Every club of the reference, the sample's own included. */
  clubs: { abbr: string; v: number }[];
}

/** What a label and its bar need: a reading without the clubs, which only the dots of the lab's detail draw. */
export type ZoneReading = Omit<Reading, "clubs">;

export function bandOf(distance: number): ZoneBand {
  const size = Math.abs(distance) >= FAR ? 2 : Math.abs(distance) >= NEAR ? 1 : 0;
  return (distance < 0 ? -size || 0 : size) as ZoneBand;
}

/** Null with no figure or nobody to compare with. `matches`: the sample's. */
export function readAgainst(
  metric: { key: string; better: Direction; noisy: boolean }, value: number | null, matches: number, reference: ClubFigure[],
): Reading | null {
  const clubs = reference.filter((c): c is { abbr: string; v: number } => c.v !== null && Number.isFinite(c.v));
  if (value === null || !Number.isFinite(value) || clubs.length === 0) return null;
  const mean = clubs.reduce((s, c) => s + c.v, 0) / clubs.length;
  return { ...readFrom(metric, value, matches, mean), clubs };
}

/** The same against a mean already taken. `known`: the metric's reliability, when it is not one of the lab's. */
export function readFrom(
  metric: { key: string; better: Direction; noisy: boolean }, value: number, matches: number, mean: number, known = RELIABILITY[metric.key],
): ZoneReading {
  const base = { value, mean, better: metric.better, noisy: metric.noisy };
  if (metric.noisy) return { ...base, distance: 0, band: 0, middle: null };
  if (!known) throw new Error(`"${metric.key}" has no reliability: run npm run lab:reliability -- --write`);
  const { r, s } = known;
  const weight = matches / (matches + (HALF * (1 - r)) / r);
  const distance = ((metric.better === "down" ? -1 : 1) * (value - mean) * weight) / s;
  const half = (NEAR * s) / weight;
  return { ...base, distance, band: bandOf(distance), middle: [mean - half, mean + half] };
}

const TABLE = ["Nivel descenso", "Zona baja", "Media tabla", "Nivel Europa", "Nivel Champions"];
const TRAIT = ["Mucho menos", "Menos que la media", "En la media", "Más que la media", "Mucho más"];
export const NOISY_LABEL = "Muy variable";

export const zoneLabel = (r: Pick<Reading, "band" | "better" | "noisy">): string =>
  (r.noisy ? NOISY_LABEL : (r.better === null ? TRAIT : TABLE)[r.band + 2]);

/** How much of the bar is filled, %: half is the mean, full is two deviations better. */
export const barFill = (r: ZoneReading): number => Math.max(4, Math.min(100, 50 + 25 * r.distance));
