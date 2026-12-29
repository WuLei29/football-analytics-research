/**
 * teaser.ts — the lab's ready-made comparisons, cut down for the landing.
 *
 * Six metrics per comparison through the lab's own samples and formulas
 * (`comparisonPresets`, `METRIC`), so a figure on the landing is the figure
 * the lab opens on. No places: who a sample is ranked against is changing
 * (md/WEB_REVIEW_VF.md §1.3). Runs at build time; the landing ships only the
 * strings and positions below.
 */

import type { TeamLab } from "@/lib/data/types";

import { comparisonPresets, leagueOf, openLab, resolveSample, sumTotals, type ComparisonKey, type SampleSpec } from "./data";
import { isNoisy, METRIC } from "./metrics";
import { fmt, fmtDelta } from "./units";

/** What a fan asks first: results, chances, the ball, where it is played, how it suffers. */
const KEYS = ["pts_pm", "xgd_pm", "possession", "field_tilt", "xga_pm", "time_losing"];
/** The author's examples first; season against season is one click away in the lab. */
const ORDER: ComparisonKey[] = ["entrenadores", "vueltas", "campo"];

export interface TeaserRow {
  key: string;
  label: string;
  a: string;
  b: string;
  delta: string;
  /** A against B; null when the metric is a style trait. */
  better: boolean | null;
  /** 0-100 on the range of the clubs of La Liga (whole seasons), stretched to hold both samples. */
  at: { a: number; b: number; lo: number; hi: number; mean: number };
}

export interface TeaserSample {
  name: string;
  matches: number;
}

export interface TeaserComparison {
  key: ComparisonKey;
  label: string;
  a: TeaserSample;
  b: TeaserSample;
  rows: TeaserRow[];
}

function sampleName(spec: SampleSpec): string {
  if (spec.preset.startsWith("period:")) return spec.preset.slice("period:".length);
  if (spec.venue !== "all") return spec.venue === "home" ? "En casa" : "Fuera";
  return spec.preset === "first" ? "Primera vuelta" : "Segunda vuelta";
}

export function labTeaser(file: TeamLab): TeaserComparison[] {
  const lab = openLab(file);
  const presets = comparisonPresets(lab);
  return ORDER.flatMap((key) => {
    const preset = presets.find((p) => p.key === key);
    if (!preset) return [];
    const [msA, msB] = [resolveSample(lab, preset.a), resolveSample(lab, preset.b)];
    const [A, B] = [sumTotals(msA), sumTotals(msB)];
    if (!A || !B) return [];
    const league = leagueOf(lab, lab.seasons.map((s) => s.slug).filter((s) => preset.a.seasons.includes(s) || preset.b.seasons.includes(s)));
    const rows = KEYS.flatMap((k): TeaserRow[] => {
      const m = METRIC[k];
      const [a, b] = [m.get(A), m.get(B)];
      if (a === null || b === null) return [];
      const clubs = league.clubs.map((c) => m.get(c.t)).filter((v): v is number => v !== null);
      const [lo, hi] = [Math.min(...clubs), Math.max(...clubs)];
      const [from, to] = [Math.min(lo, a, b), Math.max(hi, a, b)];
      const at = (v: number) => (100 * (v - from)) / (to - from);
      return [{
        key: k, label: m.label, a: fmt(m.unit, a), b: fmt(m.unit, b), delta: fmtDelta(m.unit, a - b),
        better: m.better === null || isNoisy(m) ? null : m.better === "up" ? a > b : a < b,
        at: { a: at(a), b: at(b), lo: at(lo), hi: at(hi), mean: at(clubs.reduce((s, v) => s + v, 0) / clubs.length) },
      }];
    });
    return [{
      key, label: preset.label, rows,
      a: { name: sampleName(preset.a), matches: msA.length },
      b: { name: sampleName(preset.b), matches: msB.length },
    }];
  });
}
