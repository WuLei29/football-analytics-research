/**
 * TeamProfile — the 24 metrics of screen 01's profile, in four panels: Defensa,
 * Posesión, Progresión, Finalización.
 *
 * Renders: four panels (one column on a phone, two from sm, four from xl). Each
 * is an 18px title and six rows: the metric (its definition opens on hover, tap or
 * focus), then its value with the label at the right, over the bar.
 * Props: `metrics` (the 24 descriptors, in the design order), `values` (each
 *        one's figure as printed) and `readings`, how far each is from the
 *        league's mean, or null with too few matches: then only the figures.
 * Data:  `league/{season}/table.json` -> `profile` (md/WEB_DATA.md §5.1), or its
 *        sums over the chosen matches; `lib/season/readings.ts`.
 *
 * Two rules the data carries and this component only renders:
 *
 *   - **The values are per match** (`kind: "count"` was divided by matches
 *     played), so a club with 3 matches compares with one that has 38 on the
 *     same footing (WEB_PLAN.md §9.5). The caption above says so.
 *   - **The shares are already scaled**: `possession_pct` is 41.7 (§5.1).
 *     `scale: "pct"` is what tells this component to print a % sign.
 *
 * Revised 1 Jan 2027 (WEB_REVIEW_VF V9): the lab's label and bar instead of the
 * club's place, which made neighbours look far apart. A full bar is always the
 * better end; on a style trait (blue), the higher one.
 *
 * `PercentileCard` and `PercentileRow` below are screen 03's
 * (`components/player/PlayerPercentiles.tsx`): players keep their percentile.
 */

import type { ReactNode } from "react";

import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { ZoneBar, ZonePill } from "@/components/viz/ZoneMarks";
import { dec } from "@/lib/format";
import { label, metricDefs, metricLabels, metricUnits, profileCardLabels, season as copy } from "@/lib/labels";
import type { ProfileCard, ProfileMetric } from "@/lib/data/types";
import type { SeasonReadings } from "@/lib/season/readings";

/** Pizarra tiers: the handoff's thresholds and its green / amber / red. */
function tierColor(p: number): string {
  if (p >= 70) return "var(--color-good)";
  if (p >= 45) return "var(--color-fair-fill)";
  return "var(--color-bad)";
}

/** The same tier as text: the amber fill is too light to read (`fair`). */
function tierText(p: number): string {
  return p >= 45 && p < 70 ? "var(--color-fair)" : tierColor(p);
}

const CARDS: ProfileCard[] = ["defensive", "possession", "progression", "finishing"];

export function TeamProfile({
  metrics,
  values,
  readings,
}: {
  metrics: ProfileMetric[];
  values: Record<string, number | null>;
  readings: SeasonReadings | null;
}) {
  return (
    <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
      {CARDS.map((card) => (
        <article key={card} className="rounded-panel bg-panel p-6">
          <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{profileCardLabels[card]}</h3>
          <dl className="mt-5 flex flex-col gap-5">
            {metrics
              .filter((m) => m.card === card)
              .map((metric) => {
                const v = values[metric.key] ?? null;
                const r = readings?.byKey[metric.key] ?? null;
                const unit = metric.scale === "pct" ? "%" : metricUnits[metric.key];
                return (
                  <div key={metric.key}>
                    <dt className="text-[14px] text-slate">
                      <DefinedTerm label={label(metricLabels, metric.key)}>
                        <span>{label(metricDefs, metric.key)}</span>
                        {(metric.neutral || metric.invert) && (
                          <span className="text-[12px] font-medium text-ink">
                            {metric.neutral ? copy.profileNeutral : copy.lessIsBetter}
                          </span>
                        )}
                      </DefinedTerm>
                    </dt>
                    <dd className="mt-1 flex items-center justify-between gap-3">
                      <span className="text-[17px] font-medium tabular-nums">
                        {v === null
                          ? copy.percentileEmpty
                          : `${dec(v, metric.decimals as 0 | 1 | 2 | 3)}${unit ? ` ${unit}` : ""}`}
                      </span>
                      {readings && v !== null && <ZonePill r={r} />}
                    </dd>
                    {readings && <dd className="mt-2"><ZoneBar r={r} /></dd>}
                  </div>
                );
              })}
          </dl>
        </article>
      ))}
    </div>
  );
}

/** The chalk track, filled to the percentile; empty when there is none. */
function Track({ percentile, color }: { percentile: number | null; color: string }) {
  return (
    <svg viewBox="0 0 100 6" preserveAspectRatio="none" className="h-1.5 flex-1" aria-hidden="true">
      <line x1="3" y1="3" x2="97" y2="3" stroke="var(--color-chalk)" strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
      {percentile !== null && percentile > 0 && (
        <line x1="3" y1="3" x2={3 + (94 * percentile) / 100} y2="3" stroke={color} strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
      )}
    </svg>
  );
}

/**
 * One card of percentile rows: a panel, the 18px title and, on the player
 * page, the unit in slate beside it.
 */
export function PercentileCard({
  title,
  unit,
  children,
}: {
  title: string;
  unit?: string;
  children: ReactNode;
}) {
  return (
    <article className="rounded-panel bg-panel p-6">
      <div className="flex items-baseline justify-between gap-2">
        <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{title}</h3>
        {unit && <span className="text-[13px] text-slate">{unit}</span>}
      </div>
      <dl className="mt-5 flex flex-col gap-4">{children}</dl>
    </article>
  );
}

/**
 * A label and value, then the chalk track filled to the percentile in its
 * tier (green ≥ 70, amber, red < 45), the number in the tier's text colour.
 * A null percentile keeps the track empty and prints "—": no confident bar
 * that describes nothing (a metric not ranked for this player).
 *
 * How far the metric can be trusted (31 Dec 2026, `lib/player/trust.ts`):
 * `verdict={false}` draws the bar in slate, with no tier; `instead` replaces the
 * bar and the percentile with words ("Muy variable"); `note` opens under the
 * metric's name and says why.
 */
export function PercentileRow({ label: text, printed, percentile, verdict = true, note, instead }: {
  label: string;
  printed: string;
  percentile: number | null;
  verdict?: boolean;
  note?: string;
  instead?: string;
}) {
  const tiered = percentile !== null && verdict;
  return (
    <div>
      <div className="flex items-baseline justify-between gap-3 text-[14px]">
        <dt className="text-slate">{note ? <DefinedTerm label={text}>{note}</DefinedTerm> : text}</dt>
        <dd className="shrink-0 font-medium text-ink tabular-nums">{printed}</dd>
      </div>
      {instead ? (
        <p className="mt-1 text-[13px] leading-[18px] text-slate">{instead}</p>
      ) : (
        <div className="mt-1.5 flex items-center gap-3">
          <Track percentile={percentile} color={tiered ? tierColor(percentile) : "var(--color-slate)"} />
          <span
            className="w-[3ch] text-right text-[13px] tabular-nums"
            style={{ color: tiered ? tierText(percentile) : "var(--color-slate)" }}
          >
            {percentile === null ? copy.percentileEmpty : percentile}
          </span>
        </div>
      )}
    </div>
  );
}
