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
 * `PercentileCard` below is screen 03's (`components/player/PlayerPercentiles.tsx`).
 */

import type { ReactNode } from "react";

import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { ZoneBar, ZonePill } from "@/components/viz/ZoneMarks";
import { dec } from "@/lib/format";
import { label, metricDefs, metricLabels, metricUnits, profileCardLabels, season as copy } from "@/lib/labels";
import type { ProfileCard, ProfileMetric } from "@/lib/data/types";
import type { SeasonReadings } from "@/lib/season/readings";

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

/** One card of the player page: a panel and its 18px title over the rows. */
export function PercentileCard({
  title,
  children,
}: {
  title: string;
  children: ReactNode;
}) {
  return (
    <article className="rounded-panel bg-panel p-6">
      <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{title}</h3>
      <dl className="mt-5 flex flex-col gap-5">{children}</dl>
    </article>
  );
}
