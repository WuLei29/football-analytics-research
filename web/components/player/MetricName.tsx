/**
 * MetricName — a player metric's name, whose definition opens under it.
 *
 * Renders: `DefinedTerm` with what the metric counts; with somebody to compare
 * with, the mean of the position and the percentile; and, where it applies, that
 * less is better and how far to trust it (`lib/player/trust.ts`).
 * Props: `name`, `metric` (the key), `role`; `m`, its row on the cards, when
 *        there is one; `end`, as on `DefinedTerm`.
 * Data:  `players/{player_id}.json` -> `percentiles` (WEB_DATA §9).
 *
 * The percentile lives here since 1 Jan 2027 (WEB_REVIEW_VF D3): on the page it
 * made players who are nearly level look far apart.
 */

import { dec } from "@/lib/format";
import { label, player as copy, spineMetricDefs } from "@/lib/labels";
import type { PercentileMetric } from "@/lib/data/types";
import { dependsOnClub, trustOf } from "@/lib/player/trust";

import { DefinedTerm } from "../viz/DefinedTerm";

export function MetricName({ name, metric, role, m, end }: {
  name: string;
  metric: string;
  role: string;
  m?: PercentileMetric;
  end?: boolean;
}) {
  const trust = trustOf(role, metric);
  const note = trust === "noisy" ? copy.trust.noisyNote : trust === "loose" ? copy.trust.looseNote : dependsOnClub(role, metric) ? copy.trust.clubNote : null;
  return (
    <DefinedTerm label={name} end={end}>
      <span>{label(spineMetricDefs, metric)}</span>
      {m?.higher_is_better === false && <span className="text-[12px] font-medium text-ink">{copy.lowerIsBetter}</span>}
      {trust !== "noisy" && m?.versus && m.percentile !== null && (
        <span className="font-medium text-ink tabular-nums">
          {copy.versus(`${dec(m.versus.mean, m.decimals)}${m.scale === "pct" ? " %" : ""}`, m.percentile)}
        </span>
      )}
      {note && <span>{note}</span>}
    </DefinedTerm>
  );
}
