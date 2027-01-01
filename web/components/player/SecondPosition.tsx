/**
 * SecondPosition — how he does in his second position, from those minutes
 * alone. Under the percentile cards, on the few pages that have it.
 *
 * Renders: "Cuando juega de lateral izquierdo", a caption with the minutes, the
 * matches and who he stands beside, and six figures per 90, each over La Liga's
 * average in the position. Nothing without `as_second`.
 * Props: `positions`.
 * Data:  `players/{player_id}.json` -> `positions` (WEB_DATA §9.z), by
 *        `src/export/positions.py` from `gold.player_match_stats`.
 *
 * No level, bar or colour (the author, 31 Dec 2026): three or four matches
 * are mostly luck, and a green would say more than they can. A season fact, so
 * the match filter does not reach it.
 */

import { dec, num } from "@/lib/format";
import { label, peerGroupLabels, player as copy, positionGroupLabels, spineMetricLabels } from "@/lib/labels";
import type { PlayerPositions } from "@/lib/data/types";

import { MetricName } from "./MetricName";

export function SecondPosition({ positions: { second, as_second: figures } }: { positions: PlayerPositions }) {
  if (second === null || figures === null) return null;
  return (
    <section aria-labelledby="segunda-posicion" className="mt-4 rounded-panel bg-panel p-6">
      <h3 id="segunda-posicion" className="text-[18px] font-semibold tracking-[-0.01em]">
        {copy.asSecond.heading(label(positionGroupLabels, second.group))}
      </h3>
      <p className="mt-1 max-w-[80ch] text-[15px] text-slate">
        {copy.asSecond.caption(num(second.minutes), figures.matches, label(peerGroupLabels, second.group))}
      </p>
      <dl className="mt-5 grid grid-cols-2 gap-x-4 gap-y-5 lg:grid-cols-6">
        {figures.metrics.map((m, i) => (
          <div key={m.key} className="relative flex flex-col">
            <dt className="text-[14px] leading-snug text-slate"><MetricName name={label(spineMetricLabels, m.key)} metric={m.key} role={second.group} end={i % 2 === 1} /></dt>
            <dd className="mt-auto pt-1.5 text-[28px] leading-none font-light tracking-[-0.03em] text-ink tabular-nums">{dec(m.value, m.decimals)}</dd>
            <dd className="mt-1.5 text-[13px] text-slate tabular-nums">{copy.asSecond.league(dec(m.league, m.decimals))}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}
