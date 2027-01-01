/**
 * KpiStrip — the five headline figures of screen 01, as raised cards.
 *
 * Renders: five white cards (2 / 3 / 5 across), each with a label on top, the
 * figure's name, the large light figure, its bar and the secondary value.
 * Props: `kpis`, in the order the export wrote them; `readings`, how far each
 *        is from the league's mean, or null with too few matches, when the cards
 *        go without label or bar.
 * Data:  `overview.json` -> `kpis[]` (md/WEB_DATA.md §6), or its sums over the
 *        chosen matches; `lib/season/readings.ts`.
 *
 * **Scaling.** `possession_pct` arrives as 41.7, not 0.417 (§5.1).
 *
 * Revised 24 Oct 2026 at the author's request: separate raised cards, not one
 * row on a flat panel. Revised 1 Jan 2027: the lab's label and bar in place of
 * the club's place in the league (WEB_REVIEW_VF V9).
 */

import { ZoneBar, ZonePill } from "@/components/viz/ZoneMarks";
import { dec, num, orEmpty, signed } from "@/lib/format";
import { kpiLabels, label } from "@/lib/labels";
import type { SeasonView } from "@/lib/data/seasonFilter";
import type { SeasonReadings } from "@/lib/season/readings";

/**
 * Secondary values that are a percentage. The file carries `25.6` for the
 * set-piece share (§6) with no unit of its own, so the sign is added here;
 * without it the note reads "25.6 de los goles", which is a count.
 */
const SHARE_SECONDARIES = new Set(["set_piece_goal_share"]);

/** Figures that carry a sign: a difference reads "+0.4" or "−0.1", never bare. */
const SIGNED = new Set(["xg_difference"]);

export function KpiStrip({ kpis, readings }: { kpis: SeasonView["kpis"]; readings: SeasonReadings | null }) {
  return (
    <dl className="grid grid-cols-2 gap-3 sm:grid-cols-3 sm:gap-4 lg:grid-cols-5">
      {kpis.map((kpi) => (
        <div
          key={kpi.key}
          className="flex flex-col rounded-panel bg-white p-5 shadow-raised ring-1 ring-ink/[0.06] odd:last:col-span-2 sm:p-6 sm:odd:last:col-span-1"
        >
          {/* DOM order is name, label, figure, bar, note (a <dl> group is dt
              then dd); `order` puts the label on top. */}
          <dt className="text-[14px] leading-snug font-medium text-ink">{label(kpiLabels, kpi.key)}</dt>
          {readings && (
            <dd className="order-first mb-3 self-start">
              <ZonePill r={readings.byKey[kpi.key] ?? null} />
            </dd>
          )}
          <dd className="mt-4 text-[clamp(40px,3.6vw,56px)] leading-[0.9] font-light tracking-[-0.04em]">
            {/* Points, goals and set-piece goals are counts; everything else
                has a decimal, a 50.0 % too. `decimals` is not in the file, so the integer
                test is the rule — the same one the export applied. */}
            {orEmpty(kpi.value, (v) =>
              SIGNED.has(kpi.key) ? signed(v, 1) : Number.isInteger(v) && kpi.unit !== "%" ? num(v) : dec(v, 1),
            )}
            {/* Only "%" is printed: "pts" and "xG" repeat what the name says. */}
            {kpi.unit === "%" && <span className="ml-1 text-[0.5em] tracking-normal">{kpi.unit}</span>}
          </dd>
          {readings && <dd className="mt-4"><ZoneBar r={readings.byKey[kpi.key] ?? null} /></dd>}
          {kpi.secondary && (
            <dd className="mt-auto pt-3 text-[14px] leading-snug text-slate">
              {SIGNED.has(kpi.key) ? signed(kpi.secondary.value, 1) : dec(kpi.secondary.value, 1)}
              {SHARE_SECONDARIES.has(kpi.secondary.key) ? " %" : ""} {label(kpiLabels, kpi.secondary.key)}
            </dd>
          )}
        </div>
      ))}
    </dl>
  );
}
