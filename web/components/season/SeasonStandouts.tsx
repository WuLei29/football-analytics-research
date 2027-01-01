/**
 * SeasonStandouts — what the team does best and worst, in two cards.
 *
 * Renders: two panels side by side (stacked under lg), each with a line saying how
 * many of its metrics really stand out, then up to six in two columns of three: name
 * (its definition opens on hover, tap or focus), figure, label and bar. A
 * card never borrows from the other side of the mean: with fewer than six, the
 * free cell says how many there are. Under the filter's floor of matches, one line
 * instead of the cards.
 * Props: `readings` (lib/season/readings.ts), or null with too few matches;
 *        `min`, that floor.
 * Data:  the lab's metrics with a verdict, over the page's matches
 *        (`lab-matches.json`, WEB_DATA §10c).
 *
 * The author's decision of 1 Jan 2027 (WEB_REVIEW_VF D2): the lab's own readings drop
 * "Media tabla"; here it stays, labelled, because the Espanyol rarely has six
 * things that stand out.
 */

import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { ZoneBar, ZonePill } from "@/components/viz/ZoneMarks";
import { season as copy } from "@/lib/labels";
import type { Standout } from "@/lib/lab/standouts";
import { fmt } from "@/lib/lab/units";
import { CARD_SIZE, type SeasonReadings } from "@/lib/season/readings";

export function SeasonStandouts({ readings, min }: { readings: SeasonReadings | null; min: number }) {
  if (!readings) return <p className="rounded-panel bg-panel p-6 text-[15px] text-slate">{copy.standouts.few(min)}</p>;
  return (
    <div className="grid gap-4 lg:grid-cols-2 lg:gap-6">
      <Card side="best" items={readings.best} of={readings.of} />
      <Card side="worst" items={readings.worst} of={readings.of} />
    </div>
  );
}

function Card({ side, items, of }: { side: "best" | "worst"; items: Standout[]; of: number }) {
  const text = copy.standouts[side];
  const out = items.filter(({ r }) => r.band !== 0).length;
  return (
    <article className="rounded-panel bg-panel p-6 sm:p-7">
      <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{text.title}</h3>
      <p className="mt-1 text-[14px] leading-[1.5] text-slate">{text.count(out, items.length)}</p>
      <dl className="mt-5 grid gap-x-8 gap-y-5 sm:grid-cols-2">
        {items.map(({ m, r }) => (
          <div key={m.key} className="flex flex-col">
            <dt className="mb-2 text-[14px] leading-snug text-slate">
              <DefinedTerm label={m.label}>
                <span>{m.def}</span>
                {m.better === "down" && <span className="text-[12px] font-medium text-ink">{copy.lessIsBetter}</span>}
              </DefinedTerm>
            </dt>
            {/* Names run to one or two lines: the figures of a row still line up. */}
            <dd className="mt-auto flex flex-wrap items-center gap-x-3 gap-y-1.5">
              <span className="text-[28px] leading-none font-light tracking-[-0.03em]">{fmt(m.unit, r.value)}</span>
              <ZonePill r={r} />
            </dd>
            <dd className="mt-2.5"><ZoneBar r={r} /></dd>
          </div>
        ))}
        {items.length < CARD_SIZE && (
          <div className="self-end text-[14px] leading-[1.5] text-slate">{text.noMore(items.length, of)}</div>
        )}
      </dl>
    </article>
  );
}
