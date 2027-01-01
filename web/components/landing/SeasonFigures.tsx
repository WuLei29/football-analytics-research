/**
 * SeasonFigures — the season in numbers, beside the landing's h1.
 *
 * Renders: a raised white card: the season's name, position, points and xG
 * difference as light figures, the match-by-match xG stroke across the whole
 * card, which names each match under the cursor, and the record in one line.
 * Props: `overview`.
 * Data:  `overview.json` -> `record`, `kpis`, `matches` (md/WEB_DATA.md §6).
 *
 * Raised because these are the page's headline figures (DESIGN.md, "The Two
 * Raised Things Rule"). Until the author's review of 29 Dec 2026 they headed
 * the reading, which is now text alone.
 */

import type { Overview } from "@/lib/data/types";
import { orEmpty, signed } from "@/lib/format";
import { landing } from "@/lib/labels";

import { XgStrokeReader } from "./XgStrokeReader";

export function SeasonFigures({ overview }: { overview: Overview }) {
  const { record, season } = overview;
  const xg = overview.kpis.find((k) => k.key === "xg_difference") ?? null;
  // Only what the cursor prints: the whole rows would travel with the page.
  const matches = overview.matches.map(({ matchday, opponent_short_name, is_home, goals_for, goals_against, result, xg_for, xg_against }) =>
    ({ matchday, opponent_short_name, is_home, goals_for, goals_against, result, xg_for, xg_against }));

  const figures = [
    { value: orEmpty(record.league_position, (v) => `${v}º`), label: landing.figurePosition },
    { value: String(record.points), label: landing.figurePoints },
    {
      value: orEmpty(xg?.value, (v) => signed(v, 1)),
      label: xg?.rank != null ? `${landing.figureXg} · ${landing.rankOf(xg.rank, xg.peer_n)}` : landing.figureXg,
    },
  ];

  return (
    <section aria-labelledby="cifras" className="rounded-panel bg-white p-5 shadow-raised ring-1 ring-ink/[0.06] sm:p-6">
      <h2 id="cifras" className="text-[18px] font-semibold tracking-[-0.01em]">{landing.figuresHeading(season.label)}</h2>
      {/* Between a phone and the two-column page the card is wide: the stroke
          goes beside the figures, or it would grow as tall as the text. */}
      <div className="mt-5 sm:max-lg:grid sm:max-lg:grid-cols-[auto_1fr] sm:max-lg:gap-10">
        <dl className="grid grid-cols-[auto_auto_1fr] gap-x-7 sm:gap-x-9">
          {figures.map((f) => (
            <div key={f.label} className="flex flex-col-reverse justify-end">
              <dt className="mt-2 text-[13px] leading-snug text-slate sm:text-[14px]">{f.label}</dt>
              <dd className="text-[clamp(36px,3.6vw,56px)] leading-[0.9] font-light tracking-[-0.04em]">{f.value}</dd>
            </div>
          ))}
        </dl>
        <figure className="mt-6 sm:max-lg:mt-0">
          <XgStrokeReader matches={matches} title={landing.trendTitle(matches.length)} />
          <figcaption className="mt-2 text-[14px] text-slate">{landing.trendCaption}</figcaption>
        </figure>
      </div>
      <p className="mt-4 text-[14px] text-ink">
        {landing.recordShort(record.won, record.drawn, record.lost, record.goals_for, record.goals_against)}
      </p>
    </section>
  );
}
