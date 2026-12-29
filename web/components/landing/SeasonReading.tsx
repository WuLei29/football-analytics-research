/**
 * SeasonReading — the landing's lead panel: the author's reading of the
 * season, text alone.
 *
 * Renders: the drawn quotation mark and heading; the paragraphs, whose
 * figures are links to the page that shows them; which matchday the text was
 * written after; the two ways on ("Ver la temporada", the latest match). A
 * season with no text says its record in one line. The season's numbers are
 * `SeasonFigures`, beside the h1.
 * Props: `overview`, `reading` (or null), `team`, the latest match's title.
 * Data:  `overview.json` -> `record`, `matches` (md/WEB_DATA.md §6);
 *        the text is `content/narratives.ts`.
 *
 * Moved here from the season page on 29 Dec 2026, at the author's request:
 * what a visitor should see on opening the site is how the season is going.
 * It replaced `SeasonHighlight`, two ranks stated side by side as the h1.
 */

import Link from "next/link";

import type { FactTarget, SeasonReading as Reading } from "@/content/narratives";
import type { Overview } from "@/lib/data/types";
import { landing } from "@/lib/labels";
import { routes } from "@/lib/routes";

import { Arrow } from "@/components/shell/Arrow";

export function SeasonReading({
  overview,
  reading,
  team,
  latestTitle,
  note,
}: {
  overview: Overview;
  reading: Reading | null;
  team: string;
  latestTitle: string | null;
  note: string | null;
}) {
  const { record, season } = overview;
  const latest = overview.matches.at(-1) ?? null;

  const hrefOf = (to: FactTarget): string => {
    switch (to.page) {
      case "season": return routes.season(team, season.slug);
      case "matches": return routes.matches(team, season.slug);
      case "match": return routes.match(team, to.id);
      case "compare": return routes.labCompare(team, to.preset);
    }
  };

  return (
    <section aria-labelledby="lectura" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8 lg:p-9">
      <div className="flex items-center gap-4">
        <svg viewBox="0 0 48 40" width="40" height="33" aria-hidden="true" className="shrink-0 text-team">
          <path d="M6 34c0-12 4-20 14-26M28 34c0-12 4-20 14-26" fill="none" stroke="currentColor" strokeWidth="5" strokeLinecap="round" />
          <circle cx="9" cy="31" r="6" fill="currentColor" />
          <circle cx="31" cy="31" r="6" fill="currentColor" />
        </svg>
        <h2 id="lectura" className="text-[26px] leading-tight font-semibold tracking-[-0.02em]">
          {landing.readingHeading(season.label)}
        </h2>
      </div>
      {note && <p className="mt-3 text-[15px] font-medium text-ink">{note}</p>}

      <div className="mt-6 max-w-[68ch] space-y-4 text-[17px] leading-[1.6]">
        {reading ? (
          reading.paragraphs.map((paragraph, i) => (
            <p key={i}>
              {paragraph.map((part, j) =>
                typeof part === "string" ? (
                  part
                ) : (
                  <Link
                    key={j}
                    href={hrefOf(part.to)}
                    className="font-semibold text-team underline decoration-team/30 decoration-2 transition-colors hover:decoration-team"
                  >
                    {part.text}
                  </Link>
                ),
              )}
            </p>
          ))
        ) : (
          <p>
            {landing.record(
              season.matches_played, season.label, record.won, record.drawn, record.lost, record.goals_for, record.goals_against,
            )}
          </p>
        )}
      </div>
      {reading && <p className="mt-4 text-[14px] text-slate">{landing.readingThrough(reading.through)}</p>}

      <div className="mt-auto flex flex-wrap gap-3 pt-8">
        <Link
          href={routes.season(team, season.slug)}
          className="rounded-full bg-team px-6 py-3.5 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep"
        >
          {landing.ctaSeason} <Arrow className="ml-1" />
        </Link>
        {latest && latestTitle && (
          <Link
            href={routes.match(team, latest.match_id)}
            className="rounded-full bg-panel-deep px-6 py-3.5 text-[15px] font-semibold transition-colors hover:bg-chalk"
          >
            {landing.ctaLatest(latestTitle)}
          </Link>
        )}
      </div>
    </section>
  );
}
