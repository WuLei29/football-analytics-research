"use client";

/**
 * SeasonBoard — screen 01 under its heading: the match filter and every block
 * it changes.
 *
 * Renders: the filter (`SeasonFilter`) and a line saying what is being compared
 * with what; the five figures; the league table beside the spot panel (form
 * strip and trend chart); the team profile; the best and worst; the player leaders.
 * Props: the published club and season; `whole`, the blocks for the season so
 *        far; `file`, the matches the filter sums; `matches`, the season's,
 *        for the form strip and the trend; `lab`, the lab's sums of the club's
 *        matches, for the labels and the two cards (null before the first match).
 * Data:  `overview.json`, `league/{season}/table.json` and `filter.json`
 *        (md/WEB_DATA.md §5, §6, §6.1), joined by the page.
 *
 * The whole season is drawn from the published files; any other choice is
 * summed here by `lib/data/seasonFilter.ts` from rows shipped with the page (16
 * KB compressed for a full season), with no request. The build stops if those
 * sums do not give the published season.
 *
 * The author's rules (29 Dec 2026): the table is of the chosen matchdays, the
 * figures and the profile are read against the clubs' whole season,
 * and the leaders are of the choice alone. There is no switch for the
 * reference here; that belongs to the lab. A table of some matchdays qualifies
 * nobody, so its Europe and relegation marks go.
 *
 * The choice is in the address, so it survives a trip to a match and back, and
 * a view can be shared.
 */

import Link from "next/link";
import { useEffect, useMemo, useState } from "react";

import { FormStrip } from "@/components/season/FormStrip";
import { KpiStrip } from "@/components/season/KpiStrip";
import { LeagueTable } from "@/components/season/LeagueTable";
import { PlayerLeaders } from "@/components/season/PlayerLeaders";
import { SeasonFilter } from "@/components/season/SeasonFilter";
import { SeasonStandouts } from "@/components/season/SeasonStandouts";
import { SeasonTrend } from "@/components/season/SeasonTrend";
import { TeamProfile } from "@/components/season/TeamProfile";
import { Arrow } from "@/components/shell/Arrow";
import { ZoneKey } from "@/components/viz/ZoneMarks";
import { daysOf, fromQuery, isWhole, runs, seasonView, toQuery, WHOLE_SEASON, type SeasonSelection, type SeasonView } from "@/lib/data/seasonFilter";
import { num } from "@/lib/format";
import { season as copy, matchList } from "@/lib/labels";
import { routes } from "@/lib/routes";
import { seasonReadings, type SeasonLab } from "@/lib/season/readings";
import type { OverviewMatch, ProfileMetric, SeasonFilterFile } from "@/lib/data/types";

const FORM_CELLS = 10;

export function SeasonBoard({
  team,
  season,
  competition,
  complete,
  whole,
  file,
  lab,
  matches,
  metrics,
  window: rollingWindow,
  linkable,
}: {
  team: { slug: string; team_id: number; short_name: string };
  season: string;
  competition: string;
  /** The league is over: the table is final. */
  complete: boolean;
  whole: SeasonView;
  file: SeasonFilterFile;
  lab: SeasonLab | null;
  matches: OverviewMatch[];
  metrics: ProfileMetric[];
  window: number;
  /** Player ids with a page this season (`squad.json`). */
  linkable: number[];
}) {
  const [selection, setSelection] = useState<SeasonSelection>(WHOLE_SEASON);
  const played = useMemo(() => matches.map((m) => m.matchday), [matches]);

  // Read after mount: the page is static, so its HTML is always the season.
  useEffect(() => {
    setSelection(fromQuery(new URLSearchParams(window.location.search), file, played));
  }, [file, played]);

  const choose = (next: SeasonSelection) => {
    setSelection(next);
    const url = new URL(window.location.href);
    for (const [name, value] of Object.entries(toQuery(next, played))) {
      if (value) url.searchParams.set(name, value);
      else url.searchParams.delete(name);
    }
    window.history.replaceState(window.history.state, "", url);
  };

  const isSeason = isWhole(selection);
  const filtered = useMemo(
    () => (isWhole(selection) ? null : seasonView(file, whole, metrics, team.team_id, selection)),
    [file, whole, metrics, team.team_id, selection],
  );
  const view = isSeason ? whole : filtered;
  const readings = useMemo(() => lab && seasonReadings(file, lab, metrics, selection), [file, lab, metrics, selection]);
  const { venue } = selection;
  const days = daysOf(file, selection);
  const shown = matches.filter((m) => (!days || days.includes(m.matchday)) && (venue === "all" || m.is_home === (venue === "home")));

  // The choice in words, for the table's caption and the far headings.
  const f = copy.filter;
  const preset = file.presets.find((p) => p.key === selection.preset);
  const spans = days ? runs(days, played) : [];
  const daysName =
    spans.length === 0 ? null : spans.length > 1 ? f.count(days!.length) : spans[0][0] === spans[0][1] ? f.one(spans[0][0]) : f.range(...spans[0]);
  const groupName = preset ? (preset.label ?? f.half[preset.key]) : daysName;
  const name = venue === "all" ? groupName : groupName ? `${groupName}, ${f.at[venue]}` : f.atAlone[venue];
  const tableWhat = [
    ...(spans.length === 0 ? [] : [spans.length > 1 ? copy.tableDaysPicked(days!.length) : copy.tableDays(...spans[0])]),
    ...(venue === "all" ? [] : [copy.tableVenue[venue]]),
  ];
  const wins = (r: OverviewMatch["result"]) => shown.filter((m) => m.result === r).length;

  return (
    <>
      {matches.length > 1 && (
        <div className="mt-8 lg:mt-10">
          <SeasonFilter presets={file.presets} matches={matches} selection={selection} days={days} daysName={daysName} onChange={choose} />
          <p aria-live="polite" className="mt-3 max-w-[110ch] text-[14px] leading-[1.5] text-slate">
            {isSeason ? (
              f.hint
            ) : shown.length > 0 ? (
              <>
                <span className="font-medium text-ink">
                  {f.record(shown.length, matchList.recordLine(wins("W"), wins("D"), wins("L")))}
                </span>{" "}
                {f.tableOf(days !== null, venue)}{" "}
                {shown.length < file.min_matches ? (
                  <span className="font-medium text-ink">{f.few(file.min_matches)}</span>
                ) : (
                  f.reference(venue)
                )}
              </>
            ) : null}
          </p>
        </div>
      )}

      {view === null ? (
        <p className="mt-6 rounded-panel bg-panel p-8 text-[17px]">{f.empty(venue === "away" ? "away" : "home")}</p>
      ) : (
        <>
          {/* --- The five figures, raised ------------------------------------ */}
          <section aria-labelledby="cifras" className="mt-5">
            <h2 id="cifras" className="sr-only">
              {copy.figuresHeading}
            </h2>
            <KpiStrip kpis={view.kpis} readings={readings} />
            {readings && <div className="mt-4"><ZoneKey open={false} /></div>}
          </section>

          {/* --- Table beside the spot panel ---------------------------------- */}
          <div className="mt-6 grid gap-6 lg:mt-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.15fr)] lg:gap-8">
            <section aria-labelledby="tabla" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
              <h2 id="tabla" className="text-[22px] font-semibold tracking-[-0.02em]">
                {copy.tableHeading}
              </h2>
              <p className="mt-1 text-[14px] text-slate">
                {!isSeason
                  ? copy.tableCaptionFilter(competition, tableWhat)
                  : complete
                    ? copy.tableCaption(competition)
                    : copy.tableCaptionRunning(competition)}
              </p>
              {/* The rows share whatever height the other column asks for. */}
              <div className="mt-5 flex-1">
                <LeagueTable rows={view.table} highlight={team.team_id} season={season} zones={isSeason} />
              </div>
              {isSeason && <p className="mt-4 text-[13px] text-slate">{copy.zoneLegend}</p>}
            </section>

            <section aria-labelledby="partidos" className="flex flex-col gap-4 rounded-panel bg-spot p-4 sm:p-6">
              <div className="flex flex-wrap items-start justify-between gap-x-6 gap-y-3 px-2 pt-2">
                <div>
                  <h2 id="partidos" className="text-[26px] leading-tight font-semibold tracking-[-0.02em]">
                    {copy.spotHeading}
                  </h2>
                  <p className="mt-2 max-w-[46ch] text-[15px] text-spot-text">{copy.spotDek}</p>
                </div>
                {matches.length > 0 && (
                  <Link
                    href={routes.matches(team.slug, season)}
                    className="rounded-full bg-team px-5 py-3 text-[15px] font-semibold whitespace-nowrap text-white transition-colors hover:bg-team-deep"
                  >
                    {copy.matchesLinkN(num(matches.length))} <Arrow className="ml-1" />
                  </Link>
                )}
              </div>

              <div className="rounded-row bg-white p-4 sm:p-5">
                <h3 className="text-[18px] font-semibold tracking-[-0.01em]">
                  {copy.formHeadingN(Math.min(shown.length, FORM_CELLS), shown.length <= FORM_CELLS)}
                </h3>
                <div className="mt-3">
                  <FormStrip matches={shown} team={team.slug} count={FORM_CELLS} />
                </div>
                {shown.length > 0 && <p className="mt-3 text-[13px] text-slate">{copy.formLegend}</p>}
              </div>

              {/* Takes what is left of the league table's height. */}
              <div className="flex flex-1 flex-col rounded-row bg-white p-4 sm:p-5">
                <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{copy.rollingHeading}</h3>
                <div className="mt-3 flex flex-1 flex-col">
                  {/* Keyed by the choice: a new one starts on its own latest match. */}
                  <SeasonTrend
                    key={shown.map((m) => m.matchday).join()}
                    team={team.short_name}
                    window={rollingWindow}
                    matches={shown.map((m) => ({
                      matchday: m.matchday,
                      opponent: m.opponent_short_name,
                      isHome: m.is_home,
                      goalsFor: m.goals_for,
                      goalsAgainst: m.goals_against,
                      result: m.result,
                      xgFor: m.xg_for,
                      xgAgainst: m.xg_against,
                    }))}
                  />
                </div>
              </div>
            </section>
          </div>

          {/* --- Profile ------------------------------------------------------ */}
          <section aria-labelledby="perfil" className="mt-10 lg:mt-14">
            <h2 id="perfil" className="text-[22px] font-semibold tracking-[-0.02em]">
              {copy.profileHeading}
              {name && <ChoiceTag name={name} />}
            </h2>
            <p className="mt-1 max-w-[80ch] text-[15px] text-slate">{copy.profileCaption(readings !== null)}</p>
            <div className="mt-5">
              <TeamProfile metrics={metrics} values={view.profile} readings={readings} />
            </div>
          </section>

          {/* --- Best and worst ------------------------------------------------ */}
          <section aria-labelledby="mejor-peor" className="mt-10 lg:mt-14">
            <h2 id="mejor-peor" className="text-[22px] font-semibold tracking-[-0.02em]">
              {copy.standouts.heading}
              {name && <ChoiceTag name={name} />}
            </h2>
            {readings && <p className="mt-1 max-w-[80ch] text-[15px] text-slate">{copy.standouts.caption(readings.of, venue)}</p>}
            <div className="mt-5">
              <SeasonStandouts readings={readings} min={file.min_matches} />
            </div>
          </section>

          {/* --- Leaders ------------------------------------------------------ */}
          <section aria-labelledby="destacados" className="mt-10 lg:mt-14">
            <h2 id="destacados" className="text-[22px] font-semibold tracking-[-0.02em]">
              {copy.leadersHeading}
              {name && <ChoiceTag name={name} />}
            </h2>
            <p className="mt-1 text-[15px] text-slate">{isSeason ? copy.leadersCaption : copy.leadersCaptionFilter}</p>
            <div className="mt-5">
              <PlayerLeaders leaders={view.leaders} team={team.slug} season={season} linkable={new Set(linkable)} />
            </div>
          </section>
        </>
      )}
    </>
  );
}

/** The choice, beside the heading of a block far from the filter. */
function ChoiceTag({ name }: { name: string }) {
  return <span className="font-normal text-team"> · {name}</span>;
}
