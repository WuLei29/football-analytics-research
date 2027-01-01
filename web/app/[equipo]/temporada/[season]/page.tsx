/**
 * /{equipo}/temporada/{season} — screen 01, the season overview. Pizarra world.
 *
 * Renders, top to bottom:
 *   1. the floating pill nav (Temporada marked) and the board, no photo;
 *   2. the page's <h1>, two facts (table position and points; the
 *      xG-difference rank in team blue), the record line, and the data's
 *      status locked top-right;
 *   3. the match filter (a coach, a half, any matchdays, home or away) and what it
 *      changes, all in `SeasonBoard`: the five figures as raised cards;
 *   4. the league table beside the light-blue spot panel, "partido a
 *      partido": the form strip and the trend chart, each on a white card;
 *   5. the team profile (24 rows), the six best and the six worst metrics, and
 *      the player leaders;
 *   6. the numbered exits and the footer.
 * Data:  `manifest.json`, `overview.json`, `filter.json`,
 *        `league/{season}/table.json` and `lab-matches.json` (the club's rows and
 *        the league's means, cut out here) and `squad.json` (md/WEB_DATA.md §2.1).
 *        All read at build time and shipped with the page. The heading is
 *        always the whole season's.
 *
 * Structure agreed with the author on 24 Oct 2026 (`/impeccable shape`,
 * "reading first"): interpretation frames the charts (PRODUCT.md principle
 * 3). The reading itself moved to the landing on 29 Dec 2026 (the author). The
 * data and chart encodings are the handoff's; only the interface changed
 * (md/CHANGELOG.md, 24 Oct 2026). The fixtures block of the handoff stays absent:
 * no fixture data exists in silver (WEB_PLAN.md §9.4 decision B).
 *
 * Revised the same day after the author's review: figures raised and
 * separated, the dark panel replaced by the
 * light-blue spot, green / amber / red for every verdict, and an interactive
 * trend chart in place of the two static rolling charts.
 */

import { SeasonBoard } from "@/components/season/SeasonBoard";
import { BoardFooter } from "@/components/shell/BoardFooter";
import { Exits } from "@/components/shell/Exits";
import { PillNav } from "@/components/shell/PillNav";
import {
  getLabMatches,
  getLeagueTable,
  getManifest,
  getOverview,
  getSeason,
  getSquad,
  getSeasonFilter,
  getTeam,
} from "@/lib/data/load";
import { assertWhole } from "@/lib/data/seasonFilter";
import { dataThrough } from "@/lib/data/status";
import { longDate } from "@/lib/format";
import { season as copy, landing, site } from "@/lib/labels";
import { siteLevels } from "@/lib/levels";
import { assertSameAsLab, seasonLab } from "@/lib/season/readings";

/**
 * Every published (club, season) pair becomes one static page. The manifest is
 * the authority on which pairs exist, so adding a club to `EXPORT_TEAMS` in
 * Python is all it takes to get its pages built.
 */
export async function generateStaticParams() {
  const manifest = await getManifest();
  return manifest.teams.flatMap((team) =>
    team.seasons.map((s) => ({ equipo: team.slug, season: s.slug })),
  );
}

interface PageProps {
  params: Promise<{ equipo: string; season: string }>;
}

export async function generateMetadata({ params }: PageProps) {
  const { equipo, season } = await params;
  const [team, meta] = await Promise.all([getTeam(equipo), getSeason(season)]);
  return {
    title: `${team.short_name} ${meta.label}`,
    description: site.tagline,
  };
}

export default async function SeasonPage({ params }: PageProps) {
  const { equipo, season } = await params;

  const manifest = await getManifest();
  const team = await getTeam(equipo);
  const seasonMeta = await getSeason(season);
  const overview = await getOverview(equipo, season);
  const table = await getLeagueTable(season);
  const filter = await getSeasonFilter(equipo, season);
  // Which leader rows can link to a player page: the ones squad.json lists.
  const squad = await getSquad(equipo, season);

  // The published club's own row of the profile block. The file carries all 20
  // clubs so that a comparison later needs no new file (§5).
  const profileValues =
    table.profile.values.find((v) => v.team_id === team.team_id)?.metrics ?? {};

  // The filter sums matches in the page: over all of them it must give what is
  // published, or the build stops here.
  const whole = {
    kpis: overview.kpis,
    table: table.table,
    profile: Object.fromEntries(Object.entries(profileValues).map(([key, { v }]) => [key, v])),
    leaders: overview.leaders,
  };
  assertWhole(filter, whole, table.profile.metrics, team.team_id);

  // The labels and the two cards read the lab's sums of the club's matches.
  const abbr = table.table.find((row) => row.team_id === team.team_id)!.abbr;
  const lab = overview.matches.length > 0 ? seasonLab(await getLabMatches(season), abbr) : null;
  if (lab) assertSameAsLab(filter, lab, table.profile.metrics);

  const { record } = overview;
  const played = overview.season.matches_played;
  const xgKpi = overview.kpis.find((k) => k.key === "xg_difference") ?? null;

  const short = (slug: string) => slug.replace("-", "/");

  const exits = siteLevels(team, season, squad);
  const through = dataThrough(overview, seasonMeta);

  return (
    <div className="pizarra">
      <PillNav team={equipo} season={season} seasonLabel={short(season)} active="season" />

      <main className="mx-auto max-w-[1440px] px-4 pt-[88px] sm:px-8 sm:pt-[104px] lg:px-10">
        <div className="mx-auto max-w-[1360px]">
          {/* --- The heading ------------------------------------------------ */}
          <header className="flex flex-col gap-4 lg:flex-row-reverse lg:items-start lg:justify-between lg:gap-10">
            <p className="text-[14px] text-slate lg:pt-3 lg:text-right">
              {landing.status(through.matchday, longDate(through.date))}
            </p>
            <div>
              <h1 className="text-[clamp(34px,3.9vw,58px)] leading-[1.02] font-semibold tracking-[-0.035em] text-balance">
                {played > 0 && record.league_position != null ? (
                  <>
                    {landing.headline(record.league_position, record.points)}
                    {xgKpi?.rank != null && (
                      <>
                        <br />
                        <span className="text-team">{landing.xgLine(xgKpi.rank)}</span>
                      </>
                    )}
                  </>
                ) : (
                  copy.titleEmpty(team.short_name, seasonMeta.label)
                )}
              </h1>
              <p className="mt-4 max-w-[62ch] text-[17px] leading-[1.5] text-slate">
                {played > 0
                  ? landing.record(
                      played,
                      seasonMeta.label,
                      record.won,
                      record.drawn,
                      record.lost,
                      record.goals_for,
                      record.goals_against,
                    )
                  : copy.dekEmpty(team.short_name, seasonMeta.label)}
              </p>
            </div>
          </header>

          <SeasonBoard
            team={{ slug: equipo, team_id: team.team_id, short_name: team.short_name }}
            season={season}
            competition={table.competition_name}
            complete={table.league_complete}
            whole={whole}
            file={filter}
            lab={lab}
            matches={overview.matches}
            metrics={table.profile.metrics}
            window={overview.rolling.window}
            linkable={squad?.players.map((p) => p.player_id) ?? []}
          />

          <Exits rows={exits} current="season" />

          <BoardFooter source={manifest.source} generatedAt={overview.generated_at} photoCredit={false} />
        </div>
      </main>
    </div>
  );
}
