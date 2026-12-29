/**
 * LandingPage — the whole landing, for one (club, season). Shared by `/` (the
 * season `getHomeSeason` picks) and `/{equipo}/inicio/{season}` (any other,
 * from the nav's season menu; 3 Nov 2026, at the author's request). One page,
 * two addresses, so they cannot drift.
 *
 * Renders, top to bottom:
 *   1. the floating pill nav, over the stadium photo;
 *   2. the board, rising over the photo's lower edge: what the site is for
 *      (the page's <h1>), one line on it, the way into the Laboratorio, the
 *      author and the data's status; beside it, the season in numbers
 *      (`SeasonFigures`);
 *   3. left, the author's reading of the season (`SeasonReading`); right, the
 *      depth index 01–05;
 *   4. the light-blue spot panel: the Laboratorio, already comparing
 *      (`LabTeaser`, the signature interaction);
 *   5. the latest match, tiro a tiro, where a shot draws its possession;
 *   6. the mission and who is behind it, then provenance and credits.
 * Props: `teamSlug`, `seasonSlug`.
 * Data:  `manifest.json`, the season's `overview.json`, its `squad.json`, the
 *        latest match's file (md/WEB_DATA.md §2.1) and the club's `lab.json`
 *        (§10c), summed here. Everything is read at build time; the only
 *        JavaScript shipped is `LabTeaser`, `ChainPitch` and the nav's menu.
 *
 * Re-arranged on 29 Dec 2026 around the author's mission ("hecha por un
 * perico para todos los pericos"): purpose first, then how the season is
 * going, then the lab. Before, the h1 was two league ranks and the spot was
 * the latest match. Visual system: DESIGN.md.
 */

import Link from "next/link";
import type { ReactNode } from "react";

import { Arrow } from "@/components/shell/Arrow";
import { BoardFooter } from "@/components/shell/BoardFooter";
import { PillNav } from "@/components/shell/PillNav";
import { ShotLegend } from "@/components/matches/ShotLegend";
import { rivalStyle } from "@/lib/clubs";
import { brand } from "@/lib/brand";
import { seasonReading } from "@/content/narratives";
import { getHomeSeason, getManifest, getMatch, getOverview, getSeason, getSquad, getTeam, getTeamLab } from "@/lib/data/load";
import { dataThrough } from "@/lib/data/status";
import { longDate } from "@/lib/format";
import { labTeaser } from "@/lib/lab/teaser";
import { landing, leaderLabels } from "@/lib/labels";
import { siteLevels } from "@/lib/levels";
import { routes } from "@/lib/routes";

import { ChainPitch, type Chain, type ChainShot } from "./ChainPitch";
import { DepthIndex } from "./DepthIndex";
import { LabTeaser } from "./LabTeaser";
import { SeasonFigures } from "./SeasonFigures";
import { SeasonReading } from "./SeasonReading";
import { CompareThumb, FigureThumb, ShotsThumb } from "./Thumbs";
import { XgStroke } from "./XgStroke";

export async function LandingPage({ teamSlug, seasonSlug }: { teamSlug: string; seasonSlug: string }) {
  const manifest = await getManifest();
  const team = await getTeam(teamSlug);
  const season = await getSeason(seasonSlug);
  const home = await getHomeSeason(teamSlug);

  // The home season is not the current one only in the weeks before matchday 1.
  const fellBack = season.slug === home.slug && home.slug !== manifest.default.season;

  const [overview, squad, lab] = await Promise.all([
    getOverview(team.slug, season.slug),
    getSquad(team.slug, season.slug),
    getTeamLab(team.slug),
  ]);

  // A finished season opens on its two halves, the current one on its coaches.
  const comparisons = labTeaser(lab);
  const wanted = lab.seasons[season.slug]?.complete ? "vueltas" : "entrenadores";
  const firstComparison = comparisons.find((c) => c.key === wanted) ?? comparisons[0] ?? null;

  // The latest match and the possessions its shots point at.
  const latest = overview.matches.at(-1) ?? null;
  const matchFile = latest ? await getMatch(team.slug, season.slug, latest.match_id) : null;
  const teamSide = matchFile?.match.team_side ?? "home";
  const rivalSide = teamSide === "home" ? "away" : "home";

  const shots: ChainShot[] = (matchFile?.shots ?? []).map((s) => ({
    shot_id: s.shot_id,
    side: s.side,
    name: s.name,
    minute: s.minute,
    x: s.x,
    y: s.y,
    xg: s.xg,
    outcome: s.outcome,
    s: s.s ?? null,
  }));
  const ownGoals = matchFile?.own_goals ?? [];
  const chains: Record<number, Chain> = {};
  for (const shot of [...shots, ...ownGoals]) {
    const seq = shot.s != null ? matchFile?.sequences[shot.s] : undefined;
    if (shot.side === teamSide && shot.s != null && seq && seq.points.length > 1) {
      chains[shot.s] = {
        points: seq.points,
        events: seq.events,
        passes: seq.passes,
        duration_s: seq.duration_s,
        xt: seq.xt,
      };
    }
  }
  const ourShots = shots.filter((s) => s.side === teamSide);

  // "Elche 3–1 ESP", in home–away order, as a scoreboard reads.
  const latestTitle =
    matchFile &&
    `${matchFile.match.home.short_name} ${matchFile.match.home.goals}–${matchFile.match.away.goals} ${matchFile.match.away.short_name}`;

  const scorer = overview.leaders.find((l) => l.key === "goals")?.rows[0] ?? null;
  const through = dataThrough(overview, season);
  const seasonLabelShort = season.slug.replace("-", "/");

  const thumbs: Record<string, ReactNode> = {
    season: (
      <XgStroke
        size="thumb"
        className="w-[76px] sm:w-[112px]"
        values={overview.matches.map((m) => m.xg_for - m.xg_against)}
        title={landing.thumbSeason}
      />
    ),
    match: <ShotsThumb shots={ourShots} ownGoals={ownGoals.filter((g) => g.side === teamSide)} title={landing.thumbMatch} />,
    player: scorer && <FigureThumb value={String(scorer.value)} unit={leaderLabels.goals.toLowerCase()} name={scorer.name} />,
    lab: firstComparison && <CompareThumb rows={firstComparison.rows.slice(0, 4).map((r) => r.at)} title={landing.thumbLab} />,
  };
  const rows = siteLevels(team, season.slug, squad).map((level) => ({ ...level, thumb: thumbs[level.key] ?? null }));

  const tools = [
    { ...landing.lab.tools.team, href: routes.labTeam(team.slug) },
    { ...landing.lab.tools.compare, href: routes.labCompare(team.slug, firstComparison?.key) },
    { ...landing.lab.tools.sequences, href: routes.labSequences(team.slug) },
  ];

  return (
    <div className="pizarra">
      <PillNav team={team.slug} season={season.slug} seasonLabel={seasonLabelShort} active="home" />

      {/* The stadium. Decorative to a screen reader: the page says what it
          is in words; the credit is in the footer, as CC BY requires. */}
      <div className="relative h-[clamp(220px,36vh,420px)] overflow-hidden bg-team-deep">
        <img
          src={brand.stadiumPhoto.src}
          srcSet={brand.stadiumPhoto.srcSet}
          sizes="100vw"
          width={brand.stadiumPhoto.width}
          height={brand.stadiumPhoto.height}
          alt=""
          fetchPriority="high"
          className="h-full w-full object-cover object-[50%_46%]"
        />
        {/* A wash from the top, so the pill and the bright roof do not fight. */}
        <div className="absolute inset-0 bg-[linear-gradient(180deg,rgb(10_20_40/0.38),rgb(10_20_40/0)_42%)]" />
      </div>

      <main className="relative z-10 mx-3 -mt-14 rounded-t-board bg-board px-4 pt-5 sm:mx-6 sm:px-8 lg:mx-10 lg:-mt-28 lg:px-10 lg:pt-7">
        <div className="mx-auto max-w-[1360px]">
          {/* --- What the site is for --------------------------------------- */}
          <header className="grid gap-x-8 gap-y-8 pb-6 lg:grid-cols-[1.55fr_1fr] lg:items-center lg:pb-8">
            <div>
              <h1 className="text-[clamp(34px,3.9vw,58px)] leading-[1.02] font-semibold tracking-[-0.035em] text-balance">
                {landing.h1[0]} <span className="text-team">{landing.h1[1]}</span>
              </h1>
              <p className="mt-4 max-w-[60ch] text-[17px] leading-[1.5] text-slate">{landing.lead}</p>
              <p className="mt-6 flex flex-wrap gap-3">
                <Link
                  href={routes.lab(team.slug)}
                  className="rounded-full bg-team px-6 py-3.5 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep"
                >
                  {landing.ctaLab} <Arrow className="ml-1" />
                </Link>
                <Link
                  href={`${routes.methodology()}#mision`}
                  className="rounded-full bg-panel-deep px-6 py-3.5 text-[15px] font-semibold transition-colors hover:bg-chalk"
                >
                  {landing.ctaMission}
                </Link>
              </p>
              <p className="mt-6 text-[14px] text-slate">
                {landing.byline} <a href="#autor" className="font-semibold text-ink hover:text-team">{brand.author.name}</a>
                <span className="block sm:inline">
                  <span className="hidden sm:inline"> · </span>
                  {landing.status(through.matchday, longDate(through.date))}
                </span>
              </p>
            </div>
            <SeasonFigures overview={overview} />
          </header>

          <div className="grid gap-6 lg:grid-cols-[1.55fr_1fr] lg:gap-8">
            <SeasonReading
              overview={overview}
              reading={seasonReading(team.slug, season.slug)}
              team={team.slug}
              latestTitle={latestTitle}
              note={fellBack ? landing.previousSeasonNote(season.label) : null}
            />
            <DepthIndex rows={rows} />
          </div>

          {/* --- The Laboratorio, the page's spot --------------------------- */}
          {firstComparison && (
            <section
              aria-labelledby="laboratorio"
              className="mt-6 grid gap-8 rounded-panel bg-spot p-6 sm:p-8 lg:mt-8 lg:grid-cols-[1fr_1.7fr] lg:p-10"
            >
              <div className="flex flex-col">
                <h2 id="laboratorio" className="text-[26px] leading-tight font-semibold tracking-[-0.02em]">
                  {landing.lab.heading}
                </h2>
                <p className="mt-3 max-w-[46ch] text-[16px] leading-[1.55] text-spot-text">{landing.lab.lead}</p>
                <ul className="mt-5 flex flex-col gap-2">
                  {tools.map((tool) => (
                    <li key={tool.title}>
                      <Link
                        href={tool.href}
                        className="group block rounded-row bg-white px-5 py-4 transition-colors hover:bg-spot-deep focus-visible:bg-spot-deep"
                      >
                        <span className="flex items-center gap-2 text-[18px] font-semibold tracking-[-0.01em] text-team">
                          {tool.title} <Arrow className="text-[0.9em]" />
                        </span>
                        <span className="block text-[14px] text-spot-text">{tool.dek}</span>
                      </Link>
                    </li>
                  ))}
                </ul>
              </div>
              <LabTeaser team={team.slug} comparisons={comparisons} initial={firstComparison.key} />
            </section>
          )}

          {matchFile && latest && (
            /* The opponent in its club colour, as on its match page
               (2 Nov 2026, DESIGN.md "Club identity"). */
            <section
              aria-labelledby="ultimo"
              className="mt-6 grid gap-8 rounded-panel bg-panel p-6 text-ink sm:p-8 lg:mt-8 lg:grid-cols-[1fr_2.2fr] lg:p-10"
              style={rivalStyle(matchFile.match[rivalSide].color)}
            >
              <div className="flex flex-col">
                <h2 id="ultimo" className="text-[26px] leading-tight font-semibold tracking-[-0.02em]">
                  {landing.latestHeading}
                </h2>
                <p className="mt-2 text-[15px] text-slate">
                  {landing.latestMeta(latest.matchday, longDate(latest.date))}
                </p>
                <p className="mt-5 text-[32px] leading-none font-light tracking-[-0.03em]">{latestTitle}</p>
                <p className="mt-6 max-w-[38ch] text-[15px] leading-[1.5] text-slate">{landing.latestHint}</p>
                <Link
                  href={routes.match(team.slug, latest.match_id)}
                  className="mt-8 hidden self-start rounded-full bg-team px-6 py-3.5 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep lg:inline-block"
                >
                  {landing.openMatch} <Arrow className="ml-1" />
                </Link>
              </div>
              <div>
                <ChainPitch
                  shots={shots}
                  ownGoals={ownGoals}
                  chains={chains}
                  teamSide={teamSide}
                  abbr={{ team: matchFile.match[teamSide].abbr, rival: matchFile.match[rivalSide].abbr }}
                  legend={<ShotLegend rival={matchFile.match[rivalSide].abbr} ownGoals={ownGoals} teamSide={teamSide} unlinked />}
                />
                {/* The same link, after the pitch on a phone, where the
                    columns stack and the left one's button would come first. */}
                <Link
                  href={routes.match(team.slug, latest.match_id)}
                  className="mt-6 inline-block rounded-full bg-team px-6 py-3.5 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep lg:hidden"
                >
                  {landing.openMatch} <Arrow className="ml-1" />
                </Link>
              </div>
            </section>
          )}

          <section
            aria-labelledby="autor"
            className="mt-6 grid gap-6 rounded-panel bg-panel p-6 sm:p-8 lg:mt-8 lg:grid-cols-[1fr_2.2fr] lg:p-10"
          >
            <h2 id="autor" className="text-[22px] font-semibold tracking-[-0.02em]">
              {landing.authorHeading}
            </h2>
            <div>
              <p className="text-[clamp(28px,3vw,40px)] leading-[1.05] font-light tracking-[-0.03em]">
                {brand.author.name}
              </p>
              {landing.authorBody.map((paragraph, i) => (
                <p key={i} className={`${i === 0 ? "mt-4" : "mt-3"} max-w-[62ch] text-[17px] leading-[1.55] text-slate`}>
                  {paragraph}
                </p>
              ))}
              <p className="mt-3 text-[15px]">
                <Link href={`${routes.methodology()}#mision`} className="font-semibold text-team hover:underline">
                  {landing.missionLink} <Arrow className="ml-0.5 text-[0.9em]" />
                </Link>
              </p>
              <p className="mt-6 flex flex-wrap gap-3">
                <a
                  href={brand.author.linkedin}
                  target="_blank"
                  rel="me noopener"
                  className="rounded-full bg-team px-5 py-3 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep"
                >
                  {landing.linkedin}
                </a>
                <a
                  href={brand.author.github}
                  target="_blank"
                  rel="me noopener"
                  className="rounded-full bg-panel-deep px-5 py-3 text-[15px] font-semibold transition-colors hover:bg-chalk"
                >
                  {landing.github}
                </a>
                <a
                  href={brand.author.repo}
                  target="_blank"
                  rel="noopener"
                  className="rounded-full bg-panel-deep px-5 py-3 text-[15px] font-semibold transition-colors hover:bg-chalk"
                >
                  {landing.repoLink}
                </a>
              </p>
            </div>
          </section>

          <BoardFooter source={manifest.source} generatedAt={manifest.generated_at} />
        </div>
      </main>
    </div>
  );
}
