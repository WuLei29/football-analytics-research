/**
 * /{equipo}/partido/{match_id} — screen 02, the match analysis. Pizarra world.
 *
 * Renders, top to bottom (the handoff's block order, kept at the author's
 * request on 24 Oct 2026):
 *   1. the floating pill nav (Partidos marked) and the board, no photo;
 *   2. the page's <h1> (the scoreline, home first; then the result read
 *      against the xG in team blue), the competition / venue / date / xG
 *      line, and the match picker with the way back to the list, top-right;
 *   3. momentum, full width;
 *   4. the twenty totals beside the pass network and flows (Espanyol / rival);
 *   5. the shot map beside the xT surface (Espanyol / rival);
 *   6. progression beside the defensive actions;
 *   7. the light-blue spot panel: the sequence block, one chain drawn large
 *      and the list on the right; a click (or Enter) on a map mark above
 *      opens its chain here (`SequenceLink`);
 *   8. the four player boxes, both teams; the reading, when one is written;
 *   9. the numbered exits and the footer.
 * Data:  `matches/{match_id}.json` and `overview.json` (for the picker and
 *        the season) (md/WEB_DATA.md §2.1), read at build time. The match
 *        file is the largest on the site (200-400 KB), which is why a match
 *        page reads its own file and never a tree of them.
 *
 * Built in Pizarra on 24 Oct 2026. A first version regrouped the page
 * (figures and reading first, one map with a switch on the spot); the author
 * preferred the handoff's distribution, so this keeps its blocks and order
 * and changes only the interface. The maps are `MatchMap` (keyboard-
 * reachable, labelled marks); the shared charts (Momentum, PassNetwork,
 * ZoneHeatmap, SequenceDetail) draw in the Pizarra tokens (since the last
 * handoff page moved, 24 Oct 2026).
 *
 * Since 1 Jan 2027 (the author's second review) each block's caption opens from
 * its heading, and panels side by side end level with no grey: the totals'
 * rows and the maps' readouts take what height is left.
 *
 * The published club is the blue one wherever a colour distinguishes the
 * sides; `match.team_side` says which side that is (§7). Since 2 Nov 2026
 * the other side is drawn in its own club colour: the page root sets
 * `--color-rival` (marks) and `--color-rival-ink` (text, darkened to 4.5:1
 * when the colour is too light) from `match.{side}.color` (`lib/clubs.ts`),
 * so every chart below picks it up without a prop. The heading carries both
 * crests (WEB_PLAN.md §10.1).
 */

import Link from "next/link";

import { MatchMap } from "@/components/match/MatchMap";
import { MatchPicker } from "@/components/match/MatchPicker";
import { MatchPlayers } from "@/components/match/MatchPlayers";
import { MatchSequences } from "@/components/match/MatchSequences";
import { MatchTotals } from "@/components/match/MatchTotals";
import { XtSurface } from "@/components/match/XtSurface";
import { SequenceLinkProvider } from "@/components/match/SequenceLink";
import { BoardFooter } from "@/components/shell/BoardFooter";
import { Exits } from "@/components/shell/Exits";
import { PillNav } from "@/components/shell/PillNav";
import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { Momentum } from "@/components/viz/Momentum";
import { NetworkFlows } from "@/components/match/NetworkFlows";
import { Crest } from "@/components/shell/Crest";
import { VizDefs } from "@/components/viz/VizDefs";
import { matchReading } from "@/content/narratives";
import { rivalStyle } from "@/lib/clubs";
import { getManifest, getMatch, getOverview, getSquad, getTeam } from "@/lib/data/load";
import { sequenceEntry } from "@/lib/data/sequences";
import { dec, longDate } from "@/lib/format";
import { matchHover, matchPage as copy, site, viz } from "@/lib/labels";
import { siteLevels } from "@/lib/levels";
import { routes } from "@/lib/routes";

/** The rolling window the momentum chart smooths with, and its caption. */
const MOMENTUM_WINDOW = 5;

/**
 * One static page per match of every published club. The match ids come from
 * `overview.json`, the only place per-match rows live (§6), so this cannot
 * drift from the form strip or the match list.
 */
export async function generateStaticParams() {
  const manifest = await getManifest();

  const params: { equipo: string; match_id: string }[] = [];
  for (const team of manifest.teams) {
    for (const season of team.seasons) {
      const overview = await getOverview(team.slug, season.slug);
      for (const m of overview.matches) {
        params.push({ equipo: team.slug, match_id: String(m.match_id) });
      }
    }
  }
  return params;
}

interface PageProps {
  params: Promise<{ equipo: string; match_id: string }>;
}

/**
 * A match page is addressed by match id alone, and the season is not in the
 * URL, but the file lives under the season. The page finds the season by
 * asking which of the club's seasons contains the id.
 */
async function findMatch(equipo: string, matchId: number) {
  const team = await getTeam(equipo);

  for (const season of team.seasons) {
    const overview = await getOverview(equipo, season.slug);
    const row = overview.matches.find((m) => m.match_id === matchId);
    if (row) {
      return { team, season: season.slug, row, overview };
    }
  }

  throw new Error(
    `El partido ${matchId} no pertenece a ninguna temporada publicada de ` +
      `"${equipo}". Comprueba que "python -m src.export" se ha ejecutado ` +
      `despues de cargar la jornada.`,
  );
}

export async function generateMetadata({ params }: PageProps) {
  const { equipo, match_id } = await params;
  const { row } = await findMatch(equipo, Number(match_id));
  return {
    title: `${row.opponent_short_name} · J${row.matchday}`,
    description: site.tagline,
  };
}

export default async function MatchPage({ params }: PageProps) {
  const { equipo, match_id } = await params;
  const matchId = Number(match_id);

  const manifest = await getManifest();
  const { team, season, row, overview } = await findMatch(equipo, matchId);
  const file = await getMatch(equipo, season, matchId);
  const squad = await getSquad(equipo, season);

  const { match: header, momentum, network, flows, totals, shots, own_goals, xt_zones, rival, progression, defence } = file;
  const teamSide = header.team_side;
  const rivalSide = teamSide === "home" ? "away" : "home";
  const published = header[teamSide];
  const opponent = header[rivalSide];
  const names = { team: published.short_name, rival: opponent.short_name };
  const reading = matchReading(matchId);
  const xgd = published.xg - opponent.xg;

  // The markers are keys in the file; the sentence is built here (§3.7).
  // Cards are exported but not drawn: thirteen vertical rules over a chart
  // whose subject is the shape of the xT curve (handoff decision, kept).
  // Each goal and sub also carries its hover card (1 Nov 2026): the scorer,
  // the score after it (markers arrive in playing order) and the xG of the
  // shot it came from; for a sub, who came on and off. An own goal counts for
  // `side` but its scorer plays for the other one, and it has no shot.
  const score = { home: 0, away: 0 };
  const abbrOf = (side: "home" | "away" | null) => (side ? header[side].abbr : "");
  const markers = momentum.markers
    .filter((m) => m.type !== "card")
    .map((m) => {
      let title: string | undefined;
      let lines: string[] | undefined;
      if (m.type === "goal" && m.side) {
        score[m.side] += 1;
        const shot = shots.find((s) => s.outcome === "goal" && s.player_id === m.player_id && s.minute === m.minute);
        title = m.own_goal ? matchHover.ownGoalTitle(m.minute) : matchHover.goalTitle(m.minute);
        const scorerSide = m.own_goal ? (m.side === "home" ? "away" : "home") : m.side;
        lines = [
          ...(m.name ? [matchHover.goalScorer(m.name, abbrOf(scorerSide))] : []),
          matchHover.goalScore(`${score.home}–${score.away}`),
          ...(shot ? [matchHover.goalXg(dec(shot.xg, 2))] : []),
        ];
      } else if (m.type === "sub") {
        title = matchHover.subTitle(m.minute, abbrOf(m.side));
        lines = m.name ? [matchHover.subLine(m.name, m.off_name ?? null)] : [];
      }
      return {
        period: m.period,
        minute: m.minute,
        type: m.type,
        side: m.side,
        label: viz.marker[m.label_key]?.(m.minute) ?? `${m.minute}`,
        title,
        lines,
      };
    });

  const ht =
    header.home.goals_ht !== null && header.away.goals_ht !== null
      ? `${header.home.goals_ht}–${header.away.goals_ht}`
      : null;

  const exits = siteLevels(team, season, squad);

  return (
    <div className="pizarra" style={rivalStyle(opponent.color)}>
      <PillNav team={equipo} season={season} seasonLabel={season.replace("-", "/")} active="matches" />

      <main className="mx-auto max-w-[1440px] px-4 pt-[88px] sm:px-8 sm:pt-[104px] lg:px-10">
        {/* The arrowheads `SequenceDetail` references, once. */}
        <VizDefs />

        <div className="mx-auto max-w-[1360px]">
          {/* --- The heading ------------------------------------------------ */}
          <header className="flex flex-col gap-5 lg:flex-row lg:items-start lg:justify-between lg:gap-10">
            <div>
              <h1 className="text-[clamp(34px,3.9vw,58px)] leading-[1.02] font-semibold tracking-[-0.035em] text-balance">
                <Crest crest={header.home.crest} color={header.home.color} abbr={header.home.abbr} size="0.8em" className="mr-[0.22em] align-[-0.06em]" />
                {header.home.short_name} {header.home.goals}–{header.away.goals}{" "}
                <Crest crest={header.away.crest} color={header.away.color} abbr={header.away.abbr} size="0.8em" className="mr-[0.22em] align-[-0.06em]" />
                {header.away.short_name}
                <br />
                <span className="text-team">{copy.verdict(row.result, xgd)}</span>
              </h1>
              <p className="mt-4 max-w-[62ch] text-[17px] leading-[1.5] text-slate">
                {copy.lead(header.competition_name, header.matchday, header.venue, longDate(header.date), ht, `${dec(header.home.xg, 2)}–${dec(header.away.xg, 2)}`)}
              </p>
            </div>
            <div className="flex shrink-0 flex-wrap items-center gap-2 lg:justify-end lg:pt-2">
              <MatchPicker team={equipo} matches={overview.matches} current={matchId} />
              <Link
                href={routes.matches(equipo, season)}
                className="rounded-full bg-panel-deep px-4 py-2.5 text-[14px] font-semibold whitespace-nowrap transition-colors hover:bg-chalk"
              >
                {copy.backToList}
              </Link>
            </div>
          </header>

          {/* --- Momentum --------------------------------------------------- */}
          <section aria-labelledby="momentum" className="mt-8 rounded-panel bg-panel p-6 sm:p-8 lg:mt-10">
            <h2 id="momentum" className="text-[22px] font-semibold tracking-[-0.02em]">
              <DefinedTerm label={copy.momentumHeading}>
                {copy.momentumCaption(MOMENTUM_WINDOW, published.short_name, opponent.short_name)}
              </DefinedTerm>
            </h2>
            {/* On a phone the chart keeps a readable width and scrolls inside
                its panel rather than shrinking its labels to specks. */}
            <div className="-mx-2 mt-4 overflow-x-auto px-2">
              <div className="min-w-[820px]">
                <Momentum
                  bins={momentum.bins}
                  markers={markers}
                  teamSide={teamSide}
                  teamName={published.short_name}
                  opponentName={opponent.short_name}
                  windowMinutes={MOMENTUM_WINDOW}
                />
              </div>
            </div>
          </section>

          {/* --- Totals beside the pass network (handoff block 3) ---------- */}
          <div className="mt-6 grid gap-6 lg:mt-8 lg:grid-cols-[minmax(0,1fr)_minmax(0,380px)] lg:gap-8">
            <section aria-labelledby="datos" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
              <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1">
                <h2 id="datos" className="text-[22px] font-semibold tracking-[-0.02em]">
                  <DefinedTerm label={copy.totalsHeading}>{copy.totalsCaption(header.home.short_name, header.away.short_name)}</DefinedTerm>
                </h2>
                {/* Whose side is which, in the order and the ink of the bars. */}
                <p className="flex gap-4 text-[14px] text-slate">
                  {(["home", "away"] as const).map((side) => (
                    <span key={side} className="flex items-center gap-1.5">
                      <span aria-hidden="true" className={`size-2.5 rounded-full ${side === teamSide ? "bg-team" : "bg-rival"}`} />
                      {header[side].short_name}
                    </span>
                  ))}
                </p>
              </div>
              <div className="mt-5 flex flex-1 flex-col">
                <MatchTotals totals={totals} teamSide={teamSide} />
              </div>
            </section>

            <section aria-labelledby="red" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
              <NetworkFlows team={{ network, flows }} rival={rival} names={names} headingId="red" />
            </section>
          </div>

          {/* Blocks 5-7: a click on a map mark opens its chain in the spot. */}
          <SequenceLinkProvider ids={file.sequences.map((s) => s.sequence_id)}>
            {/* --- Shot map beside the xT surface (handoff block 4) -------- */}
            {/* 1.93 : 1: a horizontal pitch beside a vertical one come out about
                the same height at any width; the readout takes the rest. */}
            <div className="mt-6 grid gap-6 lg:mt-8 lg:grid-cols-[minmax(0,1.93fr)_minmax(0,1fr)] lg:gap-8">
              <section aria-labelledby="tiros" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
                <h2 id="tiros" className="text-[22px] font-semibold tracking-[-0.02em]">
                  <DefinedTerm label={copy.shotsHeading}>{copy.shotsCaption}</DefinedTerm>
                </h2>
                <div className="mt-5 flex flex-1 flex-col">
                  {/* Coordinates are final: the export mirrored the opponent
                      so the two sides shoot at opposite goals (§3.1). */}
                  <MatchMap
                    mode="shots"
                    shots={shots.map((s) => ({
                      shot_id: s.shot_id,
                      side: s.side,
                      name: s.name,
                      minute: s.minute,
                      x: s.x,
                      y: s.y,
                      xg: s.xg,
                      body_part: s.body_part,
                      outcome: s.outcome,
                      s: s.s ?? null,
                    }))}
                    ownGoals={own_goals}
                    teamSide={teamSide}
                    abbr={{ team: published.abbr, rival: opponent.abbr }}
                  />
                </div>
              </section>

              <section aria-labelledby="superficie" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
                <XtSurface team={xt_zones} rival={rival.xt_zones} names={names} headingId="superficie" />
              </section>
            </div>

            {/* --- Progression beside the defensive actions (block 5) ------ */}
            {/* 1.2 : 1: the wider pitch makes up for the defence's type pills. */}
            <div className="mt-6 grid gap-6 lg:mt-8 lg:grid-cols-[minmax(0,1.2fr)_minmax(0,1fr)] lg:gap-8">
              <section aria-labelledby="progresion" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
                <h2 id="progresion" className="text-[22px] font-semibold tracking-[-0.02em]">
                  <DefinedTerm label={copy.progressionHeading}>{copy.progressionCaption(progression.length)}</DefinedTerm>
                </h2>
                <div className="mt-5 flex flex-1 flex-col">
                  <MatchMap mode="progression" actions={progression} />
                </div>
              </section>

              <section aria-labelledby="defensa" className="flex flex-col rounded-panel bg-panel p-6 sm:p-8">
                <h2 id="defensa" className="text-[22px] font-semibold tracking-[-0.02em]">
                  <DefinedTerm label={copy.defenceHeading}>{copy.defenceCaption(defence.actions.length)}</DefinedTerm>
                </h2>
                <div className="mt-5 flex flex-1 flex-col">
                  <MatchMap mode="defence" actions={defence.actions} lineX={defence.line_x} />
                </div>
              </section>
            </div>

            {/* --- The sequence block, on the spot (block 6) --------------- */}
            <section
              id="jugadas"
              aria-labelledby="jugadas-titulo"
              className="mt-6 scroll-mt-24 rounded-panel bg-spot p-4 sm:p-6 lg:mt-8"
            >
              <MatchSequences sequences={file.sequences.map((s) => sequenceEntry(s, undefined, s.danger_pct))} dangerScale={file.danger_scale} />
            </section>
          </SequenceLinkProvider>

          {/* --- Players ---------------------------------------------------- */}
          <section aria-labelledby="destacados" className="mt-10 lg:mt-14">
            <h2 id="destacados" className="text-[22px] font-semibold tracking-[-0.02em]">
              {copy.playersHeading}
            </h2>
            <p className="mt-1 text-[15px] text-slate">{copy.playersCaption}</p>
            <div className="mt-5">
              <MatchPlayers boxes={file.players} teamSide={teamSide} />
            </div>
          </section>

          {/* --- The reading, when one is written --------------------------- */}
          {reading && (
            <section
              aria-labelledby="lectura"
              className="mt-10 grid gap-6 rounded-panel bg-panel p-6 sm:p-8 lg:mt-14 lg:grid-cols-[minmax(220px,1fr)_3fr] lg:gap-10 lg:p-10"
            >
              <div>
                <svg viewBox="0 0 48 40" width="44" height="37" aria-hidden="true" className="text-team">
                  <path
                    d="M6 34c0-12 4-20 14-26M28 34c0-12 4-20 14-26"
                    fill="none"
                    stroke="currentColor"
                    strokeWidth="5"
                    strokeLinecap="round"
                  />
                  <circle cx="9" cy="31" r="6" fill="currentColor" />
                  <circle cx="31" cy="31" r="6" fill="currentColor" />
                </svg>
                <h2 id="lectura" className="mt-4 text-[22px] font-semibold tracking-[-0.02em]">
                  {copy.readingHeading}
                </h2>
                {reading.provenance && <p className="mt-2 text-[14px] text-slate">{reading.provenance}</p>}
              </div>
              <div className="gap-10 xl:columns-2">
                {reading.paragraphs.map((paragraph, index) => (
                  <p key={index} className="mb-4 break-inside-avoid text-[17px] leading-[1.6] last:mb-0">
                    {paragraph}
                  </p>
                ))}
              </div>
            </section>
          )}

          <Exits rows={exits} current="match" />

          <BoardFooter source={manifest.source} generatedAt={file.generated_at} photoCredit={false} />
        </div>
      </main>
    </div>
  );
}
