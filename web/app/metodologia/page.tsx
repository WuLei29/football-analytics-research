/**
 * /metodologia — what every metric means, which models are the author's, and
 * what the data cannot see. The fifth level of the depth ladder ("Método").
 *
 * Renders, top to bottom:
 *   1. the pill nav, the <h1> and an index of the page's sections;
 *   2. the mission, the author's text on what the site is for;
 *   3. VAEP, the longest section because it is the author's own model: the
 *      idea, one real move scored action by action (the page's one spot
 *      panel), what is own work, the failed first model, the tests, the
 *      20-club check and its limits;
 *   4. xG, xT, possessions and plays, comparisons, data and sources, limits;
 *   5. the numbered exits and the footer.
 * Data:  `manifest.json` and `model/vaep.json` (md/WEB_DATA.md §4, §10b). The
 *        prose is `content/methodology.ts`; every measured figure comes from
 *        the file, so a refresh cannot leave the page quoting an old one.
 *
 * One page for the whole site, not one per season: the nav's season menu
 * leads to that season's overview.
 */

import Link from "next/link";
import type { ReactNode } from "react";

import { Arrow } from "@/components/shell/Arrow";
import { BoardFooter } from "@/components/shell/BoardFooter";
import { Exits } from "@/components/shell/Exits";
import { PillNav } from "@/components/shell/PillNav";
import { ClubScatter } from "@/components/viz/ClubScatter";
import { VizDefs } from "@/components/viz/VizDefs";
import { ZonePill } from "@/components/viz/ZoneMarks";
import { methodology as copy } from "@/content/methodology";
import { getHomeSeason, getManifest, getSquad, getTeam, getVaepModel } from "@/lib/data/load";
import { dec, num, signed } from "@/lib/format";
import { PLAY_TYPE_ORDER, sequenceKind, sequencePhase } from "@/lib/labels";
import { zoneLabel, type ZoneBand, type ZoneReading } from "@/lib/lab/zones";
import { siteLevels } from "@/lib/levels";
import { levelLabel } from "@/lib/player/level";
import { routes } from "@/lib/routes";

import { Anatomy } from "./Anatomy";

/** The zone and tempo grid (`phases-of-play`), own goal to theirs. */
const PHASES = ["buildup", "fast_buildup", "midblock", "fast_midblock", "attacking", "fast_attacking"];

/** One reading per label, worst to best: only the band counts here. */
const SCALE = ([-2, -1, 0, 1, 2] satisfies ZoneBand[]).map(
  (band): ZoneReading => ({ value: 0, mean: 0, better: "up", noisy: false, distance: band, band, middle: null }),
);

export const metadata = { title: copy.title, description: copy.description };

export default async function MethodologyPage() {
  const manifest = await getManifest();
  const team = await getTeam(manifest.default.team);
  const season = (await getHomeSeason(team.slug)).slug;
  const [model, squad] = await Promise.all([getVaepModel(), getSquad(team.slug, season)]);
  const { training, tests, check, anatomy, coverage } = model;
  const v = copy.vaep;
  const seasonName = (slug: string) => slug.replace("-", "/");

  const exits = siteLevels(team, season, squad);

  const points = check.clubs.map((c) => c.points).sort((a, b) => b - a);

  const facts: [string, string][] = [
    [num(training.matches), v.ownFacts.matches],
    [dec(training.actions / 1e6, 1), v.ownFacts.actions],
    [num(training.features), v.ownFacts.features],
    [num(training.calibration_matches), v.ownFacts.calibration],
  ];
  const results: [string, string][] = [
    [`${dec(tests.failed_pass_negative_pct, 0)} %`, v.tests.failed],
    [`${dec(tests.interception_positive_pct, 0)} %`, v.tests.interception],
    [dec(tests.calibration_score, 2), v.tests.calibration(dec(tests.calibration_concede, 2))],
  ];
  const auc: [string, number, string][] = [
    [v.storyBefore, tests.auc_score_previous, "bg-slate"],
    [v.storyAfter, tests.auc_score, "bg-team"],
  ];

  return (
    <div className="pizarra">
      <PillNav team={team.slug} season={season} seasonLabel={seasonName(season)} active="methodology" />
      <VizDefs />
      <main className="mx-auto max-w-[1240px] px-4 pt-28 sm:px-8 lg:px-10 lg:pt-36">
        <h1 className="max-w-[20ch] text-[clamp(34px,3.9vw,58px)] leading-[1.02] font-semibold tracking-[-0.035em]">
          {copy.h1[0]} <span className="text-team">{copy.h1[1]}</span>
        </h1>
        <p className="mt-5 max-w-[60ch] text-[17px] text-slate">{copy.dek}</p>
        <nav aria-label={copy.indexLabel} className="mt-7">
          <ul className="flex flex-wrap gap-2">
            {copy.index.map(([id, label]) => (
              <li key={id}>
                <a href={`#${id}`} className="block rounded-pill bg-panel px-4 py-2 text-[14px] font-semibold text-ink transition-colors hover:bg-panel-deep hover:text-team">{label}</a>
              </li>
            ))}
          </ul>
        </nav>

        <Section id="mision" heading={copy.mission.heading}>
          <div className="grid gap-6 lg:grid-cols-[1fr_1.4fr] lg:gap-12">
            <div className="flex flex-col items-start gap-6">
              <p className="max-w-[44ch] text-[20px] leading-[1.45] text-ink">{copy.mission.lead}</p>
              <Link href={routes.lab(team.slug)} className="rounded-full bg-team px-6 py-3.5 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep">
                {copy.mission.labLink} <Arrow className="ml-1" />
              </Link>
            </div>
            <Prose paragraphs={copy.mission.body} />
          </div>
        </Section>

        <Section id="vaep" heading={v.heading}>
          <div className="grid gap-6 lg:grid-cols-2 lg:gap-12">
            <p className="max-w-[52ch] text-[20px] leading-[1.45] text-ink">{v.lead}</p>
            <Prose paragraphs={v.how(training.state_actions, training.horizon_actions)} />
          </div>
          <p className="self-start rounded-row bg-panel px-5 py-3.5 text-[17px] font-semibold text-ink">{v.formula}</p>

          <section aria-labelledby="anatomia" className="rounded-panel bg-spot p-5 sm:p-7">
            <h3 id="anatomia" className="text-[22px] font-semibold tracking-[-0.02em]">{v.anatomyHeading}</h3>
            <p className="mt-1 mb-5 max-w-[70ch] text-[15px] text-spot-text">
              {v.anatomyDek(anatomy.opponent, anatomy.matchday, seasonName(anatomy.season), anatomy.actions.length)}
            </p>
            <Anatomy actions={anatomy.actions} />
          </section>

          <div className="grid gap-5 lg:grid-cols-[1fr_1.4fr] lg:items-center">
            <div>
              <SubHeading>{v.ownHeading}</SubHeading>
              <p className="mt-2 max-w-[52ch] text-[16px] text-slate">{v.own}</p>
            </div>
            <Facts rows={facts} columns="sm:grid-cols-2" />
          </div>

          <div className="grid gap-6 rounded-panel bg-panel p-5 sm:p-7 lg:grid-cols-[1.3fr_1fr] lg:items-center lg:gap-12">
            <div>
              <SubHeading>{v.storyHeading}</SubHeading>
              <div className="mt-3">
                <Prose paragraphs={v.story(dec(tests.auc_score_previous, 2), dec(tests.auc_score, 2), tests.matches)} />
              </div>
            </div>
            <figure className="flex flex-col gap-4 rounded-row bg-white p-5">
              <figcaption className="text-[14px] font-medium">{v.storyMetric}</figcaption>
              {auc.map(([label, value, fill]) => (
                <div key={label}>
                  <div className="flex items-baseline justify-between text-[14px]">
                    <span className="text-slate">{label}</span>
                    <span className="text-[26px] leading-none font-light">{dec(value, 2)}</span>
                  </div>
                  {/* 0.5 is chance, so the track runs from there to 1. */}
                  <div className="mt-2 h-2 rounded-pill bg-chalk" aria-hidden="true">
                    <div className={`h-full rounded-pill ${fill}`} style={{ width: `${200 * (value - 0.5)}%` }} />
                  </div>
                </div>
              ))}
              <p className="flex justify-between text-[12px] text-slate" aria-hidden="true">
                <span>{dec(0.5, 2)} · {v.storyChance}</span><span>{dec(1, 2)}</span>
              </p>
            </figure>
          </div>

          <div>
            <SubHeading>{v.testsHeading}</SubHeading>
            <div className="mt-4"><Facts rows={results} columns="sm:grid-cols-3" /></div>
          </div>

          <div className="grid gap-6 lg:grid-cols-[1fr_1.4fr] lg:items-center lg:gap-12">
            <div>
              <SubHeading>{v.checkHeading}</SubHeading>
              <div className="mt-3">
                <Prose paragraphs={[
                  v.check(dec(check.corr_points.vaep, 2), dec(check.corr_points.xg, 2), dec(check.corr_points.xt, 2), seasonName(check.season)),
                  v.checkCaveat,
                ]} />
              </div>
            </div>
            <ClubScatter highlight="ESP" title={v.checkTitle} xLabel={v.checkX} yLabel={v.checkY}
              points={check.clubs.map((c) => ({ ...c, x: c.net, y: c.points }))}
              pointLabel={(p) => v.checkPoint(p.name, signed(p.x, 1), p.y)} />
          </div>

          <div>
            <SubHeading>{v.limitsHeading}</SubHeading>
            <ul className="mt-3 grid gap-x-12 gap-y-3 text-[16px] text-slate lg:grid-cols-2">
              {v.limits.map((x) => <li key={x} className="max-w-[60ch]">{x}</li>)}
            </ul>
          </div>
        </Section>

        <Section id="xg" heading={copy.xg.heading}><Prose paragraphs={copy.xg.body} columns /></Section>
        <Section id="xt" heading={copy.xt.heading}><Prose paragraphs={copy.xt.body} columns /></Section>

        <Section id="posesiones" heading={copy.sequences.heading}>
          <Prose paragraphs={copy.sequences.body} />
          <div className="grid gap-5 lg:grid-cols-2">
            <div className="rounded-panel bg-panel p-5 sm:p-7">
              <SubHeading>{copy.sequences.phasesHeading}</SubHeading>
              <p className="mt-2 text-[16px] text-slate">{copy.sequences.phases}</p>
              <ul className="mt-3 flex flex-wrap gap-1.5">
                {PHASES.map((k) => <li key={k} className="rounded-pill bg-white px-3 py-1 text-[13px] text-ink">{sequencePhase(k)}</li>)}
              </ul>
            </div>
            <div className="rounded-panel bg-panel p-5 sm:p-7">
              <SubHeading>{copy.sequences.playsHeading}</SubHeading>
              <p className="mt-2 text-[16px] text-slate">{copy.sequences.plays}</p>
              <ul className="mt-3 flex flex-wrap gap-1.5">
                {PLAY_TYPE_ORDER.map((k) => <li key={k} className="rounded-pill bg-white px-3 py-1 text-[13px] text-ink">{sequenceKind(k)}</li>)}
              </ul>
              <p className="mt-3 text-[14px] text-slate">{copy.sequences.playsNote}</p>
            </div>
          </div>
        </Section>

        <Section id="comparar" heading={copy.compare.heading}>
          <div>
            <SubHeading>{copy.compare.whyHeading}</SubHeading>
            <div className="mt-3">
              <Prose paragraphs={copy.compare.why(seasonName(check.season), points[9] - points[17], points[0] - points[2])} />
            </div>
          </div>
          <div className="grid gap-5 lg:grid-cols-2">
            {([[copy.compare.scales.clubs, zoneLabel], [copy.compare.scales.players, levelLabel]] as const).map(([name, label]) => (
              <div key={name} className="rounded-panel bg-panel p-5 sm:p-7">
                <h4 className="text-[18px] font-semibold tracking-[-0.01em]">{name}</h4>
                <ul className="mt-3 flex flex-wrap gap-1.5">
                  {SCALE.map((r) => <li key={r.band}><ZonePill r={r} label={label(r)} /></li>)}
                </ul>
              </div>
            ))}
          </div>
          <Prose paragraphs={copy.compare.body} columns />
          <div>
            <SubHeading>{copy.compare.trustHeading}</SubHeading>
            <div className="mt-3"><Prose paragraphs={copy.compare.trust} columns /></div>
          </div>
        </Section>

        <Section id="datos" heading={copy.data.heading}>
          <Prose paragraphs={[...copy.data.body(num(coverage.matches), num(coverage.events)), copy.data.trainingCredit]} columns />
          <div>
            <SubHeading>{copy.data.sourcesHeading}</SubHeading>
            <ul className="mt-3 flex flex-col gap-2 text-[15px]">
              {copy.data.sources.map(([label, href]) => (
                <li key={href}>
                  <a href={href} target="_blank" rel="noopener" className="font-medium text-ink underline decoration-chalk hover:decoration-team">{label}</a>
                </li>
              ))}
            </ul>
          </div>
        </Section>

        <Section id="limites" heading={copy.limits.heading}>
          <dl className="grid gap-x-12 gap-y-5 lg:grid-cols-2">
            {copy.limits.items.map(([term, text]) => (
              <div key={term}>
                <dt className="text-[18px] font-semibold tracking-[-0.01em]">{term}</dt>
                <dd className="mt-1 max-w-[56ch] text-[16px] text-slate">{text}</dd>
              </div>
            ))}
          </dl>
        </Section>

        <Exits rows={exits} current="method" />
        <BoardFooter source={manifest.source} generatedAt={manifest.generated_at} photoCredit={false} />
      </main>
    </div>
  );
}

function Section({ id, heading, children }: { id: string; heading: string; children: ReactNode }) {
  return (
    <section id={id} aria-labelledby={`${id}-h`} className="mt-16 flex scroll-mt-28 flex-col gap-8 lg:mt-20">
      <h2 id={`${id}-h`} className="text-[26px] leading-tight font-semibold tracking-[-0.02em] sm:text-[32px]">{heading}</h2>
      {children}
    </section>
  );
}

function SubHeading({ children }: { children: ReactNode }) {
  return <h3 className="text-[22px] font-semibold tracking-[-0.02em]">{children}</h3>;
}

function Prose({ paragraphs, columns = false }: { paragraphs: readonly string[]; columns?: boolean }) {
  return (
    <div className={columns ? "grid gap-x-10 gap-y-4 md:grid-cols-2 lg:grid-cols-3" : "flex flex-col gap-3"}>
      {paragraphs.map((p) => <p key={p} className="max-w-[62ch] text-[16px] text-slate">{p}</p>)}
    </div>
  );
}

function Facts({ rows, columns }: { rows: [string, string][]; columns: string }) {
  return (
    <dl className={`grid gap-3 ${columns}`}>
      {rows.map(([value, label]) => (
        <div key={label} className="flex flex-col-reverse justify-end gap-2 rounded-row bg-panel p-5">
          <dt className="text-[14px] text-slate">{label}</dt>
          <dd className="text-[36px] leading-none font-light tracking-[-0.04em]">{value}</dd>
        </div>
      ))}
    </dl>
  );
}
