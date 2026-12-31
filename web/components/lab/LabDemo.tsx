"use client";

/**
 * LabWorkbench — the Laboratorio's two work pages, drawn from the club's real matches.
 *
 * Renders, by `mode`:
 *   "team"    — one sample of matches (one or more seasons, a preset or a
 *               hand-picked list, home / away), always read against the
 *               clubs of La Liga: zones, crests on the scatters.
 *   "compare" — sample A against sample B, same controls for each, plus the
 *               ready-made comparisons; dumbbells, deltas, A / B dots.
 * A zone says how far a figure is from the league's mean (30 Dec 2026,
 * `Zones.tsx`). The reader chooses the clubs behind that mean: their whole
 * season or the sample's own matchdays (`lib/lab/reference.ts`). What a chart
 * draws of the league is always the whole season.
 * Then a sticky strip (the sample in one line + the six chapter tabs), and
 * each chapter as the three bands of md/DATA_LAB.md §2.1: Cuánto (figures),
 * Dónde (pitches), Cómo (breakdowns). Every block carries its DATA_LAB number.
 * Props: `mode`, `team` (slug, for the chain files), `initialChapter`
 *        (optional; the render check of every chapter).
 * Data:  teams/{team}/lab.json (WEB_DATA §10c), fetched after the page
 *        (`useLabFiles`), opened and summed in the browser per sample (`lib/lab/data.ts`): the second exception to
 *        "no client-side aggregation", after screen 03's match filter.
 *        teams/{team}/vaep.json (§10b), the blocks of ValueBlocks.
 *        `useReference` fetches league/{season}/{lab,vaep}-matches.json when
 *        a sample is read against one venue or its own matchdays.
 *
 * Review of 13 Nov 2026 (the author): the page that mixed both modes behind
 * a "La Liga / Otra muestra" switch is split in two, reached from the
 * Laboratorio landing; a sample can span seasons (a coach who crosses a
 * summer); the sample controls no longer stick to the top (they hid what
 * their own menus opened): one thin strip with the sample and the chapters
 * sticks under the docked nav instead.
 *
 * Deviations, all deliberate for a layout demo: copy inline and in
 * `lib/lab/metrics.ts` instead of `lib/labels.ts`; the URL only opens a
 * ready-made comparison (`?comparar=`), it does not follow the controls; the
 * game-state filter is not in the bar (decision Q5).
 */

import Link from "next/link";
import { useContext, useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import { dec, num, pct, signed } from "@/lib/format";
import {
  CLUB, COMPARISON_PARAM, comparisonPresets, describeSample, leagueOf, openLab, presetOptions, presetSeasons, REGAIN_EDGES,
  resolveSample, sampleOf, seasonLabel, selectionMatches, SP_TYPES, STATES, sumTotals, withSeasons,
  type Lab, type LabMatch, type League, type PlayType, type SampleSpec, type StateKey, type Totals, type Venue,
} from "@/lib/lab/data";
import {
  CHAPTERS, FINGERPRINT, METRIC, METRICS, isNoisy, readMetric, SP_LABEL, spread, STATE_LABEL, type Chapter, type LabMetric,
} from "@/lib/lab/metrics";
import type { TeamLab, TeamVaep } from "@/lib/data/types";
import { hasOwnMatchdays, type Against, type Reference } from "@/lib/lab/reference";
import { valueSample } from "@/lib/lab/vaep";
import { zoneLabel, type Reading } from "@/lib/lab/zones";
import { DOCKED_NAV_HEIGHT, routes } from "@/lib/routes";

import {
  A_COLOR, B_COLOR, Bands, Block, BlockHeight, Figures, fmt, Histogram, LabContext, LanePitch,
  CommonRoute, PlayTypeTable, Rows, SampleDot, Scatter, SeasonPath, SlotNetwork, Stacked, StateStrips, PhaseGrid, PhaseSankey, PhaseValueGrid, useLab, useReading, ZoneCompare, type ZoneLayer,
} from "./LabParts";
import { DefenceByState, FirstGoal, MinuteAreas, ShotsByState, STATE_FLOOR_MIN, STATE_HIDE_MIN, StateShift } from "./GameStates";
import { FinalThirdValue, Takers, ValueByAction, ValueByPlayType, ValueContext, ValueOfDefending, ValueOfLosses, ValueZones } from "./ValueBlocks";
import { CounterCatalogue, Finishers, SampleFlows, SampleShots } from "./SampleBlocks";
import { CornerDeliveries, CornerZones, SetPieceExplorer } from "./SetPieces";
import { StretchTable } from "./StretchTable";
import { useLabFiles } from "./useLabFiles";
import { useReference } from "./useReference";
import { zoneInk, ZoneKey, ZoneText } from "./Zones";

const SMALL_SAMPLE = 5;

const sharesOf = (v: number[]) => {
  const s = v.reduce((a, b) => a + b, 0) || 1;
  return v.map((x) => (100 * x) / s);
};

export type LabMode = "team" | "compare";

const HEAD: Record<LabMode, { title: string; dek: string }> = {
  team: {
    title: "Análisis de un equipo",
    dek: "Elige una o varias temporadas y qué partidos leer. Cada cifra se lee frente a los demás clubes de La Liga.",
  },
  compare: {
    title: "Comparar dos muestras",
    dek: "Dos tramos frente a frente, con los mismos controles: dos vueltas, en casa y fuera, dos temporadas o los partidos que elijas.",
  },
};

// ─── the page ───────────────────────────────────────────────────────────────

export function LabWorkbench({ mode, team, initialChapter = "resumen" }: { mode: LabMode; team: string; initialChapter?: Chapter }) {
  const { files, retry } = useLabFiles(team);
  return (
    <div className="flex flex-col gap-6">
      <header className="flex flex-col gap-3">
        <Link href={routes.lab(team)} className="self-start text-[14px] font-semibold text-team hover:underline">← Laboratorio</Link>
        <h1 className="text-[40px] leading-[1.05] font-semibold tracking-tight text-ink sm:text-[52px]">{HEAD[mode].title}</h1>
        <p className="max-w-[64ch] text-[17px] text-slate">{HEAD[mode].dek}</p>
      </header>
      {files === "loading" ? (
        <p role="status" className="min-h-[60vh] rounded-panel bg-panel p-6 text-[15px] text-slate">Cargando los partidos…</p>
      ) : files === "failed" ? (
        <div role="alert" className="flex min-h-[60vh] flex-col items-start gap-4 rounded-panel bg-panel p-6">
          <p className="text-[15px] text-ink">No se han podido cargar los partidos.</p>
          <button type="button" onClick={retry} className="rounded-pill bg-team px-4 py-2 text-[14px] font-semibold text-white">Volver a intentarlo</button>
        </div>
      ) : (
        <Workbench mode={mode} team={team} file={files.lab} vaep={files.vaep} initialChapter={initialChapter} />
      )}
    </div>
  );
}

const AGAINST: readonly [Against, string][] = [["season", "Toda la temporada"], ["same", "Las mismas jornadas"]];

function Workbench({ mode, team, file, vaep, initialChapter }: { mode: LabMode; team: string; file: TeamLab; vaep: TeamVaep; initialChapter: Chapter }) {
  const compare = mode === "compare";
  const lab = useMemo(() => openLab(file), [file]);
  const presets = useMemo(() => comparisonPresets(lab), [lab]);
  const [a, setA] = useState<SampleSpec>(compare ? presets[0].a : sampleOf(lab.seasons.map((x) => x.slug)));
  const [b, setB] = useState<SampleSpec>(presets[0].b);
  const [against, setAgainst] = useState<Against>("season");
  const [chapter, setChapter] = useState<Chapter>(initialChapter);
  const panel = useRef<HTMLElement>(null);

  const msA = useMemo(() => resolveSample(lab, a), [lab, a]);
  const msB = useMemo(() => (compare ? resolveSample(lab, b) : []), [lab, b, compare]);
  const A = useMemo(() => sumTotals(msA), [msA]);
  const B = useMemo(() => (compare ? sumTotals(msB) : null), [msB, compare]);

  // Who each sample is compared with.
  const refA = useReference(lab, vaep, a, against)!;
  const refB = useReference(lab, vaep, compare ? b : null, against);
  const samples = compare ? [a, b] : [a];
  const compared = Math.max(msA.length, msB.length) >= SMALL_SAMPLE;
  const choice = compared && samples.some((s) => hasOwnMatchdays(lab, s));

  // What the charts draw of the league, both samples on one yardstick: the
  // whole of every season in play.
  const league = useMemo(
    () => leagueOf(lab, lab.seasons.map((s) => s.slug).filter((s) => a.seasons.includes(s) || (compare && b.seasons.includes(s)))),
    [lab, a.seasons, b.seasons, compare],
  );

  const vA = useMemo(() => valueSample(vaep, msA, a.seasons, refA.vaep), [vaep, msA, a.seasons, refA]);
  const vB = useMemo(() => (refB ? valueSample(vaep, msB, b.seasons, refB.vaep) : null), [vaep, msB, b.seasons, refB]);

  const applyPreset = (i: number) => {
    setA(presets[i].a);
    setB(presets[i].b);
  };
  // A link can choose the comparison (`routes.labCompare(team, "entrenadores")`,
  // the landing). Read after mount: the page is static HTML, the same for all.
  useEffect(() => {
    const wanted = compare && new URLSearchParams(window.location.search).get(COMPARISON_PARAM);
    const found = presets.find((p) => p.key === wanted);
    if (found) {
      setA(found.a);
      setB(found.b);
    }
  }, [compare, presets]);
  const toPanel = () => panel.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  const summary = compare
    ? `A: ${describeSample(lab, a)} (${msA.length}) · B: ${describeSample(lab, b)} (${msB.length})`
    : `Espanyol · ${describeSample(lab, a)} · ${msA.length} ${msA.length === 1 ? "partido" : "partidos"} · contra La Liga`;

  return (
    <>
      {/* ── sample panel (scrolls with the page) ───────────────────────── */}
      <section ref={panel} aria-label="Muestras" className="flex scroll-mt-[120px] flex-col gap-4 rounded-panel bg-spot p-4 sm:p-5">
        <SampleRow which={compare ? "A" : null} lab={lab} spec={a} onChange={setA} sample={msA} />
        {compare && <SampleRow which="B" lab={lab} spec={b} onChange={setB} sample={msB} />}
        {compare && (
          <div className="flex flex-wrap items-center gap-2 border-t border-spot-line/40 pt-3">
            <span className="text-[13px] text-spot-text">Comparaciones listas:</span>
            {presets.map((p, i) => (
              <button key={p.label} type="button" onClick={() => applyPreset(i)}
                className="rounded-pill bg-white px-3 py-1 text-[13px] font-semibold text-team hover:bg-spot-deep">
                {p.label}
              </button>
            ))}
          </div>
        )}
        <div className="flex flex-col gap-2 border-t border-spot-line/40 pt-3">
          {choice && (
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-[13px] text-spot-text">Comparar con la media de La Liga en:</span>
              <div className="flex flex-wrap gap-1 rounded-[20px] bg-spot-deep p-1" role="group" aria-label="Con qué partidos de La Liga se compara">
                {AGAINST.map(([key, label]) => (
                  <button key={key} type="button" aria-pressed={against === key} onClick={() => setAgainst(key)} className={pill(against === key)}>{label}</button>
                ))}
              </div>
            </div>
          )}
          <p className="max-w-[110ch] text-[13px] text-spot-text">
            {!compared ? `Con menos de ${SMALL_SAMPLE} partidos, las cifras no se comparan con la media.` : compare ? <>Cada muestra se compara con la media de los clubes: A, en {refA.phrase}; B, en {refB?.phrase}.</> : <>La media es la de los {league.clubs.length} clubes en {refA.phrase}.</>}
            {compared && samples.some((s) => s.preset === "custom") && " Los partidos elegidos a mano se comparan siempre con toda la temporada."}
            {" "}Los gráficos muestran siempre la temporada entera de cada club{league.clubs.length > 20 ? " (con los ascensos, son más de 20)" : ""}{choice ? "; la tabla de La Liga, solo las jornadas de la muestra" : ""}.
          </p>
        </div>
        {[refA, refB].some((r) => r?.status === "failed") && (
          <p role="status" className="text-[13px] font-semibold text-bad">
            No se han podido cargar los partidos de los demás clubes, así que faltan las comparaciones. Las cifras del Espanyol están completas; recarga la página para volver a intentarlo.
          </p>
        )}
      </section>

      {!A || (compare && !B) ? (
        <p className="rounded-panel bg-panel p-6 text-[15px] text-slate">La muestra está vacía: elige al menos un partido.</p>
      ) : (
        <LabContext.Provider value={{ compare, league, refA, refB, A, B, smallA: msA.length < SMALL_SAMPLE, smallB: msB.length < SMALL_SAMPLE }}>
          {/* ── sticky strip: the sample in one line + the chapters ───── */}
          <div className="sticky z-30 -mx-4 flex flex-col gap-2 border-b border-chalk bg-board/95 px-4 py-2.5 backdrop-blur-md sm:-mx-8 sm:px-8 lg:-mx-10 lg:px-10"
            style={{ top: DOCKED_NAV_HEIGHT }}>
            <div className="flex items-center gap-3 text-[13px]">
              <span className="min-w-0 truncate text-slate">{summary}</span>
              <button type="button" onClick={toPanel} className="shrink-0 rounded-pill bg-spot px-3 py-1 font-semibold text-team hover:bg-spot-deep">
                Cambiar muestra
              </button>
            </div>
            <nav aria-label="Capítulos" className="-mx-1 flex gap-1.5 overflow-x-auto px-1 pb-0.5">
              {CHAPTERS.map((c) => (
                <button key={c.key} type="button" aria-current={chapter === c.key ? "page" : undefined} onClick={() => setChapter(c.key)}
                  className={`shrink-0 rounded-pill px-3.5 py-1.5 text-[14px] font-semibold whitespace-nowrap transition-colors ${chapter === c.key ? "bg-team text-white" : "bg-panel text-ink hover:bg-panel-deep"}`}>
                  {c.label}
                </button>
              ))}
            </nav>
          </div>

          <ChapterHead chapter={chapter}
            reading={<ChapterReading chapter={chapter} A={A} B={B} refA={msA.length < SMALL_SAMPLE ? null : refA} refB={msB.length < SMALL_SAMPLE ? null : refB} />}
            compareLine={compare ? `A: ${describeSample(lab, a)} · B: ${describeSample(lab, b)}` : describeSample(lab, a)} />

          <ValueContext.Provider value={{ compare, A: vA, B: vB }}>
          {chapter === "resumen" && <Resumen lab={lab} a={a} b={b} msA={msA} msB={msB} onJump={setChapter} />}
          {chapter === "posesion" && <Posesion team={team} lab={lab} msA={msA} msB={msB} />}
          {chapter === "defensa" && <Defensa />}
          {chapter === "transicion" && <Transicion team={team} msA={msA} msB={msB} />}
          {chapter === "balon" && <BalonParado team={team} msA={msA} msB={msB} />}
          {chapter === "marcador" && <Marcador msA={msA} msB={msB} />}
          </ValueContext.Provider>
        </LabContext.Provider>
      )}
    </>
  );
}

// ─── sample bar row ─────────────────────────────────────────────────────────

const pill = (on: boolean) =>
  `rounded-pill px-3 py-1.5 text-[13px] font-semibold ${on ? "bg-team text-white" : "text-team hover:bg-spot"}`;

function SampleRow({ lab, which, spec, onChange, sample }: { lab: Lab; which: "A" | "B" | null; spec: SampleSpec; onChange: (s: SampleSpec) => void; sample: LabMatch[] }) {
  const options = presetOptions(lab, spec.seasons);
  const pool = selectionMatches(lab, spec.seasons);
  const n = sample.length;
  const [hidden, setHidden] = useState<string[]>([]);
  const name = which ? ` de la muestra ${which}` : "";
  const selectCls = "cursor-pointer appearance-none rounded-pill bg-white py-2 pr-8 pl-4 text-[14px] font-semibold text-ink hover:bg-spot-deep";
  const toggleSeason = (slug: string) => {
    const next = spec.seasons.includes(slug) ? spec.seasons.filter((x) => x !== slug) : [...spec.seasons, slug];
    if (next.length) onChange(withSeasons(lab, spec, next));
  };
  const setPicked = (ids: string[]) => onChange({ ...spec, picked: ids });
  return (
    <div className="flex flex-col gap-2.5">
      <div className="flex flex-wrap items-center gap-2">
        {which && <SampleDot which={which} />}
        <span className="rounded-pill bg-white px-4 py-2 text-[14px] font-semibold text-ink">Espanyol</span>
        <div className="flex gap-1 rounded-pill bg-spot-deep p-1" role="group" aria-label={`Temporadas${name}`}>
          {lab.seasons.map((x) => {
            const on = spec.seasons.includes(x.slug);
            return (
              <button key={x.slug} type="button" aria-pressed={on} onClick={() => toggleSeason(x.slug)}
                title={on && spec.seasons.length === 1 ? "Al menos una temporada" : undefined} className={pill(on)}>
                {on ? "✓ " : ""}{x.label}
              </button>
            );
          })}
        </div>
        <label>
          <span className="sr-only">Partidos{name}</span>
          <select className={selectCls} value={spec.preset}
            onChange={(e) => {
              const next = { ...spec, preset: e.target.value, picked: e.target.value === "custom" ? pool.map((m) => m.id) : [] };
              onChange({ ...next, seasons: presetSeasons(lab, next) });
            }}>
            {options.map((o) => <option key={o.key} value={o.key}>{o.label}</option>)}
          </select>
        </label>
        <div className="flex gap-1 rounded-pill bg-spot-deep p-1" role="group" aria-label={`Campo${name}`}>
          {(["all", "home", "away"] as Venue[]).map((v) => (
            <button key={v} type="button" aria-pressed={spec.venue === v} onClick={() => onChange({ ...spec, venue: v })} className={pill(spec.venue === v)}>
              {v === "all" ? "Todos" : v === "home" ? "En casa" : "Fuera"}
            </button>
          ))}
        </div>
        <span className="text-[14px] text-spot-text">
          {n} {n === 1 ? "partido" : "partidos"} · {num(sample.reduce((s, m) => s + m.t.minutes, 0))} min
          {n > 0 && n < SMALL_SAMPLE && <span className="ml-2 rounded-pill bg-white px-2 py-0.5 text-[12px] font-semibold text-fair">pocos partidos: sin comparar con la liga</span>}
        </span>
      </div>
      {spec.preset === "custom" && (
        <div className="flex flex-col gap-2">
          {spec.seasons.map((slug) => {
            const ms = pool.filter((m) => m.season === slug);
            const picked = ms.filter((m) => spec.picked.includes(m.id)).length;
            const isHidden = hidden.includes(slug);
            const others = spec.picked.filter((id) => !ms.some((m) => m.id === id));
            return (
              <div key={slug} className="rounded-row bg-white px-4 py-2.5 text-[13px]">
                <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
                  <span className="font-semibold text-ink">{seasonLabel(slug)}</span>
                  <span className="text-slate">{picked} de {ms.length} partidos</span>
                  <button type="button" className="font-semibold text-team hover:underline" onClick={() => setPicked([...others, ...ms.map((m) => m.id)])}>Todos</button>
                  <button type="button" className="font-semibold text-team hover:underline" onClick={() => setPicked(others)}>Ninguno</button>
                  <button type="button" aria-expanded={!isHidden} className="ml-auto rounded-pill bg-panel px-3 py-1 font-semibold text-team hover:bg-panel-deep"
                    onClick={() => setHidden(isHidden ? hidden.filter((x) => x !== slug) : [...hidden, slug])}>
                    {isHidden ? "Mostrar partidos" : "Ocultar partidos"}
                  </button>
                </div>
                {!isHidden && (
                  <div className="mt-2 grid grid-cols-2 gap-x-4 gap-y-1 sm:grid-cols-4 lg:grid-cols-6">
                    {ms.map((m) => (
                      <label key={m.id} className="flex cursor-pointer items-center gap-1.5 text-slate">
                        <input type="checkbox" className="accent-[var(--color-team)]" checked={spec.picked.includes(m.id)}
                          onChange={(e) => setPicked(e.target.checked ? [...spec.picked, m.id] : spec.picked.filter((x) => x !== m.id))} />
                        J{m.md} {m.opp} <span className="text-[11px]">{m.home ? "(C)" : "(F)"}</span>
                      </label>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

// ─── chapter head and its reading ─────────────────────────────────────

function ChapterHead({ chapter, reading, compareLine }: { chapter: Chapter; reading: ReactNode; compareLine: string }) {
  const c = CHAPTERS.find((x) => x.key === chapter)!;
  return (
    <div className="flex flex-col gap-2">
      <h2 className="text-[30px] font-semibold text-ink">{c.question}</h2>
      <p className="text-[13px] text-slate">
        {compareLine}. {chapter === "marcador" ? "Las cifras de cada marcador son por 90 minutos jugados con él." : "Las cifras son por partido, si no se dice otra cosa."}
      </p>
      <div className="flex flex-col gap-3 rounded-row bg-white px-5 py-4 text-[17px] leading-relaxed text-ink shadow-[var(--shadow-raised)] sm:px-6 sm:py-5">
        {reading}
      </div>
      <ZoneKey />
    </div>
  );
}

const v = (key: string, t: Totals) => METRIC[key].get(t);

/** A figure of the reading: bold, its zone beside it in the zone's own ink. */
function Told({ m, t, r }: { m: LabMetric; t: Totals; r: Reading | null }) {
  return (
    <>
      <strong className="font-semibold">{fmt(m.unit, m.get(t))}</strong>
      {r && !r.noisy && <span className="text-[15px]" style={{ color: zoneInk(r) }}> ({lower(zoneLabel(r))})</span>}
    </>
  );
}

const lower = (x: string) => x[0].toLowerCase() + x.slice(1);

/**
 * What a sample does best and worst: the metrics furthest from the mean, on
 * each side, of a chapter or of all of them. Only with a verdict, only outside
 * "Media tabla", and one per `TOPIC`, or three ways of counting the same shots
 * would fill the line. Over all the chapters, without the shots by tipo de
 * jugada nor the xG of each phase: too small a thing to sum up a team.
 */
function standouts(t: Totals, ref: Reference, chapter: Chapter | null, most: number) {
  const read = METRICS
    .filter((m) => m.better !== null && !isNoisy(m) && (chapter ? m.chapter === chapter : m.chapter !== "resumen" && m.chapter !== "marcador" && !MINOR.test(m.key)))
    .flatMap((m) => { const r = readMetric(m, t, ref.clubs); return r && r.band !== 0 ? [{ m, r }] : []; });
  const pick = (side: 1 | -1) => {
    const seen = new Set<string>();
    return read
      .filter(({ r }) => Math.sign(r.distance) === side)
      .sort((x, y) => side * (y.r.distance - x.r.distance))
      .filter(({ m }) => { const topic = topicOf(m.key); return !seen.has(topic) && !!seen.add(topic); })
      .slice(0, most);
  };
  return { best: pick(1), worst: pick(-1) };
}

const MINOR = /^shots_(?!ag)|^phase_xg_/;

/** Metrics that say nearly the same thing count as one in `standouts`. */
const TOPIC: [string, RegExp][] = [
  ["fases", /^(phase_|settled_|fast_|unsettled_|buildup_)/],
  ["tiros", /^open_xg|^shots_(?!ag|corner|free|throw|direct_free|penalty)/],
  ["entradas", /^(ft_entries|entries_|box_entries_pm|field_tilt)/],
  ["concede", /^(xga_pm|shots_ag|box_entries_ag)/],
  ["presion", /^(ppda|high_to|opp_build)/],
  ["recuperar", /^(regain_secs|counterpress)/],
  ["contras", /^(counter|regain_shot)/],
  ["estrategia", /^(sp_xg_pm|corners_pm)|^shots_(corner|free|throw|direct_free|penalty)/],
];
const topicOf = (key: string) => TOPIC.find(([, re]) => re.test(key))?.[0] ?? key;

/** "Lo que mejor hace" / "Lo que peor", under the reading. */
function Standouts({ t, reference, chapter, which }: { t: Totals; reference: Reference | null; chapter: Chapter | null; which?: "A" | "B" }) {
  if (!reference || reference.clubs.length === 0) return null;
  const { best, worst } = standouts(t, reference, chapter, chapter ? 2 : 3);
  const list = (xs: typeof best) => xs.map(({ m, r }, i) => (
    <span key={m.key}>{i > 0 && " · "}{m.label}: <Told m={m} t={t} r={r} /></span>
  ));
  return (
    <dl className="grid gap-x-8 gap-y-2 border-t border-chalk pt-3 text-[15px] md:grid-cols-2">
      {([["Lo que mejor hace", best], ["Lo que más le cuesta", worst]] as const).map(([title, xs]) => (
        <div key={title}>
          <dt className="flex items-center gap-2 text-[13px] text-slate">{which && <SampleDot which={which} />}{title}</dt>
          <dd>{xs.length ? list(xs) : "Nada se aparta de la media."}</dd>
        </div>
      ))}
    </dl>
  );
}

/** `refA` / `refB`: who each sample is compared with; null below the sample floor. */
function ReadingText({ chapter, A, B, refA, refB }: { chapter: Chapter; A: Totals; B: Totals | null; refA: Reference | null; refB: Reference | null }) {
  // Every figure carries its zone in brackets ("45.7% (en la media)"); none
  // below the sample floor, nor for a metric that is mostly luck.
  const placed = (key: string, t: Totals, ref: Reference | null) =>
    <Told m={METRIC[key]} t={t} r={ref && readMetric(METRIC[key], t, ref.clubs)} />;
  const fr = (key: string) => placed(key, A, refA);
  if (B) {
    const keys: Record<Chapter, string[]> = {
      resumen: ["pts_pm", "xp_pm", "xgd_pm"], posesion: ["possession", "direct_speed", "passes_per_op"], defensa: ["def_line", "ppda", "xga_pm"],
      transicion: ["regain_secs", "counterpress_share", "counters_pm"], balon: ["sp_xg_pm", "sp_share"], marcador: ["time_winning", "time_losing"],
    };
    return (
      <ul className="flex flex-col gap-1">
        {keys[chapter].filter((key) => v(key, A) !== null && v(key, B) !== null).map((key) => (
          <li key={key}>{METRIC[key].label}: {placed(key, A, refA)} en A frente a {placed(key, B, refB)} en B.</li>
        ))}
      </ul>
    );
  }
  switch (chapter) {
    case "resumen": {
      const d = v("pts_minus_xp", A) ?? 0;
      return (
        <p>
          Suma {fr("pts_pm")} puntos por partido y sus ocasiones merecían {fr("xp_pm")}: {Math.abs(d) < 0.05 ? "lo que tocaba" : <><strong className="font-semibold">{dec(Math.abs(d), 2)}</strong> {d > 0 ? "más" : "menos"} de lo esperado</>}.
          {" "}Su diferencia de xG es de {fr("xgd_pm")} por partido.
        </p>
      );
    }
    case "posesion": {
      const ch = sharesOf(A.entryCh);
      const top = ch.indexOf(Math.max(...ch));
      return (
        <p>
          Tiene el balón el {fr("possession")} del tiempo, da {fr("passes_per_op")} pases por posesión en juego abierto y avanza a {fr("direct_speed")} hacia la portería. Su inclinación del campo es del {fr("field_tilt")}.
          {" "}Entra al último tercio sobre todo por {CHANNEL_NAME[top]}: el <strong className="font-semibold">{pct(ch[top], 0)}</strong> de las entradas.
        </p>
      );
    }
    case "defensa":
      return <p>Defiende con sus acciones a {fr("def_line")} de su portería y sus centrales a {fr("cb_line")}. Su PPDA es de {fr("ppda")} y concede {fr("xga_pm")} xG por partido.</p>;
    case "transicion":
      return <p>Tras perder el balón tarda una mediana de {fr("regain_secs")} en recuperarlo, y lo recupera en 5 s el {fr("counterpress_share")} de las veces. Lanza {fr("counters_pm")} contraataques por partido.</p>;
    case "balon":
      return <p>Genera {fr("sp_xg_pm")} xG por partido a balón parado y concede {fr("sp_xg_ag_pm")}. Lo suyo es el {fr("sp_share")} de todo su xG.</p>;
    case "marcador":
      return <p>Pasa el {fr("time_winning")} de los minutos ganando y el {fr("time_losing")} perdiendo.</p>;
  }
}

const CHANNEL_NAME = ["la banda derecha", "el intervalo derecho", "el centro", "el intervalo izquierdo", "la banda izquierda"];

/** The reading, closed in Resumen and Posesión with what stands out. */
function ChapterReading(props: { chapter: Chapter; A: Totals; B: Totals | null; refA: Reference | null; refB: Reference | null }) {
  const { chapter, A, B, refA, refB } = props;
  const scope = chapter === "resumen" ? null : chapter;
  return (
    <>
      <ReadingText {...props} />
      {(chapter === "resumen" || chapter === "posesion") && (
        <>
          <Standouts t={A} reference={refA} chapter={scope} which={B ? "A" : undefined} />
          {B && <Standouts t={B} reference={refB} chapter={scope} which="B" />}
        </>
      )}
    </>
  );
}

// ─── layout helpers ─────────────────────────────────────────────────────────

function Band({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="flex flex-col gap-4">
      <h3 className="text-[14px] font-semibold text-slate">{title}</h3>
      {children}
    </section>
  );
}

function SubHead({ title, dek }: { title: string; dek: string }) {
  return (
    <div className="mt-4 flex flex-col gap-1 border-t border-chalk pt-6">
      <h3 className="text-[22px] font-semibold text-ink">{title}</h3>
      <p className="text-[14px] text-slate">{dek}</p>
    </div>
  );
}

/** The other clubs as points of a scatter. */
const dots = (league: League, at: (t: Totals) => { x: number; y: number }) =>
  league.clubs.filter((c) => c.abbr !== CLUB).map((c) => ({ ...at(c.t), club: c.name, crest: c.crest }));

// ─── Resumen ────────────────────────────────────────────────────────────────

function Resumen({ lab, a, b, msA, msB, onJump }: { lab: Lab; a: SampleSpec; b: SampleSpec; msA: LabMatch[]; msB: LabMatch[]; onJump: (c: Chapter) => void }) {
  const { A, B, compare, league } = useLab();
  const xgPt = (t: Totals) => ({ x: t.xg / t.matches, y: t.xga / t.matches });

  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block detail id="0.1" title="Resultados frente a lo esperado" dek="Lo que ha sumado y lo que merecían sus ocasiones.">
          <Figures keys={["pts_pm", "xp_pm", "pts_minus_xp", "xgd_pm", "gd_minus_xgd"]} />
        </Block>
        <Block id="0.2" title="El camino de la temporada" spot
          dek={compare
            ? "La tabla de La Liga con los partidos de cada muestra; debajo, las dos partido a partido, desde su primer partido."
            : "La tabla de La Liga con los partidos de la muestra y cómo ha llegado ahí: los puntos que suma, los que merecían sus ocasiones (xP) y la diferencia de xG de cada partido."}>
          {compare ? (
            <div className="flex flex-col gap-4">
              <div className="grid items-start gap-4 lg:grid-cols-2">
                <StretchTable lab={lab} spec={a} which="A" />
                <StretchTable lab={lab} spec={b} which="B" />
              </div>
              <SeasonPath a={msA} b={msB} />
            </div>
          ) : (
            <div className="grid gap-4 lg:grid-cols-2">
              <StretchTable lab={lab} spec={a} />
              <SeasonPath a={msA} b={msB} />
            </div>
          )}
        </Block>
        <ValueByAction />
        <ValueByPlayType />
      </Band>

      <Band title="Cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block detail id="0.3" title="Huella de estilo" dek="Cómo juega, en dos métricas de cada cosa: posesión, defensa, transición y de dónde sale su xG.">
            <Rows keys={FINGERPRINT} legend />
          </Block>
          <Block id="0.5" className="flex flex-col" title={`Entre los ${league.clubs.length} clubes`} dek="xG a favor y en contra por partido. Arriba a la derecha, mejor.">
            <Scatter title="xG a favor y en contra" league={dots(league, xgPt)} a={xgPt(A)} b={B ? xgPt(B) : null}
              xLabel="xG a favor por partido" yLabel="xG en contra por partido" xFmt={(x) => dec(x, 2)} yFmt={(y) => dec(y, 2)} invertY crests={!compare}
              quadrants={["Defiende bien, ataca poco", "Domina", "Sufre", "Partidos abiertos"]} />
          </Block>
        </div>
        {compare && B && <Differences onJump={onJump} />}
        <Block id="0.6" title="En casa y fuera" dek={compare
          ? "Cada muestra en casa y fuera; entre paréntesis, la media de La Liga en ese campo."
          : "El Espanyol y, entre paréntesis, la media de La Liga en ese mismo campo."}>
          <HomeAway />
        </Block>
      </Band>
    </div>
  );
}

/** Block 0.4: the metrics that moved most, in league-spread units. */
function Differences({ onJump }: { onJump: (c: Chapter) => void }) {
  const { A, B, league } = useLab();
  if (!B) return null;
  const rows = METRICS.filter((m) => m.chapter !== "resumen" && !isNoisy(m))
    .map((m) => {
      const a = m.get(A);
      const b = m.get(B);
      return { m, a, b, z: a === null || b === null ? 0 : (a - b) / (spread(m, league).sd || 1) };
    })
    .sort((x, y) => Math.abs(y.z) - Math.abs(x.z))
    .slice(0, 8);
  const chapterLabel = (c: Chapter) => CHAPTERS.find((x) => x.key === c)!.label;
  return (
    <Block id="0.4" title="Dónde está la diferencia" dek="Las ocho métricas que más cambian de B a A, medidas en desviaciones de la liga, sin contar las que dependen sobre todo del azar. Cada fila lleva a su capítulo.">
      <ol className="flex flex-col gap-1.5">
        {rows.map(({ m, a, b, z }) => {
          const good = m.better === null ? null : m.better === "up" ? z > 0 : z < 0;
          return (
            <li key={m.key}>
              <button type="button" onClick={() => onJump(m.chapter)}
                className="grid w-full grid-cols-[1fr_auto] items-center gap-3 rounded-row bg-white px-4 py-2.5 text-left hover:bg-panel-deep sm:grid-cols-[1fr_8rem_9rem_7rem]">
                <span className="text-[14px] font-medium text-ink">{m.label}</span>
                <span className="text-[14px]"><span style={{ color: A_COLOR }}>{fmt(m.unit, a)}</span> <span className="text-slate">vs {fmt(m.unit, b)}</span></span>
                <span className="hidden sm:block">
                  <svg viewBox="-3 0 6 2" preserveAspectRatio="none" className="h-2 w-full" aria-hidden="true">
                    <line x1="0" y1="0" x2="0" y2="2" stroke="var(--color-chalk)" strokeWidth="0.05" />
                    <rect x={Math.min(0, Math.max(-3, z))} y="0.4" width={Math.min(3, Math.abs(z))} height="1.2"
                      fill={good === null ? "var(--color-slate)" : good ? "var(--color-good)" : "var(--color-bad)"} />
                  </svg>
                </span>
                <span className="hidden text-right text-[13px] text-slate sm:block">{chapterLabel(m.chapter)} →</span>
              </button>
            </li>
          );
        })}
      </ol>
    </Block>
  );
}

/** Block 0.6: "Espanyol (vs La Liga)" and the zone, per venue. */
function HomeAway() {
  const { A, B } = useLab();
  const pts = { home: METRIC.home_pts, away: METRIC.away_pts };
  const xgd = { home: METRIC.home_xgd, away: METRIC.away_xgd };
  const played = (t: Totals, side: "home" | "away") => (side === "home" ? t.homeM : t.awayM);
  const samples = [["A", A], ...(B ? [["B", B]] : [])] as ["A" | "B", Totals][];
  const th = "pb-2 text-left font-medium text-ink sm:pl-6";
  const td = "py-1 sm:py-2.5 sm:pl-6";
  /** On a phone each row is a small grid: its name, the two venues, the gap. */
  const ROW = "grid grid-cols-2 gap-x-3 sm:table-row";
  return (
    <div className="rounded-row bg-white p-4 sm:p-5">
      <table role="table" className="block w-full text-[14px] sm:table">
        <thead role="rowgroup" className="block sm:table-header-group">
          <tr role="row" className={ROW}>
            <td className="hidden pb-2 sm:table-cell" />
            {(["home", "away"] as const).map((side) => (
              <th key={side} role="columnheader" scope="col" className={th}>
                {side === "home" ? "En casa" : "Fuera"}
                <span className="block text-[13px] font-normal text-slate sm:ml-2 sm:inline">
                  {samples.map(([w, t]) => `${B ? `${w}: ` : ""}${num(played(t, side))} ${played(t, side) === 1 ? "partido" : "partidos"}`).join(" · ")}
                </span>
              </th>
            ))}
            <th role="columnheader" scope="col" className={`${th} hidden sm:table-cell`}>Casa − fuera</th>
          </tr>
        </thead>
        <tbody role="rowgroup" className="block sm:table-row-group">
          {([["Puntos por partido", pts], ["xGD por partido", xgd]] as const).flatMap(([label, m]) => samples.map(([which, t], i) => (
            <tr role="row" key={`${label}${which}`} className={`${ROW} max-sm:py-1.5 ${i ? "" : "border-t border-chalk"}`}>
              <th role="rowheader" scope="row" className="col-span-2 pt-1 text-left font-medium text-ink sm:py-2.5">
                <span className="flex items-center gap-2">{B && <SampleDot which={which} />}<span className={i ? "sm:sr-only" : ""}>{label}</span></span>
              </th>
              <td role="cell" className={td}><VenueFigure m={m.home} t={t} n={t.homeM} which={which} /></td>
              <td role="cell" className={td}><VenueFigure m={m.away} t={t} n={t.awayM} which={which} /></td>
              <td role="cell" className={`${td} col-span-2`}><span className="text-slate sm:hidden">Casa − fuera: </span><VenueGap home={m.home} away={m.away} t={t} which={which} /></td>
            </tr>
          )))}
        </tbody>
      </table>
    </div>
  );
}

function VenueFigure({ m, t, n, which }: { m: LabMetric; t: Totals; n: number; which: "A" | "B" }) {
  const r = useReading(m, which);
  if (n === 0) return <span className="text-slate">Sin partidos</span>;
  return (
    <span className="flex flex-wrap items-baseline gap-x-2.5 gap-y-0.5">
      <span className="sm:whitespace-nowrap">
        <span className="text-[16px] font-semibold text-ink">{fmt(m.unit, m.get(t))}</span>
        {r && <span className="text-slate"> (vs {fmt(m.unit, r.mean)})</span>}
      </span>
      {n < SMALL_SAMPLE ? <span className="text-[13px] text-slate">Pocos partidos</span> : <ZoneText r={r} which={which} />}
    </span>
  );
}

/** How much better at home, beside the league's: a plain figure, two short halves say little. */
function VenueGap({ home, away, t, which }: { home: LabMetric; away: LabMetric; t: Totals; which: "A" | "B" }) {
  const [rh, ra] = [useReading(home, which), useReading(away, which)];
  const [h, a] = [home.get(t), away.get(t)];
  if (h === null || a === null) return <span className="text-slate">—</span>;
  return (
    <span className="whitespace-nowrap">
      <span className="text-[16px] font-semibold text-ink">{signed(h - a, 2)}</span>
      {rh && ra && <span className="text-slate"> (vs {signed(rh.mean - ra.mean, 2)})</span>}
    </span>
  );
}

// ─── Posesión ───────────────────────────────────────────────────────────────

function Posesion({ team, lab, msA, msB }: { team: string; lab: Lab; msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B, league } = useLab();
  const [shotType, setShotType] = useState("all");
  /** From a row of 1.13 to its shots on the map of 1.14. */
  const showShots = (type: string) => {
    setShotType(type);
    const map = document.getElementById("bloque-1.14");
    map?.scrollIntoView({ behavior: "smooth", block: "start" });
    map?.focus({ preventScroll: true });
  };
  const length = (t: Totals) => [
    { label: "Corto (< 15 m)", value: t.len.short },
    { label: "Medio (15–30 m)", value: t.len.medium },
    { label: "Largo (≥ 30 m)", value: t.len.long },
  ];
  const direction = (t: Totals) => [
    { label: "Hacia delante", value: t.dir.forward },
    { label: "Lateral", value: t.dir.sideways },
    { label: "Hacia atrás", value: t.dir.backward },
  ];
  const ftMethod = (t: Totals) => [
    { label: "Pase corto o medio", value: t.entries.short },
    { label: "Pase largo", value: t.entries.long },
    { label: "Conducción", value: t.entries.carry },
  ];
  const boxMethod = (t: Totals) => [
    { label: "Pase", value: t.boxEntries.pass },
    { label: "Centro", value: t.boxEntries.cross },
    { label: "Conducción", value: t.boxEntries.carry },
  ];
  const tempoXg = (t: Totals) => ({ x: v("settled_xg_pm", t) ?? 0, y: v("fast_xg_pm", t) ?? 0 });
  /** "149 posesiones", or both samples' counts. */
  const counted = (lanes: (t: Totals) => number[], what: string) => {
    const n = (t: Totals) => num(lanes(t).reduce((s, x) => s + x, 0));
    return B ? `${n(A)} ${what} en A y ${n(B)} en B` : `${n(A)} ${what}`;
  };
  const value = useContext(ValueContext);
  /** Penalties and direct free kicks are not valued plays: `sp` counts the ones taken. */
  const playsPerMatch = (type: PlayType, which: "A" | "B") => {
    const t = which === "A" ? A : B;
    const taken = type === "penalty" ? 4 : type === "direct_free_kick" ? 2 : null;
    if (!t || type === "no_arrival") return null;
    return taken === null ? value?.[which]?.plays({ key: type, types: [type], steady: false }).count ?? null : t.sp[taken][0] / t.matches;
  };
  const ppp = (t: Totals) => ({ x: v("passes_per_op", t) ?? 0, y: v("direct_speed", t) ?? 0 });
  const shotShare = (t: Totals) => t.entryCh.map((n, i) => (n ? (100 * t.entryChShot[i]) / n : 0));
  // Review of 16 Nov 2026: each share bar gets its rate (accuracy, % to a shot).
  const rate = (done: number[], all: number[]) => all.map((n, i) => (n ? (100 * done[i]) / n : null));
  const lenAcc = (t: Totals) => rate([t.lenCompleted.short, t.lenCompleted.medium, t.lenCompleted.long], [t.len.short, t.len.medium, t.len.long]);
  const dirAcc = (t: Totals) => rate([t.dirCompleted.forward, t.dirCompleted.sideways, t.dirCompleted.backward], [t.dir.forward, t.dir.sideways, t.dir.backward]);
  const ftShot = (t: Totals) => rate([t.entriesShotBy.short, t.entriesShotBy.long, t.entriesShotBy.carry], [t.entries.short, t.entries.long, t.entries.carry]);
  const boxShot = (t: Totals) => rate([t.boxEntriesShot.pass, t.boxEntriesShot.cross, t.boxEntriesShot.carry], [t.boxEntries.pass, t.boxEntries.cross, t.boxEntries.carry]);
  const passLayers: ZoneLayer[] = [
    { key: "short", group: "Longitud", label: "Corto", noun: "los pases cortos", a: A.zPassLen[0], b: B?.zPassLen[0] },
    { key: "medium", group: "Longitud", label: "Medio", noun: "los pases medios", a: A.zPassLen[1], b: B?.zPassLen[1] },
    { key: "long", group: "Longitud", label: "Largo", noun: "los pases largos", a: A.zPassLen[2], b: B?.zPassLen[2] },
    { key: "fwd", group: "Dirección", label: "Hacia delante", noun: "los pases hacia delante", a: A.zPassDir[0], b: B?.zPassDir[0] },
    { key: "side", group: "Dirección", label: "Lateral", noun: "los pases laterales", a: A.zPassDir[1], b: B?.zPassDir[1] },
    { key: "back", group: "Dirección", label: "Hacia atrás", noun: "los pases hacia atrás", a: A.zPassDir[2], b: B?.zPassDir[2] },
    { key: "prog", group: "Avance", label: "Progresivos", noun: "los pases progresivos", a: A.zPassProg, b: B?.zPassProg },
  ];

  const entryBars = (
    <>
      <Stacked title="Entradas al último tercio" partsA={ftMethod(A)} partsB={B ? ftMethod(B) : undefined}
        ratesA={ftShot(A)} ratesB={B ? ftShot(B) : undefined} rateLabel="A tiro" />
      <Stacked title="Entradas al área" partsA={boxMethod(A)} partsB={B ? boxMethod(B) : undefined}
        ratesA={boxShot(A)} ratesB={B ? boxShot(B) : undefined} rateLabel="A tiro" />
    </>
  );

  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block detail id="1.1" title="Volumen y ritmo" dek="Cuánto tiene el balón y a qué velocidad lo mueve.">
          <Figures keys={["possession", "passes_pm", "passes_per_op", "passes_per_min", "field_tilt"]} />
        </Block>
      </Band>

      <SubHead title="A · Circulación" dek="Qué tipo de pases da." />
      <div className="grid gap-5 lg:grid-cols-[1fr_1fr]">
        <Block id="1.2" title="Mezcla de pases" dek={B
          ? "Por longitud y por dirección, sobre todos los pases; debajo, el acierto de cada tipo en A y en B."
          : "Por longitud y por dirección, sobre todos los pases. Debajo de cada reparto, su gemela: cada tramo lleno hasta el acierto de ese tipo de pase."}>
          <div className="flex flex-col gap-6">
            <Stacked title="Longitud" partsA={length(A)} partsB={B ? length(B) : undefined} ratesA={lenAcc(A)} ratesB={B ? lenAcc(B) : undefined} rateLabel="Acierto" />
            <Stacked title="Dirección" partsA={direction(A)} partsB={B ? direction(B) : undefined} ratesA={dirAcc(A)} ratesB={B ? dirAcc(B) : undefined} rateLabel="Acierto" />
          </div>
        </Block>
        <Block detail id="1.3" title="Detalle del pase">
          <Rows keys={["pass_completion", "median_pass_len", "long_share", "switches_pm", "prog_pm", "crosses_pm"]} />
        </Block>
      </div>

      <SubHead title="B · Dónde" dek="En qué zonas juega el balón." />
      <Block id="1.4" title="Origen de los pases en juego abierto" dek="Parte de los pases de la muestra que salen de cada una de las 30 zonas, con los totales por tercio y por carril. Filtra por tipo de pase para ver de dónde sale cada uno.">
        <ZoneCompare title="Origen de los pases" a={A.zPass} b={B?.zPass} layers={passLayers} allNoun="los pases" />
      </Block>
      <ValueZones />
      <div className={`grid gap-5 ${B ? "" : "lg:grid-cols-2"}`}>
        <Block id="1.5" title="Flujos de pase" dek="Entre qué zonas viaja el balón en juego abierto, lo pase quien lo pase.">
          <SampleFlows a={msA} b={B ? msB : undefined} />
        </Block>
        <Block id="1.6" title="Red de pases de la muestra" dek="Por puesto de la alineación, no por jugador: la estructura del equipo y cuánto cambia de un partido a otro.">
          <SlotNetwork formations={lab.formations} a={msA} b={B ? msB : undefined} />
        </Block>
      </div>

      <SubHead title="C · Fases del juego y progresión" dek="Cómo pasa por cada tercio (asentada o rápida), dónde se le acaba, y por dónde cruza cada línea." />
      <Block detail id="1.7" spot title="Flujo por fases del juego" dek="De cada 100 posesiones en juego abierto: si se asienta o pasa rápido por cada tercio, dónde se acaba y cuántas llegan al tiro.">
        <div className="grid items-start gap-6 xl:grid-cols-[minmax(0,1.7fr)_minmax(0,1fr)]">
          <div className="flex min-w-0 flex-col gap-4">
            <PhaseSankey a={A.flow} b={B?.flow} />
            <CommonRoute />
          </div>
          <div><Rows keys={["settled_own", "settled_mid", "settled_final", "unsettled_share", "unsettled_shot", "buildup_reach_f3", "buildup_shot"]} legend /></div>
        </div>
      </Block>
      {/* 31 Dec 2026: the two grids side by side, and the league's clubs in a chart of their own (1.17) beside 1.8. In a comparison, one under the other. */}
      <Block detail id="1.15" title="Huella de fases" dek="A qué ritmo juega en cada tercio, y qué saca de cada manera de pasar por él.">
        <div className={`grid items-start gap-x-10 gap-y-7 ${B ? "" : "lg:grid-cols-2"}`}>
          <div className="flex min-w-0 flex-col gap-2">
            <h4 className="text-[14px] font-semibold text-ink">El tiempo en cada fase <span className="font-normal text-slate">(% del tiempo con el balón)</span></h4>
            <PhaseGrid a={A.phaseSec} b={B?.phaseSec} />
          </div>
          <div className="flex min-w-0 flex-col gap-2">
            <h4 className="text-[14px] font-semibold text-ink">Lo que rinde cada fase <span className="font-normal text-slate">(% que acaba en tiro y xG por cada 100 posesiones)</span></h4>
            <PhaseValueGrid a={A.phaseVia} b={B?.phaseVia} />
          </div>
        </div>
      </Block>
      <div className={`grid gap-5 ${B ? "" : "lg:grid-cols-2"}`}>
        <Block id="1.17" className="flex flex-col" title="¿Asentado o rápido?" dek="El xG de las posesiones que se asientan en el último tercio (3 o más pases o conducciones en él) y el de las que llegan y resuelven rápido, club a club.">
          <Scatter title="xG por partido según cómo ataca el último tercio" league={dots(league, tempoXg)} a={tempoXg(A)} b={B ? tempoXg(B) : null} crests={!B}
            xLabel="xG asentado" yLabel="xG rápido" xFmt={(x) => dec(x, 2)} yFmt={(y) => dec(y, 2)}
            quadrants={["Vive de llegar rápido", "Genera de las dos maneras", "Genera poco", "Vive de asentarse"]} />
        </Block>
        <Block id="1.8" title="Por dónde progresa la salida" dek="El carril por el que cruza cada línea. Solo cuentan las posesiones que empiezan en su propio tercio; por eso no coincide con «Cómo entra en el último tercio», que las cuenta todas. El ataque sube; la banda derecha, a la derecha.">
          {/* Review of 16 Nov 2026, team analysis: one above the other, each the card's full width. */}
          <div className={`grid gap-x-10 gap-y-6 ${B ? "md:grid-cols-2" : ""}`}>
            <LanePitch title={`Al tercio medio: ${counted((t) => t.buildMidCh, "posesiones")}`} line={35} from={31} to={56} className="max-w-none" a={sharesOf(A.buildMidCh)} b={B ? sharesOf(B.buildMidCh) : undefined} />
            <LanePitch title={`Al último tercio: ${counted((t) => t.buildF3Ch, "posesiones")}`} line={70} from={66} to={91} className="max-w-none" a={sharesOf(A.buildF3Ch)} b={B ? sharesOf(B.buildF3Ch) : undefined} />
          </div>
        </Block>
      </div>
      <Block id="1.9" title="Cómo entra en el último tercio y en el área" dek={`La acción con la que entra, empiece donde empiece la posesión, y cuántas de esas entradas acaban en tiro: ${counted((t) => t.entryCh, "entradas")} al último tercio. Un centro casi nunca entra en el último tercio (empieza dentro), así que cuenta como forma de entrar al área. Solo cuentan los pases y centros que llegan a un compañero: por eso tantos centros acaban en tiro.`}>
        {B ? (
          <div className="grid gap-x-10 gap-y-8 md:grid-cols-2">
            {entryBars}
            <LanePitch title="Por qué carril entra al último tercio (% de las entradas)" className="max-w-none"
              line={70} from={66} to={105} a={sharesOf(A.entryCh)} b={sharesOf(B.entryCh)} />
            <LanePitch title="Cuántas acaban en tiro (% de las entradas por ese carril)" className="max-w-none"
              line={70} from={66} to={105} a={shotShare(A)} b={shotShare(B)} />
          </div>
        ) : (
          <div className="grid items-center gap-8 lg:grid-cols-2">
            <div className="flex flex-col gap-6">{entryBars}</div>
            <LanePitch title="Carril de la entrada al último tercio" className="mx-auto max-w-[440px]"
              line={70} from={63} to={105} a={sharesOf(A.entryCh)}
              inner={shotShare(A)} innerLabel="Lleno, y la cifra bajo la línea: % de esas entradas que acaba en tiro" />
          </div>
        )}
      </Block>
      <Block detail id="1.10" title="Calidad de la entrada">
        <Rows keys={["ft_entries_pm", "entries_shot_share", "entries_xg", "entries_central", "box_entries_pm"]} columns={2} />
        <FinalThirdValue />
      </Block>

      <SubHead title="D · Directo o elaborado" dek="Cuánto tarda en llegar y con cuántos pases." />
      <div className="grid gap-5 lg:grid-cols-2">
        <Block detail id="1.11" title="Verticalidad">
          <Rows keys={["direct_speed", "regain_to_shot", "secs_to_box", "passes_per_op", "directness", "direct_long_share", "gk_short_share"]} />
        </Block>
        <Block id="1.12" className="flex flex-col" title="Mapa de estilo" dek="Cuántos pases da en cada posesión y a qué velocidad avanza hacia la portería, club a club.">
          <Scatter title="Directo o elaborado" league={dots(league, ppp)} a={ppp(A)} b={B ? ppp(B) : null} crests={!B}
            xLabel="pases por posesión en juego abierto" yLabel="velocidad directa (m/s)" xFmt={(x) => dec(x, 1)} yFmt={(y) => dec(y, 2)}
            quadrants={["Directo", "", "", "Elaborado"]} />
        </Block>
      </div>

      <SubHead title="E · Cómo llega al tiro" dek="El tipo de jugada: una sola etiqueta por jugada, según cómo empieza y qué hace." />
      <Block id="1.13" title="Tiros y xG por tipo de jugada" dek="Cada tiro cuenta en el tipo de la jugada en la que sale; un rechace o una segunda jugada cuenta con la jugada que continúa. Elige un tipo para ver sus tiros en el mapa.">
        <PlayTypeTable a={{ shots: A.playTypeShots, xg: A.playTypeXg, n: A.matches }} b={B ? { shots: B.playTypeShots, xg: B.playTypeXg, n: B.matches } : null}
          plays={playsPerMatch} zones onPick={showShots} />
      </Block>
      <Block id="1.14" title="Mapa de tiros de la muestra" dek="Todos los tiros, filtrables por resultado y por tipo de jugada. Elige uno para ver la jugada que lo trae.">
        <SampleShots team={team} a={msA} b={B ? msB : undefined} type={shotType} onType={setShotType} />
      </Block>
    </div>
  );
}

// ─── Defensa ────────────────────────────────────────────────────────────────

function Defensa() {
  const { A, B } = useLab();
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block detail id="2.1" title="Lo que concede y cómo presiona">
          <Figures keys={["xga_pm", "shots_ag_pm", "box_entries_ag_pm", "ppda", "def_line"]} />
        </Block>
      </Band>
      <Band title="Dónde">
        <Block detail id="2.2" title="Altura del bloque" dek="Sin tracking, la altura es dónde ocurren las acciones defensivas, no dónde está la línea de cuatro." spot>
          {/* Review of 16 Nov 2026: the per-match strip is gone; the heights and
              the zone map of the same actions side by side, the figures under.
              Review of 22 Dec 2026, comparison: heights and figures on top, the
              two zone maps under them at the block's full width. */}
          {B ? (
            <div className="flex flex-col gap-8">
              <div className="grid items-center gap-6 lg:grid-cols-2">
                <BlockHeight a={A} b={B} />
                <div className="rounded-row bg-white p-4"><Rows keys={["def_line", "cb_line", "high_to_pm"]} legend /></div>
              </div>
              <ZoneCompare title="Acciones defensivas" a={A.zDef} b={B.zDef} allNoun="las acciones defensivas" />
            </div>
          ) : (
            <>
              <div className="grid items-start gap-6 lg:grid-cols-2">
                <BlockHeight a={A} />
                <ZoneCompare title="Acciones defensivas" a={A.zDef} allNoun="las acciones defensivas" />
              </div>
              <div className="mt-6 rounded-row bg-white p-4"><Rows keys={["def_line", "cb_line", "high_to_pm"]} columns={3} /></div>
            </>
          )}
        </Block>
        <Block id="2.3" title="Dónde recupera el balón" dek="Recuperaciones, intercepciones y entradas ganadas por zona.">
          <ZoneCompare title="Recuperaciones" a={A.zRecov} b={B?.zRecov} allNoun="las recuperaciones" />
        </Block>
        <ValueOfDefending />
      </Band>
      <Band title="Cómo">
        <div className="grid gap-5 lg:grid-cols-2">
          <Block detail id="2.4" title="Presión"><Rows keys={["ppda", "high_to_pm", "high_to_shots", "opp_build_ended"]} /></Block>
          <Block detail id="2.6" title="Duelos y área"><Rows keys={["aerial_rate", "tackles_opp_poss", "clearances_pm", "box_def_pm"]} /></Block>
        </div>
        <Block id="2.5" title="Lo que permite al rival" dek="Los tiros del rival por tipo de jugada.">
          <PlayTypeTable a={{ shots: A.oppPlayTypeShots, xg: A.oppPlayTypeXg, n: A.matches }} b={B ? { shots: B.oppPlayTypeShots, xg: B.oppPlayTypeXg, n: B.matches } : null} />
        </Block>
      </Band>
    </div>
  );
}

// ─── Transición ─────────────────────────────────────────────────────────────

/**
 * The body of 3.2 and 3.3. Team analysis: chart, map and figures stacked in
 * half a page. Comparison (review of 22 Dec 2026): the block is full width,
 * chart and figures side by side, the two maps under them.
 */
function TransitionBody({ chart, zones, rows }: { chart: ReactNode; zones: ReactNode; rows: ReactNode }) {
  const { compare } = useLab();
  if (!compare) return <div className="flex flex-col gap-5">{chart}{zones}{rows}</div>;
  return (
    <div className="flex flex-col gap-8">
      <div className="grid items-start gap-x-10 gap-y-6 lg:grid-cols-2">{chart}{rows}</div>
      {zones}
    </div>
  );
}

function Transicion({ team, msA, msB }: { team: string; msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B } = useLab();
  const outcome = (t: Totals) => [
    { label: "Tiro", value: t.regainOutcome.shot },
    { label: "Entrada al último tercio", value: t.regainOutcome.entry },
    { label: "Conserva sin llegar", value: t.regainOutcome.kept },
    { label: "La pierde", value: t.regainOutcome.lost },
  ];
  const regainLabels = REGAIN_EDGES.slice(0, -1).map((e, i) => (i === REGAIN_EDGES.length - 2 ? `> ${e} s` : `${e}–${REGAIN_EDGES[i + 1]} s`));
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block detail id="3.1" title="Las dos transiciones">
          <Figures keys={["counters_pm", "counter_xg_pm", "regain_secs", "counterpress_share", "opp_xg_after_loss"]} />
        </Block>
      </Band>
      <Band title="Dónde y cómo">
        <div className={`grid gap-5 ${B ? "" : "lg:grid-cols-2"}`}>
          <Block detail id="3.2" title="Al ganar el balón" dek="Qué pasa en los 15 s siguientes a una recuperación (la ventana del contraataque).">
            <TransitionBody
              chart={<Stacked title="En los 15 s siguientes" partsA={outcome(A)} partsB={B ? outcome(B) : undefined} />}
              zones={<ZoneCompare title="Dónde se recupera" a={A.zRecov} b={B?.zRecov} allNoun="las recuperaciones" />}
              rows={<Rows keys={["regain_long_share", "counter_share", "regain_shot_15", "high_trans_pm"]} />} />
          </Block>
          <Block detail id="3.3" title="Al perder el balón" dek="Cuánto tarda en recuperarlo y qué le cuesta.">
            <TransitionBody
              chart={<Histogram title="Tiempo hasta recuperarlo (el primer tramo es la presión tras pérdida)" labels={regainLabels} a={A.regainBins} b={B?.regainBins} />}
              zones={<ZoneCompare title="Dónde se pierde" a={A.zLoss} b={B?.zLoss} allNoun="las pérdidas" />}
              rows={<Rows keys={["regain_secs", "counterpress_share", "opp_xg_after_loss"]} />} />
          </Block>
        </div>
        <ValueOfLosses />
        <Block id="3.4" title="Catálogo de contraataques" dek="Todos los contraataques de la muestra, del más peligroso al menos, con la jugada dibujada.">
          <CounterCatalogue team={team} a={msA} b={B ? msB : undefined} />
        </Block>
      </Band>
    </div>
  );
}

// ─── Balón parado ───────────────────────────────────────────────────────────

function BalonParado({ team, msA, msB }: { team: string; msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B } = useLab();
  const [cornerWho, setCornerWho] = useState<"f" | "a">("f");
  const [cornerSample, setCornerSample] = useState<"A" | "B">("A");
  const useB = !!B && cornerSample === "B";
  const cornerMatches = useB ? msB : msA;
  const cornerInk = cornerWho === "a" ? "var(--color-rival)" : useB ? B_COLOR : A_COLOR;
  const pill = (on: boolean) => `rounded-pill px-3 py-1.5 text-[13px] font-semibold ${on ? "bg-team text-white" : "bg-panel text-team hover:bg-panel-deep"}`;
  const table = (t: Totals, label: ReactNode) => (
    <div className="overflow-x-auto">
      <p className="mb-2 flex items-center gap-2 text-[14px] font-medium">{label}</p>
      <table className="w-full min-w-[620px] text-[14px]">
        <thead className="text-slate">
          <tr>
            <th className="pb-1 text-left font-medium" />
            <th colSpan={5} className="pb-1 text-right font-medium" style={{ color: A_COLOR }}>A favor</th>
            <th colSpan={5} className="pb-1 text-right font-medium text-rival-ink">En contra</th>
          </tr>
          <tr className="text-[12px]">
            <th className="pb-2 text-left font-medium">Tipo</th>
            {["Lanz.", "Tiros", "xG", "Goles", "xG/100"].map((h) => <th key={`f${h}`} className="pb-2 text-right font-medium">{h}</th>)}
            {["Lanz.", "Tiros", "xG", "Goles", "xG/100"].map((h) => <th key={`a${h}`} className="pb-2 text-right font-medium">{h}</th>)}
          </tr>
        </thead>
        <tbody>
          {SP_TYPES.map((type, i) => {
            const r = t.sp[i];
            return (
              <tr key={type} className="border-t border-chalk">
                <td className="py-2 text-ink">{SP_LABEL[type]}</td>
                <td className="py-2 text-right">{r[0]}</td>
                <td className="py-2 text-right">{r[1]}</td>
                <td className="py-2 text-right">{dec(r[2], 2)}</td>
                <td className="py-2 text-right font-semibold">{r[3]}</td>
                <td className="py-2 text-right text-slate">{r[0] ? dec((100 * r[2]) / r[0], 1) : "—"}</td>
                <td className="py-2 text-right">{r[4]}</td>
                <td className="py-2 text-right">{r[5]}</td>
                <td className="py-2 text-right">{dec(r[6], 2)}</td>
                <td className="py-2 text-right font-semibold">{r[7]}</td>
                <td className="py-2 text-right text-slate">{r[4] ? dec((100 * r[6]) / r[4], 1) : "—"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block detail id="4.1" title="El balance" dek="A favor y en contra; penaltis aparte del xG de estrategia.">
          <Figures keys={["sp_xg_pm", "sp_xg_ag_pm", "sp_share", "corners_pm", "xg_per_100_corners", "xg_per_100_corners_ag"]} />
        </Block>
        <Block id="4.2" title="Por tipo de jugada" dek="El bloque de números: totales de la muestra. xG/100 es el xG por cada 100 lanzamientos.">
          <div className="flex flex-col gap-6">
            {table(A, B ? <><SampleDot which="A" /> Muestra A</> : null)}
            {B && table(B, <><SampleDot which="B" /> Muestra B</>)}
          </div>
        </Block>
      </Band>
      <Band title="Dónde">
        <div className="flex flex-wrap items-center gap-x-5 gap-y-2">
          <div role="group" aria-label="Córners a favor o en contra" className="flex items-center gap-1">
            <span className="mr-1 text-[13px] text-slate">Córners</span>
            <button type="button" aria-pressed={cornerWho === "f"} onClick={() => setCornerWho("f")} className={pill(cornerWho === "f")}>A favor</button>
            <button type="button" aria-pressed={cornerWho === "a"} onClick={() => setCornerWho("a")} className={pill(cornerWho === "a")}>En contra</button>
          </div>
          {B && (
            <div role="group" aria-label="Muestra de los córners" className="flex items-center gap-1">
              <span className="mr-1 text-[13px] text-slate">Muestra</span>
              <button type="button" aria-pressed={cornerSample === "A"} onClick={() => setCornerSample("A")} className={pill(cornerSample === "A")}>A</button>
              <button type="button" aria-pressed={cornerSample === "B"} onClick={() => setCornerSample("B")} className={pill(cornerSample === "B")}>B</button>
            </div>
          )}
        </div>
        <Block id="4.3" title={cornerWho === "f" ? "Córners: cómo se lanzan" : "Córners en contra: cómo nos los lanzan"} dek="Por lado y por rosca: cuántos, adónde va el envío medio y cuánto peligro sale de cada manera de lanzarlos.">
          <CornerDeliveries matches={cornerMatches} f={cornerWho === "f"} color={cornerInk} />
        </Block>
        <Block id="4.6" title={cornerWho === "f" ? "Córners: adónde llegan y cuánto peligro" : "Córners en contra: adónde llegan y cuánto peligro"} dek="Primero dónde acaba el envío; después, cuánto xG genera cada zona por córner enviado allí.">
          <CornerZones matches={cornerMatches} f={cornerWho === "f"} color={cornerInk} />
        </Block>
      </Band>
      <Band title="Cómo">
        <div className={`grid items-start gap-5 ${B ? "" : "lg:grid-cols-2"}`}>
          <Block detail id="4.5" title="Segunda jugada"><Rows keys={["sp_second_xg"]} /></Block>
          <Block id="4.8" className="min-w-0" title="Quién remata" dek="Los que terminan las jugadas a balón parado, por xG.">
            <Finishers a={msA} b={B ? msB : undefined} />
          </Block>
        </div>
        <Takers />
        <Block id="4.7" title="Explorador de jugadas a balón parado" dek="Cada córner, falta y saque de banda al área de la muestra, filtrable, con la jugada dibujada.">
          <SetPieceExplorer team={team} matchesA={msA} matchesB={B ? msB : undefined} />
        </Block>
      </Band>
    </div>
  );
}

// ─── Marcador ───────────────────────────────────────────────────────────────

function Marcador({ msA, msB }: { msA: LabMatch[]; msB: LabMatch[] }) {
  const { A, B, league } = useLab();
  const lgTime = (s: StateKey) => pct((100 * league.all.st[s].min) / league.all.minutes, 0);
  const timeParts = (t: Totals) => STATES.map((s) => ({ label: STATE_LABEL[s], value: t.st[s].min }));
  const per90 = (x: number, min: number) => (min ? (x * 90) / min : null);
  const stateRows: { label: string; get: (s: Totals["st"][StateKey]) => number | null; f: (x: number) => string }[] = [
    { label: "xG a favor", get: (s) => per90(s.xg, s.min), f: (x) => dec(x, 2) },
    { label: "xG en contra", get: (s) => per90(s.xga, s.min), f: (x) => dec(x, 2) },
    { label: "xGD", get: (s) => per90(s.xg - s.xga, s.min), f: (x) => signed(x, 2) },
    { label: "Tiros", get: (s) => per90(s.shots, s.min), f: (x) => dec(x, 1) },
    { label: "Posesión", get: (s) => (s.clockSec ? (100 * s.possSec) / s.clockSec : null), f: (x) => pct(x, 0) },
    { label: "Inclinación del campo", get: (s) => (s.tiltF + s.tiltA ? (100 * s.tiltF) / (s.tiltF + s.tiltA) : null), f: (x) => pct(x, 0) },
    { label: "PPDA", get: (s) => (s.ppdaA ? s.ppdaP / s.ppdaA : null), f: (x) => dec(x, 1) },
    { label: "Velocidad directa", get: (s) => (s.dirSec ? s.dirM / s.dirSec : null), f: (x) => `${dec(x, 2)} m/s` },
    { label: "Altura defensiva", get: (s) => (s.lineN ? s.lineSum / s.lineN : null), f: (x) => `${dec(x, 1)} m` },
  ];
  const cell = (t: Totals, s: StateKey, r: (typeof stateRows)[number]) => {
    const x = t.st[s].min >= STATE_HIDE_MIN ? r.get(t.st[s]) : null;
    return x === null ? "—" : r.f(x);
  };
  return (
    <div className="flex flex-col gap-5">
      <Band title="Cuánto">
        <Block id="5.1" title="Tiempo en cada marcador" dek={`Por reloj. Media de la liga: ganando ${lgTime("w")}, empatando ${lgTime("d")}, perdiendo ${lgTime("l")}.`}>
          <Stacked title="Minutos ganando · empatando · perdiendo" partsA={timeParts(A)} partsB={B ? timeParts(B) : undefined} />
        </Block>
        <Block detail id="5.3" title="Mantener y remontar">
          <Figures keys={["leads_kept", "pts_dropped_lead", "deficits_recovered", "pts_gained_deficit", "lead_minutes"]} />
        </Block>
      </Band>
      <Band title="Cuándo">
        <Block id="5.8" title="El partido, minuto a minuto" dek="En qué parte de sus partidos va ganando, empatando o perdiendo en cada minuto. Línea discontinua: la media de La Liga.">
          <div className={`grid gap-6 ${B ? "lg:grid-cols-2" : ""}`}>
            <MinuteAreas matches={msA} which={B ? "A" : undefined} />
            {B && <MinuteAreas matches={msB} which="B" />}
          </div>
        </Block>
        <Block id="5.9" title="El primer gol" dek="Quién marca primero y cómo acaba el partido.">
          <div className={`grid gap-6 ${B ? "lg:grid-cols-2" : "mx-auto w-full max-w-[760px]"}`}>
            <FirstGoal matches={msA} which={B ? "A" : undefined} />
            {B && <FirstGoal matches={msB} which="B" />}
          </div>
        </Block>
      </Band>
      <Band title="Cómo cambia">
        <Block id="5.7" title="Qué cambia con el marcador" dek="El mismo equipo cuando gana, empata y pierde. Cuanto más separados los puntos, más cambia." spot>
          <StateShift a={A} b={B} />
        </Block>
        <Block id="5.11" title="Cómo defiende según el marcador" dek="Dónde defiende y dónde recupera el balón, y cuánto trabajo tiene en su propia área.">
          <DefenceByState a={A} b={B} />
        </Block>
        <Block id="5.10" title="Cómo llegan los tiros según el marcador" dek="El tipo de jugada de sus tiros con cada marcador.">
          <ShotsByState a={A} b={B} />
        </Block>
        <Block id="5.2" title="Todas las cifras por marcador" dek={`Cada cifra, solo con los minutos jugados en ese marcador. Con menos de ${STATE_HIDE_MIN} minutos la celda queda vacía; con menos de ${STATE_FLOOR_MIN}, en gris: muestra pequeña.`}>
          <div className="overflow-x-auto rounded-row bg-white p-4">
            <table className="w-full min-w-[520px] text-[14px]">
              <thead className="text-slate">
                <tr>
                  <th className="pb-2 text-left font-medium" />
                  {STATES.map((s) => <th key={s} className="pb-2 text-right font-medium">{STATE_LABEL[s]}<span className="block text-[12px] font-normal">{dec(A.st[s].min, 0)} min{B ? ` · ${dec(B.st[s].min, 0)}` : ""}</span></th>)}
                </tr>
              </thead>
              <tbody>
                {stateRows.map((r) => (
                  <tr key={r.label} className="border-t border-chalk">
                    <td className="py-2 text-slate">{r.label}</td>
                    {STATES.map((s) => (
                      <td key={s} className="py-2 text-right">
                        <span style={{ color: A.st[s].min < STATE_FLOOR_MIN ? "var(--color-slate)" : A_COLOR }}>{cell(A, s, r)}</span>
                        {B && <span className="ml-2 text-slate">{cell(B, s, r)}</span>}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Block>
        <div className="grid gap-5 lg:grid-cols-2">
          <Block id="5.4" title="La historia de cada partido" dek="Cada partido como una barra, del inicio al final, coloreada por marcador.">
            <div className="flex flex-col gap-4">
              {B && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which="A" /> Muestra A</p>}
              <StateStrips matches={msA} />
              {B && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which="B" /> Muestra B</p>}
              {B && <StateStrips matches={msB} which="B" />}
            </div>
          </Block>
          <div className="flex min-w-0 flex-col gap-5">
            <Block id="5.5" title="Cuándo llegan los goles" dek="Goles y xG por tramo de 15 minutos.">
              <div className="flex flex-col gap-6">
                {[A, ...(B ? [B] : [])].map((t, i) => {
                  const max = Math.max(...t.goalBandsF, ...t.goalBandsA, ...t.xgBandsF, ...t.xgBandsA);
                  return (
                    <div key={i} className="flex flex-col gap-4">
                      {B && <p className="flex items-center gap-2 text-[13px] text-slate"><SampleDot which={i ? "B" : "A"} /> Muestra {i ? "B" : "A"}</p>}
                      <Bands title="A favor" goals={t.goalBandsF} xg={t.xgBandsF} max={max} color={i ? B_COLOR : A_COLOR} />
                      <Bands title="En contra" goals={t.goalBandsA} xg={t.xgBandsA} max={max} against />
                    </div>
                  );
                })}
                <p className="text-[12px] text-slate">Lleno: goles · contorno: xG. {B ? "Azul (A) o malva (B)" : "Azul"} a favor, rojo en contra. Los dos gráficos usan la misma escala.</p>
              </div>
            </Block>
            <Block id="5.6" title="Superioridad e inferioridad numérica">
              <dl className="flex flex-col gap-2 text-[14px]">
                {[A, ...(B ? [B] : [])].map((t, i) => (
                  <div key={i} className="flex flex-wrap items-baseline gap-x-4 gap-y-1">
                    {B && <SampleDot which={i === 0 ? "A" : "B"} />}
                    <span><dt className="inline text-slate">11 contra 10: </dt><dd className="inline">{dec(t.minAdv, 0)} min, xGD {signed(t.xgdAdv, 1)}</dd></span>
                    <span><dt className="inline text-slate">10 contra 11: </dt><dd className="inline">{dec(t.minDis, 0)} min, xGD {signed(t.xgdDis, 1)}</dd></span>
                  </div>
                ))}
                <p className="text-[12px] text-slate">Pocos minutos en casi cualquier muestra: sirve para recordar que los hubo, no para juzgar.</p>
              </dl>
            </Block>
          </div>
        </div>
      </Band>
    </div>
  );
}
